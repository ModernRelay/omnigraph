use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Weak};

use lance::session::Session;
use omnigraph_compiler::SystemColumns;
use omnigraph_compiler::catalog::Catalog;
use omnigraph_core::handle_cache::LruMap;
use omnigraph_planner::ReadShape;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::db::write_queue::observed;
use crate::db::{SchemaContractIdentity, Snapshot};
use crate::error::Result;
use crate::graph_index::{GraphIndex, persist};
use crate::seams::{decide_seam, fail};

pub(crate) use omnigraph_core::handle_cache::TableHandleCache;

/// Cache key for a built `GraphIndex`. Keyed (A1) by the physical identity of the
/// edge tables the topology is derived from, NOT by the resolved snapshot id. The
/// topology is a pure function of the edge tables' `src`/`dst`, so two snapshots
/// (e.g. main and a lazy-fork branch whose edge tables physically *are* main's)
/// with identical edge tables share one built index: a fresh branch reuses main's
/// instead of rebuilding it from a cold scan.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct GraphIndexCacheKey {
    edge_tables: Vec<(String, Option<GraphIndexTableState>)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct GraphIndexTableState {
    /// Logical table lifetime. This closes local-filesystem same-name
    /// reincarnation ABA even when Lance version and e_tag are unavailable or
    /// repeat after drop/re-add.
    identity: crate::db::manifest::TableIdentity,
    table_version: u64,
    /// The detached pin the version resolves to: `table_version` is a
    /// per-lineage counter, so two branches share it with different pins.
    staged_version: Option<u64>,
    table_branch: Option<String>,
    /// Lance manifest incarnation token for this edge table version, where the
    /// store gives one (S3 and Linux local files do). A branch deleted and
    /// recreated at the same version number gets a new e_tag. The key does not
    /// depend on it: the recreated branch's new random `staged_version` already
    /// splits the key on every store, e_tag or not
    /// (`same_counter_different_pin_splits_both_keys_without_etag`).
    e_tag: Option<String>,
    /// The edge's `(from_type, to_type)` endpoint names at build time. `GraphIndex`
    /// keys its `TypeIndex`es by these, and `execute_expand_csr` looks them up by
    /// the *current* catalog's endpoint names — so a schema change that repoints an
    /// edge type while leaving the edge table's physical identity unchanged must
    /// invalidate the entry (else the reused index has the old type-index namespace
    /// and the new traversal fails with "no type index for <new type>").
    endpoints: (String, String),
}

decide_seam! {
    /// A caller missed the cache and is about to take the build gate;
    /// crossed once per such caller, before the gate. An observation site:
    /// a test arms `observe` here to count the callers a held build keeps
    /// waiting.
    pub static GRAPH_INDEX_BUILD_QUEUED = ("runtime_cache.graph_index_build_queued", Unreachable, [Fail]);
}

decide_seam! {
    /// The gate holder found no cached index and no usable artifact and is
    /// about to scan the edge tables.
    pub static GRAPH_INDEX_SCAN_BUILD = ("runtime_cache.graph_index_scan_build", Unreachable, [Fail]);
}

#[derive(Debug, Default)]
pub struct RuntimeCache {
    graph_indices: Mutex<GraphIndexCache>,
    /// One load or build at a time per handle. Simultaneous misses serialize
    /// here and re-check the cache once they hold the gate, so the artifact
    /// GET + decode, or the scan of the edge tables, runs once and the
    /// waiters are served the shared `Arc`. A scan build holds every id and
    /// edge of its scope in memory, so N concurrent misses building N copies
    /// is what the gate exists to prevent; the cost is that a miss on one
    /// scope waits for a build of another. A FAILED artifact attempt records
    /// its scope key in `artifact_negative`, so a stale/absent artifact costs
    /// one GET per distinct key and later misses for that key go straight to
    /// the scan build. A failed build caches nothing: the gate passes to the
    /// next waiter, which builds. Taken before `graph_indices`, never while
    /// holding it.
    build_gate: Mutex<()>,
}

#[derive(Debug)]
struct GraphIndexCache {
    entries: LruMap<GraphIndexCacheKey, Arc<GraphIndex>>,
    /// The shared full-catalog decode slot ("shelf"): the most recent
    /// artifact decode, keyed by its identity stamps and Arc-shared into
    /// every scope entry it can serve — N scoped misses cost one decode and
    /// one allocation instead of N full copies (the LRU could otherwise pin
    /// `capacity` complete catalogs). Freshness stays per-request:
    /// `shelf_serve` re-verifies every requested edge's current stamp, so a
    /// written edge stops the slot serving scopes that touch it while
    /// untouched scopes keep hitting. Retention: replaced only by a newer
    /// successful decode or `invalidate_all` — if edges keep changing and no
    /// fresh artifact ever loads, the slot pins one stale catalog decode for
    /// the handle's lifetime (deliberate; bounded at one).
    shelf: Option<(Vec<persist::TableStamp>, Arc<GraphIndex>)>,
    /// Scope keys whose artifact load attempt FAILED (absent/stale/corrupt
    /// for exactly those stamps). A key embeds its edge stamps, so the
    /// verdict cannot go stale: new stamps make a new key. Cleared when a
    /// new decode lands (a fresh artifact may serve previously-doomed keys)
    /// and on `invalidate_all`.
    artifact_negative: LruMap<GraphIndexCacheKey, ()>,
}

impl RuntimeCache {
    /// A fresh artifact was just written (optimize): failed-load verdicts may
    /// now be satisfiable, including under UNCHANGED stamp keys when the
    /// write advanced no table version — drop them all so the next miss
    /// re-attempts the load.
    pub(crate) async fn note_artifact_replaced(&self) {
        let mut cache = self.graph_indices.lock().await;
        cache.artifact_negative.invalidate_all();
    }

    /// Note on in-flight loaders: an artifact decode already running under
    /// `build_gate` can repopulate the shelf and one entry AFTER this
    /// returns. That is safe, not racy: every serve re-verifies stamps
    /// against the caller's CURRENT snapshot, and entry keys embed stamps —
    /// stale state parked by a straggler is simply never served.
    pub async fn invalidate_all(&self) {
        let mut cache = self.graph_indices.lock().await;
        cache.entries.invalidate_all();
        cache.shelf = None;
        cache.artifact_negative.invalidate_all();
    }

    /// A write changed the edge tables `table_keys` (`edge:<Name>`): drop the
    /// scoped indexes and failed-load verdicts that cover any of them, and keep
    /// the rest. Every key embeds each covered table's stamp (identity,
    /// version, pin, e_tag), so an index over untouched tables stays exact
    /// after the write, and a written table's next read misses on its new
    /// stamp anyway. The shelf stays: `shelf_serve` verifies each requested
    /// table's current stamp, so it stops serving a written table and keeps
    /// serving untouched ones. A branch create or delete clears nothing (it
    /// changes no key); a refresh, schema apply and optimize still clear
    /// everything through `invalidate_all`.
    pub async fn invalidate_edge_tables<'a>(&self, table_keys: impl IntoIterator<Item = &'a str>) {
        let written: std::collections::HashSet<&str> = table_keys.into_iter().collect();
        if written.is_empty() {
            return;
        }
        let untouched = |key: &GraphIndexCacheKey| {
            !key.edge_tables
                .iter()
                .any(|(table_key, _)| written.contains(table_key.as_str()))
        };
        let mut cache = self.graph_indices.lock().await;
        cache.entries.retain(untouched);
        cache.artifact_negative.retain(untouched);
    }

    /// Build (or fetch) the CSR/CSC graph index scoped to exactly `edge_types` —
    /// the edge types the query actually traverses, not every edge type in the
    /// catalog. Scoping is what keeps a single-edge join (`$x identifiesPerson
    /// $p`) from scanning the whole graph's edge data; the cache key carries the
    /// scoped set, so a `{Knows}` index and a `{Knows, WorksAt}` index are
    /// distinct entries and never serve each other.
    pub async fn graph_index(
        &self,
        snapshot: &Snapshot,
        edge_types: &HashMap<String, (String, String)>,
        adapter: &dyn crate::storage::StorageAdapter,
        system_columns: SystemColumns,
    ) -> Result<Arc<GraphIndex>> {
        let key = graph_index_cache_key(snapshot, edge_types);
        {
            let mut cache = self.graph_indices.lock().await;
            if let Some(index) = cache.serve(&key, snapshot, edge_types) {
                return Ok(index);
            }
        }

        // Miss for both the scope entry and the shelf: one caller at a time
        // loads or builds. A waiter re-checks once it holds the gate, so it
        // is served what the caller before it produced.
        observed(&GRAPH_INDEX_BUILD_QUEUED);
        let _gate = self.build_gate.lock().await;
        let known_doomed = {
            let mut cache = self.graph_indices.lock().await;
            if let Some(index) = cache.serve(&key, snapshot, edge_types) {
                return Ok(index);
            }
            // The key embeds the stamps, so a failed artifact attempt holds
            // until the stamps move or a fresh decode lands; a waiter whose
            // predecessor just failed shares that verdict.
            cache.artifact_negative.get(&key).is_some()
        };
        if !known_doomed {
            match GraphIndex::load_persisted(snapshot, edge_types, adapter).await {
                Some((index, stamps)) => {
                    let index = Arc::new(index);
                    let mut cache = self.graph_indices.lock().await;
                    cache.shelf = Some((stamps, Arc::clone(&index)));
                    cache.artifact_negative.invalidate_all();
                    cache.insert(key, Arc::clone(&index));
                    return Ok(index);
                }
                None => {
                    let mut cache = self.graph_indices.lock().await;
                    cache.artifact_negative.insert(key.clone(), ());
                }
            }
        }

        // No usable artifact: scan-build the SCOPED index (never shelved),
        // still under the gate. The graph-build probe fires inside
        // `GraphIndex::build` itself, so a persisted-artifact load is never
        // counted as a build.
        fail(&GRAPH_INDEX_SCAN_BUILD)?;
        let index = Arc::new(GraphIndex::build(snapshot, edge_types, system_columns).await?);
        let mut cache = self.graph_indices.lock().await;
        cache.insert(key, Arc::clone(&index));
        Ok(index)
    }
}

impl GraphIndexCache {
    fn insert(&mut self, key: GraphIndexCacheKey, value: Arc<GraphIndex>) {
        self.entries.insert(key, value);
    }

    /// The index for `key` from its scope entry, else from the shelf (which
    /// then gains the scope entry).
    fn serve(
        &mut self,
        key: &GraphIndexCacheKey,
        snapshot: &Snapshot,
        edge_types: &HashMap<String, (String, String)>,
    ) -> Option<Arc<GraphIndex>> {
        if let Some(index) = self.entries.get(key).cloned() {
            return Some(index);
        }
        let index = self.shelf_serve(snapshot, edge_types)?;
        self.insert(key.clone(), Arc::clone(&index));
        Some(index)
    }

    /// Serve a scope from the shelved full-catalog decode when every
    /// requested edge's CURRENT stamp matches the shelf's identity. A stale
    /// or uncovered edge returns `None` (that request re-admits); the shelf
    /// itself is kept — other scopes not touching the written edge stay
    /// fresh against it.
    fn shelf_serve(
        &self,
        snapshot: &Snapshot,
        edge_types: &HashMap<String, (String, String)>,
    ) -> Option<Arc<GraphIndex>> {
        // An empty scope would match vacuously (`all` over nothing); refuse
        // rather than hand out the full catalog with zero verification.
        if edge_types.is_empty() {
            return None;
        }
        let (stamps, index) = self.shelf.as_ref()?;
        persist::stamps_cover_and_match(snapshot, edge_types, stamps).then(|| Arc::clone(index))
    }

    #[cfg(test)]
    fn touch(&mut self, key: GraphIndexCacheKey) {
        self.entries.touch(key);
    }
}

impl Default for GraphIndexCache {
    fn default() -> Self {
        Self {
            entries: LruMap::new(8),
            shelf: None,
            artifact_negative: LruMap::new(32),
        }
    }
}

fn graph_index_cache_key(
    snapshot: &Snapshot,
    edge_types: &HashMap<String, (String, String)>,
) -> GraphIndexCacheKey {
    // Every requested name contributes to the key. A shelf entry may hold
    // other live edges that did not exist in a historical snapshot.
    let mut edge_tables: Vec<_> = edge_types
        .iter()
        .map(|(edge_name, endpoints)| {
            let table_key = format!("edge:{edge_name}");
            let state = snapshot
                .dataset(&table_key)
                .map(|entry| GraphIndexTableState {
                    identity: entry.identity,
                    table_version: entry.published_dataset_version,
                    staged_version: entry.version_metadata.staged_version(),
                    table_branch: entry.native_dataset_branch.clone(),
                    e_tag: entry.version_metadata.e_tag().map(str::to_string),
                    endpoints: endpoints.clone(),
                });
            (table_key, state)
        })
        .collect();
    edge_tables.sort_by(|a, b| a.0.cmp(&b.0));

    GraphIndexCacheKey { edge_tables }
}

/// Per-graph read caches handed to a resolved `Snapshot` so its table opens reuse
/// one shared `Session` (LanceDB's one-session-per-connection pattern) and the
/// held-handle cache. Manual `Debug` because `lance::session::Session` is not
/// `Debug`; this lets `Snapshot` keep its `#[derive(Debug)]`.
pub struct ReadCaches {
    pub session: Arc<Session>,
    pub handles: Arc<TableHandleCache>,
    /// The accepted catalog built by
    /// `Omnigraph::accepted_catalog_for_snapshot`, memoized on the
    /// exact captured manifest image and validated contract row.
    pub accepted_catalog: AcceptedCatalogMemo,
    /// Named queries compiled against an accepted catalog.
    pub compiled_queries: CompiledQueryCache,
    pub(crate) fingerprints: crate::db::omnigraph::fingerprint::Cache,
}

/// One accepted row and catalog, with the immutable image that was validated.
#[derive(Default)]
pub struct AcceptedCatalogMemo {
    inner: std::sync::Mutex<Option<Arc<AcceptedCatalogEntry>>>,
}

pub(crate) struct AcceptedCatalogEntry {
    pub snapshot: Snapshot,
    pub row: omnigraph_catalog::SchemaContractRow,
    pub identity: SchemaContractIdentity,
    pub catalog: Arc<Catalog>,
}

impl AcceptedCatalogMemo {
    pub(crate) fn current(&self) -> Option<Arc<AcceptedCatalogEntry>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    #[cfg(test)]
    pub(crate) fn get(&self, identity: &SchemaContractIdentity) -> Option<Arc<Catalog>> {
        let entry = self.current()?;
        (entry.identity == *identity).then(|| Arc::clone(&entry.catalog))
    }

    pub(crate) fn memoize(
        &self,
        snapshot: Snapshot,
        row: omnigraph_catalog::SchemaContractRow,
        catalog: Arc<Catalog>,
    ) -> Arc<AcceptedCatalogEntry> {
        let entry = Arc::new(AcceptedCatalogEntry {
            identity: SchemaContractIdentity::from(&row.head),
            snapshot,
            row,
            catalog,
        });
        *self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Arc::clone(&entry));
        entry
    }
}

/// Bound on distinct `(query source, query name)` pairs a handle keeps
/// compiled. Small: a deployment's named queries are a fixed set.
const COMPILED_QUERY_CACHE_CAP: usize = 256;

/// Named queries compiled against an accepted catalog, keyed on a SHA-256
/// digest of the source bytes plus the query name (the digest, not the source,
/// is kept). A hit also needs the entry's `Weak<Catalog>` to upgrade to the
/// caller's `Arc` (`Arc::ptr_eq`): a rebuilt or dropped catalog never hits.
pub struct CompiledQueryCache {
    inner: std::sync::Mutex<LruMap<CompiledQueryKey, CompiledQueryEntry>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct CompiledQueryKey {
    source_digest: [u8; 32],
    name: String,
}

/// A compiled read declaration: the shape of its checked core term that the
/// planner plans and acceptance derives the query's requirements from.
#[derive(Clone, Debug)]
pub(crate) struct CompiledQuery {
    pub(crate) ir: Arc<ReadShape>,
    /// The checked core read the shape was taken from: plan acceptance
    /// derives the placement of its conjuncts from it, not from the shape.
    pub(crate) core: Arc<omnigraph_compiler::ir::core::CoreRead>,
    /// The plan budget the declaration declares, `@budget(plan: n)`,
    /// which every session admits against its own `plan_budget_limit`.
    pub(crate) declared_plan: Option<u64>,
}

impl CompiledQuery {
    /// Check `decl` against `catalog` and shape its core term for the
    /// planner; a write is refused, and so, at type check, is a term the
    /// planner does not lower (`T86`).
    pub(crate) fn compile(
        catalog: &Catalog,
        decl: &omnigraph_compiler::query::file::QueryDecl,
    ) -> crate::error::Result<Self> {
        use omnigraph_compiler::ir::core::CoreDecl;
        let core = match omnigraph_compiler::query::check::check_query_decl(catalog, decl)? {
            CoreDecl::Read(read) => read,
            CoreDecl::Write(_) => {
                return Err(crate::error::OmniError::manifest(format!(
                    "`{}` is a write; run it through the mutation door",
                    decl.name
                )));
            }
        };
        let ir = Arc::new(
            omnigraph_planner::read_shape::shape(&core, catalog)
                .map_err(crate::exec::plan_refusal)?,
        );
        Ok(Self {
            ir,
            core: Arc::new(*core),
            declared_plan: omnigraph_compiler::query::check::declared_plan(decl),
        })
    }
}

/// A compiled read statement: a declaration the door runs for rows, or an
/// `explain` statement over one, which the door answers with the plan.
#[derive(Clone)]
pub(crate) enum CompiledRead {
    Query(CompiledQuery),
    Explain(CompiledQuery),
}

impl CompiledRead {
    pub(crate) fn query(&self) -> &CompiledQuery {
        match self {
            Self::Query(query) | Self::Explain(query) => query,
        }
    }

    pub(crate) fn ir(&self) -> &Arc<ReadShape> {
        &self.query().ir
    }
}

struct CompiledQueryEntry {
    catalog: Weak<Catalog>,
    compiled: CompiledRead,
}

impl Default for CompiledQueryCache {
    fn default() -> Self {
        Self {
            inner: std::sync::Mutex::new(LruMap::new(COMPILED_QUERY_CACHE_CAP)),
        }
    }
}

impl CompiledQueryCache {
    pub(crate) fn key_for(source: &str, name: &str) -> CompiledQueryKey {
        CompiledQueryKey {
            source_digest: Sha256::digest(source.as_bytes()).into(),
            name: name.to_string(),
        }
    }

    pub(crate) fn get(
        &self,
        catalog: &Arc<Catalog>,
        key: &CompiledQueryKey,
    ) -> Option<CompiledRead> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(key)
            .filter(|entry| {
                entry
                    .catalog
                    .upgrade()
                    .is_some_and(|held| Arc::ptr_eq(&held, catalog))
            })
            .map(|entry| entry.compiled.clone())
    }

    pub(crate) fn insert(
        &self,
        catalog: &Arc<Catalog>,
        key: CompiledQueryKey,
        compiled: CompiledRead,
    ) {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                key,
                CompiledQueryEntry {
                    catalog: Arc::downgrade(catalog),
                    compiled,
                },
            );
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
}

impl std::fmt::Debug for ReadCaches {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadCaches").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::handle_cache::TableHandleKey;

    fn key(id: usize) -> GraphIndexCacheKey {
        // Distinct keys via a distinct edge table per id (the key no longer carries
        // a snapshot id — it is the physical edge-table identity set, A1).
        GraphIndexCacheKey {
            edge_tables: vec![(
                format!("edge:t{id}"),
                Some(GraphIndexTableState {
                    identity: crate::db::manifest::TableIdentity::new(id as u64 + 1, 1).unwrap(),
                    table_version: 1,
                    staged_version: None,
                    table_branch: None,
                    e_tag: None,
                    endpoints: ("A".to_string(), "B".to_string()),
                }),
            )],
        }
    }

    /// Two branches write the same lineage counter to different detached pins
    /// on one physical table; for a store that reports no e_tag the pin is
    /// the only thing that tells the two datasets apart, in both caches.
    #[test]
    fn same_counter_different_pin_splits_both_keys_without_etag() {
        let on_main = GraphIndexTableState {
            identity: crate::db::manifest::TableIdentity::new(1, 2).unwrap(),
            table_version: 3,
            staged_version: Some(1 << 63 | 3),
            table_branch: None,
            e_tag: None,
            endpoints: ("Person".to_string(), "Person".to_string()),
        };
        let on_branch = GraphIndexTableState {
            staged_version: Some(1 << 63 | 4),
            ..on_main.clone()
        };
        assert_ne!(
            GraphIndexCacheKey {
                edge_tables: vec![("edge:Knows".to_string(), Some(on_main))]
            },
            GraphIndexCacheKey {
                edge_tables: vec![("edge:Knows".to_string(), Some(on_branch))]
            }
        );

        let handle_on_main = TableHandleKey {
            table_path: "nodes/person".to_string(),
            table_branch: None,
            version: 3,
            staged_version: Some(1 << 63 | 3),
            e_tag: None,
        };
        let handle_on_branch = TableHandleKey {
            staged_version: Some(1 << 63 | 4),
            ..handle_on_main.clone()
        };
        assert_ne!(handle_on_main, handle_on_branch);
    }

    fn empty_index() -> Arc<GraphIndex> {
        Arc::new(GraphIndex::empty_for_test())
    }

    /// An edge table at the same physical identity but a different `(from_type,
    /// to_type)` endpoint mapping (a schema repoint) must NOT share a cache entry
    /// — the built index's `TypeIndex` namespace is keyed by those endpoints.
    #[test]
    fn endpoint_remap_at_same_physical_identity_splits_cache_key() {
        let base = GraphIndexTableState {
            identity: crate::db::manifest::TableIdentity::new(1, 2).unwrap(),
            table_version: 7,
            staged_version: None,
            table_branch: None,
            e_tag: Some("etag".to_string()),
            endpoints: ("Person".to_string(), "Person".to_string()),
        };
        let repointed = GraphIndexTableState {
            endpoints: ("Person".to_string(), "Account".to_string()),
            ..base.clone()
        };
        let k_old = GraphIndexCacheKey {
            edge_tables: vec![("edge:Knows".to_string(), Some(base))],
        };
        let k_new = GraphIndexCacheKey {
            edge_tables: vec![("edge:Knows".to_string(), Some(repointed))],
        };
        assert_ne!(
            k_old, k_new,
            "a schema endpoint remap must produce a distinct graph-index cache key"
        );
    }

    #[test]
    fn table_reincarnation_splits_graph_index_cache_key_without_etag_help() {
        let old_lifetime = GraphIndexTableState {
            identity: crate::db::manifest::TableIdentity::new(1, 2).unwrap(),
            table_version: 1,
            staged_version: None,
            table_branch: None,
            e_tag: None,
            endpoints: ("Person".to_string(), "Person".to_string()),
        };
        let new_lifetime = GraphIndexTableState {
            identity: crate::db::manifest::TableIdentity::new(1, 3).unwrap(),
            ..old_lifetime.clone()
        };
        let old_key = GraphIndexCacheKey {
            edge_tables: vec![("edge:Knows".to_string(), Some(old_lifetime))],
        };
        let new_key = GraphIndexCacheKey {
            edge_tables: vec![("edge:Knows".to_string(), Some(new_lifetime))],
        };

        let mut cache = GraphIndexCache::default();
        cache.insert(old_key.clone(), empty_index());
        cache.insert(new_key.clone(), empty_index());

        assert_ne!(old_key, new_key);
        assert_eq!(cache.entries.len(), 2);
        assert!(cache.entries.contains_key(&old_key));
        assert!(cache.entries.contains_key(&new_key));
    }

    #[test]
    fn graph_index_cache_evicts_oldest_entry() {
        let mut cache = GraphIndexCache::default();
        for idx in 0..9 {
            cache.insert(key(idx), empty_index());
        }

        assert_eq!(cache.entries.len(), 8);
        assert!(!cache.entries.contains_key(&key(0)));
        assert!(cache.entries.contains_key(&key(8)));
    }

    #[test]
    fn graph_index_cache_touch_keeps_recent_entry() {
        let mut cache = GraphIndexCache::default();
        for idx in 0..8 {
            cache.insert(key(idx), empty_index());
        }

        cache.touch(key(0));
        cache.insert(key(8), empty_index());

        assert!(cache.entries.contains_key(&key(0)));
        assert!(!cache.entries.contains_key(&key(1)));
    }

    #[test]
    fn lru_map_evicts_oldest_and_touch_refreshes_order() {
        let mut map = LruMap::new(2);
        map.insert("a", 1);
        map.insert("b", 2);

        assert_eq!(map.get(&"a"), Some(&1));
        map.insert("c", 3);

        assert!(map.contains_key(&"a"));
        assert!(!map.contains_key(&"b"));
        assert!(map.contains_key(&"c"));

        map.invalidate_all();
        assert_eq!(map.len(), 0);
    }

    /// Issue 859: a publication demotes the pin it replaced, so the superseded
    /// versions of a steadily written table stay held while the budget has
    /// room and are the first out, behind every live pin.
    #[tokio::test]
    async fn steady_writes_demote_superseded_versions_behind_the_live_pins_issue_859() {
        const SCHEMA: &str = r#"
node Chunk { slug: String @key  n: I64 @index }
"#;
        const QUERIES: &str = r#"
query put($slug: String, $n: I64) { replace Chunk { slug: $slug, n: $n } }
query since($n: I64) { match { $c: Chunk, $c.n >= $n } return { $c.slug } }
"#;
        const COMMITS: i64 = 40;
        let dir = tempfile::tempdir().unwrap();
        let graph = Arc::new(
            crate::db::Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
                .await
                .unwrap(),
        );
        let session = crate::Session::from_defaults(
            Arc::clone(&graph),
            omnigraph_compiler::settings::SessionSettings::default(),
        );
        let params = |n: i64| {
            std::collections::HashMap::from([
                (
                    "slug".to_string(),
                    omnigraph_compiler::query::value::Literal::String(format!("c{n}")),
                ),
                (
                    "n".to_string(),
                    omnigraph_compiler::query::value::Literal::Integer(i128::from(n)),
                ),
            ])
        };
        let handles = &graph.read_caches().handles;
        session
            .mutate("main", QUERIES, "put", &params(0))
            .await
            .unwrap();
        graph.branch_create("session").await.unwrap();
        session
            .query("main", QUERIES, "since", &params(0))
            .await
            .unwrap();
        let main_pin = handles
            .held_keys()
            .await
            .pop()
            .expect("main's read holds its pin");
        for n in 1..=COMMITS {
            session
                .mutate("session", QUERIES, "put", &params(n))
                .await
                .unwrap();
            let rows = session
                .query("session", QUERIES, "since", &params(n))
                .await
                .unwrap();
            assert_eq!(rows.num_rows(), 1);
        }
        let session_pin = handles.held_keys().await.pop().unwrap();
        session
            .query("main", QUERIES, "since", &params(0))
            .await
            .unwrap();

        let held: Vec<TableHandleKey> = handles
            .held_keys()
            .await
            .into_iter()
            .filter(|key| key.table_path == main_pin.table_path)
            .collect();
        // Every session version, main's pin, and the version-1 base main's
        // first write staged on: a branch create drops only the created
        // branch's own refs, so that handle outlives it.
        assert_eq!(
            held.len(),
            COMMITS as usize + 2,
            "under the budget every version stays held: {held:?}"
        );
        assert_eq!(
            &held[held.len() - 2..],
            [session_pin, main_pin],
            "the two live pins are the last out; every superseded version precedes them"
        );
    }

    /// Issue 859: a fork's write demotes the pin it replaced instead of dropping
    /// it, so main's live pin stays warm and the fork's superseded pin is held
    /// ahead of every live one in eviction order.
    #[tokio::test]
    async fn fork_writes_keep_the_bound_branch_pin_and_demote_their_own_issue_859() {
        const SCHEMA: &str = r#"
node Chunk { slug: String @key  n: I64 @index }
"#;
        const QUERIES: &str = r#"
query put($slug: String, $n: I64) { replace Chunk { slug: $slug, n: $n } }
query since($n: I64) { match { $c: Chunk, $c.n >= $n } return { $c.slug } }
"#;
        let dir = tempfile::tempdir().unwrap();
        let graph = Arc::new(
            crate::db::Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
                .await
                .unwrap(),
        );
        let session = crate::Session::from_defaults(
            Arc::clone(&graph),
            omnigraph_compiler::settings::SessionSettings::default(),
        );
        let params = |n: i64| {
            std::collections::HashMap::from([
                (
                    "slug".to_string(),
                    omnigraph_compiler::query::value::Literal::String(format!("c{n}")),
                ),
                (
                    "n".to_string(),
                    omnigraph_compiler::query::value::Literal::Integer(i128::from(n)),
                ),
            ])
        };
        let handles = &graph.read_caches().handles;
        session
            .mutate("main", QUERIES, "put", &params(0))
            .await
            .unwrap();
        graph.branch_create("fork").await.unwrap();
        session
            .query("main", QUERIES, "since", &params(0))
            .await
            .unwrap();
        let main_pins = handles.held_keys().await;
        assert!(!main_pins.is_empty(), "main's read holds its pins");

        session
            .mutate("fork", QUERIES, "put", &params(1))
            .await
            .unwrap();
        session
            .query("fork", QUERIES, "since", &params(0))
            .await
            .unwrap();
        let fork_first_pins: Vec<TableHandleKey> = handles
            .held_keys()
            .await
            .into_iter()
            .filter(|key| !main_pins.contains(key))
            .collect();
        assert!(
            !fork_first_pins.is_empty(),
            "the fork's read holds its own pins"
        );

        session
            .mutate("fork", QUERIES, "put", &params(2))
            .await
            .unwrap();
        session
            .query("fork", QUERIES, "since", &params(0))
            .await
            .unwrap();
        let held = handles.held_keys().await;
        let position = |pin: &TableHandleKey| {
            held.iter()
                .position(|key| key == pin)
                .unwrap_or_else(|| panic!("{pin:?} is no longer held; held: {held:?}"))
        };
        let first_live = main_pins.iter().map(position).min().unwrap();
        for pin in &fork_first_pins {
            assert!(
                position(pin) < first_live,
                "the fork's superseded pin {pin:?} is not ahead of main's live pins in \
                 eviction order; held: {held:?}"
            );
        }
    }

    /// PR #544 review finding 3 regression: two different edge scopes served
    /// from the persisted artifact must share ONE decoded allocation (the
    /// shelf), never retain independent full-catalog copies per scope key.
    #[tokio::test]
    async fn scoped_requests_share_one_persisted_artifact_decode() {
        const SCHEMA: &str = r#"
node Person { name: String @key }
edge Knows: Person -> Person {}
edge Likes: Person -> Person {}
"#;
        const DATA: &str = r#"{"type":"Person","data":{"name":"a"}}
{"type":"Person","data":{"name":"b"}}
{"edge":"Knows","from":"a","to":"b"}
{"edge":"Likes","from":"b","to":"a"}"#;

        let dir = tempfile::tempdir().unwrap();
        let db = crate::Session::from_defaults(
            std::sync::Arc::new(
                crate::db::Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
                    .await
                    .unwrap(),
            ),
            omnigraph_compiler::settings::SessionSettings::default(),
        );
        db.load_jsonl(DATA, crate::loader::LoadMode::Overwrite)
            .await
            .unwrap();
        db.optimize_as(None, crate::db::OptimizeRequest::default())
            .await
            .unwrap();
        // Fresh handle: cold in-memory caches, the artifact stays on the store.
        let db = crate::db::Omnigraph::open(dir.path().to_str().unwrap())
            .await
            .unwrap();

        let (resolved, catalog) = db.capture_current_read_view().await.unwrap();
        let scope = |edge: &str| {
            let et = &catalog.edge_types[edge];
            HashMap::from([(edge.to_string(), (et.from_type.clone(), et.to_type.clone()))])
        };
        let knows = db
            .graph_index_for_snapshot(&resolved.snapshot, &scope("Knows"), catalog.system_columns)
            .await
            .unwrap();
        let likes = db
            .graph_index_for_snapshot(&resolved.snapshot, &scope("Likes"), catalog.system_columns)
            .await
            .unwrap();
        assert!(
            Arc::ptr_eq(&knows, &likes),
            "scoped requests must share the shelved full-catalog decode"
        );
        // Sanity that the shared index really is the artifact's full catalog.
        assert!(knows.csr("Knows").is_some() && knows.csr("Likes").is_some());

        // A historical request may name an edge that has no table in its
        // snapshot. It cannot reuse the full artifact under the Knows key.
        let mut incomplete_scope = scope("Knows");
        incomplete_scope.insert("Future".into(), ("Person".into(), "Person".into()));
        let scoped = db
            .graph_index_for_snapshot(
                &resolved.snapshot,
                &incomplete_scope,
                catalog.system_columns,
            )
            .await
            .unwrap();
        assert!(scoped.csr("Knows").is_some());
        assert!(scoped.csr("Likes").is_none());
    }

    /// A hit needs the live `Arc<Catalog>` the entry was compiled under: an
    /// equal catalog under another `Arc` misses; once that `Arc` is dropped the
    /// entry pins nothing, never hits again, and stays counted until evicted.
    #[tokio::test]
    async fn compiled_query_cache_hit_requires_the_live_compiled_under_catalog() {
        const SCHEMA: &str = "node Person { name: String @key }";
        let dir = tempfile::tempdir().unwrap();
        let db = crate::db::Omnigraph::init(dir.path().to_str().unwrap(), SCHEMA)
            .await
            .unwrap();
        let (_, built) = db.capture_current_read_view().await.unwrap();
        let compile = |catalog: &Catalog, source: &str, name: &str| {
            let decl = omnigraph_compiler::find_named_query(source, name).unwrap();
            CompiledRead::Query(CompiledQuery::compile(catalog, &decl).unwrap())
        };
        let cache = CompiledQueryCache::default();
        let source = "query q() { match { $p: Person } return { $p.name } }";
        let key = CompiledQueryCache::key_for(source, "q");

        let first = Arc::new((*built).clone());
        let compiled = compile(&first, source, "q");
        let ir = Arc::clone(compiled.ir());
        cache.insert(&first, key.clone(), compiled);
        assert!(Arc::ptr_eq(cache.get(&first, &key).unwrap().ir(), &ir));

        let equal = Arc::new((*built).clone());
        assert!(
            cache.get(&equal, &key).is_none(),
            "an equal catalog under another Arc must miss"
        );

        let dropped = Arc::downgrade(&first);
        drop(first);
        assert!(
            dropped.upgrade().is_none(),
            "the entry must hold no Arc to its catalog"
        );
        let source_r = "query r() { match { $p: Person } return { $p.name } }";
        let key_r = CompiledQueryCache::key_for(source_r, "r");
        cache.insert(&equal, key_r.clone(), compile(&equal, source_r, "r"));
        assert!(
            cache.get(&equal, &key).is_none(),
            "an entry whose catalog was dropped never hits under a later catalog"
        );
        assert!(cache.get(&equal, &key_r).is_some());
        assert_eq!(cache.len(), 2, "the dead entry stays until evicted");
    }
}
