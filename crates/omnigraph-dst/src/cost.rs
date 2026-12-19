//! BENCH HARNESS v1 (design authority RFC-031) —
//! the COUNTING PASS: deterministic seam-event tallies, per op kind, both
//! storage realms. The profile-independent half of benchmarking: the sim
//! cannot measure wall clock, but it counts storage actions EXACTLY, so
//! "merge's PUT count went 12 -> 17" becomes a named regression in a
//! golden diff instead of a number nobody re-checks
//! (`QueryIoProbes`/`assert_flat` lineage engine-side).
//!
//! Slot-armed and default-None: zero draws, zero behavior change, near
//! zero cost for every other test. Verbs are prefixed by realm —
//! `a.` = adapter (control objects via `StorageAdapter`),
//! `l.` = Lance (graph manifest and table datasets via the provider shim). Labels are
//! the universe's op kinds plus harness phases (`_setup`, `_verify`,
//! `_history`, `_close`, `_audit`) so oracle reads never pollute op costs.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};

use omnigraph::storage::{StorageAdapter, StorageResult};

/// One logged call: (label, verb, object path).
pub type LoggedCall = (String, &'static str, String);

pub struct CostLedger {
    label: Mutex<String>,
    /// (label, verb) -> (calls, bytes).
    #[allow(clippy::type_complexity)]
    rows: Mutex<BTreeMap<(String, &'static str), (u64, u64)>>,
    /// (label, verb, object path) per call, kept only by [`arm_with_paths`]:
    /// an instrument's attribution of each call to its dataset and
    /// directory. Never part of the golden.
    paths: Option<Mutex<Vec<LoggedCall>>>,
}

impl CostLedger {
    fn new(paths: bool) -> Arc<Self> {
        Arc::new(Self {
            label: Mutex::new("_setup".to_string()),
            rows: Mutex::new(BTreeMap::new()),
            paths: paths.then(|| Mutex::new(Vec::new())),
        })
    }
    /// Every call's (label, verb, path), in call order; empty unless the
    /// ledger was armed by [`arm_with_paths`].
    pub fn path_log(&self) -> Vec<LoggedCall> {
        self.paths
            .as_ref()
            .map(|paths| paths.lock().unwrap().clone())
            .unwrap_or_default()
    }
    /// The GOLDEN surface: call counts only — measured to be exactly
    /// deterministic. Byte totals are excluded because Lance-internal
    /// wall-clock timestamps are embedded in file bytes (varint-encoded,
    /// so their LENGTH wobbles run-to-run by a few dozen bytes per
    /// category) — the known `mock_instant` upstream gap, now visible in
    /// the cost data itself.
    pub fn render_calls(&self) -> String {
        let rows = self.rows.lock().unwrap();
        let mut out = String::new();
        for ((label, verb), (calls, _)) in rows.iter() {
            out.push_str(&format!("{label:<28} {verb:<12} calls={calls}\n"));
        }
        out
    }
    /// The full table incl. byte totals (informational — bytes carry the
    /// timestamp-varint wobble, see `render_calls`).
    pub fn render(&self) -> String {
        let rows = self.rows.lock().unwrap();
        let mut out = String::new();
        for ((label, verb), (calls, bytes)) in rows.iter() {
            out.push_str(&format!(
                "{label:<28} {verb:<12} calls={calls:<5} bytes~{bytes}\n"
            ));
        }
        out
    }
}

static LEDGER: RwLock<Option<Arc<CostLedger>>> = RwLock::new(None);

/// Arm a fresh ledger (the instrument holds the Arc; disarm when done).
pub fn arm() -> Arc<CostLedger> {
    let ledger = CostLedger::new(false);
    *LEDGER.write().unwrap() = Some(ledger.clone());
    ledger
}

/// [`arm`], also keeping each call's object path ([`CostLedger::path_log`]).
pub fn arm_with_paths() -> Arc<CostLedger> {
    let ledger = CostLedger::new(true);
    *LEDGER.write().unwrap() = Some(ledger.clone());
    ledger
}

pub fn disarm() {
    *LEDGER.write().unwrap() = None;
}

/// Switch the attribution label (op kind or harness phase).
pub fn set_label(label: &str) {
    if let Some(ledger) = LEDGER.read().unwrap().as_ref() {
        *ledger.label.lock().unwrap() = label.to_string();
    }
}

/// The op-kind label: the first token of a value's Debug rendering
/// ("InsertV", "BranchMerge", ...). For `WorldOp::Data` pass the inner op.
pub fn debug_head<T: std::fmt::Debug>(v: &T) -> String {
    let s = format!("{v:?}");
    let head = s.split([' ', '{', '(']).next().unwrap_or("op");
    // Data-wrapped ops render as `Data`; recover the inner kind from the
    // `op:` field's first token instead.
    if head == "Data"
        && let Some(inner) = s.split("op: ").nth(1)
    {
        return inner
            .split([' ', '{', '(', ',', '}'])
            .next()
            .unwrap_or("Data")
            .to_string();
    }
    head.to_string()
}

/// Tally one storage action on the object at `path` under the current label.
pub(crate) fn tally_at(verb: &'static str, bytes: u64, path: &str) {
    if let Some(ledger) = LEDGER.read().unwrap().as_ref() {
        let label = ledger.label.lock().unwrap().clone();
        if let Some(paths) = &ledger.paths {
            paths
                .lock()
                .unwrap()
                .push((label.clone(), verb, path.to_string()));
        }
        let mut rows = ledger.rows.lock().unwrap();
        let entry = rows.entry((label, verb)).or_insert((0, 0));
        entry.0 += 1;
        entry.1 += bytes;
    }
}

/// Is a ledger armed? `run_universe` consults this to insert the
/// `CostStorage` wrapper and interpose the Lance provider.
pub fn armed() -> bool {
    LEDGER.read().unwrap().is_some()
}

/// Meter the real cluster adapter at the simulated S3 bucket. In particular,
/// a versioned GET reaches the bucket once and a conditional update is a CAS.
pub fn cluster_request(method: &'static str, key: &str) {
    let verb = match method {
        "get" => "a.get",
        "head" => "a.head",
        "create" => "a.put_if_absent",
        "cas" => "a.cas",
        "put" => "a.put",
        "list" => "a.list",
        "delete" => "a.delete",
        "copy" => "a.copy",
        "multipart" => "a.put_multipart",
        _ => panic!("unknown simulated bucket request {method}"),
    };
    tally_at(verb, 0, key);
}

/// The adapter-realm counting wrapper: innermost (under fault/kill
/// wrappers, over the real store), inserted by `run_universe` only when a
/// ledger is armed — so counting sees exactly the calls that reach the
/// store, once, with real payload sizes in both directions.
pub struct CostStorage {
    inner: Arc<dyn StorageAdapter>,
}

impl std::fmt::Debug for CostStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CostStorage")
    }
}

impl CostStorage {
    pub fn new(inner: Arc<dyn StorageAdapter>) -> Self {
        Self { inner }
    }
}

#[async_trait::async_trait]
impl StorageAdapter for CostStorage {
    async fn read_text(&self, uri: &str) -> StorageResult<String> {
        let out = self.inner.read_text(uri).await;
        tally_at(
            "a.get",
            out.as_ref().map(|s| s.len() as u64).unwrap_or(0),
            uri,
        );
        out
    }
    async fn read_text_if_exists(&self, uri: &str) -> StorageResult<Option<String>> {
        let out = self.inner.read_text_if_exists(uri).await;
        tally_at(
            "a.get",
            out.as_ref()
                .ok()
                .and_then(|o| o.as_ref())
                .map(|s| s.len() as u64)
                .unwrap_or(0),
            uri,
        );
        out
    }
    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<String>> {
        let out = self.inner.read_text_if_exists_bounded(uri, max_bytes).await;
        tally_at(
            "a.get",
            out.as_ref()
                .ok()
                .and_then(|o| o.as_ref())
                .map(|s| s.len() as u64)
                .unwrap_or(0),
            uri,
        );
        out
    }
    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<Vec<u8>>> {
        let out = self
            .inner
            .read_bytes_if_exists_bounded(uri, max_bytes)
            .await;
        tally_at(
            "a.get",
            out.as_ref()
                .ok()
                .and_then(|o| o.as_ref())
                .map(|b| b.len() as u64)
                .unwrap_or(0),
            uri,
        );
        out
    }
    async fn write_text(&self, uri: &str, contents: &str) -> StorageResult<()> {
        tally_at("a.put", contents.len() as u64, uri);
        self.inner.write_text(uri, contents).await
    }
    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> StorageResult<()> {
        tally_at("a.put", contents.len() as u64, uri);
        self.inner.write_bytes(uri, contents).await
    }
    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> StorageResult<bool> {
        tally_at("a.put_if_absent", contents.len() as u64, uri);
        self.inner.write_text_if_absent(uri, contents).await
    }
    async fn exists(&self, uri: &str) -> StorageResult<bool> {
        tally_at("a.exists", 0, uri);
        self.inner.exists(uri).await
    }
    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> StorageResult<()> {
        tally_at("a.rename", 0, from_uri);
        self.inner.rename_text(from_uri, to_uri).await
    }
    async fn delete(&self, uri: &str) -> StorageResult<()> {
        tally_at("a.delete", 0, uri);
        self.inner.delete(uri).await
    }
    async fn list_dir(&self, dir_uri: &str) -> StorageResult<Vec<String>> {
        tally_at("a.list", 0, dir_uri);
        self.inner.list_dir(dir_uri).await
    }
    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: omnigraph::storage::ListDirBounds,
    ) -> StorageResult<Vec<String>> {
        tally_at("a.list", 0, dir_uri);
        self.inner
            .list_dir_bounded(dir_uri, matching_suffix, bounds)
            .await
    }
    async fn read_text_versioned(&self, uri: &str) -> StorageResult<(String, String)> {
        let out = self.inner.read_text_versioned(uri).await;
        tally_at(
            "a.get",
            out.as_ref().map(|(s, _)| s.len() as u64).unwrap_or(0),
            uri,
        );
        out
    }
    async fn read_text_versioned_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<(String, String)>> {
        let out = self
            .inner
            .read_text_versioned_if_exists_bounded(uri, max_bytes)
            .await;
        let bytes = match &out {
            Ok(Some((text, _))) => text.len() as u64,
            _ => 0,
        };
        tally_at("a.get", bytes, uri);
        out
    }

    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> StorageResult<Option<String>> {
        tally_at("a.cas", contents.len() as u64, uri);
        self.inner
            .write_text_if_match(uri, contents, expected_version)
            .await
    }
    async fn delete_prefix(&self, prefix_uri: &str) -> StorageResult<()> {
        tally_at("a.delete_prefix", 0, prefix_uri);
        self.inner.delete_prefix(prefix_uri).await
    }
}
