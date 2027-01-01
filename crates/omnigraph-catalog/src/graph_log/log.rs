//! The log store: the entries of one branch of one graph under one prefix. The
//! entry is the one the RFC "Graph writes through one log: WAL, group commit,
//! memtable" proposes; the layout departs from that draft, which keeps one log
//! a graph with a map of every branch in each entry: here a branch has a log
//! of its own. One object per publication under `<prefix>/entries/<branch>/<P>`,
//! `<branch>` the branch's native ref name (`main` for main) and `P` the
//! zero-padded position, created only if absent, so the create is the one
//! put-if-absent that arbitrates and the position is the commit's name on that
//! branch; a hint `<prefix>/hint/<branch>.json` written after every
//! [`HINT_EVERY`]th entry, outside the entries' prefix so a listing never
//! returns it, where a cold reader starts its one listing. A branch counts its
//! own positions: its first lies above its fork point's, and a position at or
//! below the fork point is its source's. An entry carries its whole row set
//! every [`SNAPSHOT_EVERY`] entries and the rows its publication changed
//! between, folded by a reader. The log writes this store under `__log/` below
//! the graph root, the prefix its callers pass. What one writer knows of one
//! branch's log (its counter, the newest entry it saw, the tail it holds, its
//! decoded entries) is kept per control session, root, prefix and branch, so
//! every publisher and reader of one session on one branch shares it and a
//! lost create sends the writer back to the store. The process that deletes a
//! branch drops what it holds of that log; a branch another process deleted
//! keeps its states in this one until it ends.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use bytes::Bytes;
use futures::StreamExt as _;
use lance::dataset::builder::DatasetBuilder;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt as _, PutMode, PutOptions};

use crate::error::{OmniError, Result};
use crate::layout::manifest_uri;
use crate::state::{self, ManifestRows};

/// A branch's entry carries its whole row set, a snapshot, once in this many
/// of its entries; the others carry the rows the publication changed and the
/// ids it removed, folded onto the snapshot by a reader.
pub(crate) const SNAPSHOT_EVERY: u64 = 16;
/// The entries kept decoded per log, by position: a fold walks a branch's
/// entries back to its snapshot and reads each from the store once.
const ENTRY_CACHE: usize = 64;
const ENTRIES_DIR: &str = "entries";
const HINT_DIR: &str = "hint";
/// The writer whose entry's position is a multiple of this writes the hint
/// after it, so a cold reader lists one page however long the log.
pub(crate) const HINT_EVERY: u64 = 32;

const POSITION_KEY: &str = "omnigraph.log.position";
const BASE_VERSION_KEY: &str = "omnigraph.log.base_version";
const NATIVE_BRANCH_KEY: &str = "omnigraph.log.native_branch";
const HEAD_KEY: &str = "omnigraph.log.head";
const PREVIOUS_KEY: &str = "omnigraph.log.previous";
const SNAPSHOT_KEY: &str = "omnigraph.log.snapshot";
const SINCE_KEY: &str = "omnigraph.log.since";
const COVERED_KEY: &str = "omnigraph.log.covered";
const AFTER_KEY: &str = "omnigraph.log.after";
const ORIGIN_KEY: &str = "omnigraph.log.origin";
const REMOVED_KEY: &str = "omnigraph.log.removed";
/// The native ref of the `__manifest` tree `base_version` belongs to: the
/// entry's own branch, or the source's for a branch's first entry.
const BASE_BRANCH_KEY: &str = "omnigraph.log.base_branch";
/// Present on a pointer entry: its rows are the `__manifest` version it stands
/// on, and its batch is empty. The stored name stays as first written, so a
/// pointer an earlier build created is still read as one.
const POINTER_KEY: &str = "omnigraph.log.checkpoint";
/// The writer epoch of the branch the entry's rows carry.
const EPOCH_KEY: &str = "omnigraph.log.epoch";
/// Present on the entry of a branch's tombstone: the branch is deleted, its
/// entries kept for the reads a live branch still reaches.
const ENDED_KEY: &str = "omnigraph.log.ended";

/// The hint: a position the log holds, at most [`HINT_EVERY`] behind the
/// newest; best effort, never the authority.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct Hint {
    position: u64,
}

/// The directory of main's entries, which no native ref name equals.
const MAIN_LOG: &str = "main";

/// The name of a branch's log: its native ref name, [`MAIN_LOG`] for main.
pub(crate) fn branch_key(native_branch: Option<&str>) -> String {
    native_branch.unwrap_or(MAIN_LOG).to_string()
}

/// One entry: the rows of one branch after one publication, over its
/// `__manifest` version `base_version`; a snapshot carries the whole row set,
/// a delta the changed rows and removed ids over the entry `snapshot` names,
/// and a pointer no rows at all: its rows are the version it stands on, which
/// the chain's path wrote with them.
#[derive(Debug, Clone)]
pub(crate) struct Entry {
    pub(crate) position: u64,
    pub(crate) base_version: u64,
    /// The tree `base_version` is a version of: the entry's branch, or the
    /// source's for a branch's first entry.
    pub(crate) base_branch: Option<String>,
    /// Whether the entry is a pointer, its rows the version at `base_version`.
    pub(crate) pointer: bool,
    /// Whether the entry is its branch's tombstone, the branch deleted.
    pub(crate) ended: bool,
    /// The writer epoch of the branch the rows carry, `0` for none.
    pub(crate) epoch: u64,
    pub(crate) native_branch: Option<String>,
    pub(crate) head_commit_id: String,
    /// The branch's previous entry, `0` for its first.
    pub(crate) previous: u64,
    /// The branch's newest snapshot entry at this one, this one's position
    /// when it is the snapshot.
    pub(crate) snapshot: u64,
    /// The branch's entries since its snapshot, `0` for the snapshot.
    pub(crate) since: u64,
    /// The branch's first entry, this one's position when it is the first.
    pub(crate) covered: u64,
    /// The branch's entries after `covered`, `0` for its first.
    pub(crate) after: u64,
    /// The log's first position, the same in every entry.
    pub(crate) origin: u64,
    /// The row ids a delta removes from the rows before it.
    pub(crate) removed: Vec<String>,
    /// The rows as the storage batch of a `__manifest` version holds them:
    /// the whole set once folded, a delta's changed rows before.
    pub(crate) batch: RecordBatch,
    /// Whether `batch` is the whole row set.
    pub(crate) folded: bool,
}

/// Compare the bytes sent to the store. A cached entry may already hold
/// the folded catalog in place of the original delta or checkpoint pointer.
pub(super) struct EncodedEntry {
    position: u64,
    bytes: Bytes,
}

impl Entry {
    /// The rows of a folded entry.
    pub(crate) fn rows(&self) -> Result<ManifestRows> {
        if !self.folded {
            return Err(OmniError::manifest_internal(format!(
                "log entry {} is {} read raw; its rows need {}",
                self.position,
                if self.pointer { "a pointer" } else { "a delta" },
                if self.pointer {
                    "the version it stands on"
                } else {
                    "its snapshot"
                }
            )));
        }
        state::rows_of_batch(&self.batch)
    }

    /// Whether the entry is a fold base: a snapshot or a pointer.
    pub(crate) fn is_snapshot(&self) -> bool {
        self.snapshot == self.position
    }

    pub(crate) fn folded_over(mut self, batch: RecordBatch) -> Self {
        self.batch = batch;
        self.folded = true;
        self
    }

    pub(super) fn encode(&self) -> Result<EncodedEntry> {
        let schema = self.batch.schema();
        let mut metadata = schema.metadata().clone();
        metadata.insert(POSITION_KEY.to_string(), self.position.to_string());
        metadata.insert(BASE_VERSION_KEY.to_string(), self.base_version.to_string());
        metadata.insert(
            BASE_BRANCH_KEY.to_string(),
            self.base_branch.clone().unwrap_or_default(),
        );
        if self.pointer {
            metadata.insert(POINTER_KEY.to_string(), "1".to_string());
        }
        if self.ended {
            metadata.insert(ENDED_KEY.to_string(), "1".to_string());
        }
        metadata.insert(EPOCH_KEY.to_string(), self.epoch.to_string());
        metadata.insert(
            NATIVE_BRANCH_KEY.to_string(),
            self.native_branch.clone().unwrap_or_default(),
        );
        metadata.insert(HEAD_KEY.to_string(), self.head_commit_id.clone());
        metadata.insert(PREVIOUS_KEY.to_string(), self.previous.to_string());
        metadata.insert(SNAPSHOT_KEY.to_string(), self.snapshot.to_string());
        metadata.insert(SINCE_KEY.to_string(), self.since.to_string());
        metadata.insert(COVERED_KEY.to_string(), self.covered.to_string());
        metadata.insert(AFTER_KEY.to_string(), self.after.to_string());
        metadata.insert(ORIGIN_KEY.to_string(), self.origin.to_string());
        metadata.insert(
            REMOVED_KEY.to_string(),
            serde_json::to_string(&self.removed)
                .map_err(|e| OmniError::manifest_internal(format!("log entry removed: {e}")))?,
        );
        let schema = Arc::new(Schema::new_with_metadata(schema.fields().clone(), metadata));
        let batch = RecordBatch::try_new(Arc::clone(&schema), self.batch.columns().to_vec())
            .map_err(|e| OmniError::manifest_internal(format!("log entry batch: {e}")))?;
        let mut bytes = Vec::new();
        {
            let mut writer =
                datafusion::arrow::ipc::writer::StreamWriter::try_new(&mut bytes, &schema)
                    .map_err(|e| OmniError::manifest_internal(format!("log entry writer: {e}")))?;
            writer
                .write(&batch)
                .map_err(|e| OmniError::manifest_internal(format!("log entry write: {e}")))?;
            writer
                .finish()
                .map_err(|e| OmniError::manifest_internal(format!("log entry finish: {e}")))?;
        }
        Ok(EncodedEntry {
            position: self.position,
            bytes: bytes.into(),
        })
    }

    /// An entry from its bytes; every header is required, so a truncated or
    /// foreign object under the prefix is an error and never a main entry.
    fn decode(at: u64, native: Option<&str>, bytes: &[u8]) -> Result<Self> {
        let reader =
            datafusion::arrow::ipc::reader::StreamReader::try_new(Cursor::new(bytes), None)
                .map_err(|e| OmniError::manifest_internal(format!("log entry reader: {e}")))?;
        let schema = reader.schema();
        let metadata = schema.metadata();
        let number = |key: &str| -> Result<u64> {
            metadata
                .get(key)
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or_else(|| OmniError::manifest_internal(format!("log entry misses {key}")))
        };
        let position = number(POSITION_KEY)?;
        if position != at {
            return Err(OmniError::manifest_internal(format!(
                "log entry {at} declares position {position}"
            )));
        }
        let snapshot = number(SNAPSHOT_KEY)?;
        let removed: Vec<String> = serde_json::from_str(
            metadata
                .get(REMOVED_KEY)
                .map(String::as_str)
                .unwrap_or("[]"),
        )
        .map_err(|e| OmniError::manifest_internal(format!("log entry removed: {e}")))?;
        let text = |key: &str| -> Result<&String> {
            metadata
                .get(key)
                .ok_or_else(|| OmniError::manifest_internal(format!("log entry misses {key}")))
        };
        let native_branch = Some(text(NATIVE_BRANCH_KEY)?)
            .filter(|value| !value.is_empty())
            .cloned();
        if native_branch.as_deref() != native {
            return Err(OmniError::manifest_internal(format!(
                "log entry {at} of {} declares branch {}",
                branch_key(native),
                branch_key(native_branch.as_deref())
            )));
        }
        let pointer = metadata.contains_key(POINTER_KEY);
        let entry = Self {
            position,
            base_version: number(BASE_VERSION_KEY)?,
            base_branch: match metadata.get(BASE_BRANCH_KEY) {
                Some(value) => Some(value.clone()).filter(|value| !value.is_empty()),
                None => native_branch.clone(),
            },
            pointer,
            ended: metadata.contains_key(ENDED_KEY),
            epoch: metadata
                .get(EPOCH_KEY)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0),
            native_branch,
            head_commit_id: text(HEAD_KEY)?.clone(),
            previous: number(PREVIOUS_KEY)?,
            snapshot,
            since: number(SINCE_KEY)?,
            covered: number(COVERED_KEY)?,
            after: number(AFTER_KEY)?,
            origin: number(ORIGIN_KEY)?,
            removed,
            folded: snapshot == position && !pointer,
            batch: RecordBatch::new_empty(Arc::clone(&schema)),
        };
        let mut batches = Vec::new();
        for batch in reader {
            batches.push(
                batch.map_err(|e| OmniError::manifest_internal(format!("log entry batch: {e}")))?,
            );
        }
        let batch = datafusion::arrow::compute::concat_batches(&schema, &batches)
            .map_err(|e| OmniError::manifest_internal(format!("log entry concat: {e}")))?;
        Ok(Self { batch, ..entry })
    }
}

/// The ids of a storage batch's rows, in row order.
pub(crate) fn row_ids(batch: &RecordBatch) -> Result<Vec<String>> {
    let ids = state::string_column(batch, "object_id")?;
    Ok((0..batch.num_rows())
        .map(|row| ids.value(row).to_string())
        .collect())
}

/// The rank a row's kind takes in the order [`ManifestRows::to_batch`] emits
/// rows, so a folded batch holds its rows in that order whatever its deltas.
fn kind_rank(object_type: &str) -> u8 {
    match object_type {
        crate::OBJECT_TYPE_TABLE => 0,
        crate::OBJECT_TYPE_GRAPH_COMMIT => 1,
        crate::OBJECT_TYPE_SETTLED_COMMIT => 2,
        crate::OBJECT_TYPE_HISTORY_BLOCK => 3,
        crate::OBJECT_TYPE_HISTORY_MERGE => 4,
        crate::OBJECT_TYPE_REPLACED_TABLE => 5,
        crate::OBJECT_TYPE_WRITER_EPOCH => 6,
        _ => 7,
    }
}

fn take_rows(batch: &RecordBatch, indices: &[u32]) -> Result<RecordBatch> {
    let indices = arrow_array::UInt32Array::from(indices.to_vec());
    datafusion::arrow::compute::take_record_batch(batch, &indices)
        .map_err(|e| OmniError::manifest_internal(format!("log entry rows: {e}")))
}

/// The rows of `next` that `base` lacks or holds differently, and the ids of
/// `base`'s rows `next` lacks: a delta over `base` that folds back to `next`;
/// `None` when the fields differ (the schema metadata is the version's, not the rows').
pub(crate) fn delta_of(
    base: &RecordBatch,
    next: &RecordBatch,
) -> Result<Option<(RecordBatch, Vec<String>)>> {
    if base.schema().fields() != next.schema().fields() {
        return Ok(None);
    }
    let base_ids = row_ids(base)?;
    let next_ids = row_ids(next)?;
    let base_rows: BTreeMap<&str, usize> = base_ids
        .iter()
        .enumerate()
        .map(|(row, id)| (id.as_str(), row))
        .collect();
    let same_row = |held: usize, row: usize| {
        base.columns()
            .iter()
            .zip(next.columns())
            .all(|(held_column, column)| held_column.slice(held, 1) == column.slice(row, 1))
    };
    let mut upserts = Vec::new();
    for (row, id) in next_ids.iter().enumerate() {
        let same = base_rows
            .get(id.as_str())
            .is_some_and(|held| same_row(*held, row));
        if !same {
            upserts.push(row as u32);
        }
    }
    let kept: BTreeSet<&str> = next_ids.iter().map(String::as_str).collect();
    let removed = base_ids
        .iter()
        .filter(|id| !kept.contains(id.as_str()))
        .cloned()
        .collect();
    Ok(Some((take_rows(next, &upserts)?, removed)))
}

/// `base` with `delta`'s rows upserted by id and its `removed` ids dropped,
/// in the order [`ManifestRows::to_batch`] emits row kinds, the rows of one
/// kind in their order before, the upserted ones last.
pub(crate) fn fold_delta(
    base: &RecordBatch,
    delta: &RecordBatch,
    removed: &[String],
) -> Result<RecordBatch> {
    let delta_ids: BTreeSet<String> = row_ids(delta)?.into_iter().collect();
    let dropped: BTreeSet<&str> = removed.iter().map(String::as_str).collect();
    let kept: Vec<u32> = row_ids(base)?
        .iter()
        .enumerate()
        .filter(|(_, id)| !delta_ids.contains(id.as_str()) && !dropped.contains(id.as_str()))
        .map(|(row, _)| row as u32)
        .collect();
    let joined = datafusion::arrow::compute::concat_batches(
        &base.schema(),
        &[take_rows(base, &kept)?, delta.clone()],
    )
    .map_err(|e| OmniError::manifest_internal(format!("log entry fold: {e}")))?;
    let kinds = state::string_column(&joined, "object_type")?;
    let mut order: Vec<u32> = (0..joined.num_rows() as u32).collect();
    order.sort_by_key(|row| kind_rank(kinds.value(*row as usize)));
    take_rows(&joined, &order)
}

/// What a writer holds of one branch's newest entry: the rows it folds to,
/// the version they stand on, and the counts the next entry's shape is
/// decided by; dropped the moment the log's newest position is another.
#[derive(Debug, Clone)]
pub(crate) struct LogTail {
    pub(crate) position: u64,
    pub(crate) base_version: u64,
    /// The whole row set as the storage batch, what the next entry builds on.
    pub(crate) batch: RecordBatch,
    pub(crate) snapshot: u64,
    pub(crate) since: u64,
    pub(crate) covered: u64,
    pub(crate) after: u64,
    /// The writer epoch the tail's rows carry.
    pub(crate) epoch: u64,
}

/// What one writer knows of one branch's log: its next position, the newest
/// position it has seen and that entry itself, the tail it holds, and the
/// entries it read; a lost create sends it back to the store.
#[derive(Debug, Default)]
struct LogState {
    next_position: Option<u64>,
    newest_seen: Option<u64>,
    /// The log's first position, from any entry this writer read or wrote.
    origin: Option<u64>,
    /// The newest entry itself, when this writer read or wrote it.
    newest_entry: Option<Entry>,
    /// The tail a publisher of this session holds, dropped once the newest
    /// position seen is another.
    tail: Option<LogTail>,
    /// Entries read raw, by position, the newest [`ENTRY_CACHE`] of them.
    entries: BTreeMap<u64, Entry>,
    /// Whether the branch's anchor may hold a `__manifest` version this
    /// writer wrote with no entry over it yet.
    owed: bool,
    /// The owning session; a dropped session's address is reused, so a
    /// state whose session is gone is started over.
    session: Option<Weak<lance::session::Session>>,
}

fn states() -> &'static Mutex<BTreeMap<String, LogState>> {
    static STATES: OnceLock<Mutex<BTreeMap<String, LogState>>> = OnceLock::new();
    STATES.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/// One gate per log in the process, whichever session opened the store.
fn gates() -> &'static Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>> {
    static GATES: OnceLock<Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>> = OnceLock::new();
    GATES.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn state_key(root_uri: &str, session: &Arc<lance::session::Session>, prefix: &[&str]) -> String {
    format!(
        "{:x}:{}:{}",
        Arc::as_ptr(session) as usize,
        prefix.join("/"),
        root_uri.trim_end_matches('/')
    )
}

/// A state key without its session: the log it is a state of, the gate's key.
fn log_of(key: &str) -> &str {
    key.split_once(':').map_or(key, |(_, log)| log)
}

/// Drop what this process holds of the log `key` is a state of: every
/// session's state of it, and its gate unless a record holds or awaits it.
fn release_log(key: &str) {
    let log = log_of(key);
    states()
        .lock()
        .expect("log states lock poisoned")
        .retain(|held, _| log_of(held) != log);
    let mut gates = gates().lock().expect("log gates lock poisoned");
    if gates
        .get(log)
        .is_some_and(|gate| Arc::strong_count(gate) == 1)
    {
        gates.remove(log);
    }
}

/// The states this process holds of the log of `branch` at `root_uri`, and the
/// bytes of the batches in them, a buffer two batches share counted twice.
#[cfg(test)]
pub(crate) fn states_held(root_uri: &str, branch: &str) -> (usize, usize) {
    let log = format!("{}:{branch}", root_uri.trim_end_matches('/'));
    let states = states().lock().expect("log states lock poisoned");
    let held = states.iter().filter(|(key, _)| key.ends_with(&log));
    held.fold((0, 0), |(count, bytes), (_, state)| {
        let entries = state.entries.values().chain(state.newest_entry.iter());
        let tail = state.tail.iter().map(|tail| &tail.batch);
        let batches = entries.map(|entry| &entry.batch).chain(tail);
        let held: usize = batches.map(RecordBatch::get_array_memory_size).sum();
        (count + 1, bytes + held)
    })
}

/// One graph's log stores for one session, one per branch: each branch's
/// entries are a sequence of their own, opened at its first use and shared by
/// the reader and the commit points selected with it.
pub(crate) struct SharedLogStore {
    root_uri: String,
    session: Arc<lance::session::Session>,
    prefix: &'static [&'static str],
    first: tokio::sync::OnceCell<Arc<LogStore>>,
    opened: Mutex<BTreeMap<String, Arc<LogStore>>>,
}

impl SharedLogStore {
    pub(crate) fn new(
        root_uri: &str,
        session: &Arc<lance::session::Session>,
        prefix: &'static [&'static str],
    ) -> Self {
        Self {
            root_uri: root_uri.trim_end_matches('/').to_string(),
            session: Arc::clone(session),
            prefix,
            first: tokio::sync::OnceCell::new(),
            opened: Mutex::new(BTreeMap::new()),
        }
    }

    /// The branch's store when a caller has opened it.
    pub(crate) fn opened(&self, native_branch: Option<&str>) -> Option<Arc<LogStore>> {
        self.opened
            .lock()
            .expect("log stores lock poisoned")
            .get(&branch_key(native_branch))
            .cloned()
    }

    /// The branch's store, opened by the first caller.
    pub(crate) async fn of(&self, native_branch: Option<&str>) -> Result<Arc<LogStore>> {
        let key = branch_key(native_branch);
        if let Some(store) = self.opened(native_branch) {
            return Ok(store);
        }
        let first = self
            .first
            .get_or_try_init(|| async {
                LogStore::open(&self.root_uri, &self.session, self.prefix, &key)
                    .await
                    .map(Arc::new)
            })
            .await?;
        let store = match first.branch == key {
            true => Arc::clone(first),
            false => Arc::new(first.of_branch(&key)),
        };
        let mut opened = self.opened.lock().expect("log stores lock poisoned");
        Ok(Arc::clone(opened.entry(key).or_insert(store)))
    }

    /// Drop what this process holds of the log of the branch `native`, which
    /// it deleted: its store here, every session's state of it and its gate.
    pub(crate) fn release(&self, native: &str) {
        self.opened
            .lock()
            .expect("log stores lock poisoned")
            .remove(native);
        let stem = state_key(&self.root_uri, &self.session, self.prefix);
        release_log(&format!("{stem}:{native}"));
    }
}

/// The log of one branch of one graph under one prefix: its object store, its
/// paths and the key of the state its session's writers share.
#[derive(Debug)]
pub(crate) struct LogStore {
    key: String,
    /// The state key of the graph's logs, which a branch's key extends.
    stem: String,
    root_uri: String,
    session: Weak<lance::session::Session>,
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    /// The branch whose entries this store holds, as [`branch_key`] names it.
    branch: String,
}

impl LogStore {
    /// The store of `branch` of the graph at `root_uri` under `prefix`, the
    /// parts below the graph root, through `session`'s store params for its
    /// `__manifest`.
    pub(crate) async fn open(
        root_uri: &str,
        session: &Arc<lance::session::Session>,
        prefix: &[&str],
        branch: &str,
    ) -> Result<Self> {
        let root_uri = root_uri.trim_end_matches('/');
        let uri = manifest_uri(root_uri);
        let params = crate::storage::lance_store_params_for_uri(&uri)?;
        // forbidden-api-allow: the log's object store is the one the first writes `__manifest` through, built from the same store params; the builder yields the store and its base path, and no dataset is opened or read
        let (store, base_path, _) = DatasetBuilder::from_uri(&uri)
            .with_session(Arc::clone(session))
            .with_store_params(params)
            .build_object_store()
            .await
            .map_err(OmniError::storage)?;
        let parts: Vec<String> = base_path
            .parts()
            .map(|part| part.as_ref().to_string())
            .collect();
        let root_parts = &parts[..parts.len().saturating_sub(1)];
        let prefix_path = Path::from_iter(
            root_parts
                .iter()
                .map(String::as_str)
                .chain(prefix.iter().copied()),
        );
        let stem = state_key(root_uri, session, prefix);
        Ok(Self {
            key: format!("{stem}:{branch}"),
            stem,
            root_uri: root_uri.to_string(),
            session: Arc::downgrade(session),
            store: Arc::clone(&store.inner),
            prefix: prefix_path,
            branch: branch.to_string(),
        })
    }

    /// The store of another branch of the same graph, over the same object
    /// store: no request.
    fn of_branch(&self, branch: &str) -> Self {
        Self {
            key: format!("{}:{branch}", self.stem),
            stem: self.stem.clone(),
            root_uri: self.root_uri.clone(),
            session: self.session.clone(),
            store: Arc::clone(&self.store),
            prefix: self.prefix.clone(),
            branch: branch.to_string(),
        }
    }

    fn entries_path(&self) -> Path {
        self.prefix
            .clone()
            .join(ENTRIES_DIR)
            .join(self.branch.as_str())
    }

    fn entry_path(&self, position: u64) -> Path {
        self.entries_path().join(format!("{position:020}"))
    }

    fn hint_path(&self) -> Path {
        self.prefix
            .clone()
            .join(HINT_DIR)
            .join(format!("{}.json", self.branch))
    }

    fn position_of(&self, path: &Path) -> Option<u64> {
        path.parts().next_back()?.as_ref().parse().ok()
    }

    /// The native ref of the branch whose log this is, `None` for main's.
    pub(crate) fn native(&self) -> Option<&str> {
        (self.branch != MAIN_LOG).then_some(self.branch.as_str())
    }

    /// Whether numbered objects sit directly under the entries' prefix, the
    /// layout of one log a graph, which this store does not read: one listing.
    pub(crate) async fn holds_entries_of_no_branch(&self) -> Result<bool> {
        let entries = self.prefix.clone().join(ENTRIES_DIR);
        let listed = self
            .store
            .list_with_delimiter(Some(&entries))
            .await
            .map_err(|e| OmniError::manifest_internal(format!("log list: {e}")))?;
        Ok(listed
            .objects
            .iter()
            .any(|meta| self.position_of(&meta.location).is_some()))
    }

    fn with_state<T>(&self, f: impl FnOnce(&mut LogState) -> T) -> T {
        let mut states = states().lock().expect("log states lock poisoned");
        let state = states.entry(self.key.clone()).or_default();
        let same_session = match &state.session {
            Some(held) => Weak::ptr_eq(held, &self.session) && held.strong_count() > 0,
            None => false,
        };
        if !same_session {
            *state = LogState {
                session: Some(self.session.clone()),
                ..LogState::default()
            };
        }
        f(state)
    }

    /// The gate a record of this log commits under: held from the check of
    /// its number to its entry, so no other record of the process takes it.
    pub(crate) async fn gate(&self) -> tokio::sync::OwnedMutexGuard<()> {
        let gate = {
            let mut gates = gates().lock().expect("log gates lock poisoned");
            Arc::clone(gates.entry(log_of(&self.key).to_string()).or_default())
        };
        gate.lock_owned().await
    }

    /// Create the entry at its position. Even a first conflict may be a
    /// store client's retry of a copy that landed. Leave it for read-back.
    /// Every [`HINT_EVERY`]th position also writes the hint, after the create.
    pub(super) async fn append(&self, entry: &EncodedEntry) -> Result<()> {
        self.store
            .put_opts(
                &self.entry_path(entry.position),
                entry.bytes.clone().into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| {
                OmniError::manifest_internal(format!("log entry {} put: {e}", entry.position))
            })?;
        if entry.position.is_multiple_of(HINT_EVERY) {
            let hint = Hint {
                position: entry.position,
            };
            let bytes = serde_json::to_vec(&hint)
                .map_err(|e| OmniError::manifest_internal(format!("log hint encode: {e}")))?;
            if let Err(error) = self.store.put(&self.hint_path(), bytes.into()).await {
                tracing::debug!("log hint not written: {error}");
            }
        }
        Ok(())
    }

    /// Only a different, readable occupant excludes a late copy at this
    /// immutable position. A missing object leaves the outcome open.
    pub(super) async fn read_back(&self, sent: &EncodedEntry) -> Result<bool> {
        let position = sent.position;
        let bytes = self.read_bytes(position).await?.ok_or_else(|| {
            OmniError::manifest_internal(format!("log entry {position} has no visible winner"))
        })?;
        if bytes == sent.bytes {
            return Ok(true);
        }
        let winner = self
            .fold(Entry::decode(position, self.native(), &bytes)?)
            .await?;
        if winner.rows()?.head.graph_commit_id != winner.head_commit_id {
            return Err(OmniError::manifest_internal(format!(
                "log entry {position} disagrees with its folded head"
            )));
        }
        self.cache(&winner);
        self.learn(&winner);
        Ok(false)
    }

    /// The hint's position, `None` when no hint was written yet.
    async fn read_hint(&self) -> Result<Option<u64>> {
        match self.store.get(&self.hint_path()).await {
            Ok(result) => {
                let bytes = result
                    .bytes()
                    .await
                    .map_err(|e| OmniError::manifest_internal(format!("log hint body: {e}")))?;
                let hint: Hint = serde_json::from_slice(&bytes)
                    .map_err(|e| OmniError::manifest_internal(format!("log hint decode: {e}")))?;
                Ok(Some(hint.position))
            }
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(OmniError::manifest_internal(format!("log hint get: {e}"))),
        }
    }

    /// The newest position in the store: one listing of the names after the
    /// newest this writer has seen, else after the hint, else of the whole
    /// prefix; the max is taken, since a local directory lists in no order.
    pub(crate) async fn newest_position(&self) -> Result<Option<u64>> {
        let seen = self.with_state(|state| state.newest_seen);
        let from = match seen {
            Some(seen) => Some(seen),
            None => self.read_hint().await?,
        };
        let entries = self.entries_path();
        let mut listing = match from {
            Some(from) => self
                .store
                .list_with_offset(Some(&entries), &self.entry_path(from)),
            None => self.store.list(Some(&entries)),
        };
        let mut newest = seen;
        while let Some(meta) = listing.next().await {
            let meta = meta.map_err(|e| OmniError::manifest_internal(format!("log list: {e}")))?;
            if let Some(position) = self.position_of(&meta.location) {
                newest = Some(newest.map_or(position, |held: u64| held.max(position)));
            }
        }
        if newest.is_none() {
            newest = from;
        }
        Ok(newest)
    }

    /// The entry at `position` folded over its snapshot: one get for a
    /// snapshot entry, one per entry of the branch back to its snapshot for
    /// a delta, each read once per session ([`ENTRY_CACHE`]).
    pub(crate) async fn read(&self, position: u64) -> Result<Option<Entry>> {
        let Some(entry) = self.read_raw(position).await? else {
            return Ok(None);
        };
        self.fold(entry).await.map(Some)
    }

    /// `entry` folded: itself when it is a snapshot; else its base's rows, a
    /// snapshot's own or the version a pointer stands on, with every delta of
    /// the branch up to it applied, oldest first.
    async fn fold(&self, entry: Entry) -> Result<Entry> {
        if entry.folded {
            return Ok(entry);
        }
        let mut deltas = vec![entry];
        loop {
            let last = deltas.last().expect("one delta at least");
            if last.is_snapshot() {
                break;
            }
            if deltas.len() as u64 > SNAPSHOT_EVERY {
                return Err(OmniError::manifest_internal(format!(
                    "log entry {} folds over more than {SNAPSHOT_EVERY} entries without a snapshot",
                    deltas[0].position
                )));
            }
            let previous = last.previous;
            let Some(earlier) = self.read_raw(previous).await? else {
                return Err(OmniError::manifest_internal(format!(
                    "log entry {} folds onto entry {previous}, which the log does not hold",
                    deltas[0].position
                )));
            };
            deltas.push(earlier);
        }
        let base = deltas.pop().expect("the walk ended at a snapshot");
        let mut batch = match base.pointer {
            true => self.pointed_batch(&base).await?,
            false => base.batch.clone(),
        };
        for delta in deltas.iter().rev() {
            batch = fold_delta(&batch, &delta.batch, &delta.removed)?;
        }
        let entry = match deltas.is_empty() {
            true => base,
            false => deltas.swap_remove(0),
        };
        Ok(entry.folded_over(batch))
    }

    /// The rows a pointer entry stands for: the storage batch of the
    /// `__manifest` version at its `base_version` on its `base_branch`, which
    /// the chain's path wrote with them, read through this log's session.
    async fn pointed_batch(&self, pointer: &Entry) -> Result<RecordBatch> {
        let session = self.session.upgrade().ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "log entry {} is read after its session ended",
                pointer.position
            ))
        })?;
        let version = crate::layout::open_manifest_dataset_native_at_with_session(
            &self.root_uri,
            pointer.base_branch.as_deref(),
            pointer.base_version,
            &session,
        )
        .await?;
        let (_, batch) = state::read_manifest_rows_and_batch(&version).await?;
        Ok(batch)
    }

    /// The entry at `position` as the store holds it, a delta's own rows
    /// unfolded; cached per session.
    pub(crate) async fn read_raw(&self, position: u64) -> Result<Option<Entry>> {
        if let Some(entry) = self.with_state(|state| state.entries.get(&position).cloned()) {
            return Ok(Some(entry));
        }
        let Some(bytes) = self.read_bytes(position).await? else {
            return Ok(None);
        };
        let entry = Entry::decode(position, self.native(), &bytes)?;
        self.cache(&entry);
        Ok(Some(entry))
    }

    async fn read_bytes(&self, position: u64) -> Result<Option<Bytes>> {
        match self.store.get(&self.entry_path(position)).await {
            Ok(result) => result.bytes().await.map(Some).map_err(|e| {
                OmniError::manifest_internal(format!("log entry {position} body: {e}"))
            }),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(OmniError::manifest_internal(format!(
                "log entry {position} get: {e}"
            ))),
        }
    }

    fn cache(&self, entry: &Entry) {
        self.with_state(|state| {
            state.entries.insert(entry.position, entry.clone());
            while state.entries.len() > ENTRY_CACHE {
                state.entries.pop_first();
            }
        });
    }

    fn learn(&self, entry: &Entry) {
        self.with_state(|state| {
            state.origin = Some(entry.origin);
            if state.newest_seen.is_none_or(|seen| seen <= entry.position) {
                state.newest_seen = Some(entry.position);
                state.next_position = Some(entry.position + 1);
                state.newest_entry = Some(entry.clone());
            }
        });
    }

    /// The log's first position as this writer knows it, with no request:
    /// `None` before it read or wrote an entry.
    pub(crate) fn origin(&self) -> Option<u64> {
        self.with_state(|state| state.origin)
    }

    /// The tail a publisher of this session holds, while its position is the
    /// newest this writer has seen: a branch another writer moved is loaded
    /// again from the store.
    pub(crate) fn held_tail(&self) -> Option<LogTail> {
        self.with_state(|state| {
            let moved = |tail: &LogTail| Some(tail.position) != state.newest_seen;
            if state.tail.as_ref().is_some_and(moved) {
                state.tail = None;
            }
            state.tail.clone()
        })
    }

    /// Hold `tail`, or drop what was held.
    pub(crate) fn set_tail(&self, tail: Option<LogTail>) {
        self.with_state(|state| state.tail = tail);
    }

    /// Note that the branch's anchor may hold a `__manifest` version of this
    /// writer's with no entry over it: a record that writes its version before
    /// its entry failed at or past that write.
    pub(crate) fn owe(&self) {
        self.with_state(|state| state.owed = true);
    }

    /// Whether this writer may owe the branch an entry, with no request.
    pub(crate) fn owes(&self) -> bool {
        self.with_state(|state| state.owed)
    }

    /// The branch was loaded from the store, so its entries are complete.
    pub(crate) fn clear_owed(&self) {
        self.with_state(|state| state.owed = false);
    }

    /// The entry at `position` when it is the newest this writer holds.
    fn held_entry(&self, position: u64) -> Option<Entry> {
        self.with_state(|state| {
            state
                .newest_entry
                .clone()
                .filter(|entry| entry.position == position)
        })
    }

    /// The branch's newest position as this writer knows it, with no request.
    pub(crate) fn known_tail(&self) -> Option<u64> {
        self.with_state(|state| state.newest_seen)
    }

    /// The branch's newest position, asked of the store: one listing, and
    /// the newest entry's get only when the store holds a position this
    /// writer has not seen; `None` on a log that holds no entry.
    pub(crate) async fn probe_tail(&self) -> Result<Option<u64>> {
        let newest = self.newest_position().await?;
        match (newest, self.known_tail()) {
            (None, _) => return Ok(None),
            (Some(newest), Some(seen)) if newest == seen => {}
            (Some(_), _) => {
                self.newest_entry().await?;
            }
        }
        Ok(self.known_tail())
    }

    /// The branch's newest entry, asked of the store: [`Self::probe_tail`]
    /// then its get, none when it is the newest entry this writer holds.
    pub(crate) async fn tail_entry(&self) -> Result<Option<Entry>> {
        let Some(position) = self.probe_tail().await? else {
            return Ok(None);
        };
        self.entry_at(position).await
    }

    /// The entry at `position`: the one this writer holds when it is the
    /// newest, else one get.
    pub(crate) async fn entry_at(&self, position: u64) -> Result<Option<Entry>> {
        if let Some(entry) = self.held_entry(position) {
            return Ok(Some(entry));
        }
        self.read(position).await
    }

    /// The newest entry, read from the store (one listing and one get), which
    /// this writer learns from: `None` on an empty log.
    pub(crate) async fn newest_entry(&self) -> Result<Option<Entry>> {
        let Some(position) = self.newest_position().await? else {
            return Ok(None);
        };
        let Some(entry) = self.read(position).await? else {
            return Ok(None);
        };
        self.learn(&entry);
        Ok(Some(entry))
    }

    /// The position the next entry takes, from this writer's counter, seeded
    /// from the store's newest entry on first use; never below `floor`.
    pub(crate) async fn allocate_position(&self, floor: u64) -> Result<u64> {
        if self.with_state(|state| state.next_position).is_none() {
            self.newest_entry().await?;
        }
        Ok(self.with_state(|state| state.next_position.unwrap_or(1).max(floor)))
    }

    /// Start the log of a branch this writer is about to create: its first
    /// position is taken from the floor alone, with no request to the store.
    pub(crate) fn start_empty(&self) {
        self.with_state(|state| {
            state.next_position.get_or_insert(1);
        });
    }

    /// Forget this writer's counter after a position was taken by another
    /// writer, so the next allocation reads the store again; what it has
    /// seen stays, as the offset of that listing.
    pub(crate) fn reseed(&self) {
        self.with_state(|state| {
            state.next_position = None;
        });
    }

    /// Record `entry` as written: it is the newest, and it is cached.
    pub(crate) fn note_appended(&self, entry: &Entry) {
        self.with_state(|state| {
            state.origin = Some(entry.origin);
            state.newest_seen = Some(entry.position);
            state.next_position = Some(entry.position + 1);
            state.newest_entry = Some(entry.clone());
            state.entries.insert(entry.position, entry.clone());
            while state.entries.len() > ENTRY_CACHE {
                state.entries.pop_first();
            }
        });
    }
}

/// The rows of a `__manifest` version that landed above an entry's base
/// without an entry of its own. A claim wrote the entry's rows plus its epoch,
/// so its scan is complete and is taken whole; a branch row changed the
/// manifest's config alone over the base's stale rows, so the entry's rows
/// stand. The two are told apart by the head and the table count the scan holds.
pub(crate) fn rows_over_landed(entry_rows: ManifestRows, scanned: ManifestRows) -> ManifestRows {
    match scanned.head.graph_commit_id == entry_rows.head.graph_commit_id
        && scanned.tables.len() == entry_rows.tables.len()
    {
        true => scanned,
        false => entry_rows,
    }
}

/// The newest number of the log folded into a `__manifest` version's rows. Two
/// kinds of version are written with it: one a publication wrote before its
/// entry, which holds a commit past that number, and a checkpoint, with none.
pub(crate) fn drained_through(dataset: &lance::Dataset) -> Option<u64> {
    position_under(dataset, crate::migrations::DRAINED_THROUGH_KEY)
}

/// The position of the entry a checkpoint copies, read from the key it is
/// written with. It means that on a version above an entry's base, which is
/// where both callers ask.
pub(crate) fn checkpoint_of(dataset: &lance::Dataset) -> Option<u64> {
    position_under(dataset, crate::migrations::CHECKPOINT_OF_KEY)
}

fn position_under(dataset: &lance::Dataset, key: &str) -> Option<u64> {
    let value = dataset.schema().metadata.get(key)?;
    value.parse::<u64>().ok()
}
