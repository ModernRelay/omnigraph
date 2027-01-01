//! The graph log as the catalog's commit point: the second implementation of
//! the first writer's [`CommitPoint`], selected for the graphs of a process
//! told the log. A publication's rows are built by the first writer as on the chain;
//! where the chain would write the next `__manifest` version, the log creates
//! the entry at the branch's next position under `__log/entries/<branch>/`, the
//! one put-if-absent that arbitrates and names the commit (RFC "Graph writes
//! through one log", whose one log a graph is a log a branch here).
//! A publication that still writes a `__manifest` version first (a cold
//! fragment, a schema contract, a branch row) appends its entry after that
//! version, the entry standing on it, so the log is complete and no reader
//! opens "latest". For such a record the version is the commit: it crosses the
//! publish seams, the entry over it crosses none, and a version left with no
//! entry is owed one, appended by the session's next load, open or freshness
//! probe of the branch and before any other record of the session commits on
//! that branch or starts a branch from it. The owing session alone knows of
//! that version: a publisher of another session that holds the branch's tail
//! opens no anchor, and its entry created at the number the version names is
//! the commit there. The version's own commit is then superseded, in no
//! history, and a later load records the version with no commit of its own.
//! A publication's rows name its number, so its entry is created at exactly
//! that position: every record of a process on a branch commits under that
//! branch's gate, which a version-first publication holds from the check of
//! its number to its entry, and an entry that cannot take the position its
//! version names is refused. The branch's owner holds its tail, the rows and
//! the anchor they stand on, so its next publication loads nothing.
//!
//! A checkpoint is no such record. An entry carries its branch's whole row
//! set once the branch has [`SNAPSHOT_EVERY`] entries since the last that
//! did, and is the commit like any other. When that entry is a publication's,
//! the commit point then writes those rows as the anchor's next version, a
//! copy of what the log already holds, under two keys that name the entry's
//! position. A claim's or a branch row's entry that carries the whole row set
//! is followed by no checkpoint, and neither is a whole row set written
//! because the writer held no tail. A checkpoint is written after its entry
//! and never before, so by it the anchor is never ahead of the log, and one
//! that fails fails no publication: the session lets go of the anchor it
//! holds and loads the newest at its next publication. One that landed with
//! no answer is found there by its key and owes the log no entry, and the
//! next publication whose entry carries the whole row set writes a
//! checkpoint again.

use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use async_trait::async_trait;
use lance::Dataset;

use super::log::{
    Entry, LogStore, LogTail, SNAPSHOT_EVERY, SharedLogStore, checkpoint_of, delta_of,
    drained_through, rows_over_landed,
};
use super::reader::newest_incarnation;
use crate::error::{CompletionEvidence, OmniError, Result};
use crate::publisher::{
    ChainCommit, ClaimIntent, CommitPoint, Committed, ForkRows, LoadedPublishState,
    PUBLISH_POST_MERGE_PRE_ACK, PUBLISH_PRE_MERGE, PUBLISH_READ_BACK, Publication, Record,
    RowIntent, claim_outcome_in_doubt, publish_outcome_in_doubt,
};
use crate::seams::fail;
use crate::state::{self, GraphLineageRow, ManifestRows, WriterEpochRow};

/// The log's prefix below the graph root (RFC §The WAL's structure).
pub(crate) const LOG_PREFIX: [&str; 1] = ["__log"];

/// A row's entry that found its position taken reads the branch's newest rows
/// again and tries the next position, this many times.
const CONTROL_ATTEMPTS: u32 = 5;

/// What an entry is to the record that creates it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Create<'a> {
    /// A new graph commit at its assigned position.
    Publication,
    /// A claim leaves the graph head unchanged. Its attempt names the effect.
    Claim(&'a str),
    /// A branch starts on its source's existing head.
    BranchStart,
    /// The entry over a `__manifest` version that landed: that version is
    /// the commit and crossed the publish seams, so this create crosses
    /// none; at the number the version's rows name, else the next position.
    OverLanded,
}

/// Whether a failed write proved that it published nothing.
fn published_nothing(err: &OmniError) -> bool {
    matches!(
        err.completion_evidence(),
        Some(CompletionEvidence::BeforeEffect | CompletionEvidence::Unpublished)
    )
}

/// The entries this process appended, the proof a harness that configured
/// the log reads that its publications went through it.
static ENTRIES_APPENDED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(crate) fn entries_appended() -> u64 {
    ENTRIES_APPENDED.load(std::sync::atomic::Ordering::Relaxed)
}

/// The storage batch of `rows` as a `__manifest` version of `dataset` would
/// hold it: what an entry carries, stamped as a publish would stamp it.
fn log_entry_batch(dataset: &Dataset, rows: &ManifestRows) -> Result<RecordBatch> {
    let loaded = crate::migrations::guard_stamp(dataset)?;
    let written = crate::migrations::stamp_after_publish(loaded)?;
    let mut metadata = dataset.schema().metadata.clone();
    let (stamp_key, stamp_value) = crate::migrations::stamp_entry(written);
    metadata.insert(stamp_key, stamp_value);
    let schema = crate::record::manifest_storage_schema(metadata);
    crate::record::compact_to_storage(&rows.to_batch()?, &schema)
}

/// The rows an entry carries and where they fold from.
struct Shape {
    batch: RecordBatch,
    snapshot: u64,
    since: u64,
    covered: u64,
    after: u64,
    removed: Vec<String>,
}

/// The anchor the held tail stands on and the main the branch resolved
/// through, what the loaded state carries beside the tail's rows.
struct Held {
    dataset: Dataset,
    main: Option<Dataset>,
}

/// The log's commit point for one publisher, bound to one branch of one graph.
pub(crate) struct GraphLogCommit {
    root_uri: String,
    session: Arc<lance::session::Session>,
    /// The chain's storage of the bound branch: the anchor this commit point
    /// opens and writes its `__manifest` versions through.
    chain: Arc<ChainCommit>,
    /// The branch's native ref as the log keys it: `Some(None)` for main,
    /// `Some(Some(native))` once a load resolved a named branch, `None` before.
    native: Mutex<Option<Option<String>>>,
    /// The graph's log store, shared with the reader selected beside this
    /// commit point and with the commit points it hands out.
    store: Arc<SharedLogStore>,
    /// The fork point of the branch this commit point starts, `None` on every
    /// other: the first entry's number lies above it and stands on the
    /// source's anchor, so the native ref stays the one given at birth.
    fork_point: Option<u64>,
    held: Mutex<Option<Held>>,
}

impl GraphLogCommit {
    /// The commit point of a publisher of `root_uri` over `chain`, the bound
    /// branch's storage, and `store`; of main when `main`.
    pub(crate) fn new(
        root_uri: &str,
        session: Arc<lance::session::Session>,
        main: bool,
        chain: Arc<ChainCommit>,
        store: Arc<SharedLogStore>,
    ) -> Self {
        Self {
            root_uri: root_uri.trim_end_matches('/').to_string(),
            session,
            chain,
            native: Mutex::new(main.then_some(None)),
            store,
            fork_point: None,
            held: Mutex::new(None),
        }
    }

    /// The commit point of the branch whose native ref is `native`, `None`
    /// for main, standing on that branch's own storage, over a store of its own.
    pub(crate) fn of_native(
        root_uri: &str,
        session: &Arc<lance::session::Session>,
        native: Option<&str>,
    ) -> Self {
        let store = Arc::new(SharedLogStore::new(root_uri, session, &LOG_PREFIX));
        Self::of_native_over(root_uri, session, native, store)
    }

    /// [`Self::of_native`] over `store`.
    fn of_native_over(
        root_uri: &str,
        session: &Arc<lance::session::Session>,
        native: Option<&str>,
        store: Arc<SharedLogStore>,
    ) -> Self {
        let chain = Arc::new(ChainCommit::new(
            root_uri,
            native.map(crate::branch_names::logical_branch_name),
            Arc::clone(session),
        ));
        Self::new(
            root_uri,
            Arc::clone(session),
            native.is_none(),
            chain,
            store,
        )
    }

    /// The commit point that appends the first entry of the branch `native`,
    /// forked at its source's number `fork_point`, over this one's store.
    fn of_new_branch(&self, native: &str, fork_point: u64) -> Self {
        Self {
            native: Mutex::new(Some(Some(native.to_string()))),
            fork_point: Some(fork_point),
            ..Self::of_native_over(
                &self.root_uri,
                &self.session,
                Some(native),
                Arc::clone(&self.store),
            )
        }
    }

    async fn store_of(&self, native: Option<&str>) -> Result<Arc<LogStore>> {
        self.store.of(native).await
    }

    fn native(&self) -> Option<Option<String>> {
        self.native
            .lock()
            .expect("log native lock poisoned")
            .clone()
    }

    /// Learn the branch's native ref from a dataset of it.
    fn learn_native(&self, dataset: &Dataset) -> Option<String> {
        if self.fork_point.is_some() {
            return self.native().flatten();
        }
        let native = dataset.manifest().branch.clone();
        *self.native.lock().expect("log native lock poisoned") = Some(native.clone());
        native
    }

    fn hold(&self, dataset: &Dataset, main: Option<&Dataset>) {
        *self.held.lock().expect("log held lock poisoned") = Some(Held {
            dataset: dataset.clone(),
            main: main.cloned(),
        });
    }

    /// The rows the next entry carries: a delta over the held tail while the
    /// tail stands fewer than `SNAPSHOT_EVERY` entries past its snapshot and
    /// the two batches share a schema, the whole set `full` otherwise.
    fn shape(&self, store: &LogStore, full: &RecordBatch, position: u64) -> Result<Shape> {
        let tail = store.held_tail();
        let (covered, after) = tail
            .as_ref()
            .map_or((position, 0), |tail| (tail.covered, tail.after + 1));
        if let Some(tail) = tail
            && tail.since + 1 < SNAPSHOT_EVERY
            && let Some((batch, removed)) = delta_of(&tail.batch, full)?
        {
            return Ok(Shape {
                batch,
                snapshot: tail.snapshot,
                since: tail.since + 1,
                covered,
                after,
                removed,
            });
        }
        Ok(Shape {
            batch: full.clone(),
            snapshot: position,
            since: 0,
            covered,
            after,
            removed: Vec::new(),
        })
    }

    /// Create `entry` at its position. Only a proven different winner
    /// permits preparation at another position.
    async fn append(
        &self,
        store: &LogStore,
        entry: &Entry,
        full: &RecordBatch,
        create: Create<'_>,
    ) -> Result<bool> {
        let commits = create != Create::OverLanded;
        let encoded = entry.encode()?;
        if commits {
            fail(&PUBLISH_PRE_MERGE)
                .map_err(|err| err.with_completion_evidence(CompletionEvidence::Unpublished))?;
        }
        let put = store.append(&encoded).await;
        let acknowledged = put.is_ok();
        let answer = if commits {
            put.and_then(|_| fail(&PUBLISH_POST_MERGE_PRE_ACK))
        } else {
            put
        };
        if let Err(unanswered) = answer {
            let resolved = async {
                if commits {
                    fail(&PUBLISH_READ_BACK)?;
                }
                store.read_back(&encoded).await
            }
            .await;
            let cause = match resolved {
                Ok(true) => None,
                Ok(false) if !acknowledged => {
                    store.newest_entry().await?;
                    return Ok(false);
                }
                Ok(false) => Some(OmniError::manifest_internal(format!(
                    "log entry {} changed after acknowledgement",
                    entry.position
                ))),
                Err(err) => Some(err),
            };
            if let Some(cause) = cause {
                return Err(match create {
                    Create::Publication => {
                        publish_outcome_in_doubt(&unanswered, &entry.head_commit_id, cause)
                    }
                    Create::Claim(attempt) => claim_outcome_in_doubt(&unanswered, attempt, &cause),
                    Create::BranchStart | Create::OverLanded => unanswered
                        .with_context(format_args!(
                            "could not confirm log entry {} ({cause})",
                            entry.position
                        ))
                        .with_completion_evidence(CompletionEvidence::Uncertain),
                });
            }
        }
        store.note_appended(&entry.clone().folded_over(full.clone()));
        ENTRIES_APPENDED.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(true)
    }

    /// The entry for `rows` standing on `dataset`'s version, at `position` or
    /// at the branch's next: `None` when another writer's entry took it. `pointer`
    /// writes no rows, `dataset`'s version holding them.
    async fn append_over(
        &self,
        dataset: &Dataset,
        main: Option<&Dataset>,
        rows: &ManifestRows,
        position: Option<u64>,
        create: Create<'_>,
        pointer: bool,
    ) -> Result<Option<u64>> {
        let native = self.learn_native(dataset);
        let store = self.store_of(native.as_deref()).await?;
        let store = store.as_ref();
        let batch = log_entry_batch(dataset, rows)?;
        let epoch = WriterEpochRow::resolved(rows.writer_epoch.as_ref(), native.as_deref());
        self.refuse_moved_epoch(store, epoch).await?;
        let floor = (dataset.version().version + 1)
            .max(rows.head.graph_manifest_version + 1)
            .max(self.fork_point.map_or(0, |fork_point| fork_point + 1));
        let position = match position {
            Some(position) => position,
            None => store.allocate_position(floor).await?,
        };
        let shape = match pointer {
            true => self.pointer_shape(store, &batch, position),
            false => self.shape(store, &batch, position)?,
        };
        let entry = Entry {
            position,
            base_version: dataset.version().version,
            base_branch: dataset.manifest().branch.clone(),
            pointer,
            ended: rows.branch_rows.tombstone().is_some(),
            epoch,
            native_branch: native,
            head_commit_id: rows.head.graph_commit_id.clone(),
            previous: store.known_tail().unwrap_or(0),
            snapshot: shape.snapshot,
            since: shape.since,
            covered: shape.covered,
            after: shape.after,
            origin: store.origin().unwrap_or(position),
            removed: shape.removed,
            folded: shape.since == 0 && !pointer,
            batch: shape.batch,
        };
        if !self.append(store, &entry, &batch, create).await? {
            return Ok(None);
        }
        store.set_tail(Some(LogTail {
            position,
            base_version: dataset.version().version,
            batch,
            snapshot: entry.snapshot,
            since: entry.since,
            covered: entry.covered,
            after: entry.after,
            epoch,
        }));
        self.hold(dataset, main);
        Ok(Some(position))
    }

    /// Whether `version` is the fold of `native`'s log, its drained-through key
    /// the branch's newest position: an entry over it is a pointer, and over any
    /// other version (a fork's source past its checkpoint) carries its rows.
    async fn stands_on(&self, version: &Dataset, native: Option<&str>) -> Result<bool> {
        let Some(through) = drained_through(version) else {
            return Ok(false);
        };
        Ok(self.store_of(native).await?.known_tail() == Some(through))
    }

    /// The entry over `landed`, a `__manifest` version written through the
    /// chain with `rows` (a cold fragment, a contract, a branch row, a
    /// genesis): the position it took, `at` when the rows name one.
    pub(crate) async fn record_version(
        &self,
        landed: &Dataset,
        rows: &ManifestRows,
        at: Option<u64>,
    ) -> Result<u64> {
        let pointer = self
            .stands_on(landed, self.learn_native(landed).as_deref())
            .await?;
        self.append_first_or_next(landed, rows, pointer, Create::OverLanded, at)
            .await
    }

    /// The entry over the version `landed`: a pointer when `pointer`, else the
    /// rows themselves, a snapshot for a branch's first entry.
    async fn append_first_or_next(
        &self,
        landed: &Dataset,
        rows: &ManifestRows,
        pointer: bool,
        create: Create<'_>,
        at: Option<u64>,
    ) -> Result<u64> {
        let main = self
            .held
            .lock()
            .expect("log held lock poisoned")
            .as_ref()
            .and_then(|held| held.main.clone());
        self.append_over(landed, main.as_ref(), rows, at, create, pointer)
            .await?
            .ok_or_else(|| Self::lost(at))
    }

    /// Note that the anchor of `store`'s branch may hold a version with no
    /// entry over it and let go of the branch, so this session's next load or
    /// freshness probe of it reads the anchor and appends the entry.
    fn owe(&self, store: &LogStore) {
        store.owe();
        store.set_tail(None);
        self.forget();
    }

    /// Append the entry this session owes `native`, if it owes one, before a
    /// freshness probe of the branch answers: a load reads the anchor's
    /// latest version and adopts it.
    pub(crate) async fn settle_owed(
        root_uri: &str,
        session: &Arc<lance::session::Session>,
        store: &Arc<SharedLogStore>,
        native: Option<&str>,
    ) -> Result<()> {
        if store.of(native).await?.owes() {
            Self::of_native_over(root_uri, session, native, Arc::clone(store))
                .load()
                .await?;
        }
        Ok(())
    }

    /// The shape of a pointer entry: a fold base with no rows of its own.
    fn pointer_shape(&self, store: &LogStore, full: &RecordBatch, position: u64) -> Shape {
        let (covered, after) = store
            .held_tail()
            .map_or((position, 0), |tail| (tail.covered, tail.after + 1));
        Shape {
            batch: RecordBatch::new_empty(full.schema()),
            snapshot: position,
            since: 0,
            covered,
            after,
            removed: Vec::new(),
        }
    }

    /// Refuse an append whose rows carry a writer epoch below the branch's
    /// newest entry's: a takeover landed between this publication's chain
    /// write and its entry, whose version lacks the new owner's commits.
    async fn refuse_moved_epoch(&self, store: &LogStore, epoch: u64) -> Result<()> {
        let newest = match store.held_tail() {
            Some(tail) => Some(tail.epoch),
            None => match store.known_tail() {
                Some(position) => store.read_raw(position).await?.map(|entry| entry.epoch),
                None => None,
            },
        };
        if let Some(newest) = newest
            && newest > epoch
        {
            return Err(OmniError::manifest_read_set_changed(
                "writer_epoch",
                Some(epoch.to_string()),
                Some(newest.to_string()),
            ));
        }
        Ok(())
    }

    fn lost(position: Option<u64>) -> OmniError {
        OmniError::manifest_read_set_changed(
            "log_position",
            position.map(|position| position.to_string()),
            None,
        )
        .with_completion_evidence(CompletionEvidence::Uncertain)
    }
}

impl GraphLogCommit {
    /// The bound branch's loaded state as this process holds it with no
    /// request: the tail it appended last, standing on the anchor it holds.
    fn held_state(&self) -> Option<LoadedPublishState> {
        let native = self.native()?;
        let tail = self.store.opened(native.as_deref())?.held_tail()?;
        let held = self.held.lock().expect("log held lock poisoned");
        let Held { dataset, main } = held.as_ref()?;
        if dataset.version().version != tail.base_version {
            return None;
        }
        let mut rows = state::rows_of_batch(&tail.batch).ok()?;
        rows.branch_rows = Arc::new(crate::BranchRows::decode(dataset.manifest()).ok()?);
        Some(LoadedPublishState {
            dataset: dataset.clone(),
            rows,
            main: main.clone(),
            number: tail.position,
        })
    }

    /// The position `named` when the entry there records `rows`'s head commit
    /// for this branch; a refusal by name when another entry holds it.
    async fn settled_at(
        &self,
        store: &LogStore,
        landed: &Dataset,
        rows: &ManifestRows,
        named: u64,
    ) -> Result<u64> {
        let native = landed.manifest().branch.as_deref();
        match store.entry_at(named).await? {
            Some(back)
                if back.head_commit_id == rows.head.graph_commit_id
                    && back.native_branch.as_deref() == native =>
            {
                Ok(named)
            }
            _ => Err(OmniError::manifest_internal(format!(
                "log position {named}, which `__manifest` version {} of {} names for commit '{}', \
                 holds another entry: the version cannot be recorded in the log",
                landed.version().version,
                native.unwrap_or("main"),
                rows.head.graph_commit_id
            ))),
        }
    }

    /// The chain's open of the bound branch, adopted: the log's own tail over
    /// it, its position the number the publication is checked against. A
    /// caller that holds the log's gate says so with `gated`.
    async fn adopt(&self, opened: LoadedPublishState, gated: bool) -> Result<LoadedPublishState> {
        let native = self.learn_native(&opened.dataset);
        let store = self.store_of(native.as_deref()).await?;
        let store = store.as_ref();
        let Some(mut entry) = store.tail_entry().await? else {
            return Ok(opened);
        };
        if opened.dataset.version().version > entry.base_version
            && checkpoint_of(&opened.dataset).is_some()
        {
            let mut rows = entry.rows()?;
            rows.branch_rows = Arc::new(crate::BranchRows::decode(opened.dataset.manifest())?);
            return Ok(self.held_over(store, &entry, opened.dataset, opened.main, rows));
        }
        let gate = match opened.dataset.version().version > entry.base_version && !gated {
            true => Some(store.gate().await),
            false => None,
        };
        if gate.is_some() {
            match store.tail_entry().await? {
                Some(newest) => entry = newest,
                None => return Ok(opened),
            }
        }
        if opened.dataset.version().version > entry.base_version {
            let folds_the_tail = drained_through(&opened.dataset) == Some(entry.position);
            let mut rows = match folds_the_tail {
                true => opened.rows,
                false => rows_over_landed(entry.rows()?, opened.rows),
            };
            rows.branch_rows = Arc::new(crate::BranchRows::decode(opened.dataset.manifest())?);
            let named = (rows.head.graph_commit_id != entry.head_commit_id)
                .then_some(rows.head.graph_manifest_version);
            let owed = |err: OmniError| {
                OmniError::manifest_row_level_cas_contention(format!(
                    "the log entry owed over `__manifest` version {} was not appended: {err}",
                    opened.dataset.version().version
                ))
            };
            let next = store.allocate_position(0).await?;
            let number = match named {
                Some(named) if named < next => {
                    self.settled_at(store, &opened.dataset, &rows, named)
                        .await?
                }
                _ => match self
                    .append_over(
                        &opened.dataset,
                        opened.main.as_ref(),
                        &rows,
                        named,
                        Create::OverLanded,
                        folds_the_tail,
                    )
                    .await
                    .map_err(owed)?
                {
                    Some(number) => number,
                    None => match named {
                        Some(named) => {
                            self.settled_at(store, &opened.dataset, &rows, named)
                                .await?
                        }
                        None => return Err(owed(Self::lost(None))),
                    },
                },
            };
            return Ok(LoadedPublishState {
                dataset: opened.dataset,
                rows,
                main: opened.main,
                number,
            });
        }
        let dataset = match entry.base_version == opened.dataset.version().version {
            true => opened.dataset,
            false => {
                crate::layout::open_manifest_dataset_native_at_with_session(
                    &self.root_uri,
                    native.as_deref(),
                    entry.base_version,
                    &self.session,
                )
                .await?
            }
        };
        let mut rows = entry.rows()?;
        rows.branch_rows = Arc::new(crate::BranchRows::decode(dataset.manifest())?);
        Ok(self.held_over(store, &entry, dataset, opened.main, rows))
    }

    /// The loaded state at `entry`, the branch's tail, held over `dataset`:
    /// the version the entry stands on, or a checkpoint above it, a copy of an
    /// entry at or below the tail, which owes the log nothing.
    fn held_over(
        &self,
        store: &LogStore,
        entry: &Entry,
        dataset: Dataset,
        main: Option<Dataset>,
        rows: ManifestRows,
    ) -> LoadedPublishState {
        store.set_tail(Some(LogTail {
            position: entry.position,
            base_version: dataset.version().version,
            batch: entry.batch.clone(),
            snapshot: entry.snapshot,
            since: entry.since,
            covered: entry.covered,
            after: entry.after,
            epoch: entry.epoch,
        }));
        self.hold(&dataset, main.as_ref());
        LoadedPublishState {
            dataset,
            rows,
            main,
            number: entry.position,
        }
    }
}

impl GraphLogCommit {
    /// Whether `number`, the position a publication's rows name, is still
    /// the log's next: by this writer's counter, then by the store.
    async fn number_is_free(store: &LogStore, dataset: &Dataset, number: u64) -> Result<bool> {
        if store
            .allocate_position(dataset.version().version + 1)
            .await?
            != number
        {
            return Ok(false);
        }
        let taken = store.read_raw(number).await?.is_some();
        if taken {
            store.reseed();
        }
        Ok(!taken)
    }

    /// Append the entry this session owes the branch of `store`, whose gate
    /// the caller holds, before a record takes a position there: a version
    /// with no entry yet keeps the number its rows name.
    async fn settle_owed_entry(&self, store: &LogStore) -> Result<()> {
        if !store.owes() {
            return Ok(());
        }
        store.clear_owed();
        let owing = Self::of_native_over(
            &self.root_uri,
            &self.session,
            store.native(),
            Arc::clone(&self.store),
        );
        let settled = match owing.chain.open_publish_state().await {
            Ok(opened) => owing.adopt(opened, true).await.map(drop),
            Err(err) => Err(err),
        };
        settled.map_err(|err| {
            store.owe();
            err.before_effect()
        })
    }

    /// A publication: its entry over the anchor, the commit, answered with the
    /// checkpoint that landed after an entry with the whole row set; or a
    /// `__manifest` version first where it writes a cold fragment or a contract.
    async fn publication(&self, publication: &Publication<'_>) -> Result<Committed> {
        let &Publication {
            dataset,
            next,
            number,
            cold,
            seen_contract,
            ..
        } = publication;
        let native = self.learn_native(dataset);
        let store = self.store_of(native.as_deref()).await?;
        let store = store.as_ref();
        if cold.is_some() || seen_contract {
            if !Self::number_is_free(store, dataset, number).await? {
                self.forget();
                return Ok(Committed::Lost);
            }
            let metadata: Vec<(String, String)> = store
                .known_tail()
                .map(|tail| {
                    (
                        crate::migrations::DRAINED_THROUGH_KEY.to_string(),
                        tail.to_string(),
                    )
                })
                .into_iter()
                .collect();
            let landed = match self.chain.write_version(publication, &metadata).await {
                Ok(Some(landed)) => landed,
                Ok(None) => {
                    self.forget();
                    return Ok(Committed::Lost);
                }
                Err(err) => {
                    if !published_nothing(&err) {
                        self.owe(store);
                    }
                    return Err(err);
                }
            };
            return match self.record_version(&landed, next, Some(number)).await {
                Ok(number) => Ok(Committed::at(landed, number)),
                Err(err) => {
                    self.owe(store);
                    Err(err.with_completion_evidence(CompletionEvidence::Uncertain))
                }
            };
        }
        let whole_set_due = store
            .held_tail()
            .is_some_and(|tail| tail.since + 1 >= SNAPSHOT_EVERY);
        let main = self
            .held
            .lock()
            .expect("log held lock poisoned")
            .as_ref()
            .and_then(|held| held.main.clone());
        let created = self
            .append_over(
                dataset,
                main.as_ref(),
                next,
                Some(number),
                Create::Publication,
                false,
            )
            .await?;
        if created.is_none() {
            return Ok(Committed::Lost);
        }
        let checkpoint = match whole_set_due {
            true => self.checkpoint(store, publication, main.as_ref()).await,
            false => None,
        };
        let stands_on = checkpoint.unwrap_or_else(|| dataset.clone());
        Ok(Committed::at(stands_on, number))
    }

    /// The checkpoint after the entry `publication` created with the branch's
    /// whole row set: those rows as the anchor's next version, keyed with the
    /// entry's position. A failure fails nothing and lets go of the branch.
    async fn checkpoint(
        &self,
        store: &LogStore,
        publication: &Publication<'_>,
        main: Option<&Dataset>,
    ) -> Option<Dataset> {
        let &Publication {
            dataset,
            next,
            number,
            ..
        } = publication;
        let keys = [
            crate::migrations::DRAINED_THROUGH_KEY,
            crate::migrations::CHECKPOINT_OF_KEY,
        ]
        .map(|key| (key.to_string(), number.to_string()));
        match self
            .chain
            .write_checkpoint(dataset.clone(), next, &keys)
            .await
        {
            Ok(landed) => {
                if let Some(tail) = store.held_tail() {
                    store.set_tail(Some(LogTail {
                        base_version: landed.version().version,
                        ..tail
                    }));
                }
                self.hold(&landed, main);
                Some(landed)
            }
            Err(error) => {
                tracing::warn!("log checkpoint at position {number} not written: {error}");
                self.forget();
                None
            }
        }
    }

    /// A claim: `rows` with the raised epoch as the branch's next entry.
    async fn claim(
        &self,
        claim: &ClaimIntent,
        dataset: Dataset,
        rows: &ManifestRows,
    ) -> Result<Committed> {
        let main = self
            .held
            .lock()
            .expect("log held lock poisoned")
            .as_ref()
            .and_then(|held| held.main.clone());
        let number = self
            .append_over(
                &dataset,
                main.as_ref(),
                rows,
                None,
                Create::Claim(&claim.attempt_id),
                false,
            )
            .await?
            .ok_or_else(|| {
                OmniError::manifest_row_level_cas_contention(
                    "the branch's log moved under the claim before its entry was created",
                )
            })?;
        Ok(Committed::at(dataset, number))
    }

    /// The entry over `landed`, a row's config-only version: the branch's
    /// newest rows under the row's own branch rows, read again after a taken
    /// position, so a publication that landed beside the row is kept.
    async fn record_row(&self, landed: &Dataset, rows: &mut ManifestRows) -> Result<u64> {
        let native = self.learn_native(landed);
        let store = self.store_of(native.as_deref()).await?;
        let store = store.as_ref();
        let main = self
            .held
            .lock()
            .expect("log held lock poisoned")
            .as_ref()
            .and_then(|held| held.main.clone());
        for attempt in 0..=CONTROL_ATTEMPTS {
            let newest = match (attempt, store.held_tail()) {
                (0, Some(tail)) => Some(state::rows_of_batch(&tail.batch)?),
                _ => match store.tail_entry().await? {
                    Some(entry) => Some(entry.rows()?),
                    None => None,
                },
            };
            if let Some(newest) = newest {
                let branch_rows = Arc::clone(&rows.branch_rows);
                *rows = rows_over_landed(newest, rows.clone());
                rows.branch_rows = branch_rows;
            }
            let created = self
                .append_over(landed, main.as_ref(), rows, None, Create::OverLanded, false)
                .await?;
            if let Some(number) = created {
                return Ok(number);
            }
        }
        Err(Self::lost(None))
    }

    /// A row intent: the chain's config-only version, then its entry.
    async fn row(
        &self,
        intent: &RowIntent,
        dataset: Dataset,
        rows: &mut ManifestRows,
        entries: &[(String, String)],
    ) -> Result<Committed> {
        let native = dataset.manifest().branch.clone();
        let store = self.store_of(native.as_deref()).await?;
        let store = store.as_ref();
        let landed = match self.chain.write_row(intent, dataset, rows, entries).await {
            Ok(landed) => landed,
            Err(err) => {
                if !published_nothing(&err) {
                    self.owe(store);
                }
                return Err(err);
            }
        };
        rows.branch_rows = match crate::BranchRows::decode(landed.manifest()) {
            Ok(decoded) => Arc::new(decoded),
            Err(err) => {
                self.owe(store);
                return Err(err.with_completion_evidence(CompletionEvidence::Uncertain));
            }
        };
        match self.record_row(&landed, rows).await {
            Ok(number) => Ok(Committed::at(landed, number)),
            Err(err) => {
                self.owe(store);
                Err(err.with_completion_evidence(CompletionEvidence::Uncertain))
            }
        }
    }

    /// A branch's start: the fork point's rows as the first entry of `native`,
    /// standing on `source`, before the branch's ref exists; its number lies
    /// above `fork_point`, the source's number the branch forks at.
    async fn branch_start(
        &self,
        source: &Dataset,
        native: &str,
        fork_point: u64,
        rows: ForkRows<'_>,
    ) -> Result<Committed> {
        let rows = rows().await?;
        let pointer = self
            .stands_on(source, self.learn_native(source).as_deref())
            .await?;
        self.store_of(Some(native)).await?.start_empty();
        let number = self
            .of_new_branch(native, fork_point)
            .append_first_or_next(source, &rows, pointer, Create::BranchStart, None)
            .await?;
        Ok(Committed::at(source.clone(), number))
    }
}

#[async_trait]
impl CommitPoint for GraphLogCommit {
    async fn load(&self) -> Result<LoadedPublishState> {
        if let Some(held) = self.held_state() {
            return Ok(held);
        }
        let opened = self.chain.open_publish_state().await?;
        let adopted = self.adopt(opened, false).await?;
        let native = self.native().flatten();
        self.store_of(native.as_deref()).await?.clear_owed();
        Ok(adopted)
    }

    async fn allocate(&self, floor: u64) -> Result<u64> {
        let native = self.native().ok_or_else(|| {
            OmniError::manifest_internal(
                "the log's commit point was asked for a number before it loaded its branch",
            )
        })?;
        self.store_of(native.as_deref())
            .await?
            .allocate_position(floor)
            .await
    }

    async fn commit(&self, record: Record<'_>) -> Result<Committed> {
        let native = match &record {
            Record::Publication(publication) => self.learn_native(publication.dataset),
            Record::Claim { dataset, .. } | Record::Row { dataset, .. } => {
                dataset.manifest().branch.clone()
            }
            Record::BranchStart { native, .. } => Some(native.to_string()),
        };
        if let Record::BranchStart { source, .. } = &record {
            let source = self.store_of(source.manifest().branch.as_deref()).await?;
            let _gate = source.gate().await;
            self.settle_owed_entry(&source).await?;
        }
        let store = self.store_of(native.as_deref()).await?;
        let store = store.as_ref();
        let _gate = store.gate().await;
        self.settle_owed_entry(store).await?;
        match record {
            Record::Publication(publication) => self.publication(publication).await,
            Record::Claim {
                claim,
                dataset,
                rows,
                ..
            } => self.claim(claim, dataset, rows).await,
            Record::Row {
                intent,
                dataset,
                rows,
                entries,
            } => self.row(intent, dataset, rows, entries).await,
            Record::BranchStart {
                source,
                native,
                fork_point,
                rows,
            } => self.branch_start(source, native, fork_point, rows).await,
        }
    }

    async fn newest(
        &self,
        dataset: &Dataset,
        active_branch: Option<&str>,
        main: Option<&Dataset>,
    ) -> Result<crate::ManifestIncarnation> {
        let native = dataset.manifest().branch.clone();
        Self::settle_owed(
            &self.root_uri,
            &self.session,
            &self.store,
            native.as_deref(),
        )
        .await?;
        let store = self.store_of(native.as_deref()).await?;
        newest_incarnation(&store, dataset, active_branch, main).await
    }

    async fn head_at(
        &self,
        dataset: &Dataset,
        native: Option<&str>,
        number: u64,
    ) -> Result<GraphLineageRow> {
        match self.store_of(native).await?.entry_at(number).await? {
            Some(entry) => Ok(entry.rows()?.head),
            None => crate::chain_commit::head_at(dataset, native, number).await,
        }
    }

    fn forget(&self) {
        if let Some(native) = self.native()
            && let Some(store) = self.store.opened(native.as_deref())
        {
            store.set_tail(None);
        }
        *self.held.lock().expect("log held lock poisoned") = None;
    }

    fn released(&self, native: &str) {
        self.store.release(native);
    }

    fn for_main(&self, chain: Arc<ChainCommit>) -> Arc<dyn CommitPoint> {
        Arc::new(Self::new(
            &self.root_uri,
            Arc::clone(&self.session),
            true,
            chain,
            Arc::clone(&self.store),
        ))
    }

    fn rebound(&self, chain: Arc<ChainCommit>) -> Arc<dyn CommitPoint> {
        Arc::new(Self {
            root_uri: self.root_uri.clone(),
            session: Arc::clone(&self.session),
            chain,
            native: Mutex::new(self.native()),
            store: Arc::clone(&self.store),
            fork_point: self.fork_point,
            held: Mutex::new(None),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::{Path as FsPath, PathBuf};
    use std::sync::Arc;

    use omnigraph_compiler::catalog::Catalog;
    use omnigraph_compiler::schema::parser::parse_schema;
    use omnigraph_compiler::{
        SchemaIdentityDomain, build_catalog_from_ir, compile_schema_shape, initialize_schema_ir,
    };

    use super::super::log::{HINT_EVERY, LogStore, SharedLogStore, branch_key, states_held};
    use super::{GraphLogCommit, LOG_PREFIX};
    use crate::publisher::LineageIntent;
    use crate::state;
    use crate::tests::{ManifestFault, ManifestRequestFault, file_session_with_fault};
    use crate::{HistoryReleaseBytes, ManifestCoordinator};

    fn any_catalog() -> Catalog {
        let schema = parse_schema("node Person {\n    name: String\n}\n").unwrap();
        let shape = compile_schema_shape(&schema).unwrap();
        let domain = SchemaIdentityDomain::parse("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        let schema_ir = initialize_schema_ir(domain, &shape).unwrap().schema_ir;
        build_catalog_from_ir(&schema_ir).unwrap()
    }

    fn intent(graph_commit_id: &str) -> LineageIntent {
        LineageIntent {
            graph_commit_id: graph_commit_id.to_string(),
            branch: None,
            actor_id: None,
            merged_parent: None,
            created_at: 1,
            history_release_bytes: HistoryReleaseBytes::PRODUCTION,
        }
    }

    /// Every file below `dir` under the log's prefix, relative to `dir`, sorted.
    fn log_files(dir: &FsPath) -> Vec<PathBuf> {
        fn walk(root: &FsPath, dir: &FsPath, out: &mut Vec<PathBuf>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(root, &path, out);
                } else {
                    out.push(path.strip_prefix(root).unwrap().to_path_buf());
                }
            }
        }
        let mut out = Vec::new();
        walk(dir, dir, &mut out);
        out.retain(|path| path.starts_with("__log"));
        out.sort();
        out
    }

    /// The refusal of an open, under the log, of a graph born on the chain at `uri`.
    async fn refusal_of_a_chain_graph(uri: &str) -> String {
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
        ManifestCoordinator::open(uri)
            .await
            .err()
            .expect("a log-configured binary refuses a graph with no entry of main")
            .to_string()
    }

    /// Rust test: a case's graph is born on the catalog its run is told, so no
    /// case opens a chain graph under the log.
    #[tokio::test]
    async fn a_log_configured_open_of_a_chain_graph_is_refused_before_any_write() {
        let dir = tempfile::tempdir().unwrap();
        let refusal = refusal_of_a_chain_graph(dir.path().to_str().unwrap()).await;
        assert!(
            refusal.contains("holds no entry at position"),
            "the missing log is the fence: {refusal}"
        );
        assert!(
            log_files(dir.path()).is_empty(),
            "the refusal wrote no entry"
        );
    }

    /// Rust test: no build writes the layout of one log a graph any more, so no
    /// case holds a root with an entry directly under the entries' prefix.
    #[tokio::test]
    async fn a_root_with_entries_of_one_log_a_graph_is_refused_by_that_layout_s_name() {
        let dir = tempfile::tempdir().unwrap();
        let entries = dir.path().join("__log/entries");
        std::fs::create_dir_all(&entries).unwrap();
        std::fs::write(entries.join(format!("{:020}", 2)), b"an entry").unwrap();
        let refusal = refusal_of_a_chain_graph(dir.path().to_str().unwrap()).await;
        assert!(
            refusal.contains("the layout of one log a graph"),
            "an entry directly under the entries' prefix names its layout: {refusal}"
        );
    }

    #[tokio::test]
    async fn a_graph_born_under_the_log_publishes_entries_and_reopens_from_them() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        assert_eq!(
            log_files(dir.path()),
            vec![PathBuf::from("__log/entries/main/00000000000000000002")],
            "the genesis is the log's first entry, one above the anchor's version"
        );
        let coordinator = ManifestCoordinator::open(uri).await.unwrap();
        assert_eq!(
            coordinator.version(),
            2,
            "an open reads the branch at its tail position"
        );
        let publisher = coordinator.publisher();
        let first = publisher
            .publish(&[], &HashMap::new(), Some(&intent("first")))
            .await
            .unwrap();
        assert_eq!(first.number, 3);
        assert_eq!(
            first.dataset.version().version,
            1,
            "a publication under the log writes no `__manifest` version"
        );
        let second = publisher
            .publish(&[], &HashMap::new(), Some(&intent("second")))
            .await
            .unwrap();
        assert_eq!(second.number, 4);
        assert_eq!(second.head.graph_commit_id, "second");
        assert_eq!(
            log_files(dir.path()),
            (2..=4)
                .map(|position| PathBuf::from(format!("__log/entries/main/{position:020}")))
                .collect::<Vec<_>>(),
            "one entry per publication after the genesis"
        );
        // forbidden-api-allow: the test reads the anchor's latest version through Lance alone, to see that no publication under the log advanced it
        let anchor = lance::Dataset::open(&format!("{uri}/__manifest"))
            .await
            .unwrap();
        assert_eq!(anchor.latest_version_id().await.unwrap(), 1);

        let mut reopened = ManifestCoordinator::open(uri).await.unwrap();
        assert_eq!(reopened.version(), 4, "a reopen folds the branch's entries");
        assert_eq!(
            reopened
                .known_state
                .graph_heads
                .get("main")
                .map(String::as_str),
            Some("second"),
            "the head is the newest entry's"
        );

        let earlier = ManifestCoordinator::snapshot_at(uri, None, 3)
            .await
            .unwrap();
        assert_eq!(
            earlier.version, 3,
            "a number resolves to its position's entry"
        );
        assert_eq!(
            earlier.graph_heads.get("main").map(String::as_str),
            Some("first")
        );

        reopened.create_branch("side", None).await.unwrap();
        let side = ManifestCoordinator::open_at_branch(uri, "side")
            .await
            .unwrap();
        assert!(
            side.known_state.graph_heads.is_empty(),
            "a fork that has not published has no exact head, as on the chain"
        );
        assert!(
            side.version() > second.number,
            "the branch opens at its own first entry, above its fork point's number: the branch at {}, its fork point at {}",
            side.version(),
            second.number
        );
        let mut third = intent("third");
        third.branch = Some("side".to_string());
        let on_side = side
            .publisher()
            .publish(&[], &HashMap::new(), Some(&third))
            .await
            .unwrap();
        assert_eq!(on_side.head.graph_commit_id, "third");
        assert_eq!(
            anchor.latest_version_id().await.unwrap(),
            2,
            "the branch row is the one chain write of main the create adds, as on the chain"
        );
        assert_eq!(
            on_side.dataset.version().version,
            side.dataset.version().version,
            "a branch's publication writes no `__manifest` version of its tree"
        );
        let side_again = ManifestCoordinator::open_at_branch(uri, "side")
            .await
            .unwrap();
        assert_eq!(side_again.version(), on_side.number);
        assert_eq!(
            side_again
                .known_state
                .graph_heads
                .get("side")
                .map(String::as_str),
            Some("third")
        );
        let main_again = ManifestCoordinator::open(uri).await.unwrap();
        assert_eq!(
            main_again
                .known_state
                .graph_heads
                .get("main")
                .map(String::as_str),
            Some("second"),
            "main's head is untouched by the branch"
        );
    }

    fn head_of(snapshot: &crate::Snapshot) -> Option<String> {
        snapshot.graph_heads.get("main").cloned()
    }

    /// `count` publications on main named `p1` to `p<count>` through one publisher.
    async fn publish_many(uri: &str, count: u64) -> Vec<crate::publisher::PublishOutcome> {
        let coordinator = ManifestCoordinator::open(uri).await.unwrap();
        let publisher = coordinator.publisher();
        let mut outcomes = Vec::new();
        for n in 1..=count {
            outcomes.push(
                publisher
                    .publish(&[], &HashMap::new(), Some(&intent(&format!("p{n}"))))
                    .await
                    .unwrap(),
            );
        }
        outcomes
    }

    /// Rust test: reads the anchor's versions and the log's objects, which no
    /// statement prints.
    #[tokio::test]
    async fn the_sixteenth_entry_carries_the_whole_row_set_and_its_checkpoint_follows_it() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        let outcomes = publish_many(uri, 20).await;
        let whole = outcomes
            .iter()
            .position(|outcome| outcome.dataset.version().version == 2)
            .expect("a publication answers with the checkpoint, the anchor's next version");
        assert_eq!(
            whole, 15,
            "the whole row set falls at the sixteenth entry since the genesis, p16"
        );
        let mark = outcomes[whole].number;
        assert_eq!(mark, whole as u64 + 3);
        assert!(
            outcomes[..whole]
                .iter()
                .all(|outcome| outcome.dataset.version().version == 1)
                && outcomes[whole..]
                    .iter()
                    .all(|outcome| outcome.dataset.version().version == 2),
            "the publication with the whole row set answers with its checkpoint, and every later one stands on it"
        );
        assert_eq!(outcomes[19].number, 22);
        // forbidden-api-allow: the test reads the anchor's versions through Lance alone, to see where the checkpoint landed
        let anchor = lance::Dataset::open(&format!("{uri}/__manifest"))
            .await
            .unwrap();
        assert_eq!(anchor.latest_version_id().await.unwrap(), 2);
        assert_eq!(
            (
                super::super::log::drained_through(&anchor),
                super::super::log::checkpoint_of(&anchor)
            ),
            (Some(mark), Some(mark)),
            "the checkpoint carries, under both keys, the position of the entry it copies"
        );
        assert_eq!(
            log_files(dir.path()),
            (2..=22)
                .map(|position| PathBuf::from(format!("__log/entries/main/{position:020}")))
                .collect::<Vec<_>>(),
            "the checkpoint has no entry of its own"
        );

        let reopened = ManifestCoordinator::open(uri).await.unwrap();
        let store = LogStore::open(uri, &reopened.control_session(), &LOG_PREFIX, "main")
            .await
            .unwrap();
        let entry = store.read_raw(mark).await.unwrap().unwrap();
        assert!(
            entry.is_snapshot() && !entry.pointer && entry.batch.num_rows() > 0,
            "the entry at {mark} is the commit and carries the rows itself"
        );
        assert_eq!(
            entry.base_version, 1,
            "it was created before the checkpoint, on the version the checkpoint replaced"
        );
        let next = store.read_raw(mark + 1).await.unwrap().unwrap();
        assert!(
            !next.is_snapshot() && next.batch.num_rows() < entry.batch.num_rows(),
            "the entry after it carries the rows its publication changed: {} of {}",
            next.batch.num_rows(),
            entry.batch.num_rows()
        );
        assert_eq!(reopened.version(), 22);
        assert_eq!(
            reopened
                .known_state
                .graph_heads
                .get("main")
                .map(String::as_str),
            Some("p20"),
            "the fold from that entry through the deltas after it reaches the head"
        );
        let checkpoint_head = format!("p{}", whole + 1);
        let at_checkpoint = ManifestCoordinator::snapshot_at(uri, None, mark)
            .await
            .unwrap();
        assert_eq!(
            head_of(&at_checkpoint).as_deref(),
            Some(checkpoint_head.as_str())
        );
        let checkpoint_rows = state::read_manifest_rows(&anchor).await.unwrap();
        assert_eq!(
            checkpoint_rows.head.graph_commit_id, checkpoint_head,
            "the checkpoint holds the rows the log holds at its mark, and no commit past it"
        );
        assert_eq!(
            checkpoint_rows.tables.len(),
            at_checkpoint.entries.len(),
            "the chain's version and the log's fold at the mark agree on the tables"
        );
        let before_checkpoint = ManifestCoordinator::snapshot_at(uri, None, 10)
            .await
            .unwrap();
        assert_eq!(
            head_of(&before_checkpoint).as_deref(),
            Some("p8"),
            "a position before the checkpoint still folds from the genesis snapshot"
        );
    }

    /// Publications up to the entry that carries the whole row set, then a
    /// fresh open: the checkpoint after that entry is no record of the log.
    /// Rust test: compares positions and counts the log's objects.
    #[tokio::test]
    async fn a_checkpoint_owes_the_log_no_entry() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let last = graph_at_its_first_checkpoint(uri).await;
        let anchor = crate::layout::open_manifest_dataset(uri, None)
            .await
            .unwrap();
        assert_eq!(
            super::super::log::drained_through(&anchor),
            Some(last),
            "the log's newest entry is the one the checkpoint copies"
        );
        let entries = log_files(dir.path()).len();

        let after = ManifestCoordinator::open(uri)
            .await
            .unwrap()
            .publisher()
            .publish(&[], &HashMap::new(), Some(&intent("after")))
            .await
            .unwrap();
        assert_eq!(
            after.number,
            last + 1,
            "a fresh open over the checkpoint appends its own entry alone"
        );
        assert_eq!(log_files(dir.path()).len(), entries + 1);
        assert_eq!(
            after.dataset.version().version,
            2,
            "and that entry stands on the checkpoint"
        );
    }

    /// A new graph under the log at `uri`, published on main until its first
    /// checkpoint lands: the position of the entry the checkpoint copies.
    async fn graph_at_its_first_checkpoint(uri: &str) -> u64 {
        log_graph(uri).await;
        let coordinator = ManifestCoordinator::open(uri).await.unwrap();
        let publisher = coordinator.publisher();
        for n in 1..=20 {
            let number = publisher
                .publish(&[], &HashMap::new(), Some(&intent(&format!("p{n}"))))
                .await
                .unwrap()
                .number;
            let anchor = crate::layout::open_manifest_dataset(uri, None)
                .await
                .unwrap();
            if anchor.version().version == 2 {
                return number;
            }
        }
        panic!("twenty publications on main landed no checkpoint");
    }

    /// The log of main at `uri` through a session that wrote none of it, so an
    /// entry read raw is the object the store holds; with the session's owner.
    async fn main_log_read_cold(uri: &str) -> (ManifestCoordinator, LogStore) {
        let reader = ManifestCoordinator::open(uri).await.unwrap();
        let store = LogStore::open(uri, &reader.control_session(), &LOG_PREFIX, "main")
            .await
            .unwrap();
        (reader, store)
    }

    /// Rust test: an entry's own rows are an object no statement prints.
    #[tokio::test]
    async fn a_reopened_branch_s_first_entry_past_the_whole_row_set_carries_changed_rows_alone() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let whole = graph_at_its_first_checkpoint(uri).await;
        let after = ManifestCoordinator::open(uri)
            .await
            .unwrap()
            .publisher()
            .publish(&[], &HashMap::new(), Some(&intent("after")))
            .await
            .unwrap();
        assert_eq!(after.number, whole + 1);
        let (_reader, store) = main_log_read_cold(uri).await;
        let set = store.read_raw(whole).await.unwrap().unwrap();
        let next = store.read_raw(whole + 1).await.unwrap().unwrap();
        assert!(
            !next.is_snapshot() && next.batch.num_rows() < set.batch.num_rows(),
            "a fresh open's entry past the whole row set carries the rows it changed: {} of {}",
            next.batch.num_rows(),
            set.batch.num_rows()
        );
    }

    /// The anchor's newest version copies an entry below the log's tail, as a
    /// checkpoint leaves it when it lands after later entries were created.
    /// Rust test: writes that version by hand and counts the log's objects.
    #[tokio::test]
    async fn a_checkpoint_of_an_earlier_entry_owes_the_log_no_entry() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let whole = graph_at_its_first_checkpoint(uri).await;
        let writer = ManifestCoordinator::open(uri).await.unwrap();
        let publisher = writer.publisher();
        let mut tail = whole;
        for n in 1..=3 {
            tail = publisher
                .publish(&[], &HashMap::new(), Some(&intent(&format!("q{n}"))))
                .await
                .unwrap()
                .number;
        }
        let anchor = crate::layout::open_manifest_dataset(uri, None)
            .await
            .unwrap();
        let (_reader, store) = main_log_read_cold(uri).await;
        let copied = store.read(whole).await.unwrap().unwrap();
        let mut rows = copied.rows().unwrap();
        rows.branch_rows = Arc::new(crate::BranchRows::decode(anchor.manifest()).unwrap());
        let keys = [
            crate::migrations::DRAINED_THROUGH_KEY,
            crate::migrations::CHECKPOINT_OF_KEY,
        ]
        .map(|key| (key.to_string(), whole.to_string()));
        let (late, _) = crate::commit::overwrite_with_metadata(anchor, &rows, None, &keys)
            .await
            .unwrap();
        let entries = log_files(dir.path()).len();

        let after = ManifestCoordinator::open(uri)
            .await
            .unwrap()
            .publisher()
            .publish(&[], &HashMap::new(), Some(&intent("after")))
            .await
            .unwrap();
        assert_eq!(
            after.number,
            tail + 1,
            "a fresh open over a copy of entry {whole} appends its own entry alone"
        );
        assert_eq!(log_files(dir.path()).len(), entries + 1);
        assert_eq!(
            after.dataset.version().version,
            late.version().version,
            "and that entry stands on the copy"
        );
    }

    /// The anchor's versions directory refuses a create while the entry with
    /// the whole row set is published: the publications land all the same.
    /// Rust test: a case's seams fail a commit, and the checkpoint is none.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_checkpoint_that_fails_fails_no_publication() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        log_graph(uri).await;
        publish_many(uri, 13).await;
        let versions = dir.path().join("__manifest/_versions");
        std::fs::set_permissions(&versions, std::fs::Permissions::from_mode(0o555)).unwrap();
        let refuses_creates = std::fs::write(versions.join("probe"), b"").is_err();
        let coordinator = ManifestCoordinator::open(uri).await.unwrap();
        let publisher = coordinator.publisher();
        let mut answers = Vec::new();
        for n in 14..=18 {
            answers.push(
                publisher
                    .publish(&[], &HashMap::new(), Some(&intent(&format!("p{n}"))))
                    .await,
            );
        }
        std::fs::set_permissions(&versions, std::fs::Permissions::from_mode(0o755)).unwrap();
        if !refuses_creates {
            return;
        }
        for answer in answers {
            let answer = answer.expect(
                "the entry is the commit: a checkpoint the directory refused fails nothing",
            );
            assert_eq!(
                answer.dataset.version().version,
                1,
                "with no checkpoint, a publication answers with the version its entry stands on"
            );
        }
        let anchor = crate::layout::open_manifest_dataset(uri, None)
            .await
            .unwrap();
        assert_eq!(
            anchor.version().version,
            1,
            "no checkpoint landed: the anchor is a snapshot behind"
        );
        let reopened = ManifestCoordinator::open(uri).await.unwrap();
        assert_eq!(
            reopened
                .known_state
                .graph_heads
                .get("main")
                .map(String::as_str),
            Some("p18"),
            "the log alone holds every commit"
        );

        let mut last = 0;
        for n in 19..=32 {
            last = publisher
                .publish(&[], &HashMap::new(), Some(&intent(&format!("p{n}"))))
                .await
                .expect("the session goes on publishing once the directory accepts creates")
                .number;
        }
        let anchor = crate::layout::open_manifest_dataset(uri, None)
            .await
            .unwrap();
        assert_eq!(
            (
                anchor.version().version,
                super::super::log::checkpoint_of(&anchor)
            ),
            (2, Some(last)),
            "the next entry that carries the whole row set is followed by its checkpoint"
        );
    }

    /// A version the chain's path wrote with a commit inside it and no entry,
    /// as a cold fragment's or a contract's leaves it when its entry is lost.
    #[tokio::test]
    async fn a_version_written_first_without_its_entry_is_the_head_and_is_repaired() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        publish_many(uri, 1).await;
        let anchor = crate::layout::open_manifest_dataset(uri, None)
            .await
            .unwrap();
        let mut rows = state::read_manifest_rows(&anchor).await.unwrap();
        rows.head.graph_commit_id = "orphan".to_string();
        rows.head.graph_manifest_version = 4;
        let (landed, _) = crate::commit::overwrite_with_metadata(
            anchor,
            &rows,
            None,
            &[(
                crate::migrations::DRAINED_THROUGH_KEY.to_string(),
                "3".to_string(),
            )],
        )
        .await
        .unwrap();
        assert_eq!(landed.version().version, 2);
        assert_eq!(
            log_files(dir.path()).len(),
            2,
            "the genesis and p1 alone; the version has no entry"
        );

        let reader = ManifestCoordinator::open(uri).await.unwrap();
        assert_eq!(
            reader
                .known_state
                .graph_heads
                .get("main")
                .map(String::as_str),
            Some("orphan"),
            "the version that folds the log through the tail is the head"
        );
        let next = reader
            .publisher()
            .publish(&[], &HashMap::new(), Some(&intent("after")))
            .await
            .unwrap();
        assert_eq!(
            next.number, 5,
            "the writer appended the missing pointer at 4 before its own entry"
        );
        assert_eq!(log_files(dir.path()).len(), 4);
        let again = ManifestCoordinator::open(uri).await.unwrap();
        assert_eq!(
            again
                .known_state
                .graph_heads
                .get("main")
                .map(String::as_str),
            Some("after")
        );
        assert_eq!(
            head_of(
                &ManifestCoordinator::snapshot_at(uri, None, 4)
                    .await
                    .unwrap()
            )
            .as_deref(),
            Some("orphan"),
            "the repaired pointer reads the version's rows"
        );
    }

    /// The same version written over a checkpoint: the checkpoint's own key
    /// does not ride onto it, so it is the head and is owed its pointer.
    /// Rust test: writes that version by hand, as the test above does.
    #[tokio::test]
    async fn a_version_written_over_a_checkpoint_without_its_entry_is_the_head_and_is_repaired() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let whole = graph_at_its_first_checkpoint(uri).await;
        let anchor = crate::layout::open_manifest_dataset(uri, None)
            .await
            .unwrap();
        assert_eq!(
            (
                anchor.version().version,
                super::super::log::checkpoint_of(&anchor)
            ),
            (2, Some(whole))
        );
        let mut rows = state::read_manifest_rows(&anchor).await.unwrap();
        rows.head.graph_commit_id = "orphan".to_string();
        rows.head.graph_manifest_version = whole + 1;
        let mark = [(
            crate::migrations::DRAINED_THROUGH_KEY.to_string(),
            whole.to_string(),
        )];
        let (landed, _) = crate::commit::overwrite_with_metadata(anchor, &rows, None, &mark)
            .await
            .unwrap();
        assert_eq!(
            (
                landed.version().version,
                super::super::log::checkpoint_of(&landed)
            ),
            (3, None),
            "a version written over a checkpoint drops the checkpoint's key"
        );
        let entries = log_files(dir.path()).len();

        let reader = ManifestCoordinator::open(uri).await.unwrap();
        assert_eq!(
            reader
                .known_state
                .graph_heads
                .get("main")
                .map(String::as_str),
            Some("orphan"),
            "the version over the checkpoint is the head"
        );
        let next = reader
            .publisher()
            .publish(&[], &HashMap::new(), Some(&intent("after")))
            .await
            .unwrap();
        assert_eq!(
            next.number,
            whole + 2,
            "the writer appended the missing pointer before its own entry"
        );
        assert_eq!(log_files(dir.path()).len(), entries + 2);
    }

    /// The native ref of the live branch `name`, as main's registration names it.
    fn native_of(coordinator: &ManifestCoordinator, name: &str) -> String {
        crate::BranchRows::decode(coordinator.main_manifest().manifest())
            .unwrap()
            .by_logical(name)
            .unwrap()
            .native
            .clone()
    }

    /// Rust test: reads the states a process holds of a log and the log's
    /// newest object, neither of which a statement prints.
    #[tokio::test]
    async fn a_deleted_branch_s_log_ends_in_its_tombstone_and_the_process_lets_go_of_it() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        publish_many(uri, 1).await;
        let mut main = ManifestCoordinator::open(uri).await.unwrap();
        main.create_branch("fix", None).await.unwrap();
        let native = native_of(&main, "fix");
        ManifestCoordinator::open_at_branch(uri, "fix")
            .await
            .unwrap()
            .publisher()
            .publish(&[], &HashMap::new(), Some(&on_fix("f1")))
            .await
            .unwrap();
        let (sessions, bytes) = states_held(uri, &native);
        assert!(
            sessions == 2 && bytes > 0,
            "the session that created the branch and the one that wrote it each hold a state \
             of its log: {sessions} states, {bytes} bytes"
        );
        main.delete_branch("fix").await.unwrap();
        assert_eq!(
            states_held(uri, &native),
            (0, 0),
            "the process that deleted the branch holds no state of its log"
        );
        let store = LogStore::open(uri, &main.control_session(), &LOG_PREFIX, &native)
            .await
            .unwrap();
        let last = store.newest_entry().await.unwrap().unwrap();
        assert!(
            last.ended && last.native_branch.as_deref() == Some(native.as_str()),
            "the newest entry {} of the deleted branch's log is its tombstone",
            last.position
        );
    }

    #[tokio::test]
    async fn cleanup_of_a_graph_under_the_log_is_refused_where_the_collector_opens_a_branch() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        let coordinator = ManifestCoordinator::open(uri).await.unwrap();
        let refused = ManifestCoordinator::collector_branch_under_control_gates(
            uri,
            None,
            &coordinator.control_session(),
        )
        .await
        .err()
        .expect("the collector reads the chain's versions, and the log has no retention");
        assert!(
            refused
                .to_string()
                .contains("waits for the graph log's retention"),
            "{refused}"
        );
    }

    /// A publication on main lands between a branch row's load and its put,
    /// from the row's own session and from another. The anchor's version did
    /// not move, so the row's version lands; its entry keeps the publication.
    #[tokio::test]
    async fn a_row_keeps_a_publication_that_landed_beside_it() {
        const NATIVE: &str = "feature.01JD0000000000000000000000";
        for same_session in [true, false] {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
            ManifestCoordinator::init(uri, &any_catalog())
                .await
                .unwrap();
            let coordinator = ManifestCoordinator::open(uri).await.unwrap();
            let session = coordinator.control_session();
            let first = crate::publisher::GraphNamespacePublisher::new_with_session(
                uri,
                None,
                Arc::clone(&session),
            );
            let store = Arc::new(SharedLogStore::new(uri, &session, &LOG_PREFIX));
            let commit = GraphLogCommit::new(uri, Arc::clone(&session), true, first.chain(), store);
            let rows = first.with_commit_point(Arc::new(commit));
            let other = ManifestCoordinator::open(uri).await.unwrap();
            let writer = match same_session {
                true => coordinator.publisher(),
                false => other.publisher(),
            };
            let row = crate::publisher::RowIntent::branch_row(
                "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string(),
                move |attempt| {
                    Ok(crate::BranchRow {
                        native: NATIVE.to_string(),
                        identifier: lance::dataset::refs::BranchIdentifier::new(
                            &lance::dataset::refs::BranchIdentifier::main(),
                            attempt.version,
                        ),
                        parent: "main".to_string(),
                        parent_version: attempt.version,
                        created_at: 1_763_600_000,
                        attempt_id: "01ARZ3NDEKTSV4RRFFQ69G5FAV".to_string(),
                    })
                },
            );

            let published = rows
                .publish_rows_interleaved(&row, async {
                    writer
                        .publish(&[], &HashMap::new(), Some(&intent("late")))
                        .await
                        .unwrap();
                })
                .await
                .unwrap();
            assert!(
                published.branch_rows.branch(NATIVE).is_some(),
                "same session {same_session}: the row landed"
            );
            let reopened = ManifestCoordinator::open(uri).await.unwrap();
            assert_eq!(
                reopened
                    .known_state
                    .graph_heads
                    .get("main")
                    .map(String::as_str),
                Some("late"),
                "same session {same_session}: the publication beside the row is main's head"
            );
        }
    }

    /// A version of `branch` with no entry over it, as a publication leaves it
    /// when its entry's create fails: the folded rows of `store`, its log, under
    /// the new head `commit`, stamped with the log's next position, which is returned.
    async fn version_without_its_entry(
        uri: &str,
        branch: Option<&str>,
        store: &LogStore,
        commit: &str,
    ) -> u64 {
        let anchor = crate::layout::open_manifest_dataset(uri, branch)
            .await
            .unwrap();
        let tail = store.tail_entry().await.unwrap().unwrap();
        let number = store
            .allocate_position(anchor.version().version + 1)
            .await
            .unwrap();
        let mut rows = tail.rows().unwrap();
        rows.branch_rows = Arc::new(crate::BranchRows::decode(anchor.manifest()).unwrap());
        rows.head.graph_commit_id = commit.to_string();
        rows.head.graph_manifest_version = number;
        crate::commit::overwrite_with_metadata(
            anchor,
            &rows,
            None,
            &[(
                crate::migrations::DRAINED_THROUGH_KEY.to_string(),
                tail.position.to_string(),
            )],
        )
        .await
        .unwrap();
        number
    }

    /// A new graph under the log at `uri`.
    async fn log_graph(uri: &str) {
        crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
    }

    /// A graph under the log with one publication on main and a branch `fix`.
    async fn graph_with_a_branch(uri: &str) -> ManifestCoordinator {
        log_graph(uri).await;
        publish_many(uri, 1).await;
        let mut main = ManifestCoordinator::open(uri).await.unwrap();
        main.create_branch("fix", None).await.unwrap();
        main
    }

    fn on_fix(graph_commit_id: &str) -> LineageIntent {
        LineageIntent {
            branch: Some("fix".to_string()),
            ..intent(graph_commit_id)
        }
    }

    /// A graph under the log with one publication on main through the
    /// publisher of the returned coordinator, which holds main's tail.
    async fn main_with_a_held_tail(
        uri: &str,
    ) -> (
        ManifestCoordinator,
        Arc<dyn crate::publisher::ManifestBatchPublisher>,
    ) {
        log_graph(uri).await;
        let main = ManifestCoordinator::open(uri).await.unwrap();
        let publisher = main.publisher();
        publisher
            .publish(&[], &HashMap::new(), Some(&intent("p1")))
            .await
            .unwrap();
        (main, publisher)
    }

    /// The session owes main an entry, and its next record of main comes
    /// through a publisher that holds the tail and so loads nothing.
    /// Rust test: asserts the position each entry took, which no statement prints.
    #[tokio::test]
    async fn an_owed_entry_is_appended_before_the_session_s_next_record_of_the_branch() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let (main, publisher) = main_with_a_held_tail(uri).await;
        let store = LogStore::open(uri, &main.control_session(), &LOG_PREFIX, "main")
            .await
            .unwrap();
        let number = version_without_its_entry(uri, None, &store, "owed").await;
        store.owe();

        let beside = publisher
            .publish(&[], &HashMap::new(), Some(&intent("beside")))
            .await
            .unwrap();
        assert_eq!(
            beside.number,
            number + 1,
            "the owed entry took the position its rows name, the session's next record the next"
        );
        assert_eq!(
            head_of(
                &ManifestCoordinator::snapshot_at(uri, None, number)
                    .await
                    .unwrap()
            )
            .as_deref(),
            Some("owed"),
            "main's commit is read at the number its rows carry"
        );
    }

    /// Another session's version names main's next number and has no entry; a
    /// publisher that holds main's tail creates its entry there: the commit.
    /// Rust test: no case's seams place that version beside a second session's tail.
    #[tokio::test]
    async fn an_entry_created_at_the_number_another_session_s_version_names_is_the_commit_there() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let (_holder, publisher) = main_with_a_held_tail(uri).await;
        let other = ManifestCoordinator::open(uri).await.unwrap();
        let store = LogStore::open(uri, &other.control_session(), &LOG_PREFIX, "main")
            .await
            .unwrap();
        let number = version_without_its_entry(uri, None, &store, "unrecorded").await;

        let beside = publisher
            .publish(&[], &HashMap::new(), Some(&intent("beside")))
            .await
            .unwrap();
        assert_eq!(beside.number, number);
        let after = ManifestCoordinator::open(uri)
            .await
            .unwrap()
            .publisher()
            .publish(&[], &HashMap::new(), Some(&intent("after")))
            .await
            .unwrap();
        assert_eq!(
            after.head.parent_commit_id.as_deref(),
            Some("beside"),
            "a later load records the version with no commit of its own, and main stays writable"
        );
        assert_eq!(
            head_of(
                &ManifestCoordinator::snapshot_at(uri, None, number)
                    .await
                    .unwrap()
            )
            .as_deref(),
            Some("beside"),
            "the entry is the commit at the number"
        );
    }

    /// A branch created from a named source whose session owes it an entry:
    /// the source's entry is appended first, at the number its rows name.
    /// Rust test: reads the source's log object at that number; a case sees rows alone.
    #[tokio::test]
    async fn a_fork_from_a_source_that_owes_an_entry_settles_the_source_first() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let main = graph_with_a_branch(uri).await;
        let session = main.control_session();
        let native = native_of(&main, "fix");
        let mut fix = ManifestCoordinator::open_at_branch_with_session(uri, "fix", &session)
            .await
            .unwrap();
        let fork_point = fix.version();
        let store = LogStore::open(uri, &session, &LOG_PREFIX, &native)
            .await
            .unwrap();
        let number = version_without_its_entry(uri, Some("fix"), &store, "owed").await;
        store.owe();

        fix.create_branch("child", None).await.unwrap();
        let other = ManifestCoordinator::open(uri).await.unwrap();
        let read = LogStore::open(uri, &other.control_session(), &LOG_PREFIX, &native)
            .await
            .unwrap();
        let settled = read.read_raw(number).await.unwrap();
        assert_eq!(
            settled.map(|entry| entry.head_commit_id).as_deref(),
            Some("owed"),
            "the source's log holds its owed entry at the number its rows name"
        );
        let child = ManifestCoordinator::open_at_branch(uri, "child")
            .await
            .unwrap();
        assert!(
            child.version() > fork_point,
            "the child opens at {}, above its fork point {fork_point}",
            child.version()
        );
    }

    /// A branch whose name holds `/` and a letter outside ASCII, on a local
    /// directory: its entries, its hint and a reopen from them.
    /// Rust test: counts the hint objects on disk, which no statement lists.
    #[tokio::test]
    async fn a_branch_named_with_a_slash_and_a_letter_outside_ascii_reopens_from_its_log() {
        const NAME: &str = "équipe/correctif";
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        log_graph(uri).await;
        let mut main = ManifestCoordinator::open(uri).await.unwrap();
        main.create_branch(NAME, None).await.unwrap();
        let publisher = ManifestCoordinator::open_at_branch(uri, NAME)
            .await
            .unwrap()
            .publisher();
        let mut last = 0;
        for n in 0..HINT_EVERY {
            last = publisher
                .publish(
                    &[],
                    &HashMap::new(),
                    Some(&on_branch(NAME, &format!("c{n}"))),
                )
                .await
                .unwrap()
                .number;
        }
        let hints: Vec<PathBuf> = log_files(dir.path())
            .into_iter()
            .filter(|path| path.starts_with("__log/hint"))
            .collect();
        assert_eq!(hints.len(), 1, "the branch's hint alone: {hints:?}");
        let reopened = ManifestCoordinator::open_at_branch(uri, NAME)
            .await
            .unwrap();
        assert_eq!(reopened.version(), last, "a reopen reads the branch's tail");
        assert_eq!(
            reopened
                .known_state
                .graph_heads
                .get(NAME)
                .map(String::as_str),
            Some(format!("c{}", HINT_EVERY - 1).as_str())
        );
    }

    async fn log_with_fault(uri: &str, fault: &ManifestRequestFault) -> ManifestCoordinator {
        log_graph(uri).await;
        open_with_fault(uri, fault).await
    }

    async fn open_with_fault(uri: &str, fault: &ManifestRequestFault) -> ManifestCoordinator {
        let session = file_session_with_fault(Some(fault.clone()));
        ManifestCoordinator::open_with_session(uri, &session)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn unresolved_branch_entries_report_the_create_and_read_back_failures() {
        // Main's registration and the new branch's start can take the same number.
        for branch in ["main", "fix"] {
            for (mode, cause) in [
                (ManifestFault::LandsAfterGiveUp, "request timed out"),
                (
                    ManifestFault::InFlightConflict,
                    "conditional request conflicts with pending create",
                ),
            ] {
                let dir = tempfile::tempdir().unwrap();
                let uri = dir.path().to_str().unwrap();
                log_graph(uri).await;
                publish_many(uri, 1).await;
                let before = ManifestCoordinator::open(uri).await.unwrap();
                let position = before.version() + 1;
                let fault = ManifestRequestFault::new(mode).at_log_entry(branch, position);
                let mut graph = open_with_fault(uri, &fault).await;
                let error = graph.create_branch("fix", None).await.unwrap_err();
                assert_eq!(
                    error.completion_evidence(),
                    Some(super::CompletionEvidence::Uncertain)
                );
                let message = error.to_string();
                assert!(message.contains(cause), "{message}");
                assert!(
                    message.contains(&format!("log entry {position} has no visible winner")),
                    "{message}"
                );

                // Check the log directly because branch checkout stops at the missing ref.
                drop(graph);
                let native = match branch {
                    "main" => None,
                    _ => Some(native_of(
                        &ManifestCoordinator::open(uri).await.unwrap(),
                        branch,
                    )),
                };
                let store = LogStore::open(
                    uri,
                    &before.control_session(),
                    &LOG_PREFIX,
                    &branch_key(native.as_deref()),
                )
                .await
                .unwrap();
                assert!(store.read_raw(position).await.unwrap().is_none());
                assert!(fault.land().await);
                let entry = store
                    .read_raw(position)
                    .await
                    .unwrap()
                    .expect("the held create landed at the attempted position");
                assert_eq!(entry.head_commit_id, before.head().graph_commit_id);
                assert_eq!(entry.native_branch, native);

                let main = ManifestCoordinator::open(uri).await.unwrap();
                assert_eq!(main.head(), before.head());
                assert_eq!(main.version(), before.version() + 1);
                let fix = ManifestCoordinator::open_at_branch(uri, "fix").await;
                assert!(
                    matches!(fix, Err(super::OmniError::BranchNotReady { branch }) if branch == "fix"),
                    "{mode:?} at {position}"
                );
            }
        }
    }

    /// Only the object-store boundary can hide a successful copy from the
    /// publisher. Check its reply and the authority a fresh session sees.
    #[tokio::test]
    async fn recognizes_its_create_after_a_client_retry() {
        for mode in [
            ManifestFault::AppliedBeforeConflict,
            ManifestFault::LostAcknowledgement,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let uri = dir.path().to_str().unwrap();
            let fault = ManifestRequestFault::new(mode);
            let graph = log_with_fault(uri, &fault).await;
            let intent = intent("landed");
            let result = graph
                .publisher()
                .publish(&[], &HashMap::new(), Some(&intent))
                .await;
            assert!(fault.fired.load(std::sync::atomic::Ordering::SeqCst));
            let reopened = ManifestCoordinator::open(uri).await.unwrap();
            assert_eq!(reopened.version(), graph.version() + 1);
            assert_eq!(reopened.head().graph_commit_id, intent.graph_commit_id);
            assert_eq!(result.unwrap().number, reopened.version());
        }
    }

    #[tokio::test]
    async fn conflict_with_a_pending_create_preserves_its_identity() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let fault = ManifestRequestFault::new(ManifestFault::InFlightConflict);
        let graph = log_with_fault(uri, &fault).await;
        let error = graph
            .publisher()
            .publish(&[], &HashMap::new(), Some(&intent("pending")))
            .await
            .expect_err("the position has no observable winner");
        assert!(fault.land().await);
        let reopened = ManifestCoordinator::open(uri).await.unwrap();
        assert_eq!(reopened.version(), graph.version() + 1);
        assert!(error.is_manifest_publish_in_doubt(), "{error:?}");
        assert_eq!(
            error.publication_id(),
            Some(reopened.head().graph_commit_id.as_str())
        );
    }

    #[tokio::test]
    async fn unsettled_claim_names_the_attempt_even_though_the_head_did_not_change() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let fault = ManifestRequestFault::new(ManifestFault::InFlightConflict);
        let mut graph = log_with_fault(uri, &fault).await;
        let error = graph.claim_writer_epoch().await.unwrap_err();
        assert!(fault.land().await);
        let reopened = ManifestCoordinator::open(uri).await.unwrap();
        assert_eq!(reopened.head(), graph.head());
        assert_eq!(reopened.version(), graph.version() + 1);
        let store = LogStore::open(uri, &reopened.control_session(), &LOG_PREFIX, "main")
            .await
            .unwrap();
        let entry = store.read(reopened.version()).await.unwrap().unwrap();
        let epoch = entry.rows().unwrap().writer_epoch.unwrap();
        assert!(error.is_manifest_publish_in_doubt(), "{error:?}");
        assert_eq!(error.publication_id(), Some(epoch.attempt_id.as_str()));
    }

    #[tokio::test]
    async fn read_back_checks_the_object_even_with_the_same_head_in_cache() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let graph = graph_with_a_branch(uri).await;
        let position = graph.version();
        let store = LogStore::open(uri, &graph.control_session(), &LOG_PREFIX, "main")
            .await
            .unwrap();
        let mut other = store.read(position).await.unwrap().unwrap();
        other.base_version += 1;
        let sent = other.encode().unwrap();
        assert!(!store.read_back(&sent).await.unwrap());

        // Leave the folded winner cached and put a real entry under the wrong name.
        let entries = dir.path().join("__log/entries/main");
        std::fs::copy(
            entries.join(format!("{:020}", position - 1)),
            entries.join(format!("{position:020}")),
        )
        .unwrap();
        let error = store.read_back(&sent).await.unwrap_err();
        assert!(error.to_string().contains("declares position"), "{error}");

        // The branch's start has the same position and inherited head as the registration.
        let native = native_of(&graph, "fix");
        let name = format!("{position:020}");
        std::fs::copy(
            dir.path().join("__log/entries").join(native).join(&name),
            entries.join(name),
        )
        .unwrap();
        let error = store.read_back(&sent).await.unwrap_err();
        assert!(error.to_string().contains("declares branch"), "{error}");
    }

    /// A create the directory refuses, over a position whose object cannot be
    /// decoded: neither the put nor its read-back says whether it landed.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_unanswered_create_whose_read_back_fails_answers_in_doubt() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        log_graph(uri).await;
        let coordinator = ManifestCoordinator::open(uri).await.unwrap();
        let publisher = coordinator.publisher();
        let first = publisher
            .publish(&[], &HashMap::new(), Some(&intent("p1")))
            .await
            .unwrap();
        let entries = dir.path().join("__log/entries/main");
        let next = entries.join(format!("{:020}", first.number + 1));
        std::fs::write(next, b"not an entry").unwrap();
        std::fs::set_permissions(&entries, std::fs::Permissions::from_mode(0o555)).unwrap();
        let refuses_creates = std::fs::write(entries.join("probe"), b"").is_err();
        let answer = match refuses_creates {
            true => Some(
                publisher
                    .publish(&[], &HashMap::new(), Some(&intent("p2")))
                    .await,
            ),
            false => None,
        };
        std::fs::set_permissions(&entries, std::fs::Permissions::from_mode(0o755)).unwrap();
        let Some(answer) = answer else {
            return;
        };
        let err = answer.expect_err("the directory refused the entry's create");
        assert!(err.to_string().contains("outcome is in doubt"), "{err}");
    }

    /// Publications of two branches in turn: each branch counts its own.
    /// Rust test: compares the numbers the entries took, which no statement prints.
    #[tokio::test]
    async fn two_branches_each_create_an_entry_at_one_number() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let main = graph_with_a_branch(uri).await;
        let fix =
            ManifestCoordinator::open_at_branch_with_session(uri, "fix", &main.control_session())
                .await
                .unwrap();
        let (main_publisher, fix_publisher) = (main.publisher(), fix.publisher());
        let (mut on_main, mut on_fix_branch) = (Vec::new(), Vec::new());
        for round in 0..3 {
            let landed = main_publisher
                .publish(&[], &HashMap::new(), Some(&intent(&format!("m{round}"))))
                .await
                .unwrap();
            on_main.push(landed.number);
            let landed = fix_publisher
                .publish(&[], &HashMap::new(), Some(&on_fix(&format!("f{round}"))))
                .await
                .unwrap();
            on_fix_branch.push(landed.number);
        }
        assert_eq!(
            on_main,
            vec![on_main[0], on_main[0] + 1, on_main[0] + 2],
            "a commit of another branch takes none of main's numbers"
        );
        assert_eq!(
            on_fix_branch,
            vec![on_fix_branch[0], on_fix_branch[0] + 1, on_fix_branch[0] + 2],
            "a commit of main takes none of the branch's numbers"
        );
        assert!(
            on_main.iter().any(|number| on_fix_branch.contains(number)),
            "two branches each hold an entry at one number: main at {on_main:?}, the branch at {on_fix_branch:?}"
        );
    }

    fn on_branch(branch: &str, graph_commit_id: &str) -> LineageIntent {
        LineageIntent {
            branch: Some(branch.to_string()),
            ..intent(graph_commit_id)
        }
    }

    /// One publication on main, then the branches `a`, `b` and `c` created
    /// from it in a row: each create moves main's number and not its commit.
    async fn three_branches_of_a_still_main(uri: &str) -> (ManifestCoordinator, u64) {
        log_graph(uri).await;
        publish_many(uri, 1).await;
        let mut main = ManifestCoordinator::open(uri).await.unwrap();
        let mut fork_point = 0;
        for name in ["a", "b", "c"] {
            fork_point = main.version();
            main.create_branch(name, None).await.unwrap();
        }
        (main, fork_point)
    }

    /// Rust test: compares a branch's first number with its fork point's,
    /// numbers no statement prints.
    #[tokio::test]
    async fn a_branch_s_first_number_is_above_its_fork_point_s() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let (_main, fork_point) = three_branches_of_a_still_main(uri).await;
        let c = ManifestCoordinator::open_at_branch(uri, "c").await.unwrap();
        assert_eq!(
            c.version(),
            fork_point + 1,
            "the third branch's first number is its fork point's plus one"
        );
        let own = c
            .publisher()
            .publish(&[], &HashMap::new(), Some(&on_branch("c", "c1")))
            .await
            .unwrap();
        assert_eq!(own.number, fork_point + 2);
        let at_fork = ManifestCoordinator::snapshot_at(uri, Some("c"), fork_point)
            .await
            .unwrap();
        assert_eq!(
            head_of(&at_fork).as_deref(),
            Some("p1"),
            "a number at the fork point is the source's, read through the branch"
        );
    }

    /// Rust test: a branch's details are the catalog's listing, which no
    /// statement of the case format reaches.
    #[tokio::test]
    async fn the_details_of_a_written_branch_name_the_commit_it_started_from() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let (main, _) = three_branches_of_a_still_main(uri).await;
        let c = ManifestCoordinator::open_at_branch(uri, "c").await.unwrap();
        let publisher = c.publisher();
        for commit in ["c1", "c2"] {
            publisher
                .publish(&[], &HashMap::new(), Some(&on_branch("c", commit)))
                .await
                .unwrap();
        }
        let mut c = ManifestCoordinator::open_at_branch(uri, "c").await.unwrap();
        c.create_branch("d", None).await.unwrap();
        ManifestCoordinator::open_at_branch(uri, "d")
            .await
            .unwrap()
            .publisher()
            .publish(&[], &HashMap::new(), Some(&on_branch("d", "d1")))
            .await
            .unwrap();
        let listing = crate::branch_detail::list_graph_branches_detailed(
            uri,
            &main.control_session(),
            &mut |_| true,
        )
        .await
        .unwrap();
        let started_from = |name: &str| {
            listing
                .details
                .iter()
                .find(|detail| detail.name == name)
                .and_then(|detail| detail.from_commit_id.clone())
        };
        assert_eq!(
            started_from("c").as_deref(),
            Some("p1"),
            "a written child of main started from main's commit"
        );
        assert_eq!(
            started_from("d").as_deref(),
            Some("c2"),
            "a written child of a named branch started from that branch's commit"
        );
    }
}
