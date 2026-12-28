//! The graph log as the catalog's commit point: the second implementation of
//! the first writer's [`CommitPoint`], selected for the graphs of a process
//! told the log. A publication's rows are built by the first writer as on the chain;
//! where the chain would write the next `__manifest` version, the log creates
//! the entry at the next position under `__log/entries/`, the one put-if-absent
//! that arbitrates and names the commit (RFC "Graph writes through one log").
//! A publication that still writes a `__manifest` version (a cold fragment, a
//! schema contract, a branch row, a checkpoint) appends its entry after that
//! version, the entry standing on it, so the log is complete and no reader
//! opens "latest". For such a record the version is the commit: it crosses the
//! publish seams, the entry over it crosses none, and a version left with no
//! entry is owed one, appended by the session's next load or freshness probe
//! of the branch and before any other record of the session commits. A
//! publication's rows name its number, so its entry is created at exactly
//! that position: every record of a process commits under the log's one gate,
//! which a version-first publication holds from the check of its number to
//! its entry, and an entry that cannot take the position its version names is
//! refused. The branch's owner holds its tail, the rows and the anchor they
//! stand on, so its next publication loads nothing.

use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use async_trait::async_trait;
use lance::Dataset;

use super::log::{
    Entry, LogStore, LogTail, SNAPSHOT_EVERY, SharedLogStore, delta_of, drained_through,
    rows_over_landed,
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

/// A create that found its position taken learns the newest entry and tries
/// the next position while another branch's entry took it, this many times;
/// an entry of its own branch makes the record's rows stale, and it is lost.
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
    /// The native ref is the one given at birth, whatever dataset an append
    /// stands on: a branch's first entry stands on its source's anchor.
    fixed_native: bool,
    /// The graph's log store, shared with the reader selected beside this
    /// commit point and with the commit points it hands out.
    store: Arc<SharedLogStore>,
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
            fixed_native: false,
            store,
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
    /// over this one's store.
    fn of_new_branch(&self, native: &str) -> Self {
        Self {
            native: Mutex::new(Some(Some(native.to_string()))),
            fixed_native: true,
            ..Self::of_native_over(
                &self.root_uri,
                &self.session,
                Some(native),
                Arc::clone(&self.store),
            )
        }
    }

    async fn store(&self) -> Result<&Arc<LogStore>> {
        self.store.get_or_open().await
    }

    fn native(&self) -> Option<Option<String>> {
        self.native
            .lock()
            .expect("log native lock poisoned")
            .clone()
    }

    /// Learn the branch's native ref from a dataset of it.
    fn learn_native(&self, dataset: &Dataset) -> Option<String> {
        if self.fixed_native {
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
    fn shape(
        &self,
        store: &LogStore,
        native: Option<&str>,
        full: &RecordBatch,
        position: u64,
    ) -> Result<Shape> {
        let tail = store.held_tail(native);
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

    /// The entry for `rows` standing on `dataset`'s version: at `position`,
    /// where a taken position ends it, else at the next free one; `pointer`
    /// writes no rows, `dataset`'s version being the checkpoint holding them.
    async fn append_over(
        &self,
        dataset: &Dataset,
        main: Option<&Dataset>,
        rows: &ManifestRows,
        position: Option<u64>,
        create: Create<'_>,
        pointer: bool,
    ) -> Result<Option<u64>> {
        let store = self.store().await?;
        let native = self.learn_native(dataset);
        let batch = log_entry_batch(dataset, rows)?;
        let epoch = WriterEpochRow::resolved(rows.writer_epoch.as_ref(), native.as_deref());
        self.refuse_moved_epoch(store, native.as_deref(), epoch)
            .await?;
        let branch_tail = store.known_tail(native.as_deref());
        let named = position.is_some();
        let mut attempts = 0;
        loop {
            let position = match position {
                Some(position) => position,
                None => {
                    store
                        .allocate_position(dataset.version().version + 1)
                        .await?
                }
            };
            let shape = match pointer {
                true => self.pointer_shape(store, native.as_deref(), &batch, position),
                false => self.shape(store, native.as_deref(), &batch, position)?,
            };
            let entry = Entry {
                position,
                base_version: dataset.version().version,
                base_branch: dataset.manifest().branch.clone(),
                pointer,
                ended: rows.branch_rows.tombstone().is_some(),
                epoch,
                native_branch: native.clone(),
                head_commit_id: rows.head.graph_commit_id.clone(),
                previous: store.known_tail(native.as_deref()).unwrap_or(0),
                branches: store.branches_after(native.as_deref(), position),
                snapshot: shape.snapshot,
                since: shape.since,
                covered: shape.covered,
                after: shape.after,
                origin: store.origin().unwrap_or(position),
                removed: shape.removed,
                folded: shape.since == 0 && !pointer,
                batch: shape.batch,
            };
            if self.append(store, &entry, &batch, create).await? {
                store.set_tail(
                    native.as_deref(),
                    Some(LogTail {
                        position,
                        base_version: dataset.version().version,
                        batch,
                        snapshot: entry.snapshot,
                        since: entry.since,
                        covered: entry.covered,
                        after: entry.after,
                        epoch,
                    }),
                );
                self.hold(dataset, main);
                return Ok(Some(position));
            }
            if named
                || attempts >= CONTROL_ATTEMPTS
                || store.known_tail(native.as_deref()) != branch_tail
            {
                return Ok(None);
            }
            attempts += 1;
        }
    }

    /// Whether `version` is the fold of `native`'s log, its drained-through key
    /// the branch's newest position: an entry over it is a pointer, and over any
    /// other version (a fork's source past its checkpoint) carries its rows.
    async fn stands_on(&self, version: &Dataset, native: Option<&str>) -> Result<bool> {
        let Some(through) = drained_through(version) else {
            return Ok(false);
        };
        Ok(self.store().await?.known_tail(native) == Some(through))
    }

    /// The entry over `landed`, a `__manifest` version written through the
    /// chain with `rows` (a checkpoint, a cold fragment, a contract, a branch
    /// row, a genesis): the position it took, `at` when the rows name one.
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

    /// Note that `native`'s anchor may hold a version with no entry over it
    /// and let go of the branch, so this session's next load or freshness
    /// probe of it reads the anchor and appends the entry.
    fn owe(&self, store: &LogStore, native: Option<&str>) {
        store.owe(native);
        store.set_tail(native, None);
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
        if store.get_or_open().await?.owes(native) {
            Self::of_native_over(root_uri, session, native, Arc::clone(store))
                .load()
                .await?;
        }
        Ok(())
    }

    /// The shape of a pointer entry: a fold base with no rows of its own.
    fn pointer_shape(
        &self,
        store: &LogStore,
        native: Option<&str>,
        full: &RecordBatch,
        position: u64,
    ) -> Shape {
        let (covered, after) = store
            .held_tail(native)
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
    async fn refuse_moved_epoch(
        &self,
        store: &LogStore,
        native: Option<&str>,
        epoch: u64,
    ) -> Result<()> {
        let newest = match store.held_tail(native) {
            Some(tail) => Some(tail.epoch),
            None => match store.known_tail(native) {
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
        let tail = self.store.get()?.held_tail(native.as_deref())?;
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
        let store = self.store().await?;
        let Some(mut entry) = store.tail_entry(native.as_deref()).await? else {
            return Ok(opened);
        };
        let gate = match opened.dataset.version().version > entry.base_version && !gated {
            true => Some(store.gate().await),
            false => None,
        };
        if gate.is_some() {
            match store.tail_entry(native.as_deref()).await? {
                Some(newest) => entry = newest,
                None => return Ok(opened),
            }
        }
        if opened.dataset.version().version > entry.base_version {
            let checkpoint = drained_through(&opened.dataset) == Some(entry.position);
            let mut rows = match checkpoint {
                true => opened.rows,
                false => rows_over_landed(entry.rows()?, opened.rows),
            };
            rows.branch_rows = Arc::new(crate::BranchRows::decode(opened.dataset.manifest())?);
            let owed = |err: OmniError| {
                OmniError::manifest_row_level_cas_contention(format!(
                    "the log entry owed over `__manifest` version {} was not appended: {err}",
                    opened.dataset.version().version
                ))
            };
            let named = (rows.head.graph_commit_id != entry.head_commit_id)
                .then_some(rows.head.graph_manifest_version);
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
                        checkpoint,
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
        store.set_tail(
            native.as_deref(),
            Some(LogTail {
                position: entry.position,
                base_version: entry.base_version,
                batch: entry.batch.clone(),
                snapshot: entry.snapshot,
                since: entry.since,
                covered: entry.covered,
                after: entry.after,
                epoch: entry.epoch,
            }),
        );
        self.hold(&dataset, opened.main.as_ref());
        Ok(LoadedPublishState {
            dataset,
            rows,
            main: opened.main,
            number: entry.position,
        })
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

    /// Append the entries this session owes before a record takes a position,
    /// so a version with no entry yet keeps the number its rows name.
    async fn settle_owed_entries(&self, store: &LogStore) -> Result<()> {
        for native in store.owed() {
            store.clear_owed(native.as_deref());
            let owing = Self::of_native_over(
                &self.root_uri,
                &self.session,
                native.as_deref(),
                Arc::clone(&self.store),
            );
            let settled = match owing.chain.open_publish_state().await {
                Ok(opened) => owing.adopt(opened, true).await.map(drop),
                Err(err) => Err(err),
            };
            if let Err(err) = settled {
                store.owe(native.as_deref());
                return Err(err.before_effect());
            }
        }
        Ok(())
    }

    /// A publication: its entry over the anchor, or a `__manifest` version
    /// first where it writes a cold fragment, a contract or a checkpoint.
    async fn publication(&self, publication: &Publication<'_>) -> Result<Committed> {
        let &Publication {
            dataset,
            next,
            number,
            cold,
            seen_contract,
            ..
        } = publication;
        let store = self.store().await?;
        let native = self.learn_native(dataset);
        let checkpoint_due = store
            .held_tail(native.as_deref())
            .is_some_and(|tail| tail.since + 1 >= SNAPSHOT_EVERY);
        if cold.is_some() || seen_contract || checkpoint_due {
            if !Self::number_is_free(store, dataset, number).await? {
                self.forget();
                return Ok(Committed::Lost);
            }
            let metadata: Vec<(String, String)> = store
                .known_tail(native.as_deref())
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
                        self.owe(store, native.as_deref());
                    }
                    return Err(err);
                }
            };
            return match self.record_version(&landed, next, Some(number)).await {
                Ok(number) => Ok(Committed::at(landed, number)),
                Err(err) => {
                    self.owe(store, native.as_deref());
                    Err(err.with_completion_evidence(CompletionEvidence::Uncertain))
                }
            };
        }
        let main = self
            .held
            .lock()
            .expect("log held lock poisoned")
            .as_ref()
            .and_then(|held| held.main.clone());
        match self
            .append_over(
                dataset,
                main.as_ref(),
                next,
                Some(number),
                Create::Publication,
                false,
            )
            .await?
        {
            Some(_) => Ok(Committed::at(dataset.clone(), number)),
            None => Ok(Committed::Lost),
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
        let store = self.store().await?;
        let main = self
            .held
            .lock()
            .expect("log held lock poisoned")
            .as_ref()
            .and_then(|held| held.main.clone());
        for attempt in 0..=CONTROL_ATTEMPTS {
            let newest = match (attempt, store.held_tail(native.as_deref())) {
                (0, Some(tail)) => Some(state::rows_of_batch(&tail.batch)?),
                _ => match store.tail_entry(native.as_deref()).await? {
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
        let store = self.store().await?;
        let native = dataset.manifest().branch.clone();
        let landed = match self.chain.write_row(intent, dataset, rows, entries).await {
            Ok(landed) => landed,
            Err(err) => {
                if !published_nothing(&err) {
                    self.owe(store, native.as_deref());
                }
                return Err(err);
            }
        };
        rows.branch_rows = match crate::BranchRows::decode(landed.manifest()) {
            Ok(decoded) => Arc::new(decoded),
            Err(err) => {
                self.owe(store, native.as_deref());
                return Err(err.with_completion_evidence(CompletionEvidence::Uncertain));
            }
        };
        match self.record_row(&landed, rows).await {
            Ok(number) => Ok(Committed::at(landed, number)),
            Err(err) => {
                self.owe(store, native.as_deref());
                Err(err.with_completion_evidence(CompletionEvidence::Uncertain))
            }
        }
    }

    /// A branch's start: the fork point's rows as the first entry of
    /// `native`, standing on `source`, before the branch's ref exists.
    async fn branch_start(
        &self,
        source: &Dataset,
        native: &str,
        rows: ForkRows<'_>,
    ) -> Result<Committed> {
        let rows = rows().await?;
        let pointer = self
            .stands_on(source, self.learn_native(source).as_deref())
            .await?;
        let number = self
            .of_new_branch(native)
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
        self.store()
            .await?
            .clear_owed(self.native().flatten().as_deref());
        Ok(adopted)
    }

    async fn allocate(&self, floor: u64) -> Result<u64> {
        self.store().await?.allocate_position(floor).await
    }

    async fn commit(&self, record: Record<'_>) -> Result<Committed> {
        let store = self.store().await?;
        let _gate = store.gate().await;
        self.settle_owed_entries(store).await?;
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
                rows,
            } => self.branch_start(source, native, rows).await,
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
        newest_incarnation(self.store().await?, dataset, active_branch, main).await
    }

    async fn head_at(
        &self,
        dataset: &Dataset,
        native: Option<&str>,
        number: u64,
    ) -> Result<GraphLineageRow> {
        match self.store().await?.entry_at(number).await? {
            Some(entry) => Ok(entry.rows()?.head),
            None => crate::chain_commit::head_at(dataset, native, number).await,
        }
    }

    fn forget(&self) {
        if let (Some(store), Some(native)) = (self.store.get(), self.native()) {
            store.set_tail(native.as_deref(), None);
        }
        *self.held.lock().expect("log held lock poisoned") = None;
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
            fixed_native: self.fixed_native,
            store: Arc::clone(&self.store),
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

    use super::super::log::{LogStore, SharedLogStore};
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

    #[tokio::test]
    async fn a_log_configured_open_of_a_chain_graph_is_refused_before_any_write() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
        let refusal = ManifestCoordinator::open(uri)
            .await
            .err()
            .expect("a log-configured binary refuses a chain graph")
            .to_string();
        assert!(
            refusal.contains("holds no entry at position"),
            "the missing log is the fence: {refusal}"
        );
        assert!(
            log_files(dir.path()).is_empty(),
            "the refusal wrote no entry"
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
            vec![PathBuf::from("__log/entries/00000000000000000002")],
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
                .map(|position| PathBuf::from(format!("__log/entries/{position:020}")))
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
            side.version() > reopened.version(),
            "the branch opens at its own first entry, above main's tail"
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

    #[tokio::test]
    async fn the_sixteenth_entry_is_a_manifest_version_with_a_pointer_entry_over_it() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        let outcomes = publish_many(uri, 20).await;
        let checkpoint = outcomes
            .iter()
            .position(|outcome| outcome.dataset.version().version == 2)
            .expect("one publication of twenty lands as the anchor's next version");
        assert!(
            checkpoint == 15 || checkpoint == 16,
            "the checkpoint falls at the sixteenth entry since the base, p{}",
            checkpoint + 1
        );
        let pointer = outcomes[checkpoint].number;
        assert_eq!(pointer, checkpoint as u64 + 3);
        assert!(
            outcomes[..checkpoint]
                .iter()
                .all(|outcome| outcome.dataset.version().version == 1)
                && outcomes[checkpoint + 1..].iter().all(|outcome| outcome
                    .dataset
                    .version()
                    .version
                    == 2),
            "every other publication writes no `__manifest` version and stands on the checkpoint after it"
        );
        assert_eq!(outcomes[19].number, 22);
        // forbidden-api-allow: the test reads the anchor's versions through Lance alone, to see where the checkpoint landed
        let anchor = lance::Dataset::open(&format!("{uri}/__manifest"))
            .await
            .unwrap();
        assert_eq!(anchor.latest_version_id().await.unwrap(), 2);
        assert_eq!(
            super::super::log::drained_through(&anchor),
            Some(pointer - 1),
            "the checkpoint names the position it folds the log through"
        );
        assert_eq!(
            log_files(dir.path()),
            (2..=22)
                .map(|position| PathBuf::from(format!("__log/entries/{position:020}")))
                .collect::<Vec<_>>(),
        );

        let reopened = ManifestCoordinator::open(uri).await.unwrap();
        assert_eq!(reopened.version(), 22);
        assert_eq!(
            reopened
                .known_state
                .graph_heads
                .get("main")
                .map(String::as_str),
            Some("p20"),
            "the fold from the pointer through the deltas after it reaches the head"
        );
        let checkpoint_head = format!("p{}", checkpoint + 1);
        let at_checkpoint = ManifestCoordinator::snapshot_at(uri, None, pointer)
            .await
            .unwrap();
        assert_eq!(
            head_of(&at_checkpoint).as_deref(),
            Some(checkpoint_head.as_str())
        );
        let checkpoint_rows = state::read_manifest_rows(&anchor).await.unwrap();
        assert_eq!(
            checkpoint_rows.head.graph_commit_id, checkpoint_head,
            "the version the pointer stands on holds the fold's rows"
        );
        assert_eq!(
            checkpoint_rows.tables.len(),
            at_checkpoint.entries.len(),
            "the chain's version and the log's fold at the pointer agree on the tables"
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

    #[tokio::test]
    async fn a_checkpoint_version_without_its_pointer_entry_is_the_head_and_is_repaired() {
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
            "the genesis and p1 alone; the checkpoint has no entry"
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
            "the repaired pointer reads the checkpoint's rows"
        );
    }

    #[tokio::test]
    async fn a_deleted_branch_leaves_the_log_map() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        crate::catalog_format::configure(uri, crate::catalog_format::CatalogFormat::Log);
        ManifestCoordinator::init(uri, &any_catalog())
            .await
            .unwrap();
        publish_many(uri, 1).await;
        let mut coordinator = ManifestCoordinator::open(uri).await.unwrap();
        coordinator.create_branch("fix", None).await.unwrap();
        let store = LogStore::open(uri, &coordinator.control_session(), &LOG_PREFIX)
            .await
            .unwrap();
        let with_fix = store.newest_entry().await.unwrap().unwrap();
        assert_eq!(
            with_fix.branches.len(),
            2,
            "main and the fork: {:?}",
            with_fix.branches
        );
        coordinator.delete_branch("fix").await.unwrap();
        let store = LogStore::open(uri, &coordinator.control_session(), &LOG_PREFIX)
            .await
            .unwrap();
        let after = store.newest_entry().await.unwrap().unwrap();
        let tombstone = store.read_raw(after.position - 1).await.unwrap().unwrap();
        assert!(
            tombstone.ended && tombstone.native_branch.is_some(),
            "the tombstone entry {} on {:?} ends its branch",
            tombstone.position,
            tombstone.native_branch
        );
        assert_eq!(
            after.branches.len(),
            2,
            "the deleted branch keeps its key, so a read at its commits still resolves: {:?}",
            after.branches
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

    /// A version of main with no entry over it, as a publication leaves it
    /// when its entry's create fails: main's folded rows under the new head
    /// `commit`, stamped with the log's next position, which is returned.
    async fn version_without_its_entry(uri: &str, store: &LogStore, commit: &str) -> u64 {
        let anchor = crate::layout::open_manifest_dataset(uri, None)
            .await
            .unwrap();
        let tail = store.tail_entry(None).await.unwrap().unwrap();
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

    #[tokio::test]
    async fn an_entry_owed_to_one_branch_is_appended_before_another_branch_s_record() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let main = graph_with_a_branch(uri).await;
        let session = main.control_session();
        let store = LogStore::open(uri, &session, &LOG_PREFIX).await.unwrap();
        let number = version_without_its_entry(uri, &store, "owed").await;
        store.owe(None);

        let fix = ManifestCoordinator::open_at_branch_with_session(uri, "fix", &session)
            .await
            .unwrap();
        let beside = fix
            .publisher()
            .publish(&[], &HashMap::new(), Some(&on_fix("beside")))
            .await
            .unwrap();
        assert_eq!(
            beside.number,
            number + 1,
            "the owed entry took the position its rows name, the other branch's record the next"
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

    /// After a restart nothing remembers the owed entry, and another branch's
    /// record takes the position before main is loaded.
    #[tokio::test]
    async fn a_version_whose_position_another_branch_took_is_refused_by_name() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let main = graph_with_a_branch(uri).await;
        let store = LogStore::open(uri, &main.control_session(), &LOG_PREFIX)
            .await
            .unwrap();
        let number = version_without_its_entry(uri, &store, "unrecorded").await;

        let beside = ManifestCoordinator::open_at_branch(uri, "fix")
            .await
            .unwrap()
            .publisher()
            .publish(&[], &HashMap::new(), Some(&on_fix("beside")))
            .await
            .unwrap();
        assert_eq!(beside.number, number);
        let refused = ManifestCoordinator::open(uri)
            .await
            .unwrap()
            .publisher()
            .publish(&[], &HashMap::new(), Some(&intent("after")))
            .await
            .expect_err("the version's entry cannot take a position another branch's entry holds");
        assert!(
            refused.to_string().contains("holds another entry"),
            "{refused}"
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
        // The registration lands first, then its log entry and the branch's own start.
        for offset in [1, 2] {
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
                let position = before.version() + offset;
                let fault = ManifestRequestFault::new(mode).at_log_entry(position);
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

                // Check the entry before reopening main, which can append a missing registration.
                drop(graph);
                let store = LogStore::open(uri, &before.control_session(), &LOG_PREFIX)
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
                assert_eq!(entry.native_branch.is_some(), offset == 2);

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
        let store = LogStore::open(uri, &reopened.control_session(), &LOG_PREFIX)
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
        log_graph(uri).await;
        let position = publish_many(uri, 1).await[0].number;
        let graph = ManifestCoordinator::open(uri).await.unwrap();
        let store = LogStore::open(uri, &graph.control_session(), &LOG_PREFIX)
            .await
            .unwrap();
        let mut other = store.read(position).await.unwrap().unwrap();
        other.base_version += 1;
        let sent = other.encode().unwrap();
        assert!(!store.read_back(&sent).await.unwrap());

        // Leave the folded winner cached and put a real entry under the wrong name.
        let entries = dir.path().join("__log/entries");
        std::fs::copy(
            entries.join(format!("{:020}", position - 1)),
            entries.join(format!("{position:020}")),
        )
        .unwrap();
        let error = store.read_back(&sent).await.unwrap_err();
        assert!(error.to_string().contains("declares position"), "{error}");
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
        let entries = dir.path().join("__log/entries");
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
}
