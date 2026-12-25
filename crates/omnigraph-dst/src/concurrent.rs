//! Universes in which several writers race on one store.
//!
//! Each writer is an OS thread with its own runtime, handle and seeded op stream. The
//! interleaving comes from the real scheduler, so a run cannot be replayed from its
//! seed: a failure leaves the claim logs and the order of commits read back from
//! history. With `ConcurrentScenario::seam_schedule` the storage calls get a seeded
//! order instead (see [`SeamScheduler`]).
//!
//! A model cannot foresee the interleaving, so the oracles are invariants that hold
//! under every legal one:
//!
//! 1. Without faults, the only legal rejection of a write is an OCC conflict
//!    (`kind: Conflict`). Anything else panics in the writer.
//! 2. Commit ids on main are unique.
//! 3. Every written value encodes its writer and op. Comparing adjacent commits in the
//!    history therefore names the write behind each one, which recovers the order the
//!    engine chose. In that order no claimed write is missing, no unclaimed or repeated
//!    write appears, each writer's ops keep their order, and applying the writes to the
//!    fixture gives exactly the final state.
//! 4. At the end a query and a snapshot scan return the same persons.
//!
//! `judge_concurrent` is a pure function, so the tests below can give it damaged logs
//! and check that each one fails for its own reason.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use omnigraph::Session;
use omnigraph::db::{CleanupPolicyOptions, InitOptions, Omnigraph, ReadTarget, SnapshotId};
use omnigraph::loader::LoadMode;
use omnigraph::settings::SessionSettings;
use omnigraph::storage::{ObjectStorageAdapter, StorageAdapter, StorageError, StorageResult};

use crate::fixtures::{
    MUTATION_QUERIES, TEST_DATA, TEST_SCHEMA, mixed_params, mutate_on, person_rows_target,
    query_main, schema_with_extras,
};
use crate::rand::SplitMix64;

/// The fixture's persons, written by every writer in the second half of its ops.
const SHARED_KEYS: [&str; 4] = ["Alice", "Bob", "Charlie", "Diana"];

/// A value that names its writer and op, unique in the universe. It fits an I32.
pub fn encode_value(writer: usize, op: usize) -> i64 {
    ((writer + 1) * 100_000 + op) as i64
}

/// The (writer, op) of an encoded value, `None` for a fixture age.
pub fn decode_value(value: i64) -> Option<(usize, usize)> {
    if value < 100_000 {
        return None;
    }
    let writer = (value / 100_000) as usize - 1;
    let op = (value % 100_000) as usize;
    Some((writer, op))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimOutcome {
    Committed,
    /// The op was in flight when its writer died, so it may or may not have applied.
    /// The judge accepts it once or not at all.
    Indeterminate,
}

/// One entry in a writer's claim log.
#[derive(Debug, Clone)]
pub struct ClaimedWrite {
    pub writer: usize,
    pub op: usize,
    pub key: String,
    pub value: i64,
    pub outcome: ClaimOutcome,
    /// Failed attempts before this one: conflicts, injected faults and recovery
    /// reopens.
    pub occ_retries: usize,
}

/// A commit made during the race, with the claimed write behind it. A list of them runs
/// from oldest to newest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttributedCommit {
    pub commit_id: String,
    pub writer: usize,
    pub op: usize,
    pub key: String,
    pub value: i64,
}

/// What races in one universe. The seeds of an optional actor are drawn only if the
/// actor is there, and after those of the actors before it, so adding one does not
/// change the draws of a scenario without it.
#[derive(Debug, Clone)]
pub struct ConcurrentScenario {
    pub seed: u64,
    pub writers: usize,
    pub ops_per_writer: usize,
    /// Ops of a maintenance actor that runs Optimize, Cleanup with `keep_versions: 1`
    /// and `ensure_indices` against the writers; 0 for no actor.
    pub maintenance_ops: usize,
    /// `(writer, k)` kills this writer's storage at its k-th write-class call
    /// ([`WriterKillStorage`]). Its op in flight becomes an `Indeterminate` claim, and
    /// the others go on. Only the adapter realm dies, so what the dying op already sent
    /// through Lance may still land: that is the torn state recovery has to judge.
    pub kill_writer: Option<(usize, usize)>,
    /// Applies of a schema actor that adds optional properties on main while the
    /// writers race (RFC 2026-09-18-shared-schema-gate). An apply takes the exclusive
    /// side of the schema gate and the writers the shared side. Refused together with
    /// `branch_cycles`: the engine refuses an apply while another branch exists, so
    /// every apply would conflict.
    pub schema_ops: usize,
    /// Cycles of a branch actor that forks main, inserts `BRANCH_WRITES_PER_CYCLE`
    /// persons on the branch, merges it and deletes it while the writers race. Its
    /// writer id is `writers`. Its inserts are ordinary claims, so a merge that drops
    /// one is a lost update.
    pub branch_cycles: usize,
    /// Reader actors, each running `2 * ops_per_writer` rounds of `reader_life`. The
    /// final audit cannot see a wrong result that is right again by the end.
    pub readers: usize,
    /// The percentage of storage calls, reads and writes, that fail for every writer
    /// but the dying one, whose death stays its only fault. A writer retries a marked
    /// fault like a conflict.
    pub writer_fault_pct: u64,
    /// Order the storage calls of every mutating actor by the seed ([`SeamScheduler`]),
    /// in the adapter and, by thread name, in Lance. Readers and Lance's pool threads
    /// take no turn. The universe replays exactly only if
    /// `ConcurrentReport::sched_escapes` is 0.
    pub seam_schedule: bool,
    /// With `seam_schedule` and a branch actor, hold the actor's branch deletes back so
    /// that each lands between a writer's listing of the branches and its reads of them
    /// (`SchedState::hold_beneficiary`).
    pub park_deleter_hold: bool,
}

const BRANCH_WRITES_PER_CYCLE: usize = 3;

#[derive(Debug)]
pub struct ConcurrentReport {
    pub committed: usize,
    /// Failed attempts of all writers, for any reason ([`ClaimedWrite::occ_retries`]).
    pub occ_retries: usize,
    /// Totals of the maintenance actor: ops done, conflicts retried, and Cleanups among
    /// the ops.
    pub maintenance_committed: usize,
    pub maintenance_retries: usize,
    pub maintenance_cleanups: usize,
    /// Commits of the race that changed no person. Only maintenance, recovery after a
    /// death or fault, a schema apply or a branch create or delete may make one.
    pub maintenance_commits: usize,
    /// Commits that changed no person and lie between two data commits on main, which
    /// shows that they ran among the writers and not before or after them. With a
    /// schema actor and no `seam_schedule` there is at least one
    /// ([`SchemaContention`]).
    pub era_commits_between_data: usize,
    /// Commits that could not be read at the final audit because a concurrent Cleanup
    /// retired their versions. `judge_prefix_membership` covers their claims.
    pub below_horizon: usize,
    /// Totals of the branch actor: writes, merges and conflicts retried.
    pub branch_committed: usize,
    pub branch_merges: usize,
    pub branch_retries: usize,
    /// Totals of the schema actor: applies and conflicts retried.
    pub schema_committed: usize,
    pub schema_retries: usize,
    /// Rounds the reader actors completed.
    pub reader_rounds: usize,
    /// Faults delivered to the writers, and the retries they cost.
    pub writer_faults_injected: usize,
    pub fault_retries: usize,
    /// Runs of adjacent commits that could be read. More than 1 means a concurrent
    /// Cleanup left gaps between them.
    pub islands: usize,
    /// Whether the kill fired and at which call, the claims left `Indeterminate`, and
    /// the reopens after `RecoveryRequired`.
    pub dead_writer_hit: bool,
    pub dead_writer_label: Option<String>,
    pub indeterminate: usize,
    pub recovery_reopens: usize,
    /// Adjacent commits by different writers. 0 means the threads never overlapped and
    /// the universe showed nothing about concurrency, so a pin must ask for at least 1
    /// somewhere among its seeds.
    pub alternations: usize,
    /// Turns granted, escapes, and the actor of each turn. All are empty without
    /// `seam_schedule`.
    pub sched_turns: usize,
    pub sched_escapes: usize,
    pub grant_log: Vec<usize>,
    /// Turns granted to Lance calls, also in `grant_log`, and Lance calls from threads
    /// that belong to no actor, which ran without a turn.
    pub sched_lance_turns: usize,
    pub sched_unattributed: usize,
    /// Deletes parked by `park_deleter_hold`, those released right after a listing, and
    /// those released because no listing came.
    pub sched_holds: usize,
    pub sched_hold_released: usize,
    pub sched_hold_starved: usize,
    /// The commits of the race on main, oldest first.
    pub attributed: Vec<AttributedCommit>,
    pub end_state: Vec<(String, i64)>,
}

/// Check the claims against the order read from history. `base` is the person map
/// before the race, `attributed` runs from oldest to newest, and `final_engine` is the
/// engine's final person map. The error names the first broken invariant.
pub fn judge_concurrent(
    claims: &[ClaimedWrite],
    attributed: &[AttributedCommit],
    base: &BTreeMap<String, i64>,
    final_engine: &BTreeMap<String, i64>,
) -> Result<(), String> {
    judge_attribution_consistency(claims, attributed)?;
    let seen: BTreeSet<(usize, usize)> = attributed.iter().map(|a| (a.writer, a.op)).collect();

    // An `Indeterminate` claim may be absent.
    for claim in claims {
        if claim.outcome == ClaimOutcome::Committed && !seen.contains(&(claim.writer, claim.op)) {
            return Err(format!(
                "LOST UPDATE: writer {} op {} ({}={}) was claimed committed but \
                 appears in no commit",
                claim.writer, claim.op, claim.key, claim.value
            ));
        }
    }

    let mut replay = base.clone();
    for a in attributed {
        replay.insert(a.key.clone(), a.value);
    }
    if &replay != final_engine {
        return Err(format!(
            "FINAL STATE: replay of the attributed serialization diverges from the \
             engine.\n  replay: {replay:?}\n  engine: {final_engine:?}"
        ));
    }
    Ok(())
}

/// The weaker judge for a history with gaps: checks one later state `s0` against all
/// claims, without the order between writers. `base` is the fixture state before the
/// race.
pub fn judge_prefix_membership(
    prefix_claims: &[ClaimedWrite],
    s0: &BTreeMap<String, i64>,
    base: &BTreeMap<String, i64>,
) -> Result<(), String> {
    // Per key, each writer's last committed value, and its last value with the
    // `Indeterminate` op of a dying writer counted too.
    let mut all_values: BTreeSet<i64> = BTreeSet::new();
    let mut last_committed: BTreeMap<&str, BTreeMap<usize, i64>> = BTreeMap::new();
    let mut last_any: BTreeMap<&str, BTreeMap<usize, i64>> = BTreeMap::new();
    for c in prefix_claims {
        all_values.insert(c.value);
        last_any
            .entry(c.key.as_str())
            .or_default()
            .insert(c.writer, c.value); // claims come in each writer's order
        if c.outcome == ClaimOutcome::Committed {
            last_committed
                .entry(c.key.as_str())
                .or_default()
                .insert(c.writer, c.value);
        }
    }

    for (key, value) in s0 {
        if decode_value(*value).is_some() && !all_values.contains(value) {
            return Err(format!(
                "PREFIX PHANTOM: horizon state carries {key}={value}, which no \
                 pre-horizon claim wrote"
            ));
        }
    }
    for (key, any_candidates) in &last_any {
        let committed_candidates = last_committed.get(key);
        match s0.get(*key) {
            None => {
                // Only a committed claim must have created the key.
                if committed_candidates.is_some() {
                    return Err(format!(
                        "PREFIX LOST KEY: {key} had pre-horizon committed writes but \
                         is absent at the horizon"
                    ));
                }
            }
            Some(v) => {
                let base_v = base.get(*key);
                if decode_value(*v).is_some() {
                    // The value must be some writer's last write on the key.
                    let legal = committed_candidates
                        .map(|m| m.values().any(|c| c == v))
                        .unwrap_or(false)
                        || any_candidates.values().any(|c| c == v);
                    if !legal {
                        return Err(format!(
                            "PREFIX ORDER: horizon state {key}={v} is a pre-horizon \
                             value that no writer wrote LAST (candidates \
                             {any_candidates:?}) — an intermediate write survived"
                        ));
                    }
                } else if base_v == Some(v) && committed_candidates.is_some() {
                    // The key still shows the fixture value although a committed write
                    // exists. With only an `Indeterminate` write that would be legal.
                    return Err(format!(
                        "PREFIX LOST UPDATE: {key} shows its base value {v} at the \
                         horizon despite pre-horizon committed writes \
                         {committed_candidates:?}"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// The part of `judge_concurrent` that also holds for a history with gaps: every commit
/// belongs to a claim and matches it, no write is applied twice, and each writer's ops
/// keep their order. A lost update and the final state need the whole history.
pub fn judge_attribution_consistency(
    claims: &[ClaimedWrite],
    attributed: &[AttributedCommit],
) -> Result<(), String> {
    let mut claim_index: BTreeMap<(usize, usize), &ClaimedWrite> = BTreeMap::new();
    for c in claims {
        if claim_index.insert((c.writer, c.op), c).is_some() {
            return Err(format!(
                "claim log corrupt: duplicate claim for writer {} op {}",
                c.writer, c.op
            ));
        }
    }
    let mut seen: BTreeSet<(usize, usize)> = BTreeSet::new();
    let mut last_op: BTreeMap<usize, usize> = BTreeMap::new();
    for a in attributed {
        let Some(claim) = claim_index.get(&(a.writer, a.op)) else {
            return Err(format!(
                "VISIBLE-BUT-UNCLAIMED: commit {} carries writer {} op {} which no \
                 claim owns",
                a.commit_id, a.writer, a.op
            ));
        };
        if claim.key != a.key || claim.value != a.value {
            return Err(format!(
                "ATTRIBUTION MISMATCH: commit {} says ({}, {}) wrote {}={} but the \
                 claim says {}={}",
                a.commit_id, a.writer, a.op, a.key, a.value, claim.key, claim.value
            ));
        }
        if !seen.insert((a.writer, a.op)) {
            return Err(format!(
                "DOUBLE-APPLY: writer {} op {} attributed to more than one commit",
                a.writer, a.op
            ));
        }
        if let Some(prev) = last_op.get(&a.writer)
            && a.op <= *prev
        {
            return Err(format!(
                "PROGRAM ORDER: writer {} op {} serialized after its own op {}",
                a.writer, a.op, prev
            ));
        }
        last_op.insert(a.writer, a.op);
    }
    Ok(())
}

/// See [`SeamScheduler::finish_on_drop`].
pub struct FinishOnDrop {
    sched: Arc<SeamScheduler>,
    actor: usize,
}

impl Drop for FinishOnDrop {
    fn drop(&mut self) {
        omnigraph::dst_gate::GATE.clear();
        self.sched.finish(self.actor);
    }
}

fn person_map(rows: &[(String, i64, i64)]) -> BTreeMap<String, i64> {
    rows.iter().map(|(n, a, _)| (n.clone(), *a)).collect()
}

/// The persons at a commit. Returns an error where `person_rows_target` panics, because
/// a concurrent Cleanup can make a commit unreadable.
async fn try_person_map(db: &Omnigraph, commit_id: &str) -> Result<BTreeMap<String, i64>, String> {
    use arrow_array::{Array, Int32Array, StringArray};
    use futures::TryStreamExt;
    let snap = db
        .snapshot_of(ReadTarget::snapshot(SnapshotId::new(commit_id)))
        .await
        .map_err(|e| format!("{e:?}"))?;
    let ds = snap
        .open_dataset("node:Person")
        .await
        .map_err(|e| format!("{e:?}"))?;
    let batches: Vec<arrow_array::RecordBatch> = ds
        .scan()
        .try_into_stream()
        .await
        .map_err(|e| format!("{e:?}"))?
        .try_collect()
        .await
        .map_err(|e| format!("{e:?}"))?;
    let mut map = BTreeMap::new();
    for batch in batches {
        let names = batch
            .column_by_name("name")
            .ok_or("no name column")?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or("name not a StringArray")?
            .clone();
        let ages = batch
            .column_by_name("age")
            .ok_or("no age column")?
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or("age not an Int32Array")?
            .clone();
        for i in 0..names.len() {
            if names.is_valid(i) {
                let age = if ages.is_valid(i) {
                    ages.value(i) as i64
                } else {
                    -1
                };
                map.insert(names.value(i).to_string(), age);
            }
        }
    }
    Ok(map)
}

/// One writer's view of the shared store, which dies at its k-th write-class call: that
/// call and every later one, reads included, fail with the kill marker. The others are
/// not affected, and what the dying op already stored stays for them and for recovery.
#[derive(Debug)]
pub struct WriterKillStorage {
    inner: Arc<dyn StorageAdapter>,
    die_at: usize,
    writes: std::sync::atomic::AtomicUsize,
    dead: std::sync::atomic::AtomicBool,
    killed_label: std::sync::Mutex<Option<String>>,
}

impl WriterKillStorage {
    pub fn new(inner: Arc<dyn StorageAdapter>, die_at: usize) -> Self {
        Self {
            inner,
            die_at: die_at.max(1),
            writes: std::sync::atomic::AtomicUsize::new(0),
            dead: std::sync::atomic::AtomicBool::new(false),
            killed_label: std::sync::Mutex::new(None),
        }
    }
    pub fn dead(&self) -> bool {
        self.dead.load(std::sync::atomic::Ordering::SeqCst)
    }
    pub fn killed_label(&self) -> Option<String> {
        self.killed_label.lock().unwrap().clone()
    }
    fn gate(&self, op: &str, uri: &str, is_write: bool) -> StorageResult<()> {
        let marker = crate::harness::KILL_MARKER;
        if self.dead() {
            return Err(StorageError::Internal(format!(
                "{marker}: post-mortem {op} {uri}"
            )));
        }
        if is_write {
            let n = self
                .writes
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
                + 1;
            if n == self.die_at {
                self.dead.store(true, std::sync::atomic::Ordering::SeqCst);
                *self.killed_label.lock().unwrap() = Some(format!("{op} {uri}"));
                return Err(StorageError::Internal(format!(
                    "{marker}: write #{n} {op} {uri}"
                )));
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl StorageAdapter for WriterKillStorage {
    async fn read_text(&self, uri: &str) -> StorageResult<String> {
        self.gate("read_text", uri, false)?;
        self.inner.read_text(uri).await
    }
    async fn read_text_if_exists(&self, uri: &str) -> StorageResult<Option<String>> {
        self.gate("read_text_if_exists", uri, false)?;
        self.inner.read_text_if_exists(uri).await
    }
    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<String>> {
        self.gate("read_text_if_exists_bounded", uri, false)?;
        self.inner.read_text_if_exists_bounded(uri, max_bytes).await
    }
    async fn read_text_versioned_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<(String, String)>> {
        self.gate("read_text_versioned_if_exists_bounded", uri, false)?;
        self.inner
            .read_text_versioned_if_exists_bounded(uri, max_bytes)
            .await
    }
    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<Vec<u8>>> {
        self.gate("read_bytes_if_exists_bounded", uri, false)?;
        self.inner
            .read_bytes_if_exists_bounded(uri, max_bytes)
            .await
    }
    async fn write_text(&self, uri: &str, contents: &str) -> StorageResult<()> {
        self.gate("write_text", uri, true)?;
        self.inner.write_text(uri, contents).await
    }
    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> StorageResult<()> {
        self.gate("write_bytes", uri, true)?;
        self.inner.write_bytes(uri, contents).await
    }
    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> StorageResult<bool> {
        self.gate("write_text_if_absent", uri, true)?;
        self.inner.write_text_if_absent(uri, contents).await
    }
    async fn exists(&self, uri: &str) -> StorageResult<bool> {
        self.gate("exists", uri, false)?;
        self.inner.exists(uri).await
    }
    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> StorageResult<()> {
        self.gate("rename_text", from_uri, true)?;
        self.inner.rename_text(from_uri, to_uri).await
    }
    async fn delete(&self, uri: &str) -> StorageResult<()> {
        self.gate("delete", uri, true)?;
        self.inner.delete(uri).await
    }
    async fn list_dir(&self, dir_uri: &str) -> StorageResult<Vec<String>> {
        self.gate("list_dir", dir_uri, false)?;
        self.inner.list_dir(dir_uri).await
    }
    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: omnigraph::storage::ListDirBounds,
    ) -> StorageResult<Vec<String>> {
        self.gate("list_dir_bounded", dir_uri, false)?;
        self.inner
            .list_dir_bounded(dir_uri, matching_suffix, bounds)
            .await
    }
    async fn read_text_versioned(&self, uri: &str) -> StorageResult<(String, String)> {
        self.gate("read_text_versioned", uri, false)?;
        self.inner.read_text_versioned(uri).await
    }
    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> StorageResult<Option<String>> {
        self.gate("write_text_if_match", uri, true)?;
        self.inner
            .write_text_if_match(uri, contents, expected_version)
            .await
    }
    async fn delete_prefix(&self, prefix_uri: &str) -> StorageResult<()> {
        self.gate("delete_prefix", prefix_uri, true)?;
        self.inner.delete_prefix(prefix_uri).await
    }
}

/// One writer's view of the shared store, in which a seeded percentage of calls fails
/// before it reaches the store.
#[derive(Debug)]
pub struct WriterFaultStorage {
    inner: Arc<dyn StorageAdapter>,
    rng: std::sync::Mutex<SplitMix64>,
    error_pct: u64,
    injected: std::sync::atomic::AtomicUsize,
    /// Off until the writer has opened its handle and passed the start barrier. A fault
    /// during the open would panic the thread before the barrier, and every other
    /// participant would wait there forever.
    armed: std::sync::atomic::AtomicBool,
}

impl WriterFaultStorage {
    pub fn new(inner: Arc<dyn StorageAdapter>, seed: u64, error_pct: u64) -> Self {
        Self {
            inner,
            rng: std::sync::Mutex::new(SplitMix64(seed)),
            error_pct: error_pct.min(95), // a retry must be able to succeed
            injected: std::sync::atomic::AtomicUsize::new(0),
            armed: std::sync::atomic::AtomicBool::new(false),
        }
    }
    pub fn arm(&self) {
        self.armed.store(true, std::sync::atomic::Ordering::SeqCst);
    }
    pub fn injected(&self) -> usize {
        self.injected.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn roll(&self, op: &str, uri: &str) -> StorageResult<()> {
        if !self.armed.load(std::sync::atomic::Ordering::SeqCst) {
            return Ok(());
        }
        let draw = { self.rng.lock().unwrap().next_u64() % 100 };
        if draw < self.error_pct {
            self.injected
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Err(StorageError::Internal(format!(
                "{}: {op} {uri}",
                crate::harness::FAULT_MARKER
            )));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl StorageAdapter for WriterFaultStorage {
    async fn read_text(&self, uri: &str) -> StorageResult<String> {
        self.roll("read_text", uri)?;
        self.inner.read_text(uri).await
    }
    async fn read_text_if_exists(&self, uri: &str) -> StorageResult<Option<String>> {
        self.roll("read_text_if_exists", uri)?;
        self.inner.read_text_if_exists(uri).await
    }
    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<String>> {
        self.roll("read_text_if_exists_bounded", uri)?;
        self.inner.read_text_if_exists_bounded(uri, max_bytes).await
    }
    async fn read_text_versioned_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<(String, String)>> {
        self.roll("read_text_versioned_if_exists_bounded", uri)?;
        self.inner
            .read_text_versioned_if_exists_bounded(uri, max_bytes)
            .await
    }
    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<Vec<u8>>> {
        self.roll("read_bytes_if_exists_bounded", uri)?;
        self.inner
            .read_bytes_if_exists_bounded(uri, max_bytes)
            .await
    }
    async fn write_text(&self, uri: &str, contents: &str) -> StorageResult<()> {
        self.roll("write_text", uri)?;
        self.inner.write_text(uri, contents).await
    }
    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> StorageResult<()> {
        self.roll("write_bytes", uri)?;
        self.inner.write_bytes(uri, contents).await
    }
    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> StorageResult<bool> {
        self.roll("write_text_if_absent", uri)?;
        self.inner.write_text_if_absent(uri, contents).await
    }
    async fn exists(&self, uri: &str) -> StorageResult<bool> {
        self.roll("exists", uri)?;
        self.inner.exists(uri).await
    }
    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> StorageResult<()> {
        self.roll("rename_text", from_uri)?;
        self.inner.rename_text(from_uri, to_uri).await
    }
    async fn delete(&self, uri: &str) -> StorageResult<()> {
        self.roll("delete", uri)?;
        self.inner.delete(uri).await
    }
    async fn list_dir(&self, dir_uri: &str) -> StorageResult<Vec<String>> {
        self.roll("list_dir", dir_uri)?;
        self.inner.list_dir(dir_uri).await
    }
    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: omnigraph::storage::ListDirBounds,
    ) -> StorageResult<Vec<String>> {
        self.roll("list_dir_bounded", dir_uri)?;
        self.inner
            .list_dir_bounded(dir_uri, matching_suffix, bounds)
            .await
    }
    async fn read_text_versioned(&self, uri: &str) -> StorageResult<(String, String)> {
        self.roll("read_text_versioned", uri)?;
        self.inner.read_text_versioned(uri).await
    }
    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> StorageResult<Option<String>> {
        self.roll("write_text_if_match", uri)?;
        self.inner
            .write_text_if_match(uri, contents, expected_version)
            .await
    }
    async fn delete_prefix(&self, prefix_uri: &str) -> StorageResult<()> {
        self.roll("delete_prefix", prefix_uri)?;
        self.inner.delete_prefix(prefix_uri).await
    }
}

/// Gives the storage calls of every mutating actor one seeded order.
///
/// A seeded draw names a live actor, and that actor's next call runs alone. Naming
/// actors is enough for determinism, by induction over the turns: after equal turns
/// every actor has seen the same history, is in the same state and presents the same
/// next call.
///
/// The draw is over the live actors, those registered and not finished, which depends
/// only on the earlier turns. It is never over the actors that happen to wait, since
/// that is OS timing. So the scheduler waits for the drawn actor. If the actor stays
/// away for `GRANT_STALL_BUDGET`, blocked on a lock in the process or busy in Lance
/// work that takes no turn, the scheduler draws among the waiting ones instead. This is
/// an escape. It is counted, and a universe replays exactly only with none.
///
/// It is armed after the start barrier, for the same reason as [`WriterFaultStorage`].
/// Setup and the final audit use the raw adapter.
pub struct SeamScheduler {
    state: std::sync::Mutex<SchedState>,
    cv: std::sync::Condvar,
    /// Turns granted to Lance calls, and Lance calls from threads that belong to no
    /// actor. The latter draw nothing, so they do not disturb the seeded order.
    lance_turns: std::sync::atomic::AtomicUsize,
    unattributed: std::sync::atomic::AtomicUsize,
}

struct SchedState {
    rng: SplitMix64,
    live: BTreeSet<usize>,
    /// Actors waiting for a turn. Only an escape draws from them.
    pending: BTreeSet<usize>,
    /// A granted call is running.
    executing: bool,
    /// The drawn actor; `None` draws again on the next wake.
    scheduled: Option<usize>,
    grant_log: Vec<usize>,
    escapes: usize,
    enabled: bool,
    last_progress: std::time::Instant,
    /// The actor whose branch deletes are held back, the branch actor; `None` turns the
    /// hold off.
    ///
    /// Its delete of `_refs/branches/<name>.json` is parked and left out of the draws.
    /// When a writer's listing of that directory completes, the delete gets the very
    /// next turn and so lands between the writer's listing and its reads of the listed
    /// branches. If no listing comes within `HOLD_STARVE_BUDGET`, the delete goes on
    /// without one.
    hold_beneficiary: Option<usize>,
    /// The held-back actor while its delete waits.
    parked: Option<usize>,
    park_start: std::time::Instant,
    /// Set when a listing is granted while a delete is parked. The end of that turn
    /// releases the delete.
    spring_on_drop: bool,
    /// The delete may run: a listing completed or the wait was too long.
    spring: bool,
    parks: usize,
    aligned: usize,
    park_starved: usize,
}

/// Derives the scheduler's seed from the universe's, so that enabling it changes no
/// other draw.
pub const SEAM_SCHED_SALT: u64 = 0x5EAA_5C4E_D001_0032;
/// How long the scheduler waits for the drawn actor before an escape. Actors that
/// contend for an engine gate wait at the scheduler (`omnigraph::dst_gate`), so the
/// drawn actor is there or almost there, and only a real hang or a long OS pause uses
/// this up. A budget of 5 ms caused a false escape when the whole suite ran.
const GRANT_STALL_BUDGET: std::time::Duration = std::time::Duration::from_millis(400);
/// How often a waiting actor looks again.
const GRANT_WAIT_TICK: std::time::Duration = std::time::Duration::from_millis(5);
/// How long a delete stays parked without a listing.
const HOLD_STARVE_BUDGET: std::time::Duration = std::time::Duration::from_millis(300);
/// The most deletes parked in one universe, which bounds its wall time.
const DIRECTED_HOLD_CAP: usize = 40;

impl SeamScheduler {
    pub fn new(seed: u64) -> Arc<Self> {
        Arc::new(Self {
            state: std::sync::Mutex::new(SchedState {
                rng: SplitMix64(seed),
                live: BTreeSet::new(),
                pending: BTreeSet::new(),
                executing: false,
                scheduled: None,
                grant_log: Vec::new(),
                escapes: 0,
                enabled: false,
                last_progress: std::time::Instant::now(),
                hold_beneficiary: None,
                parked: None,
                park_start: std::time::Instant::now(),
                spring_on_drop: false,
                spring: false,
                parks: 0,
                aligned: 0,
                park_starved: 0,
            }),
            cv: std::sync::Condvar::new(),
            lance_turns: std::sync::atomic::AtomicUsize::new(0),
            unattributed: std::sync::atomic::AtomicUsize::new(0),
        })
    }
    pub fn register(&self, actor: usize) {
        self.state.lock().unwrap().live.insert(actor);
    }
    pub(crate) fn note_lance_turn(&self) {
        self.lance_turns
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    pub(crate) fn note_unattributed(&self) {
        self.unattributed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    /// (Turns granted to Lance calls, Lance calls without a turn).
    pub fn lance_stats(&self) -> (usize, usize) {
        (
            self.lance_turns.load(std::sync::atomic::Ordering::SeqCst),
            self.unattributed.load(std::sync::atomic::Ordering::SeqCst),
        )
    }
    /// Every participant calls it right after the start barrier.
    pub fn arm(&self) {
        let mut st = self.state.lock().unwrap();
        if !st.enabled {
            st.enabled = true;
            st.last_progress = std::time::Instant::now();
        }
        drop(st);
        self.cv.notify_all();
    }
    /// The actor will present no more calls. Leaving the live set depends only on the
    /// earlier turns, so the order stays deterministic.
    pub fn finish(&self, actor: usize) {
        let mut st = self.state.lock().unwrap();
        st.live.remove(&actor);
        st.pending.remove(&actor);
        if st.scheduled == Some(actor) {
            st.scheduled = None;
        }
        if st.parked == Some(actor) {
            st.parked = None;
        }
        drop(st);
        self.cv.notify_all();
    }
    pub fn snapshot(&self) -> (Vec<usize>, usize) {
        let st = self.state.lock().unwrap();
        (st.grant_log.clone(), st.escapes)
    }

    /// Calls `finish` and removes the gate hook when dropped, also when an oracle
    /// panics. An actor that died and stayed live would be drawn again and again, and
    /// each draw would end as an escape in the very universe that failed. Declare it
    /// after the actor's `db`, so that it is dropped first.
    pub fn finish_on_drop(self: &Arc<Self>, actor: usize) -> FinishOnDrop {
        FinishOnDrop {
            sched: Arc::clone(self),
            actor,
        }
    }
    /// Turn on the hold (`SchedState::hold_beneficiary`).
    pub fn arm_directed_hold(&self, beneficiary: usize) {
        self.state.lock().unwrap().hold_beneficiary = Some(beneficiary);
    }
    /// (Deletes parked, released after a listing, released without one).
    pub fn hold_stats(&self) -> (usize, usize, usize) {
        let st = self.state.lock().unwrap();
        (st.parks, st.aligned, st.park_starved)
    }
    fn draw(st: &mut SchedState) -> Option<usize> {
        let candidates: Vec<usize> = st
            .live
            .iter()
            .copied()
            .filter(|a| st.parked != Some(*a))
            .collect();
        if candidates.is_empty() {
            return None;
        }
        let n = (st.rng.next_u64() % candidates.len() as u64) as usize;
        Some(candidates[n])
    }
    /// A turn for an adapter call.
    pub(crate) fn enter(self: &Arc<Self>, actor: usize) -> Option<SeamGuard> {
        self.enter_call(actor, "", "")
    }
    /// Wait for a turn, which the returned guard holds for one call. `None` while the
    /// scheduler is not armed. Blocking the thread is fine, since each actor's runtime
    /// runs nothing else. The Lance realm passes the call's operation and location, by
    /// which the hold recognizes a branch listing and delete.
    pub(crate) fn enter_call(
        self: &Arc<Self>,
        actor: usize,
        _op: &str,
        location: &str,
    ) -> Option<SeamGuard> {
        let mut st = self.state.lock().unwrap();
        if !st.enabled {
            return None;
        }
        st.pending.insert(actor);
        loop {
            // No listing came. Whichever actor wakes first does this check.
            if st.parked.is_some() && st.park_start.elapsed() >= HOLD_STARVE_BUDGET {
                st.parked = None;
                st.spring = true;
                st.park_starved += 1;
                self.cv.notify_all();
            }
            if st.scheduled.is_some() && st.scheduled == st.parked {
                st.scheduled = None;
            }
            if st.scheduled.is_none() && !st.executing {
                st.scheduled = Self::draw(&mut st);
                st.last_progress = std::time::Instant::now();
                self.cv.notify_all();
            }
            if st.scheduled == Some(actor) && !st.executing && st.parked != Some(actor) {
                // Park the delete instead of granting it.
                if !st.spring
                    && st.hold_beneficiary == Some(actor)
                    && _op == "delete"
                    && location.contains("_refs/branches/")
                    && st.parks < DIRECTED_HOLD_CAP
                {
                    st.parked = Some(actor);
                    st.park_start = std::time::Instant::now();
                    st.parks += 1;
                    st.scheduled = None;
                    self.cv.notify_all();
                    let (guard, _) = self.cv.wait_timeout(st, GRANT_WAIT_TICK).unwrap();
                    st = guard;
                    continue;
                }
                st.executing = true;
                st.scheduled = None;
                st.pending.remove(&actor);
                st.grant_log.push(actor);
                st.last_progress = std::time::Instant::now();
                if st.spring && st.hold_beneficiary == Some(actor) {
                    st.spring = false;
                }
                // The delete must land right after this listing, so it is released at
                // the end of the turn.
                if st.parked.is_some()
                    && st.hold_beneficiary != Some(actor)
                    && _op == "list_with_delimiter"
                    && location.ends_with("_refs/branches")
                {
                    st.spring_on_drop = true;
                }
                return Some(SeamGuard {
                    sched: self.clone(),
                });
            }
            let (guard, timeout) = self.cv.wait_timeout(st, GRANT_WAIT_TICK).unwrap();
            st = guard;
            if timeout.timed_out()
                && !st.executing
                && let Some(s) = st.scheduled
                && !st.pending.contains(&s)
                && st.last_progress.elapsed() >= GRANT_STALL_BUDGET
            {
                // An escape: draw among the waiting actors.
                let pool: Vec<usize> = st
                    .pending
                    .iter()
                    .copied()
                    .filter(|a| st.parked != Some(*a))
                    .collect();
                if !pool.is_empty() {
                    let n = (st.rng.next_u64() % pool.len() as u64) as usize;
                    st.scheduled = Some(pool[n]);
                    st.escapes += 1;
                    st.last_progress = std::time::Instant::now();
                    self.cv.notify_all();
                }
            }
        }
    }
}

/// Holds the turn for one call.
pub struct SeamGuard {
    sched: Arc<SeamScheduler>,
}
impl Drop for SeamGuard {
    fn drop(&mut self) {
        let mut st = self.sched.state.lock().unwrap();
        st.executing = false;
        st.last_progress = std::time::Instant::now();
        if st.spring_on_drop {
            st.spring_on_drop = false;
            if let Some(deleter) = st.parked.take() {
                st.scheduled = Some(deleter);
                st.spring = true;
                st.aligned += 1;
            }
        }
        drop(st);
        self.sched.cv.notify_all();
    }
}

/// Takes a turn for each call. It is the outermost wrapper, so a fault or a kill
/// happens inside the turn.
pub struct ScheduledStorage {
    inner: Arc<dyn StorageAdapter>,
    sched: Arc<SeamScheduler>,
    actor: usize,
}
impl std::fmt::Debug for ScheduledStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ScheduledStorage(actor={})", self.actor)
    }
}
impl ScheduledStorage {
    pub fn new(inner: Arc<dyn StorageAdapter>, sched: Arc<SeamScheduler>, actor: usize) -> Self {
        Self {
            inner,
            sched,
            actor,
        }
    }
}

#[async_trait::async_trait]
impl StorageAdapter for ScheduledStorage {
    async fn read_text(&self, uri: &str) -> StorageResult<String> {
        let _turn = self.sched.enter(self.actor);
        self.inner.read_text(uri).await
    }
    async fn read_text_if_exists(&self, uri: &str) -> StorageResult<Option<String>> {
        let _turn = self.sched.enter(self.actor);
        self.inner.read_text_if_exists(uri).await
    }
    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<String>> {
        let _turn = self.sched.enter(self.actor);
        self.inner.read_text_if_exists_bounded(uri, max_bytes).await
    }
    async fn read_text_versioned_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<(String, String)>> {
        let _turn = self.sched.enter(self.actor);
        self.inner
            .read_text_versioned_if_exists_bounded(uri, max_bytes)
            .await
    }
    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<Vec<u8>>> {
        let _turn = self.sched.enter(self.actor);
        self.inner
            .read_bytes_if_exists_bounded(uri, max_bytes)
            .await
    }
    async fn write_text(&self, uri: &str, contents: &str) -> StorageResult<()> {
        let _turn = self.sched.enter(self.actor);
        self.inner.write_text(uri, contents).await
    }
    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> StorageResult<()> {
        let _turn = self.sched.enter(self.actor);
        self.inner.write_bytes(uri, contents).await
    }
    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> StorageResult<bool> {
        let _turn = self.sched.enter(self.actor);
        self.inner.write_text_if_absent(uri, contents).await
    }
    async fn exists(&self, uri: &str) -> StorageResult<bool> {
        let _turn = self.sched.enter(self.actor);
        self.inner.exists(uri).await
    }
    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> StorageResult<()> {
        let _turn = self.sched.enter(self.actor);
        self.inner.rename_text(from_uri, to_uri).await
    }
    async fn delete(&self, uri: &str) -> StorageResult<()> {
        let _turn = self.sched.enter(self.actor);
        self.inner.delete(uri).await
    }
    async fn list_dir(&self, dir_uri: &str) -> StorageResult<Vec<String>> {
        let _turn = self.sched.enter(self.actor);
        self.inner.list_dir(dir_uri).await
    }
    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: omnigraph::storage::ListDirBounds,
    ) -> StorageResult<Vec<String>> {
        let _turn = self.sched.enter(self.actor);
        self.inner
            .list_dir_bounded(dir_uri, matching_suffix, bounds)
            .await
    }
    async fn read_text_versioned(&self, uri: &str) -> StorageResult<(String, String)> {
        let _turn = self.sched.enter(self.actor);
        self.inner.read_text_versioned(uri).await
    }
    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> StorageResult<Option<String>> {
        let _turn = self.sched.enter(self.actor);
        self.inner
            .write_text_if_match(uri, contents, expected_version)
            .await
    }
    async fn delete_prefix(&self, prefix_uri: &str) -> StorageResult<()> {
        let _turn = self.sched.enter(self.actor);
        self.inner.delete_prefix(prefix_uri).await
    }
}

/// One writer's kill wrapper if it is the dying one, whether `RecoveryRequired` is
/// legal, its fault wrapper, the scheduler and the schema handshake.
type WriterCtx = (
    Option<Arc<WriterKillStorage>>,
    bool,
    Option<Arc<WriterFaultStorage>>,
    Option<Arc<SeamScheduler>>,
    Option<Arc<SchemaContention>>,
);

/// Makes a schema apply land between two data commits. The first apply waits for the
/// first data commit, and every writer holds its last op back until that apply has
/// committed. All other ops and applies race freely. Without this it depends on the
/// load of the machine whether the applies fall among the writers at all.
///
/// Not used with the seam scheduler: an actor that waits here and is drawn never
/// reaches its turn, which ends as an escape.
pub struct SchemaContention {
    data_commits: std::sync::atomic::AtomicUsize,
    applies: std::sync::atomic::AtomicUsize,
}

impl SchemaContention {
    const POLL: std::time::Duration = std::time::Duration::from_millis(1);

    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            data_commits: std::sync::atomic::AtomicUsize::new(0),
            applies: std::sync::atomic::AtomicUsize::new(0),
        })
    }
    pub fn note_data_commit(&self) {
        self.data_commits
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    pub fn note_apply(&self) {
        self.applies
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
    pub async fn wait_first_data_commit(&self) {
        while self.data_commits.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::time::sleep(Self::POLL).await;
        }
    }
    pub async fn wait_first_apply(&self) {
        while self.applies.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::time::sleep(Self::POLL).await;
        }
    }
}

/// One writer's whole life on its own thread. Returns its claim log, recovery reopens
/// and fault retries.
fn writer_life(
    root: &str,
    storage: Arc<dyn StorageAdapter>,
    writer: usize,
    ops: usize,
    // The runtime, id and workload seeds.
    seeds3: (u64, u64, u64),
    start: Arc<std::sync::Barrier>,
    kill_ctx: WriterCtx,
) -> (Vec<ClaimedWrite>, usize, usize) {
    let (runtime_seed, ulid_seed, workload_seed) = seeds3;
    let (kill, recovery_legal, fault, sched, contention) = kill_ctx;
    // `rand::rng()` is per thread, so each actor reseeds its own.
    let _ = rand::rng().reseed();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        // Real time, for every actor: several runtimes cannot share one virtual clock.
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("writer runtime");
    runtime.block_on(Box::pin(async move {
        // These seams are thread-local, so each writer's ids and times are
        // deterministic whatever the interleaving.
        let _ids = omnigraph::dst_ids::IDS
            .install(Arc::new(omnigraph::dst_ids::SeededUlids::new(ulid_seed)));
        let _clock = omnigraph::dst_clock::CLOCK
            .install(Arc::new(omnigraph::dst_clock::LogicalClock::default()));
        // Waiting for an engine gate takes turns too (`omnigraph::dst_gate`). Until the
        // scheduler is armed the hook returns `None` and the gates block as usual.
        let _gate = sched.as_ref().map(|s| {
            let hook_sched = s.clone();
            omnigraph::dst_gate::GATE.install(Arc::new(omnigraph::dst_gate::TurnFn(move || {
                hook_sched
                    .enter(writer)
                    .map(|g| Box::new(g) as Box<dyn std::any::Any + Send>)
            })))
        });

        let storage_for_reopen = storage.clone();
        let mut db = Session::from_defaults(
            Arc::new(
                Omnigraph::open_with_storage(root, storage)
                    .await
                    .expect("writer handle on shared root"),
            ),
            SessionSettings::default(),
        );
        let _finish = sched.as_ref().map(|s| s.finish_on_drop(writer));
        // Without it a fast writer finishes before a slow one has opened its handle,
        // and the universe runs in sequence.
        start.wait();
        // Only after the barrier: see `WriterFaultStorage::armed`.
        if let Some(f) = &fault {
            f.arm();
        }
        if let Some(s) = &sched {
            s.arm();
        }
        let mut stream = SplitMix64(workload_seed);
        let own_key = format!("cw{writer}");
        let mut claims: Vec<ClaimedWrite> = Vec::with_capacity(ops);
        let mut reopens = 0usize;
        let mut fault_retries = 0usize;
        let mut died = false;

        for op in 0..ops {
            if op + 1 == ops
                && let Some(handshake) = &contention
            {
                handshake.wait_first_apply().await;
            }
            // Op 0 creates the writer's own key, the first half stays on it, and the
            // second half contends for the shared keys.
            let (query, key) = if op == 0 {
                ("insert_person", own_key.clone())
            } else if op < ops / 2 {
                ("set_age", own_key.clone())
            } else {
                let k = SHARED_KEYS[(stream.next_u64() % SHARED_KEYS.len() as u64) as usize];
                ("set_age", k.to_string())
            };
            let value = encode_value(writer, op);
            let params = mixed_params(&[("$name", key.as_str())], &[("$age", value)]);

            let mut occ_retries = 0usize;
            loop {
                let result = mutate_on(&db, "main", MUTATION_QUERIES, query, &params).await;
                // The wrapper decides whether the writer died, not the result: an op
                // can succeed when the call that died was a best-effort write after its
                // commit.
                if kill.as_ref().is_some_and(|k| k.dead()) {
                    let outcome = match &result {
                        Ok(_) => ClaimOutcome::Committed,
                        Err(_) => ClaimOutcome::Indeterminate,
                    };
                    claims.push(ClaimedWrite {
                        writer,
                        op,
                        key: key.clone(),
                        value,
                        outcome,
                        occ_retries,
                    });
                    died = true;
                    break;
                }
                match result {
                    Ok(_) => break,
                    Err(err) => {
                        let rendered = format!("{err:?}");
                        // Legal after a peer's death or an injected fault. The remedy
                        // is a read-write reopen, which must itself succeed.
                        if recovery_legal && rendered.contains("RecoveryRequired") {
                            match Omnigraph::open_with_storage(root, storage_for_reopen.clone())
                                .await
                            {
                                Ok(fresh) => {
                                    db = Session::from_defaults(
                                        Arc::new(fresh),
                                        db.settings().clone(),
                                    )
                                }
                                Err(e) => {
                                    let re = format!("{e:?}");
                                    // The reopen met an injected fault, so try the
                                    // whole op again.
                                    if re.contains(crate::harness::FAULT_MARKER) {
                                        fault_retries += 1;
                                        occ_retries += 1;
                                        assert!(
                                            occ_retries < 256,
                                            "writer {writer} op {op}: retry budget \
                                             exhausted reopening under faults"
                                        );
                                        tokio::task::yield_now().await;
                                        continue;
                                    }
                                    panic!(
                                        "writer {writer} op {op}: recovery REOPEN failed \
                                         after RecoveryRequired (failing-reopen shape): {re}"
                                    );
                                }
                            }
                            reopens += 1;
                            occ_retries += 1;
                            assert!(
                                occ_retries < 256,
                                "writer {writer} op {op}: retry budget exhausted on \
                                 {key} across recovery reopens"
                            );
                            tokio::task::yield_now().await;
                            continue;
                        }
                        if rendered.contains(crate::harness::FAULT_MARKER) {
                            fault_retries += 1;
                            occ_retries += 1;
                            assert!(
                                occ_retries < 256,
                                "writer {writer} op {op}: retry budget exhausted on \
                                 {key} under injected faults"
                            );
                            tokio::task::yield_now().await;
                            continue;
                        }
                        assert!(
                            rendered.contains("kind: Conflict"),
                            "writer {writer} op {op} ({query} {key}): illegal rejection \
                             in a concurrent universe: {rendered}"
                        );
                        occ_retries += 1;
                        assert!(
                            occ_retries < 256,
                            "writer {writer} op {op}: OCC retry budget exhausted on \
                             {key} — progress violation under contention"
                        );
                        tokio::task::yield_now().await;
                    }
                }
            }
            if died {
                break;
            }
            claims.push(ClaimedWrite {
                writer,
                op,
                key,
                value,
                outcome: ClaimOutcome::Committed,
                occ_retries,
            });
            if let Some(handshake) = &contention {
                handshake.note_data_commit();
            }
            // A short seeded pause in real time. Without it a writer that just finished
            // re-enters the write path before any waiter wakes, and each writer runs
            // all its ops in one streak.
            let think_us = stream.next_u64() % 500;
            tokio::time::sleep(std::time::Duration::from_micros(think_us)).await;
        }
        // The scheduler must forget this actor before the handle goes
        // ([`SeamScheduler::finish_on_drop`]). The drops make no storage call.
        drop(_finish);
        drop(_gate);
        drop(db);
        (claims, reopens, fault_retries)
    }))
}

/// The schema actor: each apply adds an optional property while the writers race.
/// Returns (applies, conflicts retried). Only a conflict is legal, when the graph head
/// moved between capture and publish.
fn schema_life(
    root: &str,
    storage: Arc<dyn StorageAdapter>,
    ops: usize,
    seeds3: (u64, u64, u64),
    start: Arc<std::sync::Barrier>,
    sched_ctx: Option<(Arc<SeamScheduler>, usize)>,
    contention: Option<Arc<SchemaContention>>,
) -> (usize, usize) {
    let (runtime_seed, ulid_seed, workload_seed) = seeds3;
    let _ = rand::rng().reseed();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("schema runtime");
    runtime.block_on(Box::pin(async move {
        let _ids = omnigraph::dst_ids::IDS
            .install(Arc::new(omnigraph::dst_ids::SeededUlids::new(ulid_seed)));
        let _clock = omnigraph::dst_clock::CLOCK
            .install(Arc::new(omnigraph::dst_clock::LogicalClock::default()));
        let _gate = sched_ctx.as_ref().map(|(s, actor)| {
            let (hook_sched, hook_actor) = (s.clone(), *actor);
            omnigraph::dst_gate::GATE.install(Arc::new(omnigraph::dst_gate::TurnFn(move || {
                hook_sched
                    .enter(hook_actor)
                    .map(|g| Box::new(g) as Box<dyn std::any::Any + Send>)
            })))
        });
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::open_with_storage(root, storage)
                    .await
                    .expect("schema-actor handle on shared root"),
            ),
            SessionSettings::default(),
        );
        let _finish = sched_ctx
            .as_ref()
            .map(|(s, actor)| s.finish_on_drop(*actor));
        start.wait();
        if let Some((s, _)) = &sched_ctx {
            s.arm();
        }
        let mut committed = 0usize;
        let mut retries = 0usize;
        // Pauses spread the applies over the writers' life. The gate's lock prefers the
        // exclusive side, so a burst would run every apply before the first data
        // commit.
        let mut stream = SplitMix64(workload_seed);
        for count in 1..=ops {
            let pause_ms = 2 + stream.next_u64() % 30;
            tokio::time::sleep(std::time::Duration::from_millis(pause_ms)).await;
            if count == 1
                && let Some(handshake) = &contention
            {
                handshake.wait_first_data_commit().await;
            }
            let desired = schema_with_extras(count);
            let mut occ_retries = 0usize;
            loop {
                match Box::pin(db.apply_schema(&desired)).await {
                    Ok(_) => break,
                    Err(err) => {
                        let rendered = format!("{err:?}");
                        assert!(
                            rendered.contains("kind: Conflict"),
                            "schema apply {count}: illegal rejection while racing \
                             live writers: {rendered}"
                        );
                        occ_retries += 1;
                        assert!(
                            occ_retries < 256,
                            "schema apply {count}: livelocked on legal conflicts"
                        );
                        retries += 1;
                    }
                }
            }
            committed += 1;
            if let Some(handshake) = &contention {
                handshake.note_apply();
            }
        }
        (committed, retries)
    }))
}

/// The maintenance actor. Returns (ops, conflicts retried, Cleanups). Only a conflict
/// is legal.
fn maintenance_life(
    root: &str,
    storage: Arc<dyn StorageAdapter>,
    ops: usize,
    seeds3: (u64, u64, u64),
    start: Arc<std::sync::Barrier>,
    // The scheduler and this actor's id in it.
    sched_ctx: Option<(Arc<SeamScheduler>, usize)>,
) -> (usize, usize, usize) {
    let (runtime_seed, ulid_seed, workload_seed) = seeds3;
    let _ = rand::rng().reseed();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("maintenance runtime");
    runtime.block_on(Box::pin(async move {
        let _ids = omnigraph::dst_ids::IDS
            .install(Arc::new(omnigraph::dst_ids::SeededUlids::new(ulid_seed)));
        let _clock = omnigraph::dst_clock::CLOCK
            .install(Arc::new(omnigraph::dst_clock::LogicalClock::default()));
        let _gate = sched_ctx.as_ref().map(|(s, actor)| {
            let (hook_sched, hook_actor) = (s.clone(), *actor);
            omnigraph::dst_gate::GATE.install(Arc::new(omnigraph::dst_gate::TurnFn(move || {
                hook_sched
                    .enter(hook_actor)
                    .map(|g| Box::new(g) as Box<dyn std::any::Any + Send>)
            })))
        });
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::open_with_storage(root, storage)
                    .await
                    .expect("maintenance handle on shared root"),
            ),
            SessionSettings::default(),
        );
        let _finish = sched_ctx
            .as_ref()
            .map(|(s, actor)| s.finish_on_drop(*actor));
        start.wait();
        if let Some((s, _)) = &sched_ctx {
            s.arm();
        }
        let mut stream = SplitMix64(workload_seed);
        let mut committed = 0usize;
        let mut retries = 0usize;
        let mut cleanups = 0usize;
        for op in 0..ops {
            let kind = stream.next_u64() % 3;
            let mut occ_retries = 0usize;
            loop {
                let result = match kind {
                    0 => Box::pin(db.ensure_indices_as(None)).await.map(|_| ()),
                    1 => crate::harness::optimize_to_completion(&db).await,
                    _ => Box::pin(db.cleanup_as(
                        CleanupPolicyOptions {
                            keep_versions: Some(1),
                            older_than: None,
                        },
                        None,
                    ))
                    .await
                    .map(|_| ()),
                };
                match result {
                    Ok(()) => break,
                    Err(err) => {
                        let rendered = format!("{err:?}");
                        assert!(
                            rendered.contains("kind: Conflict"),
                            "maintenance op {op} (kind {kind}): illegal rejection while \
                             racing live writers: {rendered}"
                        );
                        occ_retries += 1;
                        assert!(
                            occ_retries < 256,
                            "maintenance op {op} (kind {kind}): retry budget exhausted"
                        );
                        tokio::task::yield_now().await;
                    }
                }
            }
            committed += 1;
            retries += occ_retries;
            if kind == 2 {
                cleanups += 1;
            }
            let think_us = stream.next_u64() % 500;
            tokio::time::sleep(std::time::Duration::from_micros(think_us)).await;
        }
        drop(_finish);
        drop(_gate);
        drop(db);
        (committed, retries, cleanups)
    }))
}

/// The branch actor. Returns (claims, merges, conflicts retried). Only a conflict is
/// legal on any verb.
fn branch_life(
    root: &str,
    storage: Arc<dyn StorageAdapter>,
    actor: usize,
    cycles: usize,
    seeds3: (u64, u64, u64),
    start: Arc<std::sync::Barrier>,
    sched: Option<Arc<SeamScheduler>>,
) -> (Vec<ClaimedWrite>, usize, usize) {
    let (runtime_seed, ulid_seed, workload_seed) = seeds3;
    let _ = rand::rng().reseed();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("branch actor runtime");
    runtime.block_on(Box::pin(async move {
        let _ids = omnigraph::dst_ids::IDS
            .install(Arc::new(omnigraph::dst_ids::SeededUlids::new(ulid_seed)));
        let _clock = omnigraph::dst_clock::CLOCK
            .install(Arc::new(omnigraph::dst_clock::LogicalClock::default()));
        let _gate = sched.as_ref().map(|s| {
            let (hook_sched, hook_actor) = (s.clone(), actor);
            omnigraph::dst_gate::GATE.install(Arc::new(omnigraph::dst_gate::TurnFn(move || {
                hook_sched
                    .enter(hook_actor)
                    .map(|g| Box::new(g) as Box<dyn std::any::Any + Send>)
            })))
        });
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::open_with_storage(root, storage)
                    .await
                    .expect("branch actor handle on shared root"),
            ),
            SessionSettings::default(),
        );
        let _finish = sched.as_ref().map(|s| s.finish_on_drop(actor));
        start.wait();
        if let Some(s) = &sched {
            s.arm();
        }
        let mut stream = SplitMix64(workload_seed);
        let mut claims: Vec<ClaimedWrite> = Vec::new();
        let mut merges = 0usize;
        let mut retries = 0usize;

        // Retry a verb until it succeeds; returns the conflicts met.
        macro_rules! attempt {
            ($what:expr, $call:expr) => {{
                let mut occ = 0usize;
                loop {
                    match $call.await {
                        Ok(_) => break,
                        Err(err) => {
                            let rendered = format!("{err:?}");
                            assert!(
                                rendered.contains("kind: Conflict"),
                                "branch actor {}: illegal rejection racing live \
                                 writers: {rendered}",
                                $what
                            );
                            occ += 1;
                            assert!(occ < 256, "branch actor {}: retry budget", $what);
                            tokio::task::yield_now().await;
                        }
                    }
                }
                occ
            }};
        }

        for cycle in 0..cycles {
            let branch = format!("cb{cycle}");
            retries += attempt!(
                format!("branch_create {branch}"),
                Box::pin(db.branch_create(&branch))
            );
            for j in 0..BRANCH_WRITES_PER_CYCLE {
                let op = cycle * BRANCH_WRITES_PER_CYCLE + j;
                let key = format!("bw{cycle}x{j}");
                let value = encode_value(actor, op);
                let params = mixed_params(&[("$name", key.as_str())], &[("$age", value)]);
                retries += attempt!(
                    format!("branch write {key}"),
                    mutate_on(&db, &branch, MUTATION_QUERIES, "insert_person", &params)
                );
                claims.push(ClaimedWrite {
                    writer: actor,
                    op,
                    key,
                    value,
                    outcome: ClaimOutcome::Committed,
                    occ_retries: 0,
                });
            }
            retries += attempt!(
                format!("branch_merge {branch}"),
                Box::pin(db.branch_merge(&branch, "main"))
            );
            merges += 1;
            retries += attempt!(
                format!("branch_delete {branch}"),
                Box::pin(db.branch_delete(&branch))
            );
            let think_us = stream.next_u64() % 500;
            tokio::time::sleep(std::time::Duration::from_micros(think_us)).await;
        }
        drop(_finish);
        drop(_gate);
        drop(db);
        (claims, merges, retries)
    }))
}

/// A reader actor: reads main while the writers race, through a new read-only handle
/// each round. Each check panics on failure.
///
/// 1. No open or read fails.
/// 2. A scan returns no person twice.
/// 3. A person last written by the same writer as before does not go back to an earlier
///    op of that writer.
fn reader_life(
    root: &str,
    storage: Arc<dyn StorageAdapter>,
    reader: usize,
    rounds: usize,
    runtime_seed: u64,
    start: Arc<std::sync::Barrier>,
) -> usize {
    let _ = rand::rng().reseed();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(
            &runtime_seed.to_le_bytes(),
        ))
        .build_local(Default::default())
        .expect("build the reader actor's current-thread runtime");
    runtime.block_on(Box::pin(async move {
        start.wait();
        // The last (writer, op) seen per person.
        let mut seen: BTreeMap<String, (usize, usize)> = BTreeMap::new();
        let mut completed = 0usize;
        for round in 0..rounds {
            let db = Session::from_defaults(
                Arc::new(
                    Box::pin(Omnigraph::open_read_only_with_storage(
                        root,
                        storage.clone(),
                    ))
                    .await
                    .unwrap_or_else(|e| {
                        panic!(
                            "reader {reader} round {round}: read-only OPEN failed mid-storm: {e:?}"
                        )
                    }),
                ),
                SessionSettings::default(),
            );
            let rows = person_rows_target(&db, ReadTarget::branch("main")).await;
            for pair in rows.windows(2) {
                assert!(
                    pair[0].0 != pair[1].0,
                    "reader {reader} round {round}: DUPLICATE person rows for \
                     {:?} — one logical row, two physical rows (born-on-both class)",
                    pair[0].0
                );
            }
            let q = query_main(&db, MUTATION_QUERIES, "all_persons", &Default::default())
                .await
                .unwrap_or_else(|e| {
                    panic!(
                        "reader {reader} round {round}: query path ERRORED while \
                         writers race (poisoned-read class): {e:?}"
                    )
                });
            let _ = q.num_rows();
            for (name, age, _) in &rows {
                if let Some((w, op)) = decode_value(*age) {
                    if let Some(&(pw, pop)) = seen.get(name)
                        && pw == w
                    {
                        assert!(
                            op >= pop,
                            "reader {reader} round {round}: {name} moved BACKWARD \
                             in writer {w}'s program order ({pop} -> {op}) — \
                             non-monotone live read"
                        );
                    }
                    seen.insert(name.clone(), (w, op));
                }
            }
            drop(db);
            completed += 1;
            tokio::task::yield_now().await;
        }
        completed
    }))
}

pub fn run_concurrent_universe(root: &str, sc: &ConcurrentScenario) -> ConcurrentReport {
    assert!(
        sc.writers >= 2,
        "a concurrent universe needs at least two writers"
    );
    assert!(sc.ops_per_writer >= 2, "each writer needs at least two ops");
    println!(
        "dst concurrent universe [root={root} seed={} writers={} ops_per_writer={} \
         maintenance_ops={} schema_ops={} kill_writer={:?} branch_cycles={}] \
         envelope=bite+oracles-hold (no replay claim)",
        sc.seed,
        sc.writers,
        sc.ops_per_writer,
        sc.maintenance_ops,
        sc.schema_ops,
        sc.kill_writer,
        sc.branch_cycles
    );

    let mut seeds = SplitMix64(sc.seed);
    let setup_runtime_seed = seeds.next_u64();
    let setup_ulid_seed = seeds.next_u64();
    let entropy_seed = seeds.next_u64();
    let writer_seeds: Vec<(u64, u64, u64)> = (0..sc.writers)
        .map(|_| (seeds.next_u64(), seeds.next_u64(), seeds.next_u64()))
        .collect();
    let maintenance_seeds =
        (sc.maintenance_ops > 0).then(|| (seeds.next_u64(), seeds.next_u64(), seeds.next_u64()));
    let branch_seeds =
        (sc.branch_cycles > 0).then(|| (seeds.next_u64(), seeds.next_u64(), seeds.next_u64()));
    let reader_seeds: Vec<u64> = (0..sc.readers).map(|_| seeds.next_u64()).collect();
    let fault_seeds: Vec<u64> = if sc.writer_fault_pct > 0 {
        (0..sc.writers).map(|_| seeds.next_u64()).collect()
    } else {
        Vec::new()
    };
    assert!(
        !(sc.schema_ops > 0 && sc.branch_cycles > 0),
        "schema_ops races the mono-branch refusal: a branch actor makes every \
         apply a vacuous legal conflict — arm one or the other"
    );
    let schema_seeds =
        (sc.schema_ops > 0).then(|| (seeds.next_u64(), seeds.next_u64(), seeds.next_u64()));
    let contention = (sc.schema_ops > 0 && !sc.seam_schedule).then(SchemaContention::new);
    assert!(
        contention.is_none() || sc.ops_per_writer >= 2,
        "the schema handshake holds each writer's last op until the first apply, \
         which waits for a first data commit: one op per writer would deadlock"
    );

    crate::harness::clear_process_slots();
    crate::env_knobs::require_pool_env();
    crate::entropy::arm(entropy_seed);

    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("dst-concurrent-universe".into())
            .stack_size(crate::harness::UNIVERSE_STACK_BYTES)
            .spawn_scoped(scope, || {
                let _ = rand::rng().reseed();
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_time()
                    .rng_seed(tokio::runtime::RngSeed::from_bytes(
                        &setup_runtime_seed.to_le_bytes(),
                    ))
                    .build_local(Default::default())
                    .expect("setup runtime");

                let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());

                let _setup_ids = omnigraph::dst_ids::IDS.install(Arc::new(
                    omnigraph::dst_ids::SeededUlids::new(setup_ulid_seed),
                ));
                let _setup_clock = omnigraph::dst_clock::CLOCK
                    .install(Arc::new(omnigraph::dst_clock::LogicalClock::default()));
                let (setup_ids, base_map) = runtime.block_on(Box::pin(async {
                    let db = Session::from_defaults(
                        Arc::new(
                            Omnigraph::init_with_storage(
                                root,
                                TEST_SCHEMA,
                                storage.clone(),
                                InitOptions::default(),
                            )
                            .await
                            .expect("init shared root"),
                        ),
                        SessionSettings::default(),
                    );
                    db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
                        .await
                        .expect("load fixtures");
                    let ids: BTreeSet<String> = db
                        .list_commits(Some("main"))
                        .await
                        .expect("setup commits")
                        .iter()
                        .map(|c| c.graph_commit_id.clone())
                        .collect();
                    let base =
                        person_map(&person_rows_target(&db, ReadTarget::branch("main")).await);
                    drop(db);
                    (ids, base)
                }));

                // Count every actor that waits at the barrier. It is cyclic, so with a
                // count too low the first ones pass and the last one waits forever.
                let participants = sc.writers
                    + usize::from(maintenance_seeds.is_some())
                    + usize::from(branch_seeds.is_some())
                    + usize::from(schema_seeds.is_some())
                    + sc.readers;
                let start = Arc::new(std::sync::Barrier::new(participants));
                let kill_storage: Option<Arc<WriterKillStorage>> = sc
                    .kill_writer
                    .map(|(_, k)| Arc::new(WriterKillStorage::new(storage.clone(), k)));
                // Only these can make a writer's `RecoveryRequired` legal.
                let recovery_legal = sc.kill_writer.is_some() || sc.writer_fault_pct > 0;
                let fault_storages: Vec<Option<Arc<WriterFaultStorage>>> = (0..sc.writers)
                    .map(|w| {
                        let is_dying = sc.kill_writer.is_some_and(|(kw, _)| kw == w);
                        (!is_dying && sc.writer_fault_pct > 0).then(|| {
                            Arc::new(WriterFaultStorage::new(
                                storage.clone(),
                                fault_seeds[w],
                                sc.writer_fault_pct,
                            ))
                        })
                    })
                    .collect();
                // The ids here must match `lance_faults::actor_from_thread`: the
                // writers from 0, then the branch actor, whose claims carry the same
                // id, then maintenance, then schema.
                let scheduler: Option<Arc<SeamScheduler>> = sc
                    .seam_schedule
                    .then(|| SeamScheduler::new(sc.seed ^ SEAM_SCHED_SALT));
                if let Some(s) = &scheduler {
                    for w in 0..sc.writers {
                        s.register(w);
                    }
                    if schema_seeds.is_some() {
                        s.register(sc.writers + 2);
                    }
                    if branch_seeds.is_some() {
                        s.register(sc.writers);
                    }
                    if maintenance_seeds.is_some() {
                        s.register(sc.writers + 1);
                    }
                    crate::lance_faults::install();
                    if sc.park_deleter_hold && branch_seeds.is_some() {
                        s.arm_directed_hold(sc.writers);
                    }
                }
                crate::lance_faults::set_seam_scheduler(scheduler.clone().map(|s| (s, sc.writers)));
                type BranchStats = (Vec<ClaimedWrite>, usize, usize);
                #[allow(clippy::type_complexity)]
                let (results, maintenance_stats, branch_stats, reader_rounds, schema_stats): (
                    Vec<(Vec<ClaimedWrite>, usize, usize)>,
                    (usize, usize, usize),
                    BranchStats,
                    usize,
                    (usize, usize),
                ) = std::thread::scope(|writers| {
                    let handles: Vec<_> = writer_seeds
                        .iter()
                        .enumerate()
                        .map(|(w, &seeds3)| {
                            let start = start.clone();
                            let (writer_storage, kill): (
                                Arc<dyn StorageAdapter>,
                                Option<Arc<WriterKillStorage>>,
                            ) = match (&sc.kill_writer, &kill_storage) {
                                (Some((kw, _)), Some(ks)) if *kw == w => {
                                    (ks.clone() as Arc<dyn StorageAdapter>, Some(ks.clone()))
                                }
                                _ => match &fault_storages[w] {
                                    Some(fs) => (fs.clone() as Arc<dyn StorageAdapter>, None),
                                    None => (storage.clone(), None),
                                },
                            };
                            let fault = fault_storages[w].clone();
                            let writer_storage: Arc<dyn StorageAdapter> = match &scheduler {
                                Some(s) => {
                                    Arc::new(ScheduledStorage::new(writer_storage, s.clone(), w))
                                }
                                None => writer_storage,
                            };
                            let sched = scheduler.clone();
                            let contention = contention.clone();
                            std::thread::Builder::new()
                                .name(format!("dst-writer-{w}"))
                                .stack_size(crate::harness::UNIVERSE_STACK_BYTES)
                                .spawn_scoped(writers, move || {
                                    writer_life(
                                        root,
                                        writer_storage,
                                        w,
                                        sc.ops_per_writer,
                                        seeds3,
                                        start,
                                        (kill, recovery_legal, fault, sched, contention),
                                    )
                                })
                                .expect("spawn writer thread")
                        })
                        .collect();
                    let maintenance_handle = maintenance_seeds.map(|seeds3| {
                        let maint_actor = sc.writers + 1;
                        let storage: Arc<dyn StorageAdapter> = match &scheduler {
                            Some(s) => Arc::new(ScheduledStorage::new(
                                storage.clone(),
                                s.clone(),
                                maint_actor,
                            )),
                            None => storage.clone(),
                        };
                        let sched_ctx = scheduler.clone().map(|s| (s, maint_actor));
                        let start = start.clone();
                        std::thread::Builder::new()
                            .name("dst-maintenance".into())
                            .stack_size(crate::harness::UNIVERSE_STACK_BYTES)
                            .spawn_scoped(writers, move || {
                                maintenance_life(
                                    root,
                                    storage,
                                    sc.maintenance_ops,
                                    seeds3,
                                    start,
                                    sched_ctx,
                                )
                            })
                            .expect("spawn maintenance thread")
                    });
                    let schema_handle = schema_seeds.map(|seeds3| {
                        let schema_actor = sc.writers + 2;
                        let storage: Arc<dyn StorageAdapter> = match &scheduler {
                            Some(s) => Arc::new(ScheduledStorage::new(
                                storage.clone(),
                                s.clone(),
                                schema_actor,
                            )),
                            None => storage.clone(),
                        };
                        let sched_ctx = scheduler.clone().map(|s| (s, schema_actor));
                        let start = start.clone();
                        let contention = contention.clone();
                        std::thread::Builder::new()
                            .name("dst-schema-actor".into())
                            .stack_size(crate::harness::UNIVERSE_STACK_BYTES)
                            .spawn_scoped(writers, move || {
                                schema_life(
                                    root,
                                    storage,
                                    sc.schema_ops,
                                    seeds3,
                                    start,
                                    sched_ctx,
                                    contention,
                                )
                            })
                            .expect("spawn schema actor thread")
                    });
                    let branch_handle = branch_seeds.map(|seeds3| {
                        let storage: Arc<dyn StorageAdapter> = match &scheduler {
                            Some(s) => Arc::new(ScheduledStorage::new(
                                storage.clone(),
                                s.clone(),
                                sc.writers,
                            )),
                            None => storage.clone(),
                        };
                        let sched = scheduler.clone();
                        let start = start.clone();
                        std::thread::Builder::new()
                            .name("dst-branch-actor".into())
                            .stack_size(crate::harness::UNIVERSE_STACK_BYTES)
                            .spawn_scoped(writers, move || {
                                branch_life(
                                    root,
                                    storage,
                                    sc.writers,
                                    sc.branch_cycles,
                                    seeds3,
                                    start,
                                    sched,
                                )
                            })
                            .expect("spawn branch actor thread")
                    });
                    let reader_handles: Vec<_> = reader_seeds
                        .iter()
                        .enumerate()
                        .map(|(r, &rt_seed)| {
                            let storage = storage.clone();
                            let start = start.clone();
                            let rounds = 2 * sc.ops_per_writer;
                            std::thread::Builder::new()
                                .name(format!("dst-reader-{r}"))
                                .stack_size(crate::harness::UNIVERSE_STACK_BYTES)
                                .spawn_scoped(writers, move || {
                                    reader_life(root, storage, r, rounds, rt_seed, start)
                                })
                                .expect("spawn reader thread")
                        })
                        .collect();
                    let mut all = Vec::new();
                    for h in handles {
                        match h.join() {
                            Ok(r) => all.push(r),
                            Err(panic) => std::panic::resume_unwind(panic),
                        }
                    }
                    let schema_stats = match schema_handle {
                        None => (0usize, 0usize),
                        Some(h) => match h.join() {
                            Ok(s) => s,
                            Err(panic) => std::panic::resume_unwind(panic),
                        },
                    };
                    let m = match maintenance_handle {
                        None => (0, 0, 0),
                        Some(h) => match h.join() {
                            Ok(m) => m,
                            Err(panic) => std::panic::resume_unwind(panic),
                        },
                    };
                    let b = match branch_handle {
                        None => (Vec::new(), 0, 0),
                        Some(h) => match h.join() {
                            Ok(b) => b,
                            Err(panic) => std::panic::resume_unwind(panic),
                        },
                    };
                    let mut r_total = 0usize;
                    for h in reader_handles {
                        match h.join() {
                            Ok(r) => r_total += r,
                            Err(panic) => std::panic::resume_unwind(panic),
                        }
                    }
                    (all, m, b, r_total, schema_stats)
                });
                // The final audit takes no turns and must not count as unattributed
                // calls.
                crate::lance_faults::set_seam_scheduler(None);
                let (maintenance_committed, maintenance_retries, maintenance_cleanups) =
                    maintenance_stats;
                let (schema_committed, schema_retries) = schema_stats;
                let (branch_claims, branch_merges, branch_retries) = branch_stats;
                let branch_committed = branch_claims.len();
                let recovery_reopens: usize = results.iter().map(|(_, r, _)| *r).sum();
                let fault_retries: usize = results.iter().map(|(_, _, f)| *f).sum();
                let writer_faults_injected: usize = fault_storages
                    .iter()
                    .flatten()
                    .map(|fs| fs.injected())
                    .sum();
                let mut claims: Vec<ClaimedWrite> =
                    results.into_iter().flat_map(|(c, _, _)| c).collect();
                // A merge that drops one of these is a lost update like any other.
                claims.extend(branch_claims);

                let report = runtime.block_on(Box::pin(async {
                    let db = Session::from_defaults(
                        Arc::new(
                            Omnigraph::open_with_storage(root, storage.clone())
                                .await
                                .expect("open the post-race audit handle on the shared root"),
                        ),
                        SessionSettings::default(),
                    );

                    let commits = db.list_commits(Some("main")).await.expect("list commits");
                    let mut ids: Vec<String> =
                        commits.iter().map(|c| c.graph_commit_id.clone()).collect();
                    let unique: BTreeSet<&String> = ids.iter().collect();
                    if unique.len() != ids.len() {
                        let mut seen = BTreeSet::new();
                        let dup = ids
                            .iter()
                            .find(|id| !seen.insert(id.as_str()))
                            .expect("count mismatch implies a duplicate");
                        panic!(
                            "OCC invariant: duplicate graph_commit_id {dup} on main \
                             under concurrent writers"
                        );
                    }
                    ids.reverse(); // newest first as listed

                    let era_start = setup_ids.len();
                    assert!(
                        ids.len() >= era_start
                            && ids[..era_start].iter().all(|id| setup_ids.contains(id)),
                        "setup commits are not a prefix of main's lineage"
                    );

                    // Compare adjacent commits from the setup tip on, to name the write
                    // behind each one.
                    let maintenance_active = sc.maintenance_ops > 0;
                    let branch_active = sc.branch_cycles > 0;
                    let schema_active = sc.schema_ops > 0;
                    let mut below_horizon = 0usize;
                    let mut islands = 0usize;
                    let mut maintenance_commit_count = 0usize;
                    // In lineage order, `true` for a commit that changed a person.
                    let mut era_sequence: Vec<bool> = Vec::new();
                    let mut attributed: Vec<AttributedCommit> = Vec::new();
                    let mut prev: Option<BTreeMap<String, i64>> = None;
                    let mut s0: Option<BTreeMap<String, i64>> = None;
                    let mut tip_readable = false;
                    for (idx, id) in ids[era_start - 1..].iter().enumerate() {
                        match try_person_map(&db, id).await {
                            Err(e) => {
                                // Legal only if Cleanup can run, and then anywhere, not
                                // only at the start: a merge rewrites a table's version
                                // lineage, and each Cleanup retires ranges between
                                // rewrites. The commit after the gap has nothing to be
                                // compared with.
                                assert!(
                                    maintenance_active,
                                    "commit {id}: unreadable history with no \
                                     maintenance actor in the universe: {e}"
                                );
                                if idx > 0 {
                                    below_horizon += 1;
                                }
                                prev = None;
                                continue;
                            }
                            Ok(map) => {
                                match prev {
                                    None => {
                                        islands += 1;
                                        if idx == 0 {
                                            tip_readable = true;
                                            assert_eq!(
                                                map, base_map,
                                                "the setup tip no longer renders the \
                                                 fixture base"
                                            );
                                        }
                                        if s0.is_none() {
                                            s0 = Some(map.clone());
                                        }
                                    }
                                    Some(ref p) => {
                                        let mut changes: Vec<(String, i64)> = Vec::new();
                                        for (name, age) in &map {
                                            if p.get(name) != Some(age) {
                                                changes.push((name.clone(), *age));
                                            }
                                        }
                                        let removed: Vec<&String> =
                                            p.keys().filter(|k| !map.contains_key(*k)).collect();
                                        assert!(
                                            removed.is_empty(),
                                            "commit {id}: unexplained person \
                                             deletion(s) {removed:?} in an upsert-only \
                                             universe"
                                        );
                                        if changes.is_empty() {
                                            // Maintenance, recovery, a schema apply and
                                            // a branch create or delete write no
                                            // encoded value.
                                            assert!(
                                                maintenance_active
                                                    || recovery_legal
                                                    || branch_active
                                                    || schema_active,
                                                "commit {id}: empty person-diff with \
                                                 no maintenance actor, no dying \
                                                 writer, no branch actor, and no \
                                                 schema actor — unattributable commit"
                                            );
                                            maintenance_commit_count += 1;
                                            era_sequence.push(false);
                                        } else {
                                            era_sequence.push(true);
                                            // A merge of the branch actor carries its
                                            // whole cycle. Every other data commit
                                            // writes one key.
                                            let mut decoded: Vec<AttributedCommit> = changes
                                                .iter()
                                                .map(|(key, value)| {
                                                    let Some((writer, op)) = decode_value(*value)
                                                    else {
                                                        panic!(
                                                            "commit {id}: value {value} \
                                                             on {key} is not \
                                                             writer-encoded — \
                                                             unattributable write"
                                                        );
                                                    };
                                                    AttributedCommit {
                                                        commit_id: id.clone(),
                                                        writer,
                                                        op,
                                                        key: key.clone(),
                                                        value: *value,
                                                    }
                                                })
                                                .collect();
                                            if decoded.len() > 1 {
                                                assert!(
                                                    branch_active
                                                        && decoded
                                                            .iter()
                                                            .all(|a| a.writer == sc.writers),
                                                    "commit {id}: multi-key commit \
                                                     ({changes:?}) not owned by the \
                                                     branch actor — every data commit \
                                                     writes exactly one key"
                                                );
                                                decoded.sort_by_key(|a| a.op);
                                            }
                                            attributed.append(&mut decoded);
                                        }
                                    }
                                }
                                prev = Some(map);
                            }
                        }
                    }
                    let s0 = s0.expect("at least the head commit must be readable");

                    let head_rows = person_rows_target(&db, ReadTarget::branch("main")).await;
                    // A map would hide a person stored twice.
                    for pair in head_rows.windows(2) {
                        assert!(
                            pair[0].0 != pair[1].0,
                            "final audit: DUPLICATE person rows for {:?} — one \
                             logical row, two physical rows",
                            pair[0].0
                        );
                    }
                    let head = person_map(&head_rows);
                    assert_eq!(
                        prev.expect("at least one readable commit"),
                        head,
                        "history walk's last commit diverges from the live head"
                    );
                    let via_query =
                        query_main(&db, MUTATION_QUERIES, "all_persons", &Default::default())
                            .await
                            .expect("query channel at final audit")
                            .to_rust_json()
                            .expect("query rows render as JSON at final audit");
                    let mut query_map: BTreeMap<String, i64> = BTreeMap::new();
                    if let serde_json::Value::Array(rows) = via_query {
                        for row in rows {
                            let name = row["p.name"].as_str().unwrap_or_default().to_string();
                            let age = row["p.age"].as_i64().unwrap_or(i64::MIN);
                            query_map.insert(name, age);
                        }
                    }
                    assert_eq!(
                        query_map, head,
                        "query channel disagrees with the snapshot scan at final audit"
                    );

                    // With the whole history readable the full judge applies. Otherwise
                    // check what could be read, and the claims against the final state.
                    let _ = &s0; // used only by the `expect` above
                    let verdict = if below_horizon == 0 && tip_readable {
                        judge_concurrent(&claims, &attributed, &base_map, &head)
                    } else {
                        judge_attribution_consistency(&claims, &attributed)
                            .and_then(|()| judge_prefix_membership(&claims, &head, &base_map))
                    };
                    if let Err(violation) = verdict {
                        panic!("dst concurrent VIOLATION [seed={}]: {violation}", sc.seed);
                    }

                    // No universe may end with work left for recovery
                    // (`harness::recovery_residue`).
                    let residue = crate::harness::recovery_residue(&storage, root).await;
                    assert!(
                        residue.is_empty(),
                        "recovery residue survived the audit reopen: {residue:?}"
                    );

                    let alternations = attributed
                        .windows(2)
                        .filter(|p| p[0].writer != p[1].writer)
                        .count();
                    let (grant_log, sched_escapes) =
                        scheduler.as_ref().map(|s| s.snapshot()).unwrap_or_default();
                    let (sched_lance_turns, sched_unattributed) = scheduler
                        .as_ref()
                        .map(|s| s.lance_stats())
                        .unwrap_or_default();
                    let (sched_holds, sched_hold_released, sched_hold_starved) = scheduler
                        .as_ref()
                        .map(|s| s.hold_stats())
                        .unwrap_or_default();
                    ConcurrentReport {
                        sched_turns: grant_log.len(),
                        sched_escapes,
                        grant_log,
                        sched_lance_turns,
                        sched_unattributed,
                        sched_holds,
                        sched_hold_released,
                        sched_hold_starved,
                        committed: claims
                            .iter()
                            .filter(|c| c.outcome == ClaimOutcome::Committed)
                            .count(),
                        occ_retries: claims.iter().map(|c| c.occ_retries).sum(),
                        dead_writer_hit: kill_storage.as_ref().map(|k| k.dead()).unwrap_or(false),
                        dead_writer_label: kill_storage.as_ref().and_then(|k| k.killed_label()),
                        indeterminate: claims
                            .iter()
                            .filter(|c| c.outcome == ClaimOutcome::Indeterminate)
                            .count(),
                        recovery_reopens,
                        maintenance_committed,
                        maintenance_retries,
                        maintenance_cleanups,
                        maintenance_commits: maintenance_commit_count,
                        era_commits_between_data: era_sequence
                            .iter()
                            .enumerate()
                            .filter(|(i, data)| {
                                !**data
                                    && era_sequence[..*i].iter().any(|d| *d)
                                    && era_sequence[i + 1..].iter().any(|d| *d)
                            })
                            .count(),
                        schema_committed,
                        schema_retries,
                        below_horizon,
                        branch_committed,
                        branch_merges,
                        branch_retries,
                        reader_rounds,
                        writer_faults_injected,
                        fault_retries,
                        islands,
                        alternations,
                        attributed,
                        end_state: head.into_iter().collect(),
                    }
                }));

                drop(_setup_clock);
                drop(_setup_ids);
                report
            })
            .expect("spawn concurrent universe thread")
            .join()
            .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

// Every damaged input must fail its own check.
#[cfg(test)]
mod tests {
    use super::*;

    type JudgeFixture = (
        Vec<ClaimedWrite>,
        Vec<AttributedCommit>,
        BTreeMap<String, i64>,
        BTreeMap<String, i64>,
    );

    fn fixture() -> JudgeFixture {
        let base: BTreeMap<String, i64> = [("Alice".to_string(), 30)].into();
        let claims = vec![
            ClaimedWrite {
                writer: 0,
                op: 0,
                key: "cw0".into(),
                value: encode_value(0, 0),
                outcome: ClaimOutcome::Committed,
                occ_retries: 0,
            },
            ClaimedWrite {
                writer: 0,
                op: 1,
                key: "Alice".into(),
                value: encode_value(0, 1),
                outcome: ClaimOutcome::Committed,
                occ_retries: 1,
            },
            ClaimedWrite {
                writer: 1,
                op: 0,
                key: "Alice".into(),
                value: encode_value(1, 0),
                outcome: ClaimOutcome::Committed,
                occ_retries: 0,
            },
        ];
        let attributed = vec![
            AttributedCommit {
                commit_id: "c1".into(),
                writer: 0,
                op: 0,
                key: "cw0".into(),
                value: encode_value(0, 0),
            },
            AttributedCommit {
                commit_id: "c2".into(),
                writer: 1,
                op: 0,
                key: "Alice".into(),
                value: encode_value(1, 0),
            },
            AttributedCommit {
                commit_id: "c3".into(),
                writer: 0,
                op: 1,
                key: "Alice".into(),
                value: encode_value(0, 1),
            },
        ];
        let mut final_map = base.clone();
        for a in &attributed {
            final_map.insert(a.key.clone(), a.value);
        }
        (claims, attributed, base, final_map)
    }

    #[test]
    fn healthy_reconstruction_is_green() {
        let (claims, attributed, base, final_map) = fixture();
        judge_concurrent(&claims, &attributed, &base, &final_map).expect("healthy");
    }

    #[test]
    fn dropped_claim_reds_as_visible_but_unclaimed() {
        let (mut claims, attributed, base, final_map) = fixture();
        claims.retain(|c| !(c.writer == 1 && c.op == 0));
        let err = judge_concurrent(&claims, &attributed, &base, &final_map).unwrap_err();
        assert!(err.contains("VISIBLE-BUT-UNCLAIMED"), "wrong red: {err}");
    }

    #[test]
    fn dropped_commit_reds_as_lost_update() {
        let (claims, mut attributed, base, mut final_map) = fixture();
        // Writer 1's op is missing from the history and from the final state.
        attributed.retain(|a| !(a.writer == 1 && a.op == 0));
        final_map.insert("Alice".into(), encode_value(0, 1));
        let err = judge_concurrent(&claims, &attributed, &base, &final_map).unwrap_err();
        assert!(err.contains("LOST UPDATE"), "wrong red: {err}");
    }

    #[test]
    fn duplicated_commit_reds_as_double_apply() {
        let (claims, mut attributed, base, final_map) = fixture();
        let dup = attributed[1].clone();
        attributed.push(AttributedCommit {
            commit_id: "c4".into(),
            ..dup
        });
        let err = judge_concurrent(&claims, &attributed, &base, &final_map).unwrap_err();
        assert!(err.contains("DOUBLE-APPLY"), "wrong red: {err}");
    }

    #[test]
    fn reordered_writer_ops_red_as_program_order() {
        let (claims, mut attributed, base, final_map) = fixture();
        attributed.swap(0, 2);
        let err = judge_concurrent(&claims, &attributed, &base, &final_map).unwrap_err();
        assert!(err.contains("PROGRAM ORDER"), "wrong red: {err}");
    }

    #[test]
    fn wrong_final_state_reds_as_final_state() {
        let (claims, attributed, base, mut final_map) = fixture();
        final_map.insert("Alice".into(), 999_999);
        let err = judge_concurrent(&claims, &attributed, &base, &final_map).unwrap_err();
        assert!(err.contains("FINAL STATE"), "wrong red: {err}");
    }

    fn prefix_fixture() -> (
        Vec<ClaimedWrite>,
        BTreeMap<String, i64>,
        BTreeMap<String, i64>,
    ) {
        let base: BTreeMap<String, i64> = [("Alice".to_string(), 30)].into();
        let claim = |writer: usize, op: usize, key: &str| ClaimedWrite {
            writer,
            op,
            key: key.into(),
            value: encode_value(writer, op),
            outcome: ClaimOutcome::Committed,
            occ_retries: 0,
        };
        let claims = vec![
            claim(0, 0, "cw0"),
            claim(0, 1, "Alice"),
            claim(0, 2, "Alice"),
            claim(1, 0, "Alice"),
        ];
        // A legal state: Alice holds writer 0's last write.
        let s0: BTreeMap<String, i64> = [
            ("Alice".to_string(), encode_value(0, 2)),
            ("cw0".to_string(), encode_value(0, 0)),
        ]
        .into();
        (claims, s0, base)
    }

    #[test]
    fn prefix_healthy_is_green() {
        let (claims, s0, base) = prefix_fixture();
        judge_prefix_membership(&claims, &s0, &base).expect("healthy horizon");
    }

    #[test]
    fn prefix_phantom_value_is_red() {
        let (claims, mut s0, base) = prefix_fixture();
        s0.insert("Alice".into(), encode_value(3, 7));
        let err = judge_prefix_membership(&claims, &s0, &base).unwrap_err();
        assert!(err.contains("PREFIX PHANTOM"), "wrong red: {err}");
    }

    #[test]
    fn prefix_lost_key_is_red() {
        let (claims, mut s0, base) = prefix_fixture();
        s0.remove("cw0");
        let err = judge_prefix_membership(&claims, &s0, &base).unwrap_err();
        assert!(err.contains("PREFIX LOST KEY"), "wrong red: {err}");
    }

    #[test]
    fn prefix_lost_update_is_red() {
        let (claims, mut s0, base) = prefix_fixture();
        s0.insert("Alice".into(), 30);
        let err = judge_prefix_membership(&claims, &s0, &base).unwrap_err();
        assert!(err.contains("PREFIX LOST UPDATE"), "wrong red: {err}");
    }

    #[test]
    fn indeterminate_claim_may_be_absent() {
        let (mut claims, mut attributed, base, mut final_map) = fixture();
        claims.iter_mut().find(|c| c.writer == 1).unwrap().outcome = ClaimOutcome::Indeterminate;
        attributed.retain(|a| a.writer != 1);
        final_map.insert("Alice".into(), encode_value(0, 1));
        judge_concurrent(&claims, &attributed, &base, &final_map)
            .expect("absent indeterminate is legal");
    }

    #[test]
    fn indeterminate_claim_may_be_present() {
        let (mut claims, attributed, base, final_map) = fixture();
        claims.iter_mut().find(|c| c.writer == 1).unwrap().outcome = ClaimOutcome::Indeterminate;
        judge_concurrent(&claims, &attributed, &base, &final_map)
            .expect("applied indeterminate is legal");
    }

    #[test]
    fn prefix_indeterminate_only_key_may_be_absent() {
        let (mut claims, mut s0, base) = prefix_fixture();
        claims.iter_mut().find(|c| c.key == "cw0").unwrap().outcome = ClaimOutcome::Indeterminate;
        s0.remove("cw0");
        judge_prefix_membership(&claims, &s0, &base)
            .expect("indeterminate-only key absence is legal");
    }

    #[test]
    fn prefix_intermediate_survivor_is_red() {
        let (claims, mut s0, base) = prefix_fixture();
        // Writer 0 overwrote op 1 with op 2, so no order of the writers leaves op 1.
        s0.insert("Alice".into(), encode_value(0, 1));
        let err = judge_prefix_membership(&claims, &s0, &base).unwrap_err();
        assert!(err.contains("PREFIX ORDER"), "wrong red: {err}");
    }

    #[test]
    fn seam_scheduler_draw_sequence_is_seed_deterministic() {
        let seq = |seed: u64| -> Vec<usize> {
            let s = SeamScheduler::new(seed);
            for a in 0..3 {
                s.register(a);
            }
            let mut st = s.state.lock().unwrap();
            (0..32)
                .map(|_| SeamScheduler::draw(&mut st).expect("nonempty live set"))
                .collect()
        };
        assert_eq!(seq(7), seq(7));
        assert_ne!(seq(7), seq(8));
    }

    #[test]
    fn seam_scheduler_escape_is_counted_when_the_drawn_actor_never_arrives() {
        // Only actor 1 can be drawn, and it never presents a call.
        let s = SeamScheduler::new(11);
        s.register(1);
        s.arm();
        let g = s.enter(0).expect("armed scheduler gates the call");
        drop(g);
        let (log, escapes) = s.snapshot();
        assert_eq!(log, vec![0], "the pending actor was granted via escape");
        assert!(escapes >= 1, "the bypass was not counted");
    }

    #[test]
    fn seam_scheduler_is_a_no_op_until_armed() {
        let s = SeamScheduler::new(11);
        s.register(0);
        assert!(s.enter(0).is_none(), "unarmed scheduler must not gate");
        let (log, escapes) = s.snapshot();
        assert!(log.is_empty() && escapes == 0);
    }
}
