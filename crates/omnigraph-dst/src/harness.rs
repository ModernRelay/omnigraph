//! The universe runner.
//!
//! A universe is one seeded, single-threaded, in-memory world that drives a real
//! `Omnigraph` through its production write path. A model runs beside the engine, and
//! every third op the whole world must equal it. Faults enter through the storage
//! adapter and through the engine's failpoints.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::sync::{Arc, Mutex};

use omnigraph::Session;
use omnigraph::changes::{
    ChangeEntityKind, ChangeFeedScope, ChangeOpKind, GraphDiffRequest, GraphDiffSides,
    GraphEntityChange,
};
use omnigraph::db::{InitOptions, Omnigraph, ReadTarget, SnapshotId};
use omnigraph::error::{OmniError, Result as OmniResult};
use omnigraph::loader::LoadMode;
use omnigraph::settings::SessionSettings;
use omnigraph::storage::{ObjectStorageAdapter, StorageAdapter, StorageError, StorageResult};

use crate::detectors::{self, Channel, Detector, ObservationSource, Oracle};
use crate::environment::{UniverseEnvironment, UniverseProcess, UniverseScenario};
use crate::fixtures::{
    MUTATION_QUERIES, TEST_DATA, TEST_SCHEMA, fixture_knows, knows_pairs, knows_pairs_bound_target,
    knows_pairs_on, knows_pairs_target, knows_pairs_target_mode, knows_rows_bound_target,
    mixed_params, mutate_on, person_jsonl, person_rows, person_rows_on, person_rows_target,
    physical_view_on, query_main, relink_mentor, schema_for, schema_with_extras,
};
use crate::memory::{MemoryEnvironment, MemoryStorage};
use crate::rand::SplitMix64;

/// Debug switches. The environment variables `DST_PREDICT_LOG` and `DST_OP_LOG` turn on
/// the same output when set before the process starts.
pub mod debug_knobs {
    use std::sync::atomic::AtomicBool;
    pub static PREDICT_LOG: AtomicBool = AtomicBool::new(false);
    pub static OP_LOG: AtomicBool = AtomicBool::new(false);
}

/// Stack size of every thread that runs a universe, in the suite and in the lane B
/// child. Engine futures overflow the 2 MiB default of a test thread.
pub const UNIVERSE_STACK_BYTES: usize = 16 * 1024 * 1024;

/// Clear every process-global fault and schedule slot an earlier universe could have
/// left set.
///
/// Every universe runner calls it first, so a run that panicked before its own clears
/// does not pass its faults on: libtest goes on after a failed `#[serial]` test.
/// `environment::run_universe` also calls it on exit, for a following test that runs no
/// universe.
pub(crate) fn clear_process_slots() {
    crate::lance_faults::set_active(None);
    crate::lance_faults::set_kill(None);
    crate::lance_faults::set_seam_scheduler(None);
    crate::lance_faults::set_bytes_canary(None);
    omnigraph::storage::STORAGE.clear();
}

/// The current-thread runtime of the lane B parents and the `dst_child` binary, which
/// run in real time with no seed.
pub fn plain_current_thread_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("current-thread tokio runtime")
}

// --------------------------------------------- detector tags --
// One const per family of firing sites, carried by every recorded violation (guard 2 in
// `detectors.rs`). The census golden `detector_census.txt` comes from the same enums,
// so a source here must match its oracle's census row.

const fn on(c: Channel, o: Oracle) -> Detector {
    Detector {
        source: ObservationSource::Store(c),
        oracle: o,
    }
}
pub const DET_WORLD: Detector = on(Channel::Query, Oracle::WorldDifferential);
pub const DET_MEMBERSHIP: Detector = on(Channel::Query, Oracle::MembershipQuery);
pub const DET_RO_AUDIT: Detector = on(Channel::Query, Oracle::ReadOnlyAudit);
pub const DET_PHYSICAL: Detector = on(Channel::Physical, Oracle::PhysicalExport);
pub const DET_COLLECTOR: Detector = on(Channel::Physical, Oracle::CollectorInvariant);
pub const DET_HISTORY: Detector = on(Channel::History, Oracle::HistoryDifferential);
pub const DET_TRAVERSAL: Detector = on(Channel::Query, Oracle::TraversalModeDifferential);
pub const DET_SESSION: Detector = on(Channel::Session, Oracle::SessionDifferential);
pub const DET_ARBITRATION_QUERY: Detector = on(Channel::Query, Oracle::OpArbitration);
pub const DET_ARBITRATION_PHYSICAL: Detector = on(Channel::Physical, Oracle::OpArbitration);
pub const DET_MERGE_PREDICTION: Detector = on(Channel::Claim, Oracle::MergePrediction);
pub const DET_LEGAL_CLAIM: Detector = on(Channel::Claim, Oracle::LegalRejection);
pub const DET_ACK_LOSS: Detector = on(Channel::Claim, Oracle::AckLossArbitration);
pub const DET_CRASH_CONTRACT: Detector = on(Channel::Query, Oracle::CrashContract);
pub const DET_BIRTH: Detector = on(Channel::Claim, Oracle::BirthContract);
pub const DET_RECOVERY_OBLIGATION: Detector = on(Channel::Physical, Oracle::RecoveryObligation);
pub const DET_RESIDUE: Detector = on(Channel::Physical, Oracle::ResidueObligation);
pub const DET_MAINTENANCE: Detector = on(Channel::Query, Oracle::MaintenanceObligations);
pub const DET_OCC: Detector = on(Channel::History, Oracle::CommitIdUniqueness);
pub const DET_LIVENESS: Detector = Detector {
    source: ObservationSource::Time,
    oracle: Oracle::LivenessBound,
};
pub const DET_REPLAY: Detector = Detector {
    source: ObservationSource::HarnessOutput,
    oracle: Oracle::StrictReplay,
};

const NAMES: [&str; 8] = ["w0", "w1", "w2", "w3", "w4", "w5", "w6", "w7"];
/// The names the replacement loads write. They differ from the mutation names so an op
/// log shows which of the two wrote a row.
const LOAD_NAMES: [&str; 4] = ["l0", "l1", "l2", "l3"];
/// Valid keys that are easy to mishandle.
const HOSTILE: [&str; 8] = [
    "emoji-\u{1F600}",
    "quote-inside",
    "space here",
    "Person",
    "match",
    "\u{00e9}\u{00e8}\u{00ea}",
    "veryveryveryveryveryveryveryveryveryveryveryverylongkeyname000",
    "tabhere",
];
pub(crate) const FAULT_MARKER: &str = "injected fault (dst)";
pub(crate) const KILL_MARKER: &str = "killed at write (dst)";
pub(crate) const ACK_LOSS_MARKER: &str = "lost acknowledgement (dst)";
/// A latent sector error (`FaultPlan::latent_read_pct`).
pub(crate) const LATENT_MARKER: &str = "latent sector error (dst)";

// ---------------------------------------------------------------- scenario --

/// A seeded storage-fault plan. Each `_pct` is the share of eligible storage calls that
/// get the fault.
///
/// Every call draws its error and latency rolls from the plan's own SplitMix64 stream.
/// Each other percentage draws only when it is not zero, so a plan that leaves one at
/// zero keeps its draw sequence, and a pinned seed keeps its run, when a knob is added.
///
/// Faults of the read tier change only what a call returns. Faults of the persisted
/// tier change what is stored, so every later reader gets them, oracle and recovery
/// reads included.
#[derive(Clone, Debug)]
pub struct FaultPlan {
    pub seed: u64,
    pub error_pct: u64,
    /// Fails the engine's own effects before publication, at its failpoints. The choice
    /// follows the sequential workload and not the order of internal calls, as Lance IO
    /// weather does, so these universes still replay exactly. Needs the `failpoints`
    /// feature and a serialized `FailScenario`.
    pub engine_effect_error_pct: u64,
    /// Errors on reads and listings.
    pub read_error_pct: u64,
    pub latency_pct: u64,
    pub max_latency_ms: u64,
    /// Also fault Lance's own table IO, through the decorated object store. Such a
    /// universe is not compared with its replay ([`UniverseReport`]); the oracles still
    /// hold.
    pub lance_realm: bool,
    /// Lost acknowledgements: a write-class call that succeeded returns a marked error.
    /// The effect is durable, unlike with `error_pct`, so this tests whether a retry is
    /// idempotent. With `lance_realm` it also applies to Lance's put, copy and per-item
    /// delete, which include the `__manifest` commit put that publishes the graph (ADR
    /// 0067).
    pub ack_loss_pct: u64,
    /// After an op fails with a lost acknowledgement, run the same op once more, as a
    /// real client would. The retry usually meets its own durable success. It may fail
    /// only in the shapes `retry_after_ack_loss` accepts, and reconcile accounts for
    /// both attempts: an unkeyed edge insert can apply twice.
    pub client_retry: bool,
    /// Read tier. A content read returns text with one character changed and no error.
    /// Stored bytes stay true, so oracle reads, which suspend faults, stay clean. The
    /// engine must detect the damage or be unharmed by it: an op that fails after
    /// reading damage is recorded in `UniverseReport::corruption_detections`, and an op
    /// that succeeds with a wrong result is a violation.
    pub corrupt_read_pct: u64,
    /// Read tier. A content read returns a strict prefix, presented as complete. Judged
    /// like `corrupt_read_pct`.
    pub truncate_read_pct: u64,
    /// Read tier. A content read poisons its URI: that read and every later one of the
    /// URI fail with `LATENT_MARKER` while faults are active, so a retry cannot get
    /// past it.
    pub latent_read_pct: u64,
    /// Persisted tier. A text write stores changed text.
    pub corrupt_write_pct: u64,
    /// Persisted tier. A write-class call returns success without reaching the store,
    /// the inverse of `ack_loss_pct`. The kill counter does not count it, since nothing
    /// landed. `write_text_if_match` is excluded: losing a compare-and-swap would mean
    /// inventing a version token.
    pub lose_write_pct: u64,
    /// Persisted tier. `write_text`, `write_bytes` and `write_text_if_absent` land at
    /// the wrong key: the same directory and extension with a `dstm-` prefix on the
    /// file name. The intended object is missing, and a listing of the directory sees a
    /// foreign one.
    pub misdirect_write_pct: u64,
    /// Text reads and `exists` answer with the key's state at an earlier tick, up to
    /// `max_lag_ticks` back. A value served is a true old value, and
    /// `read_text_versioned` serves an old text with its own token. A stale read can
    /// return a deleted key or miss a young one. A key with no recorded state that old
    /// is read fresh, since its earlier world is unknown. Writes and the
    /// compare-and-swap stay strict at the head, as real providers promise. This models
    /// a cache, a replica (S3 CRR, a multisite secondary) or a weak S3-compatible
    /// store.
    pub stale_read_pct: u64,
    /// Listings answer with the membership at an earlier tick: keys deleted since are
    /// still listed and keys created since are missing. One listing uses one tick, so
    /// it is consistent in itself; two listings may disagree, as behind a load
    /// balancer.
    pub stale_list_pct: u64,
    /// The most ticks a stale answer may lag. A tick is one recorded write or delete of
    /// a key.
    pub max_lag_ticks: u64,
}

/// Same as `FaultPlan::none()`, so a test can write only the knobs it sets.
impl Default for FaultPlan {
    fn default() -> Self {
        Self::none()
    }
}

impl FaultPlan {
    /// The plan of a universe that needs the storage wrapper, for a kill, and no
    /// faults.
    pub fn none() -> Self {
        Self {
            seed: 0,
            error_pct: 0,
            engine_effect_error_pct: 0,
            read_error_pct: 0,
            latency_pct: 0,
            max_latency_ms: 1,
            lance_realm: false,
            ack_loss_pct: 0,
            client_retry: false,
            corrupt_read_pct: 0,
            truncate_read_pct: 0,
            latent_read_pct: 0,
            corrupt_write_pct: 0,
            lose_write_pct: 0,
            misdirect_write_pct: 0,
            stale_read_pct: 0,
            stale_list_pct: 0,
            max_lag_ticks: 4,
        }
    }
}

/// Kills the process model at write #k. One counter covers the durable write-class
/// calls of both realms, the adapter and Lance. Write #k is lost, and every later
/// storage call fails until the harness revives the state for recovery.
///
/// The counter follows the fault gates: on after init and fixtures, suspended during
/// oracle checks and reconcile. Recovery's own writes are therefore never killed here;
/// `Scenario::recovery_crash` covers them. `k = usize::MAX` never fires and only counts
/// the workload's writes, W.
#[derive(Debug)]
pub struct KillState {
    k: usize,
    /// Completion-cut mode, used only in the `dst_child` binary of lane B. It counts
    /// successful durable completions, the coordinate N of lane B; attempts, failed
    /// preconditions and errors do not count. At completion #k the state syncs a
    /// barrier line and parks the thread: the write is durable, the engine never hears
    /// of it, and the parent sends the real SIGKILL. `k = 0` parks before the first
    /// mutating call is forwarded.
    real: bool,
    writes: std::sync::atomic::AtomicUsize,
    completions: std::sync::atomic::AtomicUsize,
    /// Mutating calls between admission and return, in both realms. The barrier asserts
    /// that only the parked call is in flight. It is checked because Lance pools and
    /// `spawn_blocking` threads exist even under a current-thread runtime.
    in_flight: std::sync::atomic::AtomicUsize,
    /// The child's op log, where the barrier line goes.
    barrier_path: Mutex<Option<String>>,
    dead: std::sync::atomic::AtomicBool,
    enabled: std::sync::atomic::AtomicBool,
    suspended: std::sync::atomic::AtomicBool,
    hit: std::sync::atomic::AtomicBool,
    killed_label: Mutex<Option<String>>,
}

impl KillState {
    pub(crate) fn new(k: usize) -> Arc<Self> {
        Self::build(k, false)
    }

    pub(crate) fn new_real(c: usize) -> Arc<Self> {
        Self::build(c, true)
    }

    fn build(k: usize, real: bool) -> Arc<Self> {
        Arc::new(Self {
            k,
            real,
            writes: std::sync::atomic::AtomicUsize::new(0),
            completions: std::sync::atomic::AtomicUsize::new(0),
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            barrier_path: Mutex::new(None),
            dead: std::sync::atomic::AtomicBool::new(false),
            enabled: std::sync::atomic::AtomicBool::new(false),
            suspended: std::sync::atomic::AtomicBool::new(false),
            hit: std::sync::atomic::AtomicBool::new(false),
            killed_label: Mutex::new(None),
        })
    }

    pub(crate) fn set_barrier_path(&self, path: &str) {
        *self.barrier_path.lock().unwrap() = Some(path.to_string());
    }

    /// Write the barrier line, then park until the parent's SIGKILL. The `oplog` module
    /// doc says why the line is durable.
    ///
    /// The line goes through a second, appending handle on the op log. That is safe
    /// because this never returns and the child is single-threaded, so the main handle,
    /// which keeps its own offset, writes nothing afterward. A failed write here only
    /// parks, and the parent's watchdog reports it: a panic would end the child and
    /// look like a death with no barrier.
    fn barrier_and_park(&self, c: usize, op: &str, uri: &str) -> ! {
        let in_flight = self.in_flight.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            in_flight == 1,
            "completion-cut barrier at #{c}: {in_flight} mutating calls in flight \
             (must be exactly the parked one; a concurrent writer breaks the cut's \
             zero-in-flight guarantee)"
        );
        if let Some(path) = self.barrier_path.lock().unwrap().clone()
            && let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&path)
        {
            // One write for the whole line. The parent polls the file, and a partial
            // line would make it kill the child and leave a barrier line that cannot be
            // parsed.
            let line = format!("{}\n", crate::oplog::barrier_line(c, op, uri, in_flight));
            let _ = f.write_all(line.as_bytes());
            let _ = f.sync_data();
        }
        loop {
            std::thread::park();
        }
    }

    pub(crate) fn enter_write(self: &Arc<Self>) -> InFlightWrite {
        self.in_flight
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        InFlightWrite(Arc::clone(self))
    }

    fn enable(&self) {
        self.enabled
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn suspend(&self) {
        self.suspended
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    fn resume(&self) {
        self.suspended
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn dead(&self) -> bool {
        self.dead.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Enabled and not suspended: the workload window. The write census tags its rows
    /// with it.
    pub(crate) fn counting(&self) -> bool {
        self.enabled.load(std::sync::atomic::Ordering::SeqCst)
            && !self.suspended.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// The modeled process restart: storage answers again, and no second death follows
    /// in this universe. The process and its caches stay the same, unlike in lane B,
    /// whose recovery runs in a fresh process.
    pub(crate) fn revive_and_disarm(&self) {
        self.dead.store(false, std::sync::atomic::Ordering::SeqCst);
        self.enabled
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn writes_observed(&self) -> usize {
        self.writes.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn hit(&self) -> bool {
        self.hit.load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn killed_label(&self) -> Option<String> {
        self.killed_label.lock().unwrap().clone()
    }

    /// Count a durable write that is about to reach the store. Call it after any fault
    /// roll (see `write_fault`). An error means the write is lost: the process dies
    /// here or is already dead.
    pub(crate) fn on_write(&self, op: &str, uri: &str) -> Result<(), String> {
        if self.dead() {
            return Err(format!("{KILL_MARKER}: post-mortem {op} {uri}"));
        }
        if !self.enabled.load(std::sync::atomic::Ordering::SeqCst)
            || self.suspended.load(std::sync::atomic::Ordering::SeqCst)
        {
            return Ok(());
        }
        let n = self
            .writes
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        if self.real {
            // Completion-cut mode: an attempt never kills. Only `k = 0` acts here, by
            // parking before the first mutating call is forwarded.
            if self.k == 0 && n == 1 {
                self.barrier_and_park(0, op, uri);
            }
            return Ok(());
        }
        if n == self.k {
            self.dead.store(true, std::sync::atomic::Ordering::SeqCst);
            self.hit.store(true, std::sync::atomic::Ordering::SeqCst);
            *self.killed_label.lock().unwrap() = Some(format!("{op} {uri}"));
            return Err(format!("{KILL_MARKER}: write #{n} {op} {uri}"));
        }
        Ok(())
    }

    /// Count a successful durable completion, after the inner store confirmed it, and
    /// park at completion #k. Real mode only. Lane A's modeled enumeration is
    /// attempt-based (`on_write`); TODO(#527): migrate it to completion ordinals plus a
    /// lane A/B agreement check (a v2 tracking issue renumbers this marker).
    pub(crate) fn on_completion(&self, op: &str, uri: &str) {
        if !self.real
            || !self.enabled.load(std::sync::atomic::Ordering::SeqCst)
            || self.suspended.load(std::sync::atomic::Ordering::SeqCst)
        {
            return;
        }
        let n = self
            .completions
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        if self.k > 0 && n == self.k {
            self.barrier_and_park(n, op, uri);
        }
    }

    pub(crate) fn completions_observed(&self) -> usize {
        self.completions.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Refuse any call of a dead process. Every call checks this first, before the
    /// fault rolls and the counting.
    pub(crate) fn refuse_if_dead(&self, op: &str, uri: &str) -> Result<(), String> {
        if self.dead() {
            return Err(format!("{KILL_MARKER}: post-mortem {op} {uri}"));
        }
        Ok(())
    }
}

/// Held for the duration of one mutating call; counted in `KillState::in_flight`.
pub(crate) struct InFlightWrite(Arc<KillState>);

impl Drop for InFlightWrite {
    fn drop(&mut self) {
        self.0
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// The storage of the lane B child: an optional completion cut and optional fault
/// weather over the base adapter. It shares its `KillState` and weather state with the
/// Lance realm (`lance_faults::set_kill`, `set_active`, `install_file`), so one counter
/// covers both.
///
/// It has no disarm. The child ends only by SIGKILL or process exit.
pub struct RealKillRig {
    failing: Arc<FailingStorage>,
    kill: Option<Arc<KillState>>,
    lance_weather: Option<Arc<crate::lance_faults::LanceFaultState>>,
}

impl RealKillRig {
    /// Weather here must stay in the clean classes, errors and latency. The replay
    /// judge reads `err` as "must not apply", which a lost acknowledgement or
    /// corruption would break without a fault of the engine.
    pub fn new(
        base: Arc<dyn StorageAdapter>,
        die_at_write: Option<usize>,
        weather: Option<FaultPlan>,
    ) -> Self {
        let kill = die_at_write.map(KillState::new_real);
        let lance_weather = weather
            .as_ref()
            .filter(|p| p.lance_realm)
            .map(crate::lance_faults::LanceFaultState::from_plan);
        let failing = Arc::new(FailingStorage::new(
            base,
            weather.unwrap_or_else(FaultPlan::none),
            lance_weather.clone(),
            kill.clone(),
        ));
        Self {
            failing,
            kill,
            lance_weather,
        }
    }

    pub fn storage(&self) -> Arc<dyn StorageAdapter> {
        self.failing.clone()
    }

    /// The kill state for `lance_faults::set_kill`.
    pub fn kill_state(&self) -> Option<Arc<KillState>> {
        self.kill.clone()
    }

    pub fn lance_weather(&self) -> Option<Arc<crate::lance_faults::LanceFaultState>> {
        self.lance_weather.clone()
    }

    /// Start counting and weather. A workload child calls it after init and fixtures. A
    /// recover-mode child calls it before its open, so recovery's own writes can be
    /// killed.
    pub fn arm(&self) {
        self.failing.enable();
    }

    /// The coordinate N of the completion cut, 0 without a kill.
    pub fn completions_observed(&self) -> usize {
        self.kill
            .as_ref()
            .map(|k| k.completions_observed())
            .unwrap_or(0)
    }

    pub fn set_barrier_path(&self, path: &str) {
        if let Some(k) = &self.kill {
            k.set_barrier_path(path);
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Scenario {
    pub seed: u64,
    pub ops: usize,
    /// Crash at failpoint `.1` on op `.0`.
    pub crash_at: Option<(usize, &'static str)>,
    /// Crash at failpoint `.0` on a sampled op whose kind matches the window's family
    /// (`window_matches`), after skipping `.1` matching ops, so a merge window meets a
    /// real merge. At most one attempt per universe, after any setup crash.
    pub crash_on_match: Option<(&'static str, usize)>,
    /// Crash at failpoint `.0` before `crash_on_match`, after skipping `.1` matching
    /// ops. An op that succeeds, is legally rejected or defers its work leaves the
    /// setup pending until a crash is recorded. The target starts matching on the next
    /// op, so its skip counts ops that can see the aftermath. [`setup_crash_for`] gives
    /// the setup a window needs. `probe_only` does not change it: the setup is always a
    /// real crash.
    pub setup_crash: Option<(&'static str, usize)>,
    /// With `crash_on_match`, only record whether the op crossed the window
    /// (`UniverseReport::crossed`) and inject nothing. The hunt uses it to tell a
    /// window that was never reached from one whose injected error the engine absorbs,
    /// which leaves `crashes` at zero.
    pub probe_only: bool,
    /// `None` is clean storage.
    pub faults: Option<FaultPlan>,
    /// Also fail this failpoint during the recovery reopen after a crash, once, then
    /// let a second reopen finish.
    pub recovery_crash: Option<&'static str>,
    /// Draw person names from `HOSTILE` instead of `NAMES`.
    pub hostile: bool,
    /// Also sample mid-life loads, refresh and sync, which adds four faces to the
    /// sampler's die. It is off by default because a longer die changes the op stream
    /// of every pinned seed; the same holds for `schema_ops` and `writer_claims`.
    pub wide: bool,
    /// Add one die face that applies `SchemaAddProperty` on main, at most
    /// `MAX_SCHEMA_EXTRAS` times.
    pub schema_ops: bool,
    /// Add one die face that claims the writer of a sampled live branch. Refused
    /// together with faults or a scheduled crash. The process's claims outlive a
    /// universe, so each universe with this face needs a root no earlier one in the
    /// process claimed on.
    pub writer_claims: bool,
    /// Give the schema the keyed edge `Mentors` (`fixtures::KEYED_EDGE`), which the
    /// model does not read, so that `Milestone::RelinkMentor` can cross
    /// `mutation.post_removal_pre_replacement`. Off by default, since another table
    /// changes the storage cost of every op. Refused together with `schema_ops`, whose
    /// applies would drop the edge.
    pub keyed_edges: bool,
    /// Liveness mode: judge the aftermath of every failed op on the same live handle,
    /// as a real client would, and never reopen (`UniverseReport::reopens` stays zero).
    /// Refused together with every crash knob, since a dead process has no handle to
    /// keep.
    pub keep_handle: bool,
    /// Die at durable write #k, counted from 1. `usize::MAX` only counts (see
    /// `KillState`).
    pub die_at_write: Option<usize>,
    /// Put the ops this window needs (`milestone_steps`) into the seeded stream, so the
    /// universe reaches the window without luck. Positions and parameters stay seeded.
    pub reach_target: Option<&'static str>,
    /// Observe this window for the whole universe, recoveries and final audit included,
    /// and report a crossing in `UniverseReport::crossed`. `probe_only` observes only
    /// the one matched op. Combines with a real `setup_crash`.
    pub probe_window: Option<&'static str>,
    /// Make the rerun of a maintenance op fail through a real engine failpoint, to
    /// prove that `maintenance_obligations` can turn red. Only its sensitivity test
    /// sets it.
    pub fail_maintenance_rerun: bool,
    /// The knobs from here to `world_match_until` each turn off one reader the harness
    /// runs between ops. They exist for triage: reads between ops can themselves be
    /// what triggers a defect, and removing them one at a time names the reader
    /// (`dst_reborn_branch_cache_poison_reader_ablation`). A pinned universe never sets
    /// one, since each also turns off its oracle.
    ///
    /// This one skips the history capture. The session oracle then knows only the
    /// current state, so it may reject a bystander that is lawfully behind.
    pub ablate_history: bool,
    /// Skip the mid-run session checks. The bystander is still opened.
    pub ablate_sessions: bool,
    /// Skip the mid-run traversal differential.
    pub ablate_mode_arms: bool,
    /// Skip the world comparison and the membership query of every third op.
    pub ablate_verify: bool,
    /// Skip only the world comparison, which traverses every branch, and keep the
    /// membership query, which reads main.
    pub ablate_world_match: bool,
    /// Compare the world at exactly this op, which must be one of the every third ops,
    /// and at no other. Tells whether one read of one state is the trigger. The first
    /// one set of this, `world_match_from` and `world_match_until` applies, and it
    /// overrides `ablate_world_match`.
    pub world_match_only_at: Option<usize>,
    /// Compare the world at the usual cadence from this op on. Moving it bounds how
    /// many accumulated reads a trigger needs.
    pub world_match_from: Option<usize>,
    /// Compare the world at the usual cadence before this op only.
    pub world_match_until: Option<usize>,
}

/// A step that a window's family needs before an op can cross the window. The sampler
/// emits the pending steps at seeded positions and forces the rest near the end of the
/// loop, so the precondition always holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Milestone {
    EnsureBranch,
    /// An insert on the milestone branch, or on main while that branch does not exist.
    DataOnBranch,
    MergeBranch,
    DeleteBranch,
    ForkLoad,
    MutateMain,
    DeleteFixtureOnMain,
    /// Puts a delete into the branch's merge delta.
    DeleteFixtureOnBranch,
    EnsureIndicesMain,
    CleanupMain,
    /// A keyed edge moved to another person on main (`Scenario::keyed_edges`).
    RelinkMentor,
}

const MILESTONE_BRANCH: &str = "mstone";

/// The milestones that lead to a target window.
fn milestone_steps(window: &str) -> Vec<Milestone> {
    use Milestone::*;
    match window {
        "mutation.delete_node_pre_primary_delete" => {
            return vec![MutateMain, DeleteFixtureOnMain];
        }
        // The merge delta carries a delete. `MutateMain` runs before the branch is cut,
        // so the base holds a person with no edges that the branch can delete without a
        // predicted conflict.
        "branch_merge.rewrite_after_delete_pre_confirm" => {
            return vec![
                MutateMain,
                EnsureBranch,
                DataOnBranch,
                DeleteFixtureOnBranch,
                MergeBranch,
            ];
        }
        // Main must diverge after the branch insert: a merge into an unchanged main
        // only switches pins and stages no table effect. Then the merge takes the
        // general rewrite publisher, which commits its inserts before the update phase.
        // The window is crossed even when that phase has no update.
        "branch_merge.rewrite_after_insert_pre_update" | "branch_merge.post_table_effect" => {
            return vec![EnsureBranch, DataOnBranch, MutateMain, MergeBranch];
        }
        // The keyed edge's old row is removed and the new one committed on it, which only
        // a relink of such an edge does. `MutateMain` first gives main the persons.
        "mutation.post_removal_pre_replacement" => {
            return vec![MutateMain, RelinkMentor];
        }
        "cleanup.table_gc" | "cleanup.pre_gates" => {
            return vec![MutateMain, DeleteFixtureOnMain, CleanupMain];
        }
        // `setup_crash_for` stops the index build after its first table effect, which
        // leaves a detached commit whose witness records main's head. The second insert
        // moves that head, so the next cleanup judges the staging dead and
        // reaches the seam before removing its manifest.
        "cleanup.sweep_pre_dead_manifest_delete" => {
            return vec![MutateMain, EnsureIndicesMain, MutateMain, CleanupMain];
        }
        _ => {}
    }
    let family = window.split('.').next().unwrap_or(window);
    match family {
        "branch_merge" => vec![EnsureBranch, DataOnBranch, DataOnBranch, MergeBranch],
        "branch_delete" => vec![EnsureBranch, DataOnBranch, DeleteBranch],
        "branch_create" | "branch_control" => vec![EnsureBranch],
        "fork" => vec![ForkLoad],
        "load" if window == "load.post_branch_create_pre_stage" => vec![ForkLoad],
        "load" => vec![DataOnBranch],
        "mutation" | "graph_publish" | "publish" | "classify" => vec![MutateMain],
        // The fixture's unbuilt indexes must still be unbuilt. An Optimize builds them
        // too, so the sampler draws none while a recipe owes its index build.
        "ensure_indices" => vec![MutateMain, EnsureIndicesMain],
        "cleanup" => vec![MutateMain, CleanupMain],
        "optimize" => vec![MutateMain],
        _ => Vec::new(),
    }
}

/// The setup crash a window needs (`Scenario::setup_crash`), shared by the reach
/// census, the hunt and the fleet. The setup's own window must be crossed only when its
/// aftermath exists, since a recorded setup crash releases the target. So the dead
/// staging comes from `ensure_indices.post_table_effect` and not from the window before
/// the manifest, which an index build with nothing to build also crosses.
pub fn setup_crash_for(window: &str) -> Option<(&'static str, usize)> {
    match window {
        "cleanup.sweep_pre_dead_manifest_delete" => Some(("ensure_indices.post_table_effect", 0)),
        _ => None,
    }
}

/// The windows no seeded universe can cross, with the reason. The reach census fails
/// when another window stays dark or a listed one is crossed. The hunt and the fleet do
/// not schedule these.
pub const REACH_EXPECTED_DARK: &[(&str, &str)] = &[
    (
        "init.after_coordinator_init",
        "graph birth precedes the probe; dst_birth_contract_sweep owns it",
    ),
    (
        "init.post_manifest_create",
        "graph birth precedes the probe; dst_birth_contract_sweep owns it",
    ),
    (
        "blob_read.post_capture",
        "the DST schema has no Blob property",
    ),
    (
        "mutation.post_no_effect_pre_gate",
        "crossed only by a no-effect mutation that carries an expected graph head; \
         the workload sends none",
    ),
    (
        "mutation.post_branch_create_pre_stage",
        "crossed only by a mutation that names a base and creates its branch; \
         the workload sends none",
    ),
    (
        "branch_merge.between_delete_chunks",
        "needs a merge that deletes more than one chunk of rows",
    ),
    (
        "branch_merge.adopt_after_append_pre_upsert",
        "a merge adopts a delta only from a forked source table (adopt_advances_head)",
    ),
    (
        "branch_merge.adopt_after_upsert_pre_delete",
        "a merge adopts a delta only from a forked source table (adopt_advances_head)",
    ),
    (
        "branch_merge.adopt_between_insert_chunks",
        "a merge adopts a delta only from a forked source table (adopt_advances_head)",
    ),
];

pub fn expected_dark_reason(window: &str) -> Option<&'static str> {
    REACH_EXPECTED_DARK
        .iter()
        .find(|(dark, _)| *dark == window)
        .map(|(_, reason)| *reason)
}

/// The next pending milestone op if it is due: on a seeded coin, or forced when the
/// remaining ops would not fit. `None` falls through to ordinary sampling.
fn milestone_op(
    steps: &[Milestone],
    progress: &mut usize,
    ops_left: usize,
    rng: &mut SplitMix64,
    world: &WorldModel,
    next_ver: &mut i64,
) -> Option<WorldOp> {
    if *progress >= steps.len() {
        return None;
    }
    let remaining = steps.len() - *progress;
    // One slot stays for the target op itself.
    let due = ops_left <= remaining + 1 || rng.below(2) == 0;
    if !due {
        return None;
    }
    let step = steps[*progress];
    let wop = match step {
        Milestone::EnsureBranch => {
            if world.branches.contains_key(MILESTONE_BRANCH) {
                *progress += 1;
                return None;
            }
            WorldOp::BranchCreate {
                name: MILESTONE_BRANCH.to_string(),
            }
        }
        Milestone::DataOnBranch => {
            let branch = if world.branches.contains_key(MILESTONE_BRANCH) {
                MILESTONE_BRANCH
            } else {
                "main"
            };
            *next_ver += 1;
            let name = format!("ms{}", *next_ver);
            WorldOp::Data {
                branch: branch.to_string(),
                op: Op::InsertV {
                    name,
                    age: (rng.below(80) + 10) as i64,
                    ver: *next_ver,
                },
            }
        }
        Milestone::MergeBranch => {
            let Some(slot) = world.branches.get(MILESTONE_BRANCH) else {
                // Every recipe creates the branch before it merges it, so an absent one
                // was deleted or its create did not apply. `BRANCH_POOL` never
                // recreates it, so the merge can no longer happen.
                *progress += 1;
                return None;
            };
            if slot.merged {
                // A sampled merge already merged it, and a branch is merged once
                // ([`BranchSlot::merged`]).
                *progress += 1;
                return None;
            }
            WorldOp::BranchMerge {
                source: MILESTONE_BRANCH.to_string(),
            }
        }
        Milestone::DeleteBranch => {
            if !world.branches.contains_key(MILESTONE_BRANCH) {
                return None;
            }
            WorldOp::BranchDelete {
                name: MILESTONE_BRANCH.to_string(),
            }
        }
        Milestone::ForkLoad => {
            *next_ver += 1;
            WorldOp::LoadFork {
                branch: MILESTONE_BRANCH.to_string(),
                people: vec![(format!("mf{}", *next_ver), 30, *next_ver)],
            }
        }
        Milestone::MutateMain => {
            *next_ver += 1;
            WorldOp::Data {
                branch: "main".to_string(),
                op: Op::InsertV {
                    name: format!("mm{}", *next_ver),
                    age: 40,
                    ver: *next_ver,
                },
            }
        }
        Milestone::RelinkMentor => {
            let mut people = world.main.persons.keys();
            let (Some(from), Some(was), Some(now)) = (people.next(), people.next(), people.next())
            else {
                *progress += 1;
                return None;
            };
            WorldOp::Data {
                branch: "main".to_string(),
                op: Op::RelinkMentor {
                    from: from.clone(),
                    was: was.clone(),
                    now: now.clone(),
                },
            }
        }
        Milestone::DeleteFixtureOnMain => {
            // Prefer a fixture person, else any survivor. With main empty there is
            // nothing to delete.
            let candidate = ["Bob", "Charlie", "Diana", "Alice"]
                .iter()
                .find(|n| world.main.persons.contains_key(**n))
                .map(|n| n.to_string())
                .or_else(|| world.main.persons.keys().next().cloned());
            match candidate {
                Some(name) => WorldOp::Data {
                    branch: "main".to_string(),
                    op: Op::DeletePerson { name },
                },
                None => {
                    *progress += 1;
                    return None;
                }
            }
        }
        Milestone::DeleteFixtureOnBranch => {
            // The row must be in both the base and the branch for the merge delta to
            // carry its delete. Prefer one with no edges: the delete of a person with
            // live edges makes the merge a predicted conflict, which is refused before
            // the rewrite runs.
            let slot = world.branches.get(MILESTONE_BRANCH)?;
            let common = || {
                slot.base
                    .persons
                    .keys()
                    .filter(|n| slot.state.persons.contains_key(*n))
            };
            let candidate = common()
                .find(|n| !slot.state.has_edges_touching(n))
                .or_else(|| common().next())
                .cloned();
            match candidate {
                Some(name) => WorldOp::Data {
                    branch: MILESTONE_BRANCH.to_string(),
                    op: Op::DeletePerson { name },
                },
                None => {
                    *progress += 1;
                    return None;
                }
            }
        }
        Milestone::EnsureIndicesMain => WorldOp::Data {
            branch: "main".to_string(),
            op: Op::EnsureIndices,
        },
        Milestone::CleanupMain => WorldOp::Data {
            branch: "main".to_string(),
            op: Op::Cleanup,
        },
    };
    *progress += 1;
    Some(wop)
}

/// The whole observable store: (branch, persons, edges), main first, then the branches
/// by name.
pub type WorldState = Vec<(String, Vec<(String, i64, i64)>, Vec<(String, String)>)>;

/// Everything observable about a finished universe. Two runs of one seed must give
/// equal reports, row order included.
///
/// A universe with `FaultPlan::lance_realm` is the exception and is not compared.
/// Lance's retry backoff draws its jitter from `rand::rng()`. Each universe reseeds
/// that stream (`entropy::arm`), but threads can still draw from it in another order,
/// which can change the outcome of a retry. Only a deterministic mode in Lance would
/// close this.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UniverseReport {
    pub end_state: Vec<(String, i64, i64)>,
    pub edges: Vec<(String, String)>,
    /// Main and the surviving branches.
    pub world: WorldState,
    pub commit_ids: Vec<String>,
    /// Raw JSON of a full read through the compiler and DataFusion, in row order.
    pub query_digest: String,
    pub crashes: usize,
    /// Execution walked through the observed window at least once
    /// (`Scenario::probe_only`, `Scenario::probe_window`).
    pub crossed: bool,
    /// Main's `Model::ghosts` at the end, always empty.
    pub ghost_edges: Vec<(String, String)>,
    /// Main's recorded commits at or after the retention horizon, which the history
    /// oracle read again.
    pub history_commits: Vec<String>,
    /// For each session check, the index of the recorded state the bystander was seen
    /// at.
    pub bystander_trail: Vec<usize>,
    pub verified: usize,
    /// Ops that failed for a legal reason: an injected fault, detected damage, a
    /// referential refusal or a predicted merge conflict.
    pub legal_rejections: usize,
    /// Engine effect seams that fired and returned their exact error.
    pub engine_effects_injected: usize,
    /// Data writes that succeeded and changed the model after at least one such
    /// failure.
    pub writes_after_engine_effect: usize,
    /// Errors the Lance realm delivered.
    pub lance_realm_injected: usize,
    /// Durable writes of both realms while the kill counter was on; 0 without a kill
    /// state.
    pub writes_observed: usize,
    /// Write #k was reached and the death happened.
    pub crash_state_hit: bool,
    /// Acknowledgements the adapter realm lost.
    pub acks_lost: usize,
    /// Acknowledgements the Lance realm lost.
    pub lance_acks_lost: usize,
    /// `SchemaAddProperty` ops sampled, attempts included.
    pub schema_applies: usize,
    /// `WriterClaim` ops that succeeded.
    pub writer_claims: usize,
    /// Mutations, loads and merges that changed the model of a branch the process had
    /// claimed. They show the fence check passes for the holder.
    pub writes_on_claimed: usize,
    /// Write-handle reopens while judging failures.
    pub reopens: usize,
    pub client_retries: usize,
    /// Maintenance ops whose obligations were judged after a crash, a returned Cleanup
    /// error or a cleanup that left a table owing.
    pub maintenance_reruns: usize,
    /// This and the counters below count damage that was delivered to a read or a
    /// write, not damage that was planned.
    pub reads_corrupted: usize,
    pub reads_truncated: usize,
    /// Reads that poisoned a URI and reads refused because of it.
    pub latent_errors: usize,
    /// Ops that failed after one of their reads met damage, as
    /// `op<i> <op>: <start of the error>`. The engine raised the error itself, so it
    /// has no marker and is attributed by that overlap.
    pub corruption_detections: Vec<String>,
    pub writes_corrupted: usize,
    pub writes_lost: usize,
    pub writes_misdirected: usize,
    /// Reads of a URI with persisted damage. Damage that nothing reads tests nothing.
    /// Reads while faults are suspended count too, since stored damage reaches every
    /// reader.
    pub persisted_consumed: usize,
    /// Those reads as `<damage> <read> <uri>`, with the root replaced, so a pin can
    /// name the object the engine read.
    pub persisted_consumed_reads: Vec<String>,
    /// Objects under `__recovery/` before the final reopen that injected damage
    /// explains. The reopen must still clear them.
    pub attributed_residue: Vec<String>,
    /// Every arbitration as (context, verdict, channel).
    ///
    /// - The context names what failed: `crash:<window>@op<i>`,
    ///   `crash-state:write#<k>@op<i>`, `fault@op<i>`, or `deferred:<window>@op<i>` for
    ///   a cleanup that the window left owing a table.
    /// - The verdict is a `ReconcileOutcome`, or `Deferred`.
    /// - The channel is what the verdict rests on: `query`, `query+bound` when the raw
    ///   Knows rows of the branch the op changed were read too and could overrule the
    ///   query, or `cleanup`.
    pub reconcile_verdicts: Vec<(String, String, String)>,
    /// Known defects met during the run. Nothing is carved out today, so it is empty.
    pub known_issues: Vec<String>,
    /// Content reads and listings that were answered from an earlier tick.
    pub stale_reads_served: usize,
    pub stale_lists_served: usize,
}

// ------------------------------------------------------------------- model --

/// One physical `Knows` row, keyed as the engine's merge keys it: a new id for each
/// insert, never reused, and copied unchanged by a fork.
type EdgeRowId = u64;

#[derive(Clone, Debug, Default)]
struct Model {
    /// Optional Person properties in the accepted schema, not those of a failed apply.
    schema_extras: usize,
    /// Name to (age, ver); `ver` is -1 for a row written without one.
    persons: BTreeMap<String, (i64, i64)>,
    /// A second insert of one pair is a second row: `Knows` has no `@key(@src, @dst)`
    /// (ADR 0044).
    edges: BTreeMap<EdgeRowId, (String, String)>,
    /// Pairs that are stored but hidden from traversal. The set is empty: self-loops
    /// were its only members, and they are visible edges since #474. It stays so that
    /// the physical oracle proves the stored rows equal the visible ones. Anything that
    /// enters it is a regression.
    ghosts: BTreeSet<(String, String)>,
}

impl Model {
    fn person_rows(&self) -> Vec<(String, i64, i64)> {
        self.persons
            .iter()
            .map(|(name, (age, ver))| (name.clone(), *age, *ver))
            .collect()
    }
    /// The distinct pairs. The query channels remove duplicate rows, so their oracles
    /// compare at this level.
    fn edge_pair_set(&self) -> BTreeSet<(String, String)> {
        self.edges.values().cloned().collect()
    }
    /// The sorted pairs the bound reader must show.
    fn edges_with_ghosts(&self) -> Vec<(String, String)> {
        let mut pairs = self.edge_pair_set();
        pairs.extend(self.ghosts.iter().cloned());
        pairs.into_iter().collect()
    }
    /// The sorted rows `export_jsonl` must show, duplicates kept. It is the one channel
    /// that counts rows.
    fn physical_rows(&self) -> Vec<(String, String)> {
        let mut rows: Vec<(String, String)> = self.edges.values().cloned().collect();
        rows.extend(self.ghosts.iter().cloned());
        rows.sort();
        rows
    }
    fn mint_edge_row(&mut self, rows: &mut EdgeRowId, pair: (String, String)) {
        *rows += 1;
        self.edges.insert(*rows, pair);
    }
    fn edge_pairs(&self) -> Vec<(String, String)> {
        self.edge_pair_set().into_iter().collect()
    }
    fn has_edges_touching(&self, name: &str) -> bool {
        self.edges
            .values()
            .any(|(from, to)| from == name || to == name)
    }
}

// ------------------------------------------------- branch-aware world model --

/// Few names, so that they are created, merged and deleted again. Odd names are tested
/// in the data instead.
const BRANCH_POOL: [&str; 2] = ["b0", "b1"];
/// How [`WorldModel::render`] and [`observe_world`] write a branch in
/// [`BranchPhase::NotReady`].
const NOT_READY_SUFFIX: &str = " (not ready)";
/// The same for [`BranchPhase::RetirementPending`].
const RETIREMENT_PENDING_SUFFIX: &str = " (retirement pending)";

/// Where a branch stands in the engine (ADR "Branch existence in the catalog"): its row
/// and tree are live, a failed create left the row alone, or a delete tombstoned the
/// tree and its retired row did not land. The last two refuse reads, and only a delete
/// ends them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BranchPhase {
    Ready,
    NotReady,
    RetirementPending,
}
/// For callers that need `&[String]`.
static MAIN_BRANCH: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| "main".to_string());

#[derive(Clone, Debug)]
struct BranchSlot {
    state: Model,
    /// Main's state when the branch was created, the base of the three-way merge.
    base: Model,
    /// A branch is merged once. The engine's base for a second merge depends on lineage
    /// the model does not hold, so the model cannot predict it. A merged branch can
    /// still be written and deleted.
    merged: bool,
    /// This process claimed the branch's writer epoch. `render` ignores it.
    claimed: bool,
    /// `state` and `base` are read only while it is `Ready`.
    phase: BranchPhase,
}

/// Main and one model per live branch.
#[derive(Clone, Debug, Default)]
struct WorldModel {
    main: Model,
    branches: BTreeMap<String, BranchSlot>,
    /// Shared by all branches, so rows inserted on two sides of a fork never share an
    /// id.
    edge_rows_minted: EdgeRowId,
    /// [`BranchSlot::claimed`] for main.
    main_claimed: bool,
}

impl WorldModel {
    fn state_of(&self, branch: &str) -> &Model {
        self.state_of_opt(branch).expect("live branch")
    }
    /// A branch's state and the row-id counter, borrowed apart so that an op can insert
    /// a row. Panics on an absent branch.
    fn state_and_rows_mut(&mut self, branch: &str) -> (&mut Model, &mut EdgeRowId) {
        let WorldModel {
            main,
            branches,
            edge_rows_minted,
            ..
        } = self;
        let model = if branch == "main" {
            main
        } else {
            &mut branches.get_mut(branch).expect("live branch").state
        };
        (model, edge_rows_minted)
    }
    fn add_edge_row(&mut self, branch: &str, pair: (String, String)) {
        let (model, rows) = self.state_and_rows_mut(branch);
        model.mint_edge_row(rows, pair);
    }
    /// `None` for a branch the model does not hold, or that is not ready.
    fn state_of_opt(&self, branch: &str) -> Option<&Model> {
        if branch == "main" {
            Some(&self.main)
        } else {
            self.branches
                .get(branch)
                .filter(|slot| slot.phase == BranchPhase::Ready)
                .map(|slot| &slot.state)
        }
    }
    /// Main first, then the ready branches by name.
    fn ready_branch_names(&self) -> Vec<String> {
        let mut names = vec!["main".to_string()];
        names.extend(
            self.branches
                .iter()
                .filter(|(_, slot)| slot.phase == BranchPhase::Ready)
                .map(|(name, _)| name.clone()),
        );
        names
    }
    fn is_ready(&self, branch: &str) -> bool {
        self.branches
            .get(branch)
            .is_some_and(|slot| slot.phase == BranchPhase::Ready)
    }
    fn is_claimed(&self, branch: &str) -> bool {
        if branch == "main" {
            self.main_claimed
        } else {
            self.branches.get(branch).is_some_and(|slot| slot.claimed)
        }
    }
    fn claim(&mut self, branch: &str) {
        if branch == "main" {
            self.main_claimed = true;
        } else {
            self.branches.get_mut(branch).expect("live branch").claimed = true;
        }
    }
    fn render(&self) -> WorldState {
        let main = &self.main;
        std::iter::once(("main".to_string(), main.person_rows(), main.edge_pairs()))
            .chain(self.branches.iter().map(|(name, slot)| match slot.phase {
                BranchPhase::Ready => (
                    name.clone(),
                    slot.state.person_rows(),
                    slot.state.edge_pairs(),
                ),
                BranchPhase::NotReady => {
                    (format!("{name}{NOT_READY_SUFFIX}"), Vec::new(), Vec::new())
                }
                BranchPhase::RetirementPending => (
                    format!("{name}{RETIREMENT_PENDING_SUFFIX}"),
                    Vec::new(),
                    Vec::new(),
                ),
            }))
            .collect()
    }
}

/// The engine's three-way merge, per person name and per [`EdgeRowId`]. The side that
/// did not change yields, and two different changes are a conflict (`None`). So is a
/// merged edge whose endpoint is gone, the rule named H-B in the log.
fn predict_merge(base: &Model, source: &Model, target: &Model) -> Option<Model> {
    // `DST_PREDICT_LOG` prints which rule refused and on what rows, so a disagreement
    // with the engine names its rule.
    fn reject_log(rule: &str, detail: String) {
        if crate::harness::debug_knobs::PREDICT_LOG.load(std::sync::atomic::Ordering::Relaxed)
            || std::env::var("DST_PREDICT_LOG").is_ok()
        {
            println!("dst predict_merge REJECT [{rule}]: {detail}");
        }
    }
    fn three_way<K: Ord + Clone + std::fmt::Debug, V: Eq + Clone + std::fmt::Debug>(
        base: &BTreeMap<K, V>,
        source: &BTreeMap<K, V>,
        target: &BTreeMap<K, V>,
    ) -> Option<BTreeMap<K, V>> {
        let mut keys: BTreeSet<&K> = BTreeSet::new();
        keys.extend(base.keys());
        keys.extend(source.keys());
        keys.extend(target.keys());
        let mut merged = BTreeMap::new();
        for key in keys {
            let b = base.get(key);
            let s = source.get(key);
            let t = target.get(key);
            let pick = if s == b {
                t
            } else if t == b || s == t {
                s
            } else {
                reject_log(
                    "both-changed-differently",
                    format!("key={key:?} b={b:?} s={s:?} t={t:?}"),
                );
                return None;
            };
            if let Some(v) = pick {
                merged.insert(key.clone(), v.clone());
            }
        }
        Some(merged)
    }

    let persons = three_way(&base.persons, &source.persons, &target.persons)?;
    let edges = three_way(&base.edges, &source.edges, &target.edges)?;
    for (from, to) in edges.values() {
        if !persons.contains_key(from) || !persons.contains_key(to) {
            reject_log("H-B referential", format!("edge=({from:?},{to:?})"));
            return None;
        }
    }
    // `apply_world` carries the ghosts.
    Some(Model {
        schema_extras: target.schema_extras,
        persons,
        edges,
        ghosts: BTreeSet::new(),
    })
}

// --------------------------------------------------------------------- ops --

#[derive(Clone, Debug)]
enum Op {
    InsertV {
        name: String,
        age: i64,
        ver: i64,
    },
    UpdateV {
        name: String,
        age: i64,
        ver: i64,
    },
    DeletePerson {
        name: String,
    },
    AddFriend {
        from: String,
        to: String,
    },
    RemoveFriendshipsFrom {
        from: String,
    },
    InsertLegacy {
        name: String,
        age: i64,
    },
    /// `fixtures::relink_mentor`. Reaches the removal of a keyed edge's old identity,
    /// and is drawn only by a milestone, under `Scenario::keyed_edges`. The model does
    /// not read the edge, so the op changes none of its state.
    RelinkMentor {
        from: String,
        was: String,
        now: String,
    },
    /// Maintenance must never change logical state.
    Optimize,
    Cleanup,
    EnsureIndices,
    /// Gives Person `count` extra optional properties. Rows do not change. Sampled only
    /// under `Scenario::schema_ops`.
    SchemaAddProperty {
        count: usize,
    },
    LoadReplace {
        people: Vec<(String, i64, i64)>,
    },
    /// Append is a strict insert, so the names are always new (`ld<n>`).
    LoadAppend {
        people: Vec<(String, i64, i64)>,
    },
    Refresh,
    SyncBranch,
}

fn sample_op(rng: &mut SplitMix64, model: &Model, next_ver: &mut i64, hostile: bool) -> Op {
    let alphabet: &[&str] = if hostile { &HOSTILE } else { &NAMES };
    let name = alphabet[rng.below(alphabet.len() as u64) as usize].to_string();
    let age = rng.below(90) as i64;
    match rng.below(9) {
        0 => {
            *next_ver += 1;
            Op::InsertV {
                name,
                age,
                ver: *next_ver,
            }
        }
        1 => {
            *next_ver += 1;
            Op::UpdateV {
                name,
                age,
                ver: *next_ver,
            }
        }
        2 => Op::DeletePerson { name },
        3 => {
            let keys: Vec<&String> = model.persons.keys().collect();
            if keys.len() < 2 {
                *next_ver += 1;
                return Op::InsertV {
                    name,
                    age,
                    ver: *next_ver,
                };
            }
            let from = keys[rng.below(keys.len() as u64) as usize].clone();
            let to = keys[rng.below(keys.len() as u64) as usize].clone();
            Op::AddFriend { from, to }
        }
        4 => Op::RemoveFriendshipsFrom { from: name },
        5 => Op::InsertLegacy { name, age },
        6 => Op::Optimize,
        7 => Op::Cleanup,
        _ => Op::EnsureIndices,
    }
}

/// An optimize that fails when any of its tables failed. The run itself reports a
/// failed table and goes on.
pub(crate) async fn optimize_to_completion(db: &Session) -> OmniResult<()> {
    let report = Box::pin(db.optimize_as(None, omnigraph::db::OptimizeRequest::default())).await?;
    match report.datasets.into_iter().find_map(|stat| stat.failure) {
        Some(failure) => Err(std::sync::Arc::try_unwrap(failure)
            .unwrap_or_else(|shared| OmniError::manifest_internal(shared.to_string()))),
        None => Ok(()),
    }
}

async fn exec_op(db: &Session, branch: &str, op: &Op) -> OmniResult<()> {
    match op {
        Op::InsertV { name, age, ver } => mutate_on(
            db,
            branch,
            MUTATION_QUERIES,
            "insert_person_v",
            &mixed_params(&[("$name", name)], &[("$age", *age), ("$ver", *ver)]),
        )
        .await
        .map(|_| ()),
        Op::UpdateV { name, age, ver } => mutate_on(
            db,
            branch,
            MUTATION_QUERIES,
            "set_age_v",
            &mixed_params(&[("$name", name)], &[("$age", *age), ("$ver", *ver)]),
        )
        .await
        .map(|_| ()),
        Op::DeletePerson { name } => mutate_on(
            db,
            branch,
            MUTATION_QUERIES,
            "remove_person",
            &mixed_params(&[("$name", name)], &[]),
        )
        .await
        .map(|_| ()),
        Op::AddFriend { from, to } => mutate_on(
            db,
            branch,
            MUTATION_QUERIES,
            "add_friend",
            &mixed_params(&[("$from", from), ("$to", to)], &[]),
        )
        .await
        .map(|_| ()),
        Op::RemoveFriendshipsFrom { from } => mutate_on(
            db,
            branch,
            MUTATION_QUERIES,
            "remove_friendships_from",
            &mixed_params(&[("$from", from)], &[]),
        )
        .await
        .map(|_| ()),
        Op::InsertLegacy { name, age } => mutate_on(
            db,
            branch,
            MUTATION_QUERIES,
            "insert_person",
            &mixed_params(&[("$name", name)], &[("$age", *age)]),
        )
        .await
        .map(|_| ()),
        Op::RelinkMentor { from, was, now } => relink_mentor(db, branch, from, was, now).await,
        Op::Optimize => optimize_to_completion(db).await,
        Op::Cleanup => {
            let stats = Box::pin(db.cleanup_as(
                omnigraph::db::CleanupPolicyOptions {
                    keep_versions: Some(1),
                    older_than: None,
                },
                None,
            ))
            .await?;
            let deferred: BTreeMap<String, String> = stats
                .iter()
                .filter_map(|row| {
                    row.error
                        .as_ref()
                        .map(|error| (row.type_key.clone(), error.clone()))
                })
                .collect();
            LAST_CLEANUP_DEFERRED
                .lock()
                .expect("cleanup deferral map")
                .insert(db.uri().to_string(), deferred);
            Ok(())
        }
        Op::EnsureIndices => Box::pin(db.ensure_indices_as(None)).await.map(|_| ()),
        Op::SchemaAddProperty { count } => Box::pin(db.apply_schema(&schema_with_extras(*count)))
            .await
            .map(|_| ()),
        Op::LoadReplace { people } => {
            // The Company row makes the load stage two tables, without which nothing
            // crosses `load.between_table_stages`. The oracles read only persons and
            // Knows edges, and Replace writes the same row again.
            let payload = format!(
                "{}\n{{\"type\": \"Company\", \"data\": {{\"name\": \"lc0\"}}}}",
                person_jsonl(people)
            );
            Box::pin(db.load_jsonl(&payload, LoadMode::Replace))
                .await
                .map(|_| ())
        }
        Op::LoadAppend { people } => {
            // Append cannot insert one Company twice, so its name comes from the new
            // person's.
            let payload = format!(
                "{}\n{{\"type\": \"Company\", \"data\": {{\"name\": \"c-{}\"}}}}",
                person_jsonl(people),
                people[0].0
            );
            Box::pin(db.load_jsonl(&payload, LoadMode::Append))
                .await
                .map(|_| ())
        }
        Op::Refresh => Box::pin(db.refresh()).await,
        // Always main; see the sampler's note.
        Op::SyncBranch => {
            let _ = branch;
            Box::pin(db.sync_branch("main")).await
        }
    }
}

/// Apply a successful op to the model. Deleting a person deletes the edges that touch
/// it.
fn apply_to_model(model: &mut Model, op: &Op, rows: &mut EdgeRowId) {
    match op {
        Op::InsertV { name, age, ver } => {
            model.persons.insert(name.clone(), (*age, *ver));
        }
        Op::UpdateV { name, age, ver } => {
            if model.persons.contains_key(name) {
                model.persons.insert(name.clone(), (*age, *ver));
            }
        }
        Op::DeletePerson { name } => {
            model.persons.remove(name);
            model
                .edges
                .retain(|_, (from, to)| from != name && to != name);
            model.ghosts.retain(|(from, to)| from != name && to != name);
        }
        Op::AddFriend { from, to } => {
            model.mint_edge_row(rows, (from.clone(), to.clone()));
        }
        Op::RemoveFriendshipsFrom { from } => {
            model.edges.retain(|_, (f, _)| f != from);
            model.ghosts.retain(|(f, _)| f != from);
        }
        Op::InsertLegacy { name, age } => {
            model.persons.insert(name.clone(), (*age, -1));
        }
        Op::LoadReplace { people } | Op::LoadAppend { people } => {
            for (name, age, ver) in people {
                model.persons.insert(name.clone(), (*age, *ver));
            }
        }
        Op::SchemaAddProperty { count } => model.schema_extras = *count,
        Op::RelinkMentor { .. }
        | Op::Optimize
        | Op::Cleanup
        | Op::EnsureIndices
        | Op::Refresh
        | Op::SyncBranch => {}
    }
}

// --------------------------------------------------------------- world ops --

/// One workload step: a data or maintenance op on a branch, or a branch verb. A merge
/// always goes into main.
#[derive(Clone, Debug)]
enum WorldOp {
    Data {
        branch: String,
        op: Op,
    },
    BranchCreate {
        name: String,
    },
    BranchMerge {
        source: String,
    },
    BranchDelete {
        name: String,
    },
    /// `load_as` onto a missing branch, which forks it from main first. Only this
    /// reaches `load.post_branch_create_pre_stage`, and only its failure can leave an
    /// empty branch.
    LoadFork {
        branch: String,
        people: Vec<(String, i64, i64)>,
    },
    /// `claim_branch_writer`, sampled only under `Scenario::writer_claims`.
    WriterClaim {
        branch: String,
    },
}

/// The most optional properties one universe adds to Person, which bounds the rewrite
/// of each apply.
const MAX_SCHEMA_EXTRAS: usize = 5;

/// Draw one step. Faces 9 to 11 are the branch verbs, 12 to 15 (`wide`) the loads,
/// refresh and sync, then one face each for `schema_ops` and `writer_claims`. Every
/// other face is a data op on a live branch, and so is a face whose precondition does
/// not hold.
#[allow(clippy::too_many_arguments)]
fn sample_world_op(
    rng: &mut SplitMix64,
    world: &WorldModel,
    next_ver: &mut i64,
    hostile: bool,
    wide: bool,
    schema_ops: bool,
    writer_claims: bool,
    schema_extras: &mut usize,
    fresh_load: &mut usize,
) -> WorldOp {
    let base = if wide { 16 } else { 12 };
    let die = rng.below(base + u64::from(schema_ops) + u64::from(writer_claims));
    if schema_ops && die == base {
        // `count` is cumulative, so every apply only adds. At the cap the face draws a
        // data op.
        if *schema_extras < MAX_SCHEMA_EXTRAS {
            *schema_extras += 1;
            return WorldOp::Data {
                branch: "main".to_string(),
                op: Op::SchemaAddProperty {
                    count: *schema_extras,
                },
            };
        }
        let names = world.ready_branch_names();
        let branch = names[rng.below(names.len() as u64) as usize].clone();
        let op = sample_op(rng, world.state_of(&branch), next_ver, hostile);
        return WorldOp::Data { branch, op };
    }
    if writer_claims && die == base + u64::from(schema_ops) {
        let names = world.ready_branch_names();
        let branch = names[rng.below(names.len() as u64) as usize].clone();
        return WorldOp::WriterClaim { branch };
    }
    match die {
        12 | 13 => {
            let _ = &schema_extras;
            // `load_jsonl` writes main, the active branch. Only `LoadFork` writes
            // another one.
            let flavor = rng.below(3);
            if flavor == 1 {
                let mut people = Vec::new();
                for _ in 0..2 {
                    *fresh_load += 1;
                    *next_ver += 1;
                    people.push((
                        format!("ld{}", *fresh_load),
                        rng.below(90) as i64,
                        *next_ver,
                    ));
                }
                return WorldOp::Data {
                    branch: "main".to_string(),
                    op: Op::LoadAppend { people },
                };
            }
            // Two different names: every load mode refuses a payload that holds one
            // `@key` twice.
            let first = rng.below(LOAD_NAMES.len() as u64) as usize;
            let second =
                (first + 1 + rng.below((LOAD_NAMES.len() - 1) as u64) as usize) % LOAD_NAMES.len();
            let mut people = Vec::new();
            for idx in [first, second] {
                *next_ver += 1;
                people.push((LOAD_NAMES[idx].to_string(), rng.below(90) as i64, *next_ver));
            }
            let fork_slot = (flavor == 2)
                .then(|| {
                    BRANCH_POOL
                        .iter()
                        .find(|n| !world.branches.contains_key(**n))
                })
                .flatten();
            if let Some(name) = fork_slot {
                return WorldOp::LoadFork {
                    branch: name.to_string(),
                    people,
                };
            }
            return WorldOp::Data {
                branch: "main".to_string(),
                op: Op::LoadReplace { people },
            };
        }
        14 => {
            return WorldOp::Data {
                branch: "main".to_string(),
                op: Op::Refresh,
            };
        }
        15 => {
            // `sync_branch` also moves the handle's write base, so a sync to another
            // branch would redirect every later `branch_create` fork and `load_jsonl`.
            // The model holds no active branch, so the op stays on main.
            return WorldOp::Data {
                branch: "main".to_string(),
                op: Op::SyncBranch,
            };
        }
        _ => {}
    }
    match die {
        9 => {
            if let Some(name) = BRANCH_POOL
                .iter()
                .find(|n| !world.branches.contains_key(**n))
            {
                return WorldOp::BranchCreate {
                    name: name.to_string(),
                };
            }
        }
        10 => {
            let cands: Vec<&String> = world
                .branches
                .iter()
                .filter(|(_, slot)| !slot.merged && slot.phase == BranchPhase::Ready)
                .map(|(name, _)| name)
                .collect();
            if !cands.is_empty() {
                let source = cands[rng.below(cands.len() as u64) as usize].clone();
                return WorldOp::BranchMerge { source };
            }
        }
        11 => {
            let cands: Vec<&String> = world.branches.keys().collect();
            if !cands.is_empty() {
                let name = cands[rng.below(cands.len() as u64) as usize].clone();
                return WorldOp::BranchDelete { name };
            }
        }
        _ => {}
    }
    let names = world.ready_branch_names();
    let branch = names[rng.below(names.len() as u64) as usize].clone();
    let op = sample_op(rng, world.state_of(&branch), next_ver, hostile);
    WorldOp::Data { branch, op }
}

// ------------------------------------------ targeted scheduling --

fn is_mutation_op(op: &Op) -> bool {
    matches!(
        op,
        Op::InsertV { .. }
            | Op::UpdateV { .. }
            | Op::DeletePerson { .. }
            | Op::AddFriend { .. }
            | Op::RemoveFriendshipsFrom { .. }
            | Op::InsertLegacy { .. }
            | Op::RelinkMentor { .. }
    )
}

fn is_load_op(op: &Op) -> bool {
    matches!(op, Op::LoadReplace { .. } | Op::LoadAppend { .. })
}

/// Whether `wop` can cross `window`. The family is the window's name up to the dot. A
/// window that only some ops of its family cross has its own rule first. False for a
/// family no op reaches, such as init and open.
fn window_matches(window: &str, wop: &WorldOp) -> bool {
    if window == "mutation.delete_node_pre_primary_delete" {
        return matches!(
            wop,
            WorldOp::Data {
                op: Op::DeletePerson { .. },
                ..
            }
        );
    }
    if window == "load.post_branch_create_pre_stage" {
        return matches!(wop, WorldOp::LoadFork { .. });
    }
    if window == "mutation.post_removal_pre_replacement" {
        return matches!(
            wop,
            WorldOp::Data {
                op: Op::RelinkMentor { .. },
                ..
            }
        );
    }
    let family = window.split('.').next().unwrap_or(window);
    match family {
        "branch_create" => matches!(wop, WorldOp::BranchCreate { .. } | WorldOp::LoadFork { .. }),
        "branch_merge" => matches!(wop, WorldOp::BranchMerge { .. }),
        "branch_delete" => matches!(wop, WorldOp::BranchDelete { .. }),
        "branch_control" => matches!(
            wop,
            WorldOp::BranchCreate { .. }
                | WorldOp::BranchMerge { .. }
                | WorldOp::BranchDelete { .. }
                | WorldOp::LoadFork { .. }
        ),
        "load" => matches!(
            wop,
            WorldOp::LoadFork { .. }
                | WorldOp::Data {
                    op: Op::LoadReplace { .. } | Op::LoadAppend { .. },
                    ..
                }
        ),
        "schema_apply" | "schema_reload" => matches!(
            wop,
            WorldOp::Data {
                op: Op::SchemaAddProperty { .. },
                ..
            }
        ),
        "optimize" => matches!(
            wop,
            WorldOp::Data {
                op: Op::Optimize,
                ..
            }
        ),
        "cleanup" => matches!(
            wop,
            WorldOp::Data {
                op: Op::Cleanup,
                ..
            }
        ),
        "ensure_indices" => matches!(
            wop,
            WorldOp::Data {
                op: Op::EnsureIndices,
                ..
            }
        ),
        "mutation" | "graph_publish" | "publish" | "fork" | "classify" => {
            matches!(wop, WorldOp::LoadFork { .. })
                || matches!(wop, WorldOp::Data { op, .. } if is_mutation_op(op) || is_load_op(op))
        }
        _ => false,
    }
}

/// Whether only the wide workload reaches this window. The hunt uses the narrow one
/// everywhere else: the wide die makes branch verbs rarer, and an all-wide hunt left
/// every `branch_merge.*` window dark.
pub fn window_needs_wide(window: &str) -> bool {
    matches!(window.split('.').next().unwrap_or(window), "load")
        || setup_crash_for(window).is_some_and(|(setup, _)| window_needs_wide(setup))
}

/// Whether only the `Scenario::schema_ops` face reaches this window. Scoped for the
/// same reason as [`window_needs_wide`].
pub fn window_needs_schema_ops(window: &str) -> bool {
    matches!(
        window.split('.').next().unwrap_or(window),
        "schema_apply" | "schema_reload"
    ) || setup_crash_for(window).is_some_and(|(setup, _)| window_needs_schema_ops(setup))
}

/// Whether only the `Scenario::keyed_edges` universe reaches this window.
pub fn window_needs_keyed_edges(window: &str) -> bool {
    window == "mutation.post_removal_pre_replacement"
}

/// Whether any op of the workload belongs to this window's family. The hunt skips the
/// other windows and reports them as unschedulable instead of never reached. The list
/// must match `window_matches`.
pub fn workload_can_reach(window: &str) -> bool {
    matches!(
        window.split('.').next().unwrap_or(window),
        "branch_create"
            | "branch_merge"
            | "branch_delete"
            | "branch_control"
            | "optimize"
            | "cleanup"
            | "ensure_indices"
            | "schema_apply"
            | "schema_reload"
            | "load"
            | "mutation"
            | "graph_publish"
            | "publish"
            | "fork"
            | "classify"
    )
}

async fn exec_world_op(db: &Session, wop: &WorldOp) -> OmniResult<()> {
    match wop {
        WorldOp::Data { branch, op } => exec_op(db, branch, op).await,
        WorldOp::BranchCreate { name } => Box::pin(db.branch_create(name)).await,
        WorldOp::BranchMerge { source } => {
            Box::pin(db.branch_merge(source, "main")).await.map(|_| ())
        }
        WorldOp::BranchDelete { name } => Box::pin(db.branch_delete(name)).await,
        WorldOp::LoadFork { branch, people } => {
            let payload = format!(
                "{}\n{{\"type\": \"Company\", \"data\": {{\"name\": \"lc0\"}}}}",
                person_jsonl(people)
            );
            Box::pin(db.load_as(branch, Some("main"), &payload, LoadMode::Replace, None))
                .await
                .map(|_| ())
        }
        WorldOp::WriterClaim { branch } => {
            let first = Box::pin(db.claim_branch_writer(branch)).await?;
            let again = Box::pin(db.claim_branch_writer(branch)).await?;
            if (first, again) == (1, 1) {
                Ok(())
            } else {
                Err(OmniError::manifest_internal(format!(
                    "writer claim on {branch:?} answered {first} then {again}, expected 1 and 1"
                )))
            }
        }
    }
}

/// Apply a successful step to the model. A merge the model predicts as a conflict
/// changes nothing; the universe checks that the engine refused it.
fn apply_world(world: &mut WorldModel, wop: &WorldOp) {
    match wop {
        WorldOp::Data { branch, op } => {
            let (model, rows) = world.state_and_rows_mut(branch);
            apply_to_model(model, op, rows)
        }
        WorldOp::BranchCreate { name } => {
            world.branches.insert(
                name.clone(),
                BranchSlot {
                    state: world.main.clone(),
                    base: world.main.clone(),
                    merged: false,
                    claimed: false,
                    phase: BranchPhase::Ready,
                },
            );
        }
        WorldOp::BranchMerge { source } => {
            let slot = &world.branches[source.as_str()];
            // [`BranchSlot::merged`]: folding a second merge would silently predict
            // from a stale base.
            debug_assert!(
                !slot.merged,
                "emitter bug: second BranchMerge of merged branch {source:?} reached apply_world"
            );
            if let Some(mut merged) = predict_merge(&slot.base, &slot.state, &world.main) {
                merged.ghosts =
                    three_way_ghosts(&slot.base.ghosts, &slot.state.ghosts, &world.main.ghosts);
                world.main = merged;
                world
                    .branches
                    .get_mut(source.as_str())
                    .expect("live branch")
                    .merged = true;
            }
        }
        WorldOp::BranchDelete { name } => {
            world.branches.remove(name.as_str());
        }
        WorldOp::LoadFork { branch, people } => {
            let mut state = world.main.clone();
            for (name, age, ver) in people {
                state.persons.insert(name.clone(), (*age, *ver));
            }
            world.branches.insert(
                branch.clone(),
                BranchSlot {
                    state,
                    base: world.main.clone(),
                    merged: false,
                    claimed: false,
                    phase: BranchPhase::Ready,
                },
            );
        }
        WorldOp::WriterClaim { branch } => world.claim(branch),
    }
}

/// The branch whose data a successful `wop` changes.
fn published_branch(wop: &WorldOp) -> Option<&str> {
    match wop {
        WorldOp::Data { branch, op } if is_mutation_op(op) || is_load_op(op) => {
            Some(branch.as_str())
        }
        WorldOp::BranchMerge { .. } => Some("main"),
        _ => None,
    }
}

/// Apply [`ReconcileOutcome::ForkOnly`].
fn apply_fork_only(world: &mut WorldModel, wop: &WorldOp) {
    if let WorldOp::LoadFork { branch, .. } = wop {
        world.branches.insert(
            branch.clone(),
            BranchSlot {
                state: world.main.clone(),
                base: world.main.clone(),
                merged: false,
                claimed: false,
                phase: BranchPhase::Ready,
            },
        );
    }
}

/// Apply [`ReconcileOutcome::Registered`].
fn apply_registered(world: &mut WorldModel, wop: &WorldOp) {
    if let WorldOp::BranchCreate { name } = wop {
        world.branches.insert(
            name.clone(),
            BranchSlot {
                state: world.main.clone(),
                base: world.main.clone(),
                merged: false,
                claimed: false,
                phase: BranchPhase::NotReady,
            },
        );
    }
}

/// Apply [`ReconcileOutcome::Tombstoned`].
fn apply_tombstoned(world: &mut WorldModel, wop: &WorldOp) {
    if let WorldOp::BranchDelete { name } = wop
        && let Some(slot) = world.branches.get_mut(name.as_str())
    {
        slot.phase = BranchPhase::RetirementPending;
    }
}

/// A pair survives if it was added on either side, or was in the base and removed on
/// neither.
fn three_way_ghosts(
    base: &BTreeSet<(String, String)>,
    source: &BTreeSet<(String, String)>,
    target: &BTreeSet<(String, String)>,
) -> BTreeSet<(String, String)> {
    let mut all: BTreeSet<&(String, String)> = BTreeSet::new();
    all.extend(base);
    all.extend(source);
    all.extend(target);
    all.into_iter()
        .filter(|g| {
            let (b, s, t) = (base.contains(*g), source.contains(*g), target.contains(*g));
            if b { s && t } else { s || t }
        })
        .cloned()
        .collect()
}

fn expects_merge_conflict(world: &WorldModel, wop: &WorldOp) -> bool {
    match wop {
        // A merge of an absent branch predicts no conflict; `is_legal_rejection`
        // accepts its refusal.
        WorldOp::BranchMerge { source } => world
            .branches
            .get(source.as_str())
            .map(|slot| {
                // [`BranchSlot::merged`]: without this check, a second merge would fail
                // as a wrong prediction and not name the code that emitted it.
                debug_assert!(
                    !slot.merged,
                    "emitter bug: predicting a second BranchMerge of merged branch {source:?}"
                );
                predict_merge(&slot.base, &slot.state, &world.main).is_none()
            })
            .unwrap_or(false),
        _ => false,
    }
}

fn is_merge_conflict_err(err: &OmniError) -> bool {
    format!("{err:?}").contains("MergeConflict")
}

// ------------------------------------------------------------------ faults --

/// A storage adapter that applies a [`FaultPlan`] to every call.
#[derive(Debug)]
pub struct FailingStorage {
    inner: Arc<dyn StorageAdapter>,
    rng: Mutex<SplitMix64>,
    plan: FaultPlan,
    /// The targets a logic test sets for one step; consulted before every gate below.
    targets: crate::store_places::Targets,
    /// Off until init and the fixture load are done, so every universe starts healthy.
    enabled: std::sync::atomic::AtomicBool,
    /// On while an oracle reads, so that it measures the engine and not the faults.
    /// `enable`, `suspend` and `resume` also reach the Lance realm and the kill
    /// counter.
    suspended: std::sync::atomic::AtomicBool,
    lance: Option<Arc<crate::lance_faults::LanceFaultState>>,
    kill: Option<Arc<KillState>>,
    acks_lost: std::sync::atomic::AtomicUsize,
    /// URIs with a latent sector error.
    poisoned: Mutex<BTreeSet<String>>,
    reads_corrupted: std::sync::atomic::AtomicUsize,
    reads_truncated: std::sync::atomic::AtomicUsize,
    latent_errors: std::sync::atomic::AtomicUsize,
    /// What was stored wrong, by URI. Reads look it up to count consumption, and the
    /// final audit to explain residue.
    persisted_damage: Mutex<std::collections::BTreeMap<String, &'static str>>,
    writes_corrupted: std::sync::atomic::AtomicUsize,
    writes_lost: std::sync::atomic::AtomicUsize,
    writes_misdirected: std::sync::atomic::AtomicUsize,
    persisted_consumed: std::sync::atomic::AtomicUsize,
    persisted_consumed_reads: Mutex<Vec<String>>,
    /// The clock of the stale answers: it advances on every recorded write or delete.
    staleness_tick: std::sync::atomic::AtomicU64,
    /// Per URI, its (tick, content, version token) states in order, recorded only while
    /// a staleness knob is on. Content `None` is a delete. Tick 0 is the state before
    /// the first tracked write.
    #[allow(clippy::type_complexity)]
    key_history:
        Mutex<std::collections::BTreeMap<String, Vec<(u64, Option<String>, Option<String>)>>>,
    stale_reads_served: std::sync::atomic::AtomicUsize,
    stale_lists_served: std::sync::atomic::AtomicUsize,
}

/// `Lost` returns success to the caller with nothing delegated and nothing counted.
enum WriteFate {
    Proceed,
    Lost,
}

impl FailingStorage {
    /// A zero plan that is never enabled, so nothing is drawn: only a targeted rule or
    /// an armed one-shot acts. A rule's subject is relative to `root`.
    pub fn quiet(inner: Arc<dyn StorageAdapter>, root: String) -> Arc<Self> {
        let mut storage = Self::new(inner, FaultPlan::none(), None, None);
        storage.targets = crate::store_places::Targets::new(Some(root));
        Arc::new(storage)
    }

    pub fn targets(&self) -> &crate::store_places::Targets {
        &self.targets
    }

    fn new(
        inner: Arc<dyn StorageAdapter>,
        plan: FaultPlan,
        lance: Option<Arc<crate::lance_faults::LanceFaultState>>,
        kill: Option<Arc<KillState>>,
    ) -> Self {
        Self {
            inner,
            rng: Mutex::new(SplitMix64(plan.seed)),
            plan,
            targets: crate::store_places::Targets::new(None),
            enabled: std::sync::atomic::AtomicBool::new(false),
            suspended: std::sync::atomic::AtomicBool::new(false),
            lance,
            kill,
            acks_lost: std::sync::atomic::AtomicUsize::new(0),
            poisoned: Mutex::new(BTreeSet::new()),
            reads_corrupted: std::sync::atomic::AtomicUsize::new(0),
            reads_truncated: std::sync::atomic::AtomicUsize::new(0),
            latent_errors: std::sync::atomic::AtomicUsize::new(0),
            persisted_damage: Mutex::new(std::collections::BTreeMap::new()),
            writes_corrupted: std::sync::atomic::AtomicUsize::new(0),
            writes_lost: std::sync::atomic::AtomicUsize::new(0),
            writes_misdirected: std::sync::atomic::AtomicUsize::new(0),
            persisted_consumed: std::sync::atomic::AtomicUsize::new(0),
            persisted_consumed_reads: Mutex::new(Vec::new()),
            staleness_tick: std::sync::atomic::AtomicU64::new(0),
            key_history: Mutex::new(std::collections::BTreeMap::new()),
            stale_reads_served: std::sync::atomic::AtomicUsize::new(0),
            stale_lists_served: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    fn acks_lost(&self) -> usize {
        self.acks_lost.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn reads_corrupted(&self) -> usize {
        self.reads_corrupted
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn reads_truncated(&self) -> usize {
        self.reads_truncated
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn latent_errors(&self) -> usize {
        self.latent_errors.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn writes_corrupted(&self) -> usize {
        self.writes_corrupted
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn writes_lost(&self) -> usize {
        self.writes_lost.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn writes_misdirected(&self) -> usize {
        self.writes_misdirected
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn persisted_consumed(&self) -> usize {
        self.persisted_consumed
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn stale_reads_count(&self) -> usize {
        self.stale_reads_served
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    fn stale_lists_count(&self) -> usize {
        self.stale_lists_served
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Every delivered damage event, only ever growing. An op that fails after the
    /// count moved during it is an attributed detection. Injected writes count as well
    /// as reads, so a failure beside an unrelated lost write is attributed too; it is
    /// recorded, not hidden.
    fn damage_events(&self) -> usize {
        self.reads_corrupted()
            + self.reads_truncated()
            + self.latent_errors()
            + self.writes_corrupted()
            + self.writes_lost()
            + self.writes_misdirected()
            + self.persisted_consumed()
    }

    fn persisted_damage_snapshot(&self) -> std::collections::BTreeMap<String, &'static str> {
        self.persisted_damage.lock().unwrap().clone()
    }

    fn record_persisted(&self, uri: &str, verb: &'static str) {
        self.persisted_damage
            .lock()
            .unwrap()
            .insert(uri.to_string(), verb);
    }

    /// The root is replaced so that reports of two roots compare equal.
    fn persisted_consumed_reads(&self, root: &str) -> Vec<String> {
        self.persisted_consumed_reads
            .lock()
            .unwrap()
            .iter()
            .map(|read| read.replace(root, "<root>"))
            .collect()
    }

    /// Counts even while faults are suspended: stored damage reaches every reader.
    fn note_persisted_read(&self, op: &str, uri: &str) {
        if let Some(verb) = self.consume_persisted(uri) {
            self.record_consumed_read(verb, op, uri, None);
        }
    }

    /// The damage last recorded for `uri`, counted as consumed.
    fn consume_persisted(&self, uri: &str) -> Option<&'static str> {
        let verb = { self.persisted_damage.lock().unwrap().get(uri).copied() }?;
        self.persisted_consumed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Some(verb)
    }

    /// `detail` adds what the read returned where the damage alone does not tell (a
    /// sidecar's `effect_phase`).
    fn record_consumed_read(&self, verb: &str, op: &str, uri: &str, detail: Option<&str>) {
        let mut line = format!("{verb} {op} {uri}");
        if let Some(detail) = detail {
            line.push(' ');
            line.push_str(detail);
        }
        println!("dst s11 damage-consumed: {line}");
        self.persisted_consumed_reads.lock().unwrap().push(line);
    }

    // ---------------------------------------- bounded staleness ---------

    fn staleness_on(&self) -> bool {
        self.plan.stale_read_pct > 0 || self.plan.stale_list_pct > 0
    }

    /// Record the key's state from before its first tracked write, as tick 0, so a
    /// stale read that far back is answered with truth. Reads the inner store directly.
    async fn staleness_base(&self, uri: &str) {
        if !self.staleness_on() {
            return;
        }
        let known = { self.key_history.lock().unwrap().contains_key(uri) };
        if known {
            return;
        }
        let base = match self.inner.read_text_versioned(uri).await {
            Ok((content, token)) => (0u64, Some(content), Some(token)),
            Err(_) => (0u64, None, None),
        };
        self.key_history
            .lock()
            .unwrap()
            .entry(uri.to_string())
            .or_insert_with(|| vec![base]);
    }

    /// Record a write (content) or a delete (`None`) at the next tick. Call it only
    /// after the store accepted the call. Old entries are dropped, but never the one at
    /// tick 0.
    fn staleness_record(&self, uri: &str, content: Option<String>, token: Option<String>) {
        if !self.staleness_on() {
            return;
        }
        let tick = 1 + self
            .staleness_tick
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut map = self.key_history.lock().unwrap();
        let entries = map.entry(uri.to_string()).or_default();
        entries.push((tick, content, token));
        let cap = self.plan.max_lag_ticks.saturating_add(2).min(64) as usize;
        if entries.len() > cap + 1 {
            let drop_from = 1;
            let drop_count = entries.len() - cap - 1;
            entries.drain(drop_from..drop_from + drop_count);
        }
    }

    /// The tick to answer an eligible call from, or `None` for a fresh answer.
    fn roll_stale(&self, pct: u64) -> Option<u64> {
        if pct == 0 || !self.active() {
            return None;
        }
        let (roll, lag) = {
            let mut rng = self.rng.lock().unwrap();
            (
                rng.below(100),
                1 + rng.below(self.plan.max_lag_ticks.max(1)),
            )
        };
        if roll >= pct {
            return None;
        }
        let now = self
            .staleness_tick
            .load(std::sync::atomic::Ordering::SeqCst);
        Some(now.saturating_sub(lag))
    }

    /// The key's state at `as_of`: its last entry at or before that tick. `None` means
    /// the history does not reach back that far, and the caller reads fresh. An inner
    /// `None` means the key did not exist then. A returned text may belong to a key
    /// deleted since.
    fn state_as_of(&self, uri: &str, as_of: u64) -> Option<(Option<String>, Option<String>)> {
        let map = self.key_history.lock().unwrap();
        let entries = map.get(uri)?;
        entries
            .iter()
            .rev()
            .find(|(t, _, _)| *t <= as_of)
            .map(|(_, c, v)| (c.clone(), v.clone()))
    }

    fn count_stale_read(&self, op: &str, uri: &str, as_of: u64) {
        self.stale_reads_served
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        println!("dst s25 stale: {op} {uri} as-of={as_of}");
    }

    /// The changed text to store, if this write is hit.
    fn maybe_corrupt_write(&self, op: &str, uri: &str, contents: &str) -> Option<String> {
        if self.plan.corrupt_write_pct == 0 || !self.active() {
            return None;
        }
        let roll = { self.rng.lock().unwrap().below(100) };
        if roll >= self.plan.corrupt_write_pct {
            return None;
        }
        let pos = {
            let mut rng = self.rng.lock().unwrap();
            rng.below(contents.chars().count().max(1) as u64)
        };
        let rotted = bit_rot_text(contents, pos)?;
        self.writes_corrupted
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.record_persisted(uri, "corrupt-write");
        println!("dst s11 damage: corrupt-write@{pos} {op} {uri}");
        Some(rotted)
    }

    /// The wrong URI to write to, if this write is hit.
    fn maybe_misdirect(&self, op: crate::store_places::PutMethod, uri: &str) -> Option<String> {
        if self.plan.misdirect_write_pct == 0 || !self.active() {
            return None;
        }
        let roll = { self.rng.lock().unwrap().below(100) };
        if roll >= self.plan.misdirect_write_pct {
            return None;
        }
        Some(self.misdirect_to(op, uri))
    }

    /// A targeted rule for this put. It is consulted before every gate, so an inactive
    /// wrapper still obeys it. `settle_put` records the hit once the store has
    /// answered.
    #[track_caller]
    fn targeted_put(&self, uri: &str) -> Option<crate::store_places::Targeted> {
        self.targets
            .on_call(crate::store_places::StorePlace::Put, uri)
    }

    /// What the three put hooks can do. The `admitted` list of the put row must stay
    /// within it.
    pub const PUT_HOOK_ACTIONS: &[crate::store_places::StoreAction] =
        &[crate::store_places::StoreAction::Misdirect];

    fn settle_put(
        &self,
        targeted: Option<crate::store_places::Targeted>,
        op: crate::store_places::PutMethod,
        uri: &str,
        stored: Option<&str>,
        landed: bool,
    ) {
        if let Some(targeted) = targeted {
            self.targets.record(
                targeted,
                crate::store_places::StorePlace::Put,
                op.as_str(),
                uri,
                stored,
                landed,
            );
        }
    }

    /// Runs only for a put `write_fault` let proceed.
    fn misdirect_to(&self, op: crate::store_places::PutMethod, uri: &str) -> String {
        let op = op.as_str();
        let target = misdirect_uri(uri);
        self.writes_misdirected
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.record_persisted(uri, "misdirect-source");
        self.record_persisted(&target, "misdirect-target");
        // `write_fault` recorded the original URI. Without the redirected one the
        // census would report our own damage as a write that went past it.
        crate::write_census::record("adapter", op, &target, self.active());
        println!("dst s11 damage: misdirect {op} {uri} -> {target}");
        target
    }

    /// Runs on content reads only, after the per-call rolls: a bad sector lies under an
    /// object's bytes, not under a listing. A poisoned URI draws nothing.
    fn latent_fault(&self, op: &str, uri: &str) -> StorageResult<()> {
        if self.plan.latent_read_pct == 0 || !self.active() {
            return Ok(());
        }
        if self.poisoned.lock().unwrap().contains(uri) {
            self.latent_errors
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Err(StorageError::Internal(format!(
                "{LATENT_MARKER}: post-poison {op} {uri}"
            )));
        }
        let roll = { self.rng.lock().unwrap().below(100) };
        if roll < self.plan.latent_read_pct {
            self.poisoned.lock().unwrap().insert(uri.to_string());
            self.latent_errors
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            println!("dst s11 damage: latent-poison {op} {uri}");
            return Err(StorageError::Internal(format!(
                "{LATENT_MARKER}: {op} {uri}"
            )));
        }
        Ok(())
    }

    /// Change what a content read returned, with no error. The printed line names the
    /// object, which shows whether the engine could have noticed.
    fn maybe_corrupt(&self, op: &str, uri: &str, text: String) -> String {
        if !self.active() {
            return text;
        }
        let mut text = text;
        if self.plan.corrupt_read_pct > 0 {
            let roll = { self.rng.lock().unwrap().below(100) };
            if roll < self.plan.corrupt_read_pct {
                let pos = {
                    let mut rng = self.rng.lock().unwrap();
                    rng.below(text.chars().count().max(1) as u64)
                };
                if let Some(rotted) = bit_rot_text(&text, pos) {
                    text = rotted;
                    self.reads_corrupted
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    println!("dst s11 damage: bitrot@{pos} {op} {uri}");
                }
            }
        }
        if self.plan.truncate_read_pct > 0 {
            let roll = { self.rng.lock().unwrap().below(100) };
            if roll < self.plan.truncate_read_pct {
                let pos = {
                    let mut rng = self.rng.lock().unwrap();
                    rng.below(text.chars().count().max(1) as u64)
                };
                if let Some(cut) = truncate_text(&text, pos) {
                    text = cut;
                    self.reads_truncated
                        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    println!("dst s11 damage: truncate@{pos} {op} {uri}");
                }
            }
        }
        text
    }

    /// Runs after delegation, so the effect is durable when it turns a success into a
    /// marked error. `write_fault` runs before and can only model a write that never
    /// happened. The dropped value is the part of the response that never arrived.
    async fn lose_ack<T>(&self, op: &str, uri: &str, out: StorageResult<T>) -> StorageResult<T> {
        if self.plan.ack_loss_pct == 0 || !self.active() {
            return out;
        }
        let Ok(value) = out else {
            return out;
        };
        let roll = { self.rng.lock().unwrap().below(100) };
        if roll < self.plan.ack_loss_pct {
            self.acks_lost
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let _ = value;
            return Err(StorageError::Internal(format!(
                "{ACK_LOSS_MARKER}: {op} {uri}"
            )));
        }
        Ok(value)
    }

    fn enable(&self) {
        self.enabled
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(l) = &self.lance {
            l.enable();
        }
        if let Some(k) = &self.kill {
            k.enable();
        }
    }

    fn suspend(&self) {
        self.suspended
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(l) = &self.lance {
            l.suspend();
        }
        if let Some(k) = &self.kill {
            k.suspend();
        }
    }

    fn resume(&self) {
        self.suspended
            .store(false, std::sync::atomic::Ordering::SeqCst);
        if let Some(l) = &self.lance {
            l.resume();
        }
        if let Some(k) = &self.kill {
            k.resume();
        }
    }

    fn active(&self) -> bool {
        self.enabled.load(std::sync::atomic::Ordering::SeqCst)
            && !self.suspended.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Count a durable completion after the store confirmed it. Known ordinal
    /// imprecisions, TODO(#527): both wait on the v2 per-stage sequencer below the
    /// adapter — delete_prefix and rename_text count ONE completion though they expand
    /// into several lower stages; and the adapter maps a NotFound delete to Ok, so a
    /// no-op delete counts as a completion.
    fn count_completion(&self, op: &str, uri: &str) {
        if let Some(k) = &self.kill {
            k.on_completion(op, uri);
        }
    }

    async fn read_fault(&self, op: &str, uri: &str) -> StorageResult<()> {
        if let Some(k) = &self.kill
            && let Err(msg) = k.refuse_if_dead(op, uri)
        {
            return Err(StorageError::Internal(msg));
        }
        if !self.active() {
            return Ok(());
        }
        let (err_roll, lat_roll, lat_ms) = {
            let mut rng = self.rng.lock().unwrap();
            (
                rng.below(100),
                rng.below(100),
                1 + rng.below(self.plan.max_latency_ms.max(1)),
            )
        };
        if lat_roll < self.plan.latency_pct {
            tokio::time::sleep(std::time::Duration::from_millis(lat_ms)).await;
        }
        if err_roll < self.plan.read_error_pct {
            return Err(StorageError::Internal(format!(
                "{FAULT_MARKER}: {op} {uri}"
            )));
        }
        Ok(())
    }

    /// A stale versioned read must return text and token from the same tick.
    /// Only the text can be corrupted, so a CAS still compares the original token.
    async fn stale_versioned_read(
        &self,
        op: &str,
        uri: &str,
    ) -> StorageResult<Option<(String, String)>> {
        self.read_fault(op, uri).await?;
        self.latent_fault(op, uri)?;
        self.note_persisted_read(op, uri);
        if let Some(as_of) = self.roll_stale(self.plan.stale_read_pct)
            && let Some((Some(text), Some(token))) = self.state_as_of(uri, as_of)
        {
            self.count_stale_read(op, uri, as_of);
            return Ok(Some((text, token)));
        }
        Ok(None)
    }

    /// The order matters. A dead process does nothing, so death comes first. The kill
    /// counter comes last, because a call that an error or a lost write stopped never
    /// reached the store, and only a write that can land marks a crash state.
    /// `lose_eligible` is false for the compare-and-swap (`FaultPlan::lose_write_pct`).
    async fn write_fault(
        &self,
        op: &str,
        uri: &str,
        lose_eligible: bool,
    ) -> StorageResult<WriteFate> {
        if let Some(k) = &self.kill
            && let Err(msg) = k.refuse_if_dead(op, uri)
        {
            return Err(StorageError::Internal(msg));
        }
        // After the dead check, since a refused call is not a write. This realm tags
        // its rows with `active()` and the Lance realm with `KillState::counting()`.
        // They agree because `enable()` reaches the kill state too, so the census total
        // equals W only in a universe with a kill state.
        crate::write_census::record("adapter", op, uri, self.active());
        if !self.active() {
            return Ok(WriteFate::Proceed);
        }
        let (err_roll, lat_roll, lat_ms) = {
            let mut rng = self.rng.lock().unwrap();
            (
                rng.below(100),
                rng.below(100),
                1 + rng.below(self.plan.max_latency_ms.max(1)),
            )
        };
        if lat_roll < self.plan.latency_pct {
            tokio::time::sleep(std::time::Duration::from_millis(lat_ms)).await;
        }
        if err_roll < self.plan.error_pct {
            return Err(StorageError::Internal(format!(
                "{FAULT_MARKER}: {op} {uri}"
            )));
        }
        if lose_eligible && self.plan.lose_write_pct > 0 {
            let roll = { self.rng.lock().unwrap().below(100) };
            if roll < self.plan.lose_write_pct {
                self.writes_lost
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let verb = if op.starts_with("delete") {
                    "lost-delete"
                } else {
                    "lost-write"
                };
                self.record_persisted(uri, verb);
                println!("dst s11 damage: {verb} {op} {uri}");
                return Ok(WriteFate::Lost);
            }
        }
        if let Some(k) = &self.kill
            && let Err(msg) = k.on_write(op, uri)
        {
            return Err(StorageError::Internal(msg));
        }
        Ok(WriteFate::Proceed)
    }
}

pub use crate::store_places::misdirect_uri;

/// Replace one character. A digit becomes another digit, a wrong value that every
/// syntax check accepts. Any other character becomes `#`, or `%` if it is `#`, which a
/// parser usually notices. It works on characters, since a flip inside a UTF-8 sequence
/// would panic the harness instead of damaging the content. `None` for empty text.
pub(crate) fn bit_rot_text(text: &str, pos_roll: u64) -> Option<String> {
    let count = text.chars().count();
    if count == 0 {
        return None;
    }
    let idx = (pos_roll as usize) % count;
    Some(
        text.chars()
            .enumerate()
            .map(|(i, ch)| {
                if i == idx {
                    match ch.to_digit(10) {
                        Some(d) => char::from_digit((d + 1) % 10, 10).expect("digit"),
                        None if ch == '#' => '%',
                        None => '#',
                    }
                } else {
                    ch
                }
            })
            .collect(),
    )
}

/// Keep a strict prefix, always at least one character shorter. `None` for empty text.
pub(crate) fn truncate_text(text: &str, pos_roll: u64) -> Option<String> {
    let count = text.chars().count();
    if count == 0 {
        return None;
    }
    let keep = (pos_roll as usize) % count;
    Some(text.chars().take(keep).collect())
}

/// `phase=<effect_phase>` from a `__recovery/` sidecar body, which tells a stale Armed
/// sidecar from a confirmed one.
fn sidecar_phase(uri: &str, body: Option<&str>) -> Option<String> {
    if !uri.contains("__recovery/") {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(body?).ok()?;
    let phase = value["protocol_v3"]["effect_phase"].as_str()?;
    Some(format!("phase={phase}"))
}

#[async_trait::async_trait]
impl StorageAdapter for FailingStorage {
    async fn read_text(&self, uri: &str) -> StorageResult<String> {
        self.read_fault("read_text", uri).await?;
        self.latent_fault("read_text", uri)?;
        self.note_persisted_read("read_text", uri);
        // A key that did not exist at that tick is read fresh here: this method has no
        // answer for absence but an error, and none is invented.
        if let Some(as_of) = self.roll_stale(self.plan.stale_read_pct)
            && let Some((Some(text), _)) = self.state_as_of(uri, as_of)
        {
            self.count_stale_read("read_text", uri, as_of);
            return Ok(self.maybe_corrupt("read_text", uri, text));
        }
        let out = self.inner.read_text(uri).await?;
        Ok(self.maybe_corrupt("read_text", uri, out))
    }
    async fn read_text_if_exists(&self, uri: &str) -> StorageResult<Option<String>> {
        self.read_fault("read_text_if_exists", uri).await?;
        self.latent_fault("read_text_if_exists", uri)?;
        let consumed = self.consume_persisted(uri);
        let out = if let Some(as_of) = self.roll_stale(self.plan.stale_read_pct)
            && let Some((state, _)) = self.state_as_of(uri, as_of)
        {
            self.count_stale_read("read_text_if_exists", uri, as_of);
            state
        } else {
            self.inner.read_text_if_exists(uri).await?
        };
        if let Some(verb) = consumed {
            let phase = sidecar_phase(uri, out.as_deref());
            self.record_consumed_read(verb, "read_text_if_exists", uri, phase.as_deref());
        }
        Ok(out.map(|text| self.maybe_corrupt("read_text_if_exists", uri, text)))
    }
    async fn read_text_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<String>> {
        self.read_fault("read_text_if_exists_bounded", uri).await?;
        self.latent_fault("read_text_if_exists_bounded", uri)?;
        self.note_persisted_read("read_text_if_exists_bounded", uri);
        if let Some(as_of) = self.roll_stale(self.plan.stale_read_pct)
            && let Some((state, _)) = self.state_as_of(uri, as_of)
        {
            self.count_stale_read("read_text_if_exists_bounded", uri, as_of);
            return Ok(
                state.map(|text| self.maybe_corrupt("read_text_if_exists_bounded", uri, text))
            );
        }
        let out = self
            .inner
            .read_text_if_exists_bounded(uri, max_bytes)
            .await?;
        Ok(out.map(|text| self.maybe_corrupt("read_text_if_exists_bounded", uri, text)))
    }
    async fn read_bytes_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<Vec<u8>>> {
        self.read_fault("read_bytes_if_exists_bounded", uri).await?;
        self.latent_fault("read_bytes_if_exists_bounded", uri)?;
        self.note_persisted_read("read_bytes_if_exists_bounded", uri);
        // The history and the corruption helpers hold `String`, which cannot hold a
        // binary body, so stale answers and changed content stay with the text reads.
        self.inner
            .read_bytes_if_exists_bounded(uri, max_bytes)
            .await
    }
    async fn write_text(&self, uri: &str, contents: &str) -> StorageResult<()> {
        let targeted = self.targeted_put(uri);
        let _in_flight = self.kill.as_ref().map(|k| k.enter_write());
        let fate = match self.write_fault("write_text", uri, true).await {
            Ok(fate) => fate,
            Err(error) => {
                self.settle_put(
                    targeted,
                    crate::store_places::PutMethod::WriteText,
                    uri,
                    None,
                    false,
                );
                return Err(error);
            }
        };
        if let WriteFate::Lost = fate {
            self.settle_put(
                targeted,
                crate::store_places::PutMethod::WriteText,
                uri,
                None,
                false,
            );
            return Ok(());
        }
        let target = match &targeted {
            Some(targeted) => match targeted.action {
                crate::store_places::StoreAction::Misdirect => {
                    self.misdirect_to(crate::store_places::PutMethod::WriteText, uri)
                }
                other => unreachable!(
                    "store action {} is not admitted on storage.put",
                    other.as_str()
                ),
            },
            None => self
                .maybe_misdirect(crate::store_places::PutMethod::WriteText, uri)
                .unwrap_or_else(|| uri.to_string()),
        };
        let stored = self
            .maybe_corrupt_write("write_text", &target, contents)
            .unwrap_or_else(|| contents.to_string());
        self.staleness_base(&target).await;
        let out = self.inner.write_text(&target, &stored).await;
        self.settle_put(
            targeted,
            crate::store_places::PutMethod::WriteText,
            uri,
            Some(&target),
            out.is_ok(),
        );
        if out.is_ok() {
            self.count_completion("write_text", uri);
            self.staleness_record(&target, Some(stored.clone()), None);
        }
        self.lose_ack("write_text", uri, out).await
    }
    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> StorageResult<()> {
        let targeted = self.targeted_put(uri);
        let _in_flight = self.kill.as_ref().map(|k| k.enter_write());
        let fate = match self.write_fault("write_bytes", uri, true).await {
            Ok(fate) => fate,
            Err(error) => {
                self.settle_put(
                    targeted,
                    crate::store_places::PutMethod::WriteBytes,
                    uri,
                    None,
                    false,
                );
                return Err(error);
            }
        };
        if let WriteFate::Lost = fate {
            self.settle_put(
                targeted,
                crate::store_places::PutMethod::WriteBytes,
                uri,
                None,
                false,
            );
            return Ok(());
        }
        let target = match &targeted {
            Some(targeted) => match targeted.action {
                crate::store_places::StoreAction::Misdirect => {
                    self.misdirect_to(crate::store_places::PutMethod::WriteBytes, uri)
                }
                other => unreachable!(
                    "store action {} is not admitted on storage.put",
                    other.as_str()
                ),
            },
            None => self
                .maybe_misdirect(crate::store_places::PutMethod::WriteBytes, uri)
                .unwrap_or_else(|| uri.to_string()),
        };
        // No write corruption and no history entry: see `read_bytes_if_exists_bounded`.
        let out = self.inner.write_bytes(&target, contents).await;
        self.settle_put(
            targeted,
            crate::store_places::PutMethod::WriteBytes,
            uri,
            Some(&target),
            out.is_ok(),
        );
        if out.is_ok() {
            self.count_completion("write_bytes", uri);
        }
        self.lose_ack("write_bytes", uri, out).await
    }
    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> StorageResult<bool> {
        let targeted = self.targeted_put(uri);
        let _in_flight = self.kill.as_ref().map(|k| k.enter_write());
        let fate = match self.write_fault("write_text_if_absent", uri, true).await {
            Ok(fate) => fate,
            Err(error) => {
                self.settle_put(
                    targeted,
                    crate::store_places::PutMethod::WriteTextIfAbsent,
                    uri,
                    None,
                    false,
                );
                return Err(error);
            }
        };
        if let WriteFate::Lost = fate {
            // The caller must believe the insert landed.
            self.settle_put(
                targeted,
                crate::store_places::PutMethod::WriteTextIfAbsent,
                uri,
                None,
                false,
            );
            return Ok(true);
        }
        let target = match &targeted {
            Some(targeted) => match targeted.action {
                crate::store_places::StoreAction::Misdirect => {
                    self.misdirect_to(crate::store_places::PutMethod::WriteTextIfAbsent, uri)
                }
                other => unreachable!(
                    "store action {} is not admitted on storage.put",
                    other.as_str()
                ),
            },
            None => self
                .maybe_misdirect(crate::store_places::PutMethod::WriteTextIfAbsent, uri)
                .unwrap_or_else(|| uri.to_string()),
        };
        let stored = self
            .maybe_corrupt_write("write_text_if_absent", &target, contents)
            .unwrap_or_else(|| contents.to_string());
        self.staleness_base(&target).await;
        let out = self.inner.write_text_if_absent(&target, &stored).await;
        self.settle_put(
            targeted,
            crate::store_places::PutMethod::WriteTextIfAbsent,
            uri,
            Some(&target),
            matches!(out, Ok(true)),
        );
        if matches!(out, Ok(true)) {
            self.count_completion("write_text_if_absent", uri);
            self.staleness_record(&target, Some(stored.clone()), None);
        }
        self.lose_ack("write_text_if_absent", uri, out).await
    }
    async fn exists(&self, uri: &str) -> StorageResult<bool> {
        // No `read_fault`: a probe reads metadata, so errors, latency and the count of
        // consumed damage skip it. Adding them would draw from the stream in every
        // faulty universe and move every pinned seed.
        if let Some(as_of) = self.roll_stale(self.plan.stale_read_pct)
            && let Some((state, _)) = self.state_as_of(uri, as_of)
        {
            self.count_stale_read("exists", uri, as_of);
            return Ok(state.is_some());
        }
        self.inner.exists(uri).await
    }
    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> StorageResult<()> {
        let _in_flight = self.kill.as_ref().map(|k| k.enter_write());
        if let WriteFate::Lost = self.write_fault("rename_text", from_uri, true).await? {
            return Ok(());
        }
        self.staleness_base(from_uri).await;
        self.staleness_base(to_uri).await;
        let moved = if self.staleness_on() {
            self.inner
                .read_text_if_exists(from_uri)
                .await
                .ok()
                .flatten()
        } else {
            None
        };
        let out = self.inner.rename_text(from_uri, to_uri).await;
        if out.is_ok() {
            self.count_completion("rename_text", from_uri);
            // `write_fault` recorded only the source, and the store also gains the
            // destination.
            crate::write_census::record("adapter", "rename_text", to_uri, self.active());
            self.staleness_record(from_uri, None, None);
            self.staleness_record(to_uri, moved, None);
        }
        self.lose_ack("rename_text", from_uri, out).await
    }
    async fn delete(&self, uri: &str) -> StorageResult<()> {
        let _in_flight = self.kill.as_ref().map(|k| k.enter_write());
        if let WriteFate::Lost = self.write_fault("delete", uri, true).await? {
            return Ok(());
        }
        self.staleness_base(uri).await;
        let out = self.inner.delete(uri).await;
        if out.is_ok() {
            self.count_completion("delete", uri);
            self.staleness_record(uri, None, None);
        }
        self.lose_ack("delete", uri, out).await
    }
    async fn list_dir(&self, dir_uri: &str) -> StorageResult<Vec<String>> {
        self.read_fault("list_dir", dir_uri).await?;
        let mut listed = self.inner.list_dir(dir_uri).await?;
        // A key with no history keeps its fresh membership.
        if let Some(as_of) = self.roll_stale(self.plan.stale_list_pct) {
            // Collected first, because `state_as_of` takes the same lock, which is not
            // reentrant.
            let candidates: Vec<String> = {
                let map = self.key_history.lock().unwrap();
                map.keys()
                    .filter(|uri| uri.starts_with(dir_uri))
                    .cloned()
                    .collect()
            };
            for uri in candidates {
                let Some((state, _)) = self.state_as_of(&uri, as_of) else {
                    continue;
                };
                let present = state.is_some();
                let here = listed.iter().position(|l| l == &uri);
                match (present, here) {
                    (true, None) => listed.push(uri),
                    (false, Some(i)) => {
                        listed.remove(i);
                    }
                    _ => {}
                }
            }
            listed.sort();
            self.stale_lists_served
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            println!("dst s25 stale: list_dir {dir_uri} as-of={as_of}");
        }
        Ok(listed)
    }
    async fn list_dir_bounded(
        &self,
        dir_uri: &str,
        matching_suffix: &str,
        bounds: omnigraph::storage::ListDirBounds,
    ) -> StorageResult<Vec<String>> {
        self.read_fault("list_dir_bounded", dir_uri).await?;
        let mut listed = self
            .inner
            .list_dir_bounded(dir_uri, matching_suffix, bounds)
            .await?;
        if let Some(as_of) = self.roll_stale(self.plan.stale_list_pct) {
            let candidates: Vec<String> = {
                let map = self.key_history.lock().unwrap();
                map.keys()
                    .filter(|uri| uri.starts_with(dir_uri) && uri.ends_with(matching_suffix))
                    .cloned()
                    .collect()
            };
            for uri in candidates {
                let Some((state, _)) = self.state_as_of(&uri, as_of) else {
                    continue;
                };
                let present = state.is_some();
                let here = listed.iter().position(|l| l == &uri);
                match (present, here) {
                    (true, None) => listed.push(uri),
                    (false, Some(i)) => {
                        listed.remove(i);
                    }
                    _ => {}
                }
            }
            listed.sort();
            self.stale_lists_served
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            println!("dst s25 stale: list_dir_bounded {dir_uri} as-of={as_of}");
        }
        Ok(listed)
    }
    async fn read_text_versioned(&self, uri: &str) -> StorageResult<(String, String)> {
        const OP: &str = "read_text_versioned";
        let (text, token) = match self.stale_versioned_read(OP, uri).await? {
            Some(pair) => pair,
            None => self.inner.read_text_versioned(uri).await?,
        };
        Ok((self.maybe_corrupt(OP, uri, text), token))
    }
    async fn read_text_versioned_if_exists_bounded(
        &self,
        uri: &str,
        max_bytes: u64,
    ) -> StorageResult<Option<(String, String)>> {
        const OP: &str = "read_text_versioned_if_exists_bounded";
        let out = match self.stale_versioned_read(OP, uri).await? {
            Some((text, _)) if text.len() as u64 > max_bytes => {
                return Err(StorageError::ResourceLimit {
                    resource: "storage_text_bytes".into(),
                    limit: max_bytes,
                    actual: text.len() as u64,
                    uri: uri.into(),
                });
            }
            Some(pair) => Some(pair),
            None => {
                self.inner
                    .read_text_versioned_if_exists_bounded(uri, max_bytes)
                    .await?
            }
        };
        Ok(out.map(|(text, token)| (self.maybe_corrupt(OP, uri, text), token)))
    }
    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> StorageResult<Option<String>> {
        // Before `write_fault`, which parks at `k = 0` and asserts that the gauge reads
        // 1.
        let _in_flight = self.kill.as_ref().map(|k| k.enter_write());
        // Never lost or misdirected (`FaultPlan::lose_write_pct`), and never stale: a
        // compare-and-swap runs at the strict head. Its content may still be changed.
        let _ = self.write_fault("write_text_if_match", uri, false).await?;
        let stored = match self.maybe_corrupt_write("write_text_if_match", uri, contents) {
            Some(s) => s,
            None => contents.to_string(),
        };
        self.staleness_base(uri).await;
        // A lost acknowledgement matters most here: the caller's retry compares against
        // a version its own first attempt advanced, and the engine must not read that
        // as another writer's conflict.
        let out = self
            .inner
            .write_text_if_match(uri, &stored, expected_version)
            .await;
        if let Ok(Some(new_token)) = &out {
            self.count_completion("write_text_if_match", uri);
            self.staleness_record(uri, Some(stored.clone()), Some(new_token.clone()));
        }
        self.lose_ack("write_text_if_match", uri, out).await
    }
    async fn delete_prefix(&self, prefix_uri: &str) -> StorageResult<()> {
        let _in_flight = self.kill.as_ref().map(|k| k.enter_write());
        if let WriteFate::Lost = self.write_fault("delete_prefix", prefix_uri, true).await? {
            return Ok(());
        }
        let out = self.inner.delete_prefix(prefix_uri).await;
        if out.is_ok() {
            self.count_completion("delete_prefix", prefix_uri);
        }
        if out.is_ok() && self.staleness_on() {
            let known: Vec<String> = {
                let map = self.key_history.lock().unwrap();
                map.keys()
                    .filter(|uri| uri.starts_with(prefix_uri))
                    .cloned()
                    .collect()
            };
            for uri in known {
                self.staleness_record(&uri, None, None);
            }
        }
        self.lose_ack("delete_prefix", prefix_uri, out).await
    }
}

// ----------------------------------------------------------------- oracles --

async fn assert_matches_model(db: &Session, model: &Model, where_: &str) {
    assert_eq!(
        person_rows(db).await,
        model.person_rows(),
        "{where_}: persons diverged from model"
    );
    assert_eq!(
        knows_pairs(db).await,
        model.edge_pairs(),
        "{where_}: edges diverged from model (referential-integrity oracle)"
    );
}

/// Read the whole store in the model's order. A branch that is listed but cannot be
/// read, half created or half deleted, panics in the readers: that is the oracle for
/// torn branches.
async fn observe_world(db: &Session) -> WorldState {
    let mut names = db.branch_list().await.expect("branch list");
    names.sort();
    let mut ordered = vec!["main".to_string()];
    ordered.extend(names.into_iter().filter(|n| n != "main"));
    let mut out = Vec::new();
    for name in ordered {
        match Box::pin(db.snapshot_of(ReadTarget::branch(&name))).await {
            Err(OmniError::BranchNotReady { .. }) => {
                out.push((format!("{name}{NOT_READY_SUFFIX}"), Vec::new(), Vec::new()));
                continue;
            }
            Err(OmniError::BranchDeleted { .. }) => {
                out.push((
                    format!("{name}{RETIREMENT_PENDING_SUFFIX}"),
                    Vec::new(),
                    Vec::new(),
                ));
                continue;
            }
            _ => {}
        }
        // Boxed, as elsewhere in this file: the read futures are large and run nested
        // inside the crash and reconcile frames, and a test thread has a 2 MiB stack.
        let persons = Box::pin(person_rows_on(db, &name)).await;
        let edges = Box::pin(knows_pairs_on(db, &name)).await;
        out.push((name, persons, edges));
    }
    out
}

/// Objects under `__recovery/`. Reconcile, the final audit and
/// `dst_residue_channel_sees_planted_file` all read through this one function: if the
/// directory ever moves, that test fails, where the oracle alone would go on finding an
/// empty directory.
pub async fn recovery_residue(storage: &Arc<dyn StorageAdapter>, root: &str) -> Vec<String> {
    storage
        .list_dir(&format!("{root}/__recovery"))
        .await
        .expect("list recovery residue")
}

async fn assert_world_matches(db: &Session, world: &WorldModel, where_: &str) {
    assert_eq!(
        observe_world(db).await,
        world.render(),
        "{where_}: world diverged from model"
    );
}

/// Record main's head commit with the model's current state, when the head has moved.
/// Which ops make commits does not matter: whatever advanced the head gets an entry.
async fn capture_history(
    db: &Omnigraph,
    main: &Model,
    keyed_edges: bool,
    history: &mut Vec<(String, Model)>,
) {
    assert_eq!(
        db.schema_source().as_str(),
        schema_for(main.schema_extras, keyed_edges),
        "history capture must use the schema accepted by the workload model"
    );
    let head = Box::pin(db.resolve_snapshot("main"))
        .await
        .expect("resolve main head")
        .to_string();
    if history.last().map(|(id, _)| id != &head).unwrap_or(true) {
        history.push((head, main.clone()));
    }
}

/// Read every recorded commit again through the engine's history and compare it with
/// the model's state at that moment. The oracles of the present cannot see a
/// maintenance or recovery op that damages the past.
///
/// 1. Persons from a scan and edges from a real traversal, both at that commit, must
///    equal the recorded state.
/// 2. The graph diff of each pair of adjacent commits must report every Person the
///    model changed, and its deletes must be exactly the model's. An extra change is
///    allowed: an upsert of equal values may appear as an update the model cannot see.
///    Edge ids are ULIDs that the model does not know, so edges rest on the first
///    check.
async fn assert_history_matches(db: &Session, history: &[(String, Model)], where_: &str) {
    for (commit_id, model) in history {
        let persons = Box::pin(person_rows_target(
            db,
            ReadTarget::snapshot(SnapshotId::new(commit_id)),
        ))
        .await;
        assert_eq!(
            persons,
            model.person_rows(),
            "{where_}: TIME-TRAVEL persons at {commit_id} diverged from the model's memory"
        );
        let edges = Box::pin(knows_pairs_target(
            db,
            ReadTarget::snapshot(SnapshotId::new(commit_id)),
        ))
        .await;
        assert_eq!(
            edges,
            model.edge_pairs(),
            "{where_}: TIME-TRAVEL edges at {commit_id} diverged from the model's memory"
        );
    }
    for pair in history.windows(2) {
        let (a_id, a_m) = &pair[0];
        let (b_id, b_m) = &pair[1];
        let scope = ChangeFeedScope {
            kinds: Some(vec![ChangeEntityKind::Node]),
            type_names: Some(vec!["Person".to_string()]),
            ops: None,
        };
        let changes = match Box::pin(graph_diff_changes(db, a_id, b_id, &scope)).await {
            Ok(changes) => changes,
            Err(OmniError::ChangeSchemaBoundary {
                graph_commit_id,
                type_name,
            }) if a_m.schema_extras != b_m.schema_extras
                && graph_commit_id == *b_id
                && type_name == "Person" =>
            {
                continue;
            }
            Err(error) => panic!(
                "{where_}: the graph diff over recorded history failed without a matching \
                 accepted schema transition: {error:?}"
            ),
        };
        let mut model_changed: BTreeSet<String> = BTreeSet::new();
        let mut model_deleted: BTreeSet<String> = BTreeSet::new();
        for (name, val) in &a_m.persons {
            match b_m.persons.get(name) {
                None => {
                    model_deleted.insert(name.clone());
                }
                Some(v) if v != val => {
                    model_changed.insert(name.clone());
                }
                _ => {}
            }
        }
        for name in b_m.persons.keys() {
            if !a_m.persons.contains_key(name) {
                model_changed.insert(name.clone());
            }
        }
        let engine_ids: BTreeSet<&str> = changes.iter().map(|c| c.id.as_str()).collect();
        let engine_deletes: BTreeSet<&str> = changes
            .iter()
            .filter(|c| matches!(c.op, ChangeOpKind::Delete))
            .map(|c| c.id.as_str())
            .collect();
        for name in model_changed.iter().chain(model_deleted.iter()) {
            assert!(
                engine_ids.contains(name.as_str()),
                "{where_}: the graph diff {a_id}→{b_id} is MISSING model-changed Person '{name}'"
            );
        }
        for name in &model_deleted {
            assert!(
                engine_deletes.contains(name.as_str()),
                "{where_}: the graph diff {a_id}→{b_id} did not report model-deleted Person '{name}' as Delete"
            );
        }
        for id in &engine_deletes {
            assert!(
                model_deleted.contains(*id),
                "{where_}: the graph diff {a_id}→{b_id} reports a Delete of '{id}' the model never deleted"
            );
        }
    }
}

/// Every change of the graph diff within `scope`, over all pages.
async fn graph_diff_changes(
    db: &Session,
    from: &str,
    to: &str,
    scope: &ChangeFeedScope,
) -> omnigraph::error::Result<Vec<GraphEntityChange>> {
    let mut request = GraphDiffRequest {
        sides: GraphDiffSides::Between {
            from: from.to_string(),
            to: to.to_string(),
        },
        scope: scope.clone(),
        page_token: None,
        max_changes: None,
        max_bytes: None,
    };
    let mut changes = Vec::new();
    loop {
        let page = db.diff_page(&request).await?;
        changes.extend(page.changes);
        match page.next_page_token {
            Some(token) => request.page_token = Some(token),
            None => return Ok(changes),
        }
    }
}

/// Compare every branch's `export_jsonl` with the model's stored rows
/// ([`Model::physical_rows`]). No query machinery is involved.
async fn assert_physical_matches(db: &Session, world: &WorldModel, where_: &str) {
    for branch in world.ready_branch_names() {
        let (persons, knows) = Box::pin(physical_view_on(db, &branch)).await;
        let m = world.state_of(&branch);
        assert_eq!(
            persons,
            m.person_rows(),
            "{where_}: EXPORT persons diverged from model on '{branch}'"
        );
        let expected = m.physical_rows();
        assert_eq!(
            knows, expected,
            "{where_}: EXPORT Knows rows diverged from model (rows ∪ ghosts, duplicates kept) on '{branch}'"
        );
    }
}

/// Whether the model explains why the engine refused `wop` in `world`.
///
/// Reconcile runs only for an injected fault, so every other refusal accepted here must
/// be one that leaves no durable effect.
fn is_legal_rejection(
    err: &OmniError,
    world: &WorldModel,
    wop: &WorldOp,
    expected_conflict: bool,
) -> bool {
    // The engine refuses an op on a missing branch, or a create of an existing one.
    if !op_targets_live(world, wop) {
        return true;
    }
    let text = format!("{err:?}");
    if text.contains(FAULT_MARKER) {
        return true;
    }
    // The effect may be durable; reconcile decides.
    if text.contains(ACK_LOSS_MARKER) {
        return true;
    }
    // An engine error from damaged content carries no marker. The call site attributes
    // it.
    if text.contains(LATENT_MARKER) {
        return true;
    }
    if expected_conflict && is_merge_conflict_err(err) {
        return true;
    }
    // The engine may refuse to delete a person that has edges.
    if let WorldOp::Data {
        branch,
        op: Op::DeletePerson { name },
    } = wop
        && world
            .state_of_opt(branch)
            .is_some_and(|m| m.has_edges_touching(name))
        && (text.contains("referential") || text.contains("edge"))
    {
        return true;
    }
    // The engine applies a schema only to a graph with no branch but main. With no
    // branch in the model, the same refusal is a defect.
    if matches!(
        wop,
        WorldOp::Data {
            op: Op::SchemaAddProperty { .. },
            ..
        }
    ) && !world.branches.is_empty()
        && text.contains("requires a graph with only main")
    {
        return true;
    }
    false
}

/// Main's manifest version and the head of the branch `name`, or `None` if it is not
/// registered. The head is `None` while the branch has no tree yet.
///
/// The universe is serial, so an equal manifest version pins an equal branch row: the
/// same native name, attempt id, Lance identifier and fork point. It reads through a
/// read-only handle, which cannot refresh the writer or run its recovery.
async fn branch_registration(
    root: &str,
    name: &str,
    wop: &WorldOp,
    faults: &FailingStorage,
) -> Option<(u64, Option<SnapshotId>)> {
    faults.suspend();
    crate::cost::set_label("_verify");
    let reader = Box::pin(Omnigraph::open_read_only_with_storage(
        root,
        faults.inner.clone(),
    ))
    .await
    .expect("inspect durable main before or after retry");
    let names = reader
        .branch_list()
        .await
        .expect("list registered branches");
    let registration = if names.iter().any(|branch| branch == name) {
        let version = reader
            .graph_manifest_version_of(ReadTarget::branch("main"))
            .await
            .expect("read registered branch's main manifest version");
        let head = match Box::pin(reader.resolve_snapshot(name)).await {
            Ok(head) => Some(head),
            Err(OmniError::BranchNotReady { .. }) => None,
            Err(error) => panic!("cannot resolve registered branch '{name}': {error}"),
        };
        Some((version, head))
    } else {
        None
    };
    crate::cost::set_label(&crate::cost::debug_head(wop));
    faults.resume();
    registration
}

async fn retry_after_ack_loss(
    db: &Session,
    wop: &WorldOp,
    world: &WorldModel,
    expected_conflict: bool,
    faults: &FailingStorage,
    at_op: usize,
) -> OmniResult<()> {
    let registration = match wop {
        WorldOp::BranchCreate { name } if !world.branches.contains_key(name) => {
            branch_registration(db.uri(), name, wop, faults)
                .await
                .map(|before| (name, before))
        }
        _ => None,
    };
    let retry = Box::pin(exec_world_op(db, wop)).await;
    let legal = match (&retry, &registration) {
        // A second create can only refuse the name the first one registered, and the
        // refusal must leave that branch as it was.
        (Err(OmniError::BranchExists { branch, live }), Some((name, before))) => {
            branch == *name
                && live == *name
                && branch_registration(db.uri(), name, wop, faults)
                    .await
                    .as_ref()
                    == Some(before)
        }
        (Err(err), _) => {
            matches!(err, OmniError::RecoveryRequired { .. })
                || is_legal_rejection(err, world, wop, expected_conflict)
        }
        (Ok(()), registered) => registered.is_none(),
    };
    if !legal {
        detectors::violation(
            DET_ACK_LOSS,
            at_op,
            format!(
                "illegal retry after ack-loss (op={wop:?}, registration={registration:?}): {retry:?}"
            ),
            "a retry against the client's own durable success fails only in cataloged shapes",
        );
    }
    retry
}

/// Which of the two schemas the workload permits was accepted; `None` for any other.
fn schema_apply_outcome(
    before_count: usize,
    requested_count: usize,
    observed: &str,
) -> Option<ReconcileOutcome> {
    if observed == schema_with_extras(requested_count) {
        Some(ReconcileOutcome::Applied)
    } else if observed == schema_with_extras(before_count) {
        Some(ReconcileOutcome::NotApplied)
    } else {
        None
    }
}

/// How a failed op settled. The declaration order is the order of preference: the more
/// was applied, the greater.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ReconcileOutcome {
    NotApplied,
    /// A create's row landed and its tree did not. The branch is listed and refuses
    /// reads with `branch_not_ready` until a delete retires it.
    Registered,
    /// A delete's tombstone landed and its retired row did not. The branch is listed
    /// and refuses reads with `branch_deleted` until a delete runs again.
    Tombstoned,
    /// A `LoadFork` created its branch and loaded nothing. The contract allows it: a
    /// load onto a new branch is two steps (`docs/dev/contract.md`, D14).
    ForkOnly,
    Applied,
    /// An unkeyed edge insert and its retry both landed.
    AppliedTwice,
}

impl ReconcileOutcome {
    fn apply(self, world: &mut WorldModel, wop: &WorldOp) {
        match self {
            ReconcileOutcome::NotApplied => {}
            ReconcileOutcome::Registered => apply_registered(world, wop),
            ReconcileOutcome::Tombstoned => apply_tombstoned(world, wop),
            ReconcileOutcome::ForkOnly => apply_fork_only(world, wop),
            ReconcileOutcome::Applied => apply_world(world, wop),
            ReconcileOutcome::AppliedTwice => {
                assert!(
                    matches!(
                        wop,
                        WorldOp::Data {
                            op: Op::AddFriend { .. },
                            ..
                        }
                    ),
                    "only an unkeyed edge insert has a distinct two-application state"
                );
                apply_world(world, wop);
                apply_world(world, wop);
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetryEffect {
    None,
    Possible,
    Applied,
}

impl RetryEffect {
    fn from_result(original: &OmniError, retry: &OmniResult<()>) -> Self {
        let Err(error) = retry else {
            return Self::Applied;
        };
        if let OmniError::RecoveryRequired { operation_id, .. } = error {
            return if matches!(original, OmniError::RecoveryRequired {
                operation_id: original_id, ..
            } if original_id == operation_id)
            {
                Self::None
            } else {
                Self::Possible
            };
        }
        let text = format!("{error:?}");
        if [ACK_LOSS_MARKER, FAULT_MARKER, LATENT_MARKER]
            .iter()
            .any(|marker| text.contains(marker))
        {
            Self::Possible
        } else {
            Self::None
        }
    }

    fn reconcile_edges(
        self,
        before: Option<&[EdgePair]>,
        after: &[EdgePair],
        [absent, once, twice]: [&[EdgePair]; 3],
        label: &str,
        at_op: usize,
    ) -> ReconcileOutcome {
        let judge = |rows: &[EdgePair]| {
            self.edge_outcome(rows, absent, once, twice)
                .unwrap_or_else(|| detectors::violation(
                    DET_ARBITRATION_PHYSICAL,
                    at_op,
                    format!(
                        "{label}: bound rows match no permitted attempt outcome \
                         (retry={self:?}, bound={rows:?}, applied={once:?}, \
                         twice={twice:?}, not_applied={absent:?})"
                    ),
                    "bound rows must match the effects permitted by the original attempt and retry",
                ))
        };
        let outcome = judge(after);
        if let Some(before) = before {
            let seen = judge(before);
            let rank = |o: &ReconcileOutcome| match o {
                ReconcileOutcome::AppliedTwice => 2,
                ReconcileOutcome::Applied => 1,
                _ => 0,
            };
            let demoted = rank(&outcome) < rank(&seen);
            if demoted {
                detectors::violation(
                    DET_CRASH_CONTRACT,
                    at_op,
                    format!(
                        "{label}: recovery changed a visible effect: before={before:?} judged {seen:?}, after={after:?} judged {outcome:?}"
                    ),
                    "recovery preserves every visible effect, including a landed retry",
                );
            }
        }
        outcome
    }

    fn edge_outcome(
        self,
        actual: &[EdgePair],
        absent: &[EdgePair],
        once: &[EdgePair],
        twice: &[EdgePair],
    ) -> Option<ReconcileOutcome> {
        if actual == once {
            Some(ReconcileOutcome::Applied)
        } else if self != Self::None && actual == twice {
            Some(ReconcileOutcome::AppliedTwice)
        } else if self != Self::Applied && actual == absent {
            Some(ReconcileOutcome::NotApplied)
        } else {
            None
        }
    }
}

struct CleanupEvidence<'a> {
    images: &'a [(String, Model)],
    paths: Option<&'a omnigraph::db::CollectorPathSnapshot>,
}

/// What a maintenance op that died still owes. Such an op changes no model state, so
/// "applied" and "not applied" look the same and the crash contract cannot judge it.
/// Runs after reconcile, with faults suspended. Returns whether `wop` was maintenance
/// and was judged.
///
/// 1. The same op, run again, must succeed: a crash must not wedge its own retry.
/// 2. After a Cleanup, the whole world must still read back through real traversal, or
///    the cleanup dropped a version the manifest references.
/// 3. After an Optimize or EnsureIndices, the traversal differential must hold at once.
///    A later check could come after something has hidden a corrupt index.
///
/// `Scenario::fail_maintenance_rerun` proves that the first can turn red.
#[cfg_attr(not(feature = "failpoints"), allow(unused_variables))]
async fn maintenance_obligations(
    db: &Session,
    world: &WorldModel,
    wop: &WorldOp,
    label: &str,
    at_op: usize,
    fail_rerun: bool,
    cleanup: CleanupEvidence<'_>,
) -> bool {
    let WorldOp::Data { op, .. } = wop else {
        return false;
    };
    let (rerun_window, kind) = match op {
        Op::Optimize => ("optimize.before_compact", "Optimize"),
        Op::Cleanup => ("cleanup.table_gc", "Cleanup"),
        Op::EnsureIndices => (
            "ensure_indices.post_phase_b_pre_manifest_commit",
            "EnsureIndices",
        ),
        _ => return false,
    };
    crate::cost::set_label("_verify");
    if matches!(op, Op::Cleanup) {
        assert_collector_images(db, cleanup.images, at_op).await;
        assert_collector_paths(
            cleanup.paths.expect("Cleanup captured its retained paths"),
            at_op,
        )
        .await;
    }
    // Obligation 1.
    let rerun = {
        #[cfg(feature = "failpoints")]
        let _sensitivity = fail_rerun.then(|| {
            omnigraph::seams::catalog::decide(rerun_window)
                .unwrap_or_else(|| panic!("harness window {rerun_window} names no catalog seam"))
                .fire_always()
        });
        #[cfg(not(feature = "failpoints"))]
        let _ = (rerun_window, fail_rerun);
        exec_world_op(db, wop).await
    };
    if let Err(error) = rerun {
        detectors::violation(
            DET_MAINTENANCE,
            at_op,
            format!(
                "{label}: MAINTENANCE OBLIGATION violated — {kind} rerun after recovery \
                 must converge (idempotent convergence), got: {error:?}"
            ),
            "a crashed maintenance op's rerun converges",
        );
    }
    match op {
        Op::Cleanup => {
            let deferred = LAST_CLEANUP_DEFERRED
                .lock()
                .expect("cleanup deferral map")
                .get(db.uri())
                .cloned()
                .unwrap_or_default();
            if !deferred.is_empty() {
                detectors::violation(
                    DET_MAINTENANCE,
                    at_op,
                    format!(
                        "{label}: MAINTENANCE OBLIGATION violated — clean Cleanup retry deferred table work: {deferred:?}"
                    ),
                    "a fault-free Cleanup retry finishes every table",
                );
            }
            assert_collector_images(db, cleanup.images, at_op).await;
            assert_collector_paths(
                cleanup.paths.expect("Cleanup captured its retained paths"),
                at_op,
            )
            .await;
            assert_collector_invariants(db, at_op, true, false).await;
            // Obligation 2.
            let visible = observe_world(db).await;
            if visible != world.render() {
                detectors::violation(
                    DET_MAINTENANCE,
                    at_op,
                    format!(
                        "{label}: MAINTENANCE OBLIGATION violated — post-crashed-Cleanup read \
                         diverged (retention must not drop manifest-referenced state); \
                         visible={visible:?}"
                    ),
                    "the whole observable world stays readable after a crashed Cleanup",
                );
            }
        }
        Op::Optimize | Op::EnsureIndices => {
            // Obligation 3, under the maintenance tag so that a failure names the
            // obligation.
            let branches = world.ready_branch_names();
            detectors::tagged(
                DET_MAINTENANCE,
                at_op,
                Box::pin(assert_traversal_modes_agree(db, world, &branches, label)),
            )
            .await;
        }
        _ => unreachable!("gated above"),
    }
    true
}

/// Reopen the store after a failure. The caller drops the failed handle first.
///
/// With `recovery_crash` a first open runs with that failpoint set, and the real one
/// must still succeed. An open that meets an injected fault is tried again, a bounded
/// number of times.
async fn reopen_under_storm(
    storage: &Arc<dyn StorageAdapter>,
    root: &str,
    label: &str,
    at_op: usize,
    recovery_crash: Option<&'static str>,
) -> Omnigraph {
    #[cfg(feature = "failpoints")]
    if let Some(rc) = recovery_crash {
        let _fp = omnigraph::seams::catalog::decide(rc)
            .unwrap_or_else(|| panic!("harness window {rc} names no catalog seam"))
            .fire_always();
        // An open that does not cross the window succeeds, and no second fault
        // happened.
        let _ = Box::pin(Omnigraph::open_with_storage(root, storage.clone())).await;
    }
    #[cfg(not(feature = "failpoints"))]
    let _ = recovery_crash;

    const REOPEN_ATTEMPT_CAP: u32 = 16;
    let mut reopen_attempts = 0u32;
    loop {
        match Box::pin(Omnigraph::open_with_storage(root, storage.clone())).await {
            Ok(db) => break db,
            Err(e) => {
                let text = format!("{e:?}");
                if !text.contains(FAULT_MARKER) {
                    detectors::violation(
                        DET_CRASH_CONTRACT,
                        at_op,
                        format!("{label}: reopen failed for a NON-injected reason: {e:?}"),
                        "the recovery reopen fails only on injected faults",
                    );
                }
                reopen_attempts += 1;
                assert!(
                    reopen_attempts < REOPEN_ATTEMPT_CAP,
                    "{label}: recovery never survived the fault storm \
                     ({REOPEN_ATTEMPT_CAP} attempts; last error: {e:?})"
                );
            }
        }
    }
}

/// By root, the table errors the last Cleanup reported. `exec_op` records them, since a
/// cleanup with a failed table still returns success.
static LAST_CLEANUP_DEFERRED: std::sync::LazyLock<
    Mutex<std::collections::HashMap<String, BTreeMap<String, String>>>,
> = std::sync::LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));

/// The images come from the workload, so a defect in the collector's own roots cannot
/// hide a loss.
async fn assert_collector_images(db: &Session, images: &[(String, Model)], at_op: usize) {
    detectors::tagged(DET_COLLECTOR, at_op, async {
        for (commit, model) in images {
            let target = ReadTarget::snapshot(SnapshotId::new(commit));
            assert_eq!(
                Box::pin(person_rows_target(db, target)).await,
                model.person_rows(),
                "collector lost saved Person image {commit}"
            );
            let target = ReadTarget::snapshot(SnapshotId::new(commit));
            assert_eq!(
                Box::pin(knows_pairs_target(db, target)).await,
                model.edge_pairs(),
                "collector lost saved Knows image {commit}"
            );
        }
    })
    .await;
}

async fn assert_collector_paths(paths: &omnigraph::db::CollectorPathSnapshot, at_op: usize) {
    let missing = paths.missing_paths().await.unwrap_or_else(|error| {
        detectors::violation(
            DET_COLLECTOR,
            at_op,
            format!("saved paths could not be probed: {error}"),
            "every object captured before cleanup remains present",
        )
    });
    if !missing.is_empty() {
        detectors::violation(
            DET_COLLECTOR,
            at_op,
            format!("cleanup lost saved objects: {missing:?}"),
            "every object captured before cleanup remains present",
        );
    }
}

/// The head of every ready branch and the saved base of every fork.
async fn collector_images(
    db: &Session,
    world: &WorldModel,
    fork_bases: &BTreeMap<String, (String, Model)>,
) -> Vec<(String, Model)> {
    let mut images = Vec::new();
    for branch in world.ready_branch_names() {
        let head = Box::pin(db.resolve_snapshot(&branch))
            .await
            .expect("resolve collector oracle head");
        images.push((head.to_string(), world.state_of(&branch).clone()));
        if branch != "main" {
            images.push(
                fork_bases
                    .get(&branch)
                    .expect("workload saved this branch's fork base")
                    .clone(),
            );
        }
    }
    images
}

/// Every retained path exists, and a finished cleanup left neither published garbage
/// nor stagings that are provably dead.
async fn assert_collector_invariants(
    db: &Session,
    at_op: usize,
    after_cleanup: bool,
    damaged_during_cleanup: bool,
) {
    let expected = "retained pins and their paths exist, and cleanup removes published garbage and dead stagings";
    let report = match db
        .cleanup_plan(omnigraph::db::CleanupPolicyOptions {
            keep_versions: Some(1),
            older_than: None,
        })
        .await
    {
        Ok(report) => report,
        Err(error) => detectors::violation(
            DET_COLLECTOR,
            at_op,
            format!("the collector could not plan: {error}"),
            expected,
        ),
    };
    let deferred = LAST_CLEANUP_DEFERRED
        .lock()
        .expect("cleanup deferral map")
        .get(db.uri())
        .cloned()
        .unwrap_or_default();
    if after_cleanup {
        for (table, error) in &deferred {
            let injected = [
                FAULT_MARKER,
                ACK_LOSS_MARKER,
                LATENT_MARKER,
                "injected failpoint triggered:",
            ]
            .iter()
            .any(|marker| error.contains(marker));
            if !injected && !damaged_during_cleanup {
                detectors::violation(
                    DET_COLLECTOR,
                    at_op,
                    format!("{table}: Cleanup returned an unattributed table error: {error}"),
                    expected,
                );
            }
        }
    }
    match db.cleanup_plan_missing_paths(&report).await {
        Ok(missing) if !missing.is_empty() => detectors::violation(
            DET_COLLECTOR,
            at_op,
            format!("retained pins' paths are absent (location, path): {missing:?}"),
            expected,
        ),
        Ok(_) => {}
        Err(error) => detectors::violation(
            DET_COLLECTOR,
            at_op,
            format!("the collector's paths could not be probed: {error}"),
            expected,
        ),
    }
    for plan in &report.tables {
        if !plan.errors.is_empty() {
            detectors::violation(
                DET_COLLECTOR,
                at_op,
                format!(
                    "{}: the trace did not finish: {:?}",
                    plan.location, plan.errors
                ),
                expected,
            );
        }
        let mut survivors = plan.would_remove();
        survivors.extend(plan.dead_stagings());
        if after_cleanup && !survivors.is_empty() && !deferred.contains_key(&plan.table_key) {
            detectors::violation(
                DET_COLLECTOR,
                at_op,
                format!(
                    "{}: published garbage or dead stagings survived cleanup: {survivors:?}",
                    plan.location
                ),
                expected,
            );
        }
    }
}

/// Reconcile alone cannot tell a correct rollback from a recovery that did nothing,
/// since "not applied" is always legal. So a successful read-write reopen must also
/// leave `__recovery/` empty. The caller suspends faults.
async fn assert_no_recovery_residue(
    storage: &Arc<dyn StorageAdapter>,
    root: &str,
    label: &str,
    at_op: usize,
) {
    let residue = recovery_residue(storage, root).await;
    if !residue.is_empty() {
        detectors::violation(
            DET_RECOVERY_OBLIGATION,
            at_op,
            format!(
                "{label}: recovery reopen left sidecar residue (recovery dead or incomplete?): {residue:?}"
            ),
            "a successful read-write reopen leaves __recovery/ empty",
        );
    }
}

fn insertion_branch<'a>(wop: &'a WorldOp, world: &WorldModel) -> Option<&'a str> {
    if let WorldOp::Data {
        branch,
        op: Op::AddFriend { .. },
    } = wop
        && op_targets_live(world, wop)
    {
        Some(branch)
    } else {
        None
    }
}

/// The actor older releases signed recovery commits with. Such a commit is not counted
/// as the writer's. No current code writes one.
const RECOVERY_ACTOR: &str = "omnigraph:recovery";

/// The newest commit on `branch`; `None` if its history cannot be read.
async fn branch_head_commit(db: &Omnigraph, branch: &str) -> Option<String> {
    db.list_commits(Some(branch))
        .await
        .ok()?
        .first()
        .map(|commit| commit.graph_commit_id.clone())
}

async fn branch_heads(
    db: &Omnigraph,
    world: &WorldModel,
    at_op: usize,
    wop: &WorldOp,
    failing: Option<&FailingStorage>,
) -> Vec<(String, String)> {
    if let Some(f) = failing {
        f.suspend();
    }
    crate::cost::set_label("_heads");
    let mut heads = Vec::new();
    for name in world.ready_branch_names() {
        match branch_head_commit(db, &name).await {
            Some(head) => heads.push((name, head)),
            None => detectors::violation(
                DET_ARBITRATION_PHYSICAL,
                at_op,
                format!("live branch '{name}' has no readable commit history before the op"),
                "every live branch lists at least its fork-point commit",
            ),
        }
    }
    crate::cost::set_label(&crate::cost::debug_head(wop));
    if let Some(f) = failing {
        f.resume();
    }
    heads
}

struct Arbitration<'a> {
    label: &'a str,
    at_op: usize,
    retry: RetryEffect,
    recovery_crash: Option<&'static str>,
    heads_before: &'a [(String, String)],
    /// `Scenario::keep_handle`.
    keep_handle: bool,
}

/// Judge what a failed op and its optional retry left, reopen, and judge again: what
/// was visible before must still be there. Returns the handle, the outcome and the
/// channel it rests on ([`UniverseReport::reconcile_verdicts`]).
async fn reconcile_after_failure(
    db: Session,
    storage: Arc<dyn StorageAdapter>,
    root: &str,
    wop: &WorldOp,
    world: &WorldModel,
    arbitration: Arbitration<'_>,
) -> (Session, ReconcileOutcome, &'static str) {
    let Arbitration {
        label,
        at_op,
        retry,
        recovery_crash,
        heads_before,
        keep_handle,
    } = arbitration;
    // An op on a missing target can only be `NotApplied`. `apply_world` would panic on
    // it.
    let target_live = op_targets_live(world, wop);
    let with = {
        let mut w = world.clone();
        if target_live {
            apply_world(&mut w, wop);
        }
        w
    };
    let visible = observe_world(&db).await;
    let as_model = world.render();
    let as_with = with.render();
    let as_fork_only = match wop {
        WorldOp::LoadFork { .. } => {
            let mut w = world.clone();
            apply_fork_only(&mut w, wop);
            Some(w.render())
        }
        _ => None,
    };
    let as_registered = match wop {
        WorldOp::BranchCreate { .. } if target_live => {
            let mut w = world.clone();
            apply_registered(&mut w, wop);
            Some(w.render())
        }
        _ => None,
    };
    let as_tombstoned = match wop {
        WorldOp::BranchDelete { .. } if target_live => {
            let mut w = world.clone();
            apply_tombstoned(&mut w, wop);
            Some(w.render())
        }
        _ => None,
    };
    let legal = |state: &WorldState| {
        *state == as_with
            || (retry != RetryEffect::Applied
                && (*state == as_model
                    || as_fork_only.as_ref() == Some(state)
                    || as_registered.as_ref() == Some(state)
                    || as_tombstoned.as_ref() == Some(state)))
    };
    if !legal(&visible) {
        detectors::violation(
            DET_CRASH_CONTRACT,
            at_op,
            format!("{label}: PARTIAL application (op={wop:?}); visible={visible:?}"),
            "atomicity: the post-failure world renders as base, applied, fork-only, registered or tombstoned",
        );
    }
    let insertion_branch = insertion_branch(wop, world);
    let moved: Vec<String> = world
        .ready_branch_names()
        .into_iter()
        .filter(|name| {
            with.state_of_opt(name).is_some_and(|with_state| {
                world.state_of(name).physical_rows() != with_state.physical_rows()
            })
        })
        .collect();
    let moved = match moved.as_slice() {
        [] => None,
        [one] => Some(one.clone()),
        many => panic!("{label}: one op moves rows on one branch (op={wop:?}, moved={many:?})"),
    };
    let visible_edge_rows = if let Some(branch) = &moved {
        Some(Box::pin(knows_rows_bound_target(&db, ReadTarget::branch(branch))).await)
    } else {
        None
    };
    let committed = visible == as_with;
    let fork_was_visible = as_fork_only.as_ref() == Some(&visible);
    let registered_was_visible = as_registered.as_ref() == Some(&visible);
    let tombstoned_was_visible = as_tombstoned.as_ref() == Some(&visible);

    let db = if keep_handle {
        db
    } else {
        let settings = db.settings().clone();
        drop(db);
        Session::from_defaults(
            Arc::new(reopen_under_storm(&storage, root, label, at_op, recovery_crash).await),
            settings,
        )
    };
    let after = observe_world(&db).await;
    if !legal(&after) {
        detectors::violation(
            DET_CRASH_CONTRACT,
            at_op,
            format!("{label}: recovery produced an illegal state (op={wop:?}); after={after:?}"),
            "post-recovery world renders as base, applied, or fork-only",
        );
    }
    assert_no_recovery_residue(&storage, root, label, at_op).await;
    if committed && after != as_with {
        detectors::violation(
            DET_CRASH_CONTRACT,
            at_op,
            format!("{label}: recovery DEMOTED a committed write; after={after:?}"),
            "recovery monotonicity: a committed write stays applied",
        );
    }
    if fork_was_visible && after == as_model {
        // The fork is a published branch create. Recovery may still complete its load.
        detectors::violation(
            DET_CRASH_CONTRACT,
            at_op,
            format!("{label}: recovery DELETED a durably created implicit fork branch"),
            "recovery monotonicity: a durably created fork branch survives recovery",
        );
    }
    if registered_was_visible && after == as_model {
        detectors::violation(
            DET_CRASH_CONTRACT,
            at_op,
            format!("{label}: recovery DELETED a branch row that had landed"),
            "recovery monotonicity: a landed branch row survives recovery",
        );
    }
    if tombstoned_was_visible && after == as_model {
        detectors::violation(
            DET_CRASH_CONTRACT,
            at_op,
            format!("{label}: recovery REVIVED a tombstoned branch"),
            "recovery monotonicity: a landed tombstone survives recovery",
        );
    }
    let mut outcome = if target_live && after == as_with {
        ReconcileOutcome::Applied
    } else if as_fork_only.as_ref() == Some(&after) {
        ReconcileOutcome::ForkOnly
    } else if as_registered.as_ref() == Some(&after) {
        ReconcileOutcome::Registered
    } else if as_tombstoned.as_ref() == Some(&after) {
        ReconcileOutcome::Tombstoned
    } else {
        // Also an op on a missing target, where `as_with` equals `as_model`. Calling it
        // Applied would make `outcome.apply` panic or overwrite a branch.
        ReconcileOutcome::NotApplied
    };
    if let WorldOp::Data {
        op: Op::SchemaAddProperty { count },
        ..
    } = wop
    {
        outcome = schema_apply_outcome(world.main.schema_extras, *count, &db.schema_source())
            .unwrap_or_else(|| {
                detectors::violation(
                    DET_CRASH_CONTRACT,
                    at_op,
                    format!(
                        "{label}: recovered schema is neither the accepted nor attempted schema"
                    ),
                    "schema recovery settles to the accepted or attempted workload schema",
                )
            });
    }
    let mut channel: &'static str = "query";
    if target_live && let Some(branch) = &moved {
        channel = "query+bound";
        let expect_world = world.state_of(branch).physical_rows();
        let expect_with = with.state_of(branch).physical_rows();
        let knows = Box::pin(knows_rows_bound_target(&db, ReadTarget::branch(branch))).await;
        let expect_twice = if insertion_branch.is_some() && retry != RetryEffect::None {
            let mut twice = with.clone();
            apply_world(&mut twice, wop);
            twice.state_of(branch).physical_rows()
        } else {
            expect_with.clone()
        };
        outcome = retry.reconcile_edges(
            visible_edge_rows.as_deref(),
            &knows,
            [&expect_world, &expect_with, &expect_twice],
            label,
            at_op,
        );
    }
    if target_live {
        for (branch, before) in heads_before {
            let (Some(world_state), Some(with_state)) =
                (world.state_of_opt(branch), with.state_of_opt(branch))
            else {
                continue;
            };
            let predicted = world_state.person_rows() != with_state.person_rows()
                || world_state.physical_rows() != with_state.physical_rows();
            let own_target = match wop {
                WorldOp::Data {
                    op:
                        Op::Optimize | Op::Cleanup | Op::EnsureIndices | Op::SchemaAddProperty { .. },
                    ..
                } => branch == "main",
                WorldOp::Data { branch: target, .. } => target == branch,
                WorldOp::BranchMerge { .. } => branch == "main",
                _ => false,
            };
            if !predicted && own_target {
                continue;
            }
            let commits = match db.list_commits(Some(branch)).await {
                Ok(commits) => commits,
                Err(error) => detectors::violation(
                    DET_ARBITRATION_PHYSICAL,
                    at_op,
                    format!(
                        "{label}: commit history of '{branch}' unreadable after recovery: {error}"
                    ),
                    "a recovered branch lists its commits",
                ),
            };
            let Some(newer) = commits.iter().position(|c| c.graph_commit_id == *before) else {
                detectors::violation(
                    DET_ARBITRATION_PHYSICAL,
                    at_op,
                    format!(
                        "{label}: recorded head {before} of '{branch}' vanished from its history"
                    ),
                    "recovery appends commits, never rewrites history",
                )
            };
            let since: Vec<String> = commits[..newer]
                .iter()
                .map(|c| {
                    format!(
                        "{}@v{} parent={:?} actor={:?}",
                        c.graph_commit_id, c.graph_manifest_version, c.parent_commit_id, c.actor_id
                    )
                })
                .collect();
            let writer_commits = commits[..newer]
                .iter()
                .filter(|c| c.actor_id.as_deref() != Some(RECOVERY_ACTOR))
                .count();
            let retried = retry != RetryEffect::None;
            let legal = match (predicted, &outcome) {
                (false, _)
                | (
                    true,
                    ReconcileOutcome::NotApplied
                    | ReconcileOutcome::Registered
                    | ReconcileOutcome::Tombstoned
                    | ReconcileOutcome::ForkOnly,
                ) => writer_commits == 0,
                (true, ReconcileOutcome::Applied) => {
                    writer_commits == 1 || (retried && writer_commits == 2)
                }
                (true, ReconcileOutcome::AppliedTwice) => writer_commits == 2,
            };
            if !legal {
                detectors::violation(
                    DET_ARBITRATION_PHYSICAL,
                    at_op,
                    format!(
                        "{label}: {writer_commits} writer commit(s) on '{branch}' since {before} \
                         ({since:?}) contradict the arbitration {outcome:?} \
                         (predicted change={predicted}, retried={retried})"
                    ),
                    "an applied attempt lands one writer commit on the branch it changes (two when its retry re-committed idempotently) and none elsewhere",
                );
            }
        }
    }
    (db, outcome, channel)
}

// ------------------------------------------- traversal modes ----

/// The engine's two ways to expand an edge, indexed scans per hop and the in-memory CSR
/// walk, must agree with each other and with the model in every state a universe
/// reaches. The model is needed because the two share code and can agree on a wrong
/// answer, as they did in #474. The third reader names the edge and so scans the rows
/// themselves: it must show the same pairs plus [`Model::ghosts`], which is empty.
///
/// Reading through the CSR may build and cache the graph index, as automatic mode can.
async fn assert_traversal_modes_agree(
    db: &Session,
    world: &WorldModel,
    branches: &[String],
    where_: &str,
) {
    for branch in branches {
        let expected = world.state_of(branch).edge_pairs();
        let indexed = Box::pin(knows_pairs_target_mode(
            db,
            ReadTarget::branch(branch),
            "indexed",
        ))
        .await;
        let csr = Box::pin(knows_pairs_target_mode(
            db,
            ReadTarget::branch(branch),
            "csr",
        ))
        .await;
        if indexed != csr || indexed != expected {
            panic!(
                "{where_}: TRAVERSAL-MODE divergence on '{branch}' — indexed {} model, \
                 csr {} model, indexed {} csr. indexed={indexed:?} csr={csr:?} model={expected:?}",
                if indexed == expected { "==" } else { "!=" },
                if csr == expected { "==" } else { "!=" },
                if indexed == csr { "==" } else { "!=" },
            );
        }
        let bound = Box::pin(knows_pairs_bound_target(db, ReadTarget::branch(branch))).await;
        let expected_bound = world.state_of(branch).edges_with_ghosts();
        assert_eq!(
            bound, expected_bound,
            "{where_}: BOUND-ARM divergence on '{branch}' — the bound-edge spelling must \
             equal gated ∪ ghosts (zero since the #474 fix — a nonempty delta is a regression)"
        );
    }
}

// --------------------------------------------- handle staleness --

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionAnomaly {
    /// The bystander saw a state the store never had.
    FabricatedState,
    /// The bystander saw only states older than one it had already seen.
    NonMonotonicRead,
}

/// One session's view of main.
pub type PersonRow = (String, i64, i64);
pub type EdgePair = (String, String);
pub type SessionState = (Vec<PersonRow>, Vec<EdgePair>);

/// Judge the view of a session that never writes: it may be behind, but it must equal
/// some state in `states`, and none older than the last it saw. The search runs from
/// the newest, so equal states resolve to the newest index.
pub fn classify_bystander_view(
    view: (&[PersonRow], &[EdgePair]),
    states: &[SessionState],
    last_index: Option<usize>,
) -> Result<usize, SessionAnomaly> {
    let matched = states
        .iter()
        .enumerate()
        .rev()
        .find(|(_, (p, e))| p.as_slice() == view.0 && e.as_slice() == view.1)
        .map(|(idx, _)| idx);
    match matched {
        None => Err(SessionAnomaly::FabricatedState),
        Some(idx) => match last_index {
            Some(last) if idx < last => Err(SessionAnomaly::NonMonotonicRead),
            _ => Ok(idx),
        },
    }
}

/// Compare three sessions, each with its own contract.
///
/// - The actor ran every op, so it must equal a fresh session. If it does not, the
///   model shows which one is wrong: a fresh session that differs from the model means
///   a defect in the open path.
/// - The bystander was opened at the start and never writes, like an idle server. It
///   must equal a recorded or the current state and never go back. The current state
///   counts because the history is captured only at the top of the next op.
/// - The fresh session is a read-only open for this check.
///
/// With `do_catch_up` the bystander then runs `sync_branch("main")` and must equal the
/// fresh session.
#[allow(clippy::too_many_arguments)]
async fn check_sessions(
    actor: &Session,
    bystander: &Session,
    root: &str,
    storage: &Arc<dyn StorageAdapter>,
    world: &WorldModel,
    history: &[(String, Model)],
    bystander_last: &mut Option<usize>,
    bystander_trail: &mut Vec<usize>,
    do_catch_up: bool,
    where_: &str,
) {
    let fresh = Session::from_defaults(
        Arc::new(
            Box::pin(Omnigraph::open_read_only_with_storage(
                root,
                storage.clone(),
            ))
            .await
            .expect("open fresh session"),
        ),
        SessionSettings::default(),
    );

    // Equal rows do not show a schema that is behind.
    assert_eq!(
        *actor.schema_source(),
        *fresh.schema_source(),
        "{where_}: ActorDrift(schema) — actor's schema differs from a fresh session's"
    );

    let a_p = Box::pin(person_rows(actor)).await;
    let a_e = Box::pin(knows_pairs(actor)).await;
    let f_p = Box::pin(person_rows(&fresh)).await;
    let f_e = Box::pin(knows_pairs(&fresh)).await;
    if a_p != f_p || a_e != f_e {
        let m_p = world.main.person_rows();
        let m_e = world.main.edge_pairs();
        let actor_matches_model = a_p == m_p && a_e == m_e;
        let fresh_matches_model = f_p == m_p && f_e == m_e;
        panic!(
            "{where_}: ActorDrift — actor and fresh sessions disagree; arbiter: \
             actor {} model, fresh {} model (fresh≠model indicts the OPEN PATH). \
             actor=({a_p:?}, {a_e:?}) fresh=({f_p:?}, {f_e:?})",
            if actor_matches_model { "==" } else { "!=" },
            if fresh_matches_model { "==" } else { "!=" },
        );
    }

    let b_p = Box::pin(person_rows(bystander)).await;
    let b_e = Box::pin(knows_pairs(bystander)).await;
    let mut states: Vec<SessionState> = history
        .iter()
        .map(|(_, m)| (m.person_rows(), m.edge_pairs()))
        .collect();
    states.push((world.main.person_rows(), world.main.edge_pairs()));
    match classify_bystander_view((&b_p, &b_e), &states, *bystander_last) {
        Ok(idx) => {
            *bystander_last = Some(idx);
            bystander_trail.push(idx);
        }
        Err(anomaly) => {
            let b_matches_model = b_p == world.main.person_rows() && b_e == world.main.edge_pairs();
            panic!(
                "{where_}: {anomaly:?} — bystander view (last served index {:?}, \
                 {} known states, bystander {} current model) view=({b_p:?}, {b_e:?})",
                *bystander_last,
                states.len(),
                if b_matches_model { "==" } else { "!=" },
            );
        }
    }

    if do_catch_up {
        Box::pin(bystander.sync_branch("main"))
            .await
            .expect("bystander scheduled sync_branch");
        let b_p = Box::pin(person_rows(bystander)).await;
        let b_e = Box::pin(knows_pairs(bystander)).await;
        assert!(
            b_p == f_p && b_e == f_e,
            "{where_}: StaleAfterSync — bystander still differs from fresh AFTER \
             sync_branch (the invalidation API failed to bring the session current). \
             bystander=({b_p:?}, {b_e:?}) fresh=({f_p:?}, {f_e:?})"
        );
        *bystander_last = Some(states.len().saturating_sub(1));
    }
}

// ------------------------------------------------------------ crash window --

enum CrashOutcome {
    OpSucceeded,
    /// The op failed for a legal reason of its own, so there is nothing to reconcile.
    LegalRejection,
    /// The window was hit inside a cleanup's table pass. Cleanup reported the table's
    /// error and returned, so nothing died, but the table is owed the retry of a
    /// crashed cleanup.
    CleanupDeferred,
    /// The window was hit and reconcile ran. `channel` as in
    /// [`UniverseReport::reconcile_verdicts`].
    Crashed {
        outcome: ReconcileOutcome,
        channel: &'static str,
    },
}

/// Whether the window was hit inside this cleanup, whose per-table errors are in
/// [`LAST_CLEANUP_DEFERRED`] and not in its result. A native-fork failure that cleanup
/// only warns about does not show here.
#[cfg(feature = "failpoints")]
fn cleanup_deferred_by(db: &Session, wop: &WorldOp, failpoint: &str) -> bool {
    if !matches!(
        wop,
        WorldOp::Data {
            op: Op::Cleanup,
            ..
        }
    ) {
        return false;
    }
    let injected = format!("injected failpoint triggered: {failpoint}");
    LAST_CLEANUP_DEFERRED
        .lock()
        .expect("cleanup deferral map")
        .get(db.uri())
        .is_some_and(|deferred| deferred.values().any(|error| error.contains(&injected)))
}

#[cfg(feature = "failpoints")]
#[allow(clippy::too_many_arguments)]
async fn crash_op(
    db: Session,
    storage: Arc<dyn StorageAdapter>,
    root: &str,
    wop: &WorldOp,
    failpoint: &'static str,
    world: &WorldModel,
    at_op: usize,
    recovery_crash: Option<&'static str>,
    expected_conflict: bool,
    failing: Option<&FailingStorage>,
    heads_before: &[(String, String)],
) -> (Session, CrashOutcome) {
    assert!(
        !heads_before.is_empty(),
        "a scheduled crash requires pre-op commit heads for arbitration"
    );
    let result = {
        let _fp = omnigraph::seams::catalog::decide(failpoint)
            .unwrap_or_else(|| panic!("harness window {failpoint} names no catalog seam"))
            .fire_always();
        exec_world_op(&db, wop).await
    };
    match result {
        Ok(()) => {
            if expected_conflict {
                detectors::violation(
                    DET_MERGE_PREDICTION,
                    at_op,
                    format!("engine ACCEPTED a merge the model predicts conflicts (op={wop:?})"),
                    "the engine's accept/conflict decision matches the three-way prediction",
                );
            }
            if cleanup_deferred_by(&db, wop, failpoint) {
                return (db, CrashOutcome::CleanupDeferred);
            }
            return (db, CrashOutcome::OpSucceeded);
        }
        Err(err) if expected_conflict && is_merge_conflict_err(&err) => {
            return (db, CrashOutcome::LegalRejection);
        }
        Err(_) => {}
    }
    // Faults must be suspended: the reopen retries only `FAULT_MARKER`, so a lost
    // acknowledgement or a latent read during reconcile would look like a broken crash
    // contract.
    if let Some(f) = failing {
        f.suspend();
    }
    let (db, outcome, channel) = Box::pin(reconcile_after_failure(
        db,
        storage,
        root,
        wop,
        world,
        Arbitration {
            label: &format!("crash window '{failpoint}'"),
            at_op,
            retry: RetryEffect::None,
            recovery_crash,
            heads_before,
            keep_handle: false,
        },
    ))
    .await;
    if let Some(f) = failing {
        f.resume();
    }
    (db, CrashOutcome::Crashed { outcome, channel })
}

#[cfg(not(feature = "failpoints"))]
#[allow(clippy::too_many_arguments)]
async fn crash_op(
    _db: Session,
    _storage: Arc<dyn StorageAdapter>,
    _root: &str,
    _wop: &WorldOp,
    _failpoint: &'static str,
    _world: &WorldModel,
    _at_op: usize,
    _recovery_crash: Option<&'static str>,
    _expected_conflict: bool,
    _failing: &FailingStorage,
    _heads_before: &[(String, String)],
) -> (Session, CrashOutcome) {
    panic!("crash scenarios require --features failpoints");
}

// --------------------------------------------------- birth universes (05) --

/// How a store whose init died must behave: it opens cleanly, it fails with a true
/// diagnosis, or a new init on the same root succeeds. The one known breach, #483, has
/// a variant of its own, so that `dst_birth_contract_sweep` reports only new ones.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BirthOutcome {
    /// Init succeeded although the window was scheduled, and the store is usable.
    InitSurvived,
    /// Init died and a plain reopen gives a usable store: only the acknowledgement was
    /// lost.
    DiedThenOpensClean,
    /// Init died, reopen refuses, and a new init on the same root gives a usable store.
    DiedThenReinitRecovers,
    /// #483: reopen wrongly says the store was "created by omnigraph 0.3.1 or earlier",
    /// and the new init refuses too.
    KnownTornInitBrick,
    /// Init died, and reopen and the new init both refuse in another way than #483.
    /// Always a finding.
    Stuck { reopen: String, reinit: String },
}

#[cfg(feature = "failpoints")]
fn normalize_birth_msg(msg: &str, root: &str) -> String {
    let mut out = msg.replace(root, "<root>");
    out.truncate(160);
    out
}

/// Crash init at `window` on a fresh in-memory store and judge what is left. The
/// runtime seed is fixed and there is no workload, so a window always gives the same
/// outcome.
#[cfg(feature = "failpoints")]
pub fn run_birth_universe(root: &'static str, window: &'static str) -> BirthOutcome {
    // The seeded clock and ids, the entropy stream and the large universe stack are
    // left out: a birth runs a few boxed init calls and draws nothing from the
    // workload.
    detectors::install_violation_panic_hook();
    clear_process_slots();
    crate::env_knobs::require_pool_env();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&1u64.to_le_bytes()))
        .build_local(Default::default())
        .expect("seeded runtime");
    runtime.block_on(async move {
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());

        let init_result = {
            let _fp = omnigraph::seams::catalog::decide(window)
                .unwrap_or_else(|| panic!("harness window {window} names no catalog seam"))
                .fire_always();
            Box::pin(Omnigraph::init_with_storage(
                root,
                TEST_SCHEMA,
                storage.clone(),
                InitOptions::default(),
            ))
            .await
        };

        async fn usable(db: &Session) -> bool {
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.is_ok()
                && !person_rows(db).await.is_empty()
        }

        match init_result {
            Ok(db) => {
                let db = Session::from_defaults(Arc::new(db), SessionSettings::default());
                if !usable(&db).await {
                    detectors::violation(
                        DET_BIRTH,
                        0,
                        format!("init survived {window} but store unusable"),
                        "an init that reports success yields a usable store",
                    );
                }
                BirthOutcome::InitSurvived
            }
            Err(_) => {
                match Box::pin(Omnigraph::open_with_storage(root, storage.clone())).await {
                    Ok(db) => {
                        let db = Session::from_defaults(Arc::new(db), SessionSettings::default());
                        if !usable(&db).await {
                            detectors::violation(
                                DET_BIRTH,
                                0,
                                format!("reopen after {window} death succeeded but store unusable"),
                                "a successful reopen yields a usable store",
                            );
                        }
                        BirthOutcome::DiedThenOpensClean
                    }
                    Err(open_err) => {
                        let reopen = format!("{open_err:?}");
                        // A store that one kind of open refuses and the other serves is
                        // a finding too.
                        if Box::pin(Omnigraph::open_read_only_with_storage(
                            root,
                            storage.clone(),
                        ))
                        .await
                        .is_ok()
                        {
                            detectors::violation(
                                DET_BIRTH,
                                0,
                                format!(
                                    "{window}: RW open refused but RO open SUCCEEDED \
                                     (split-brain birth state)"
                                ),
                                "read-only and read-write opens agree on a dead birth",
                            );
                        }
                        let reinit_result = Box::pin(Omnigraph::init_with_storage(
                            root,
                            TEST_SCHEMA,
                            storage.clone(),
                            InitOptions::default(),
                        ))
                        .await;
                        match reinit_result {
                            Ok(db) => {
                                let db = Session::from_defaults(
                                    Arc::new(db),
                                    SessionSettings::default(),
                                );
                                if !usable(&db).await {
                                    detectors::violation(
                                        DET_BIRTH,
                                        0,
                                        format!(
                                            "re-init after {window} death succeeded but \
                                             store unusable"
                                        ),
                                        "a successful re-init yields a usable store",
                                    );
                                }
                                BirthOutcome::DiedThenReinitRecovers
                            }
                            Err(reinit_err) => {
                                let reinit = format!("{reinit_err:?}");
                                if reopen.contains("0.3.1 or earlier")
                                    && (reinit.contains("already exists")
                                        || reinit.contains("AlreadyInitialized"))
                                {
                                    BirthOutcome::KnownTornInitBrick
                                } else {
                                    BirthOutcome::Stuck {
                                        reopen: normalize_birth_msg(&reopen, root),
                                        reinit: normalize_birth_msg(&reinit, root),
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    })
}

/// Crash an open at `window` after a clean init and load. The next open must succeed
/// with the data intact. Returns whether the crashed open failed; false means the
/// window is not on the open path.
#[cfg(feature = "failpoints")]
pub fn run_open_crash_universe(root: &'static str, window: &'static str) -> bool {
    // The same setup is left out as in `run_birth_universe`.
    detectors::install_violation_panic_hook();
    clear_process_slots();
    crate::env_knobs::require_pool_env();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .rng_seed(tokio::runtime::RngSeed::from_bytes(&1u64.to_le_bytes()))
        .build_local(Default::default())
        .expect("seeded runtime");
    runtime.block_on(async move {
        let storage: Arc<dyn StorageAdapter> = Arc::new(ObjectStorageAdapter::in_memory());
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::init_with_storage(
                    root,
                    TEST_SCHEMA,
                    storage.clone(),
                    InitOptions::default(),
                )
                .await
                .expect("clean init"),
            ),
            SessionSettings::default(),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("clean load");
        let baseline = person_rows(&db).await;
        drop(db);

        let crashing_open = {
            let _fp = omnigraph::seams::catalog::decide(window)
                .unwrap_or_else(|| panic!("harness window {window} names no catalog seam"))
                .fire_always();
            Box::pin(Omnigraph::open_with_storage(root, storage.clone())).await
        };
        let died = crashing_open.is_err();
        drop(crashing_open);

        let db = Box::pin(Omnigraph::open_with_storage(root, storage.clone()))
            .await
            .unwrap_or_else(|e| {
                detectors::violation(
                    DET_BIRTH,
                    0,
                    format!("{window}: open after an injected open failure must succeed: {e:?}"),
                    "a crashed open is effect-free (the next open succeeds)",
                )
            });
        let rows = person_rows(&db).await;
        if rows != baseline {
            detectors::violation(
                DET_BIRTH,
                0,
                format!("{window}: injected open failure DAMAGED the store; rows={rows:?}"),
                "a crashed open is effect-free (data unchanged)",
            );
        }
        died
    })
}

// ---------------------------------------------------------------- universe --

/// Whether the model can apply `wop`: its target is live, or for a create its name is
/// free. `apply_world` panics on a missing target and would overwrite an existing
/// branch.
fn op_targets_live(world: &WorldModel, wop: &WorldOp) -> bool {
    match wop {
        WorldOp::Data { branch, .. } => world.state_of_opt(branch).is_some(),
        WorldOp::BranchMerge { source } => world.is_ready(source),
        WorldOp::BranchDelete { name } => world.branches.contains_key(name),
        WorldOp::BranchCreate { name } => !world.branches.contains_key(name),
        WorldOp::LoadFork { .. } => true,
        WorldOp::WriterClaim { branch } => world.state_of_opt(branch).is_some(),
    }
}

/// Two reports of one seed must be equal, row order included.
pub fn assert_strict_replay(first: &UniverseReport, second: &UniverseReport, context: &str) {
    if first != second {
        detectors::violation(
            DET_REPLAY,
            0,
            format!("{context}: same-seed reports differ\nfirst:  {first:?}\nsecond: {second:?}"),
            "the same seed reproduces an equal UniverseReport, row order included",
        );
    }
}

/// A caught universe panic as text, with `detector=` for a tagged violation. It may
/// span lines; the fleet's `FAILURE_JSON` row is the one-line form.
pub fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(v) = panic.downcast_ref::<crate::detectors::Violation>() {
        v.render()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_string()
    } else {
        "<non-string panic payload>".to_string()
    }
}

#[derive(Debug)]
struct RustEnvironment {
    memory: MemoryEnvironment,
    faults: Option<FaultPlan>,
    die_at_write: Option<usize>,
}

struct RustResources {
    memory: MemoryStorage,
    storage: Arc<dyn StorageAdapter>,
    failing: Option<Arc<FailingStorage>>,
    lance_faults_state: Option<Arc<crate::lance_faults::LanceFaultState>>,
    kill_state: Option<Arc<KillState>>,
    /// Every handle the engine opens must get the universe's one `FailingStorage`.
    _storage_seam: Option<
        omnigraph::seams::Installed<
            dyn omnigraph::storage::DecorateStorage,
            omnigraph::seams::Global<dyn omnigraph::storage::DecorateStorage>,
        >,
    >,
}

impl std::fmt::Debug for RustResources {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RustResources")
            .field("memory", &self.memory)
            .field("failing", &self.failing)
            .field("lance_faults_state", &self.lance_faults_state)
            .field("kill_state", &self.kill_state)
            .finish_non_exhaustive()
    }
}

/// Returns the universe's one `FailingStorage` and ignores the adapter the engine
/// offers, since that instance already wraps it.
pub struct FailingStorageDecorator(pub Arc<FailingStorage>);

impl omnigraph::seams::Behavior for FailingStorageDecorator {}

impl omnigraph::storage::DecorateStorage for FailingStorageDecorator {
    fn wrap(&self, _base: Arc<dyn StorageAdapter>) -> Arc<dyn StorageAdapter> {
        self.0.clone()
    }
}

impl UniverseEnvironment for RustEnvironment {
    type Resources = RustResources;

    fn seed(&self) -> u64 {
        self.memory.seed()
    }

    fn process(&self) -> UniverseProcess {
        self.memory.process()
    }

    async fn setup(&self) -> Result<RustResources, String> {
        let memory = self.memory.setup().await?;
        let concrete_adapter = memory.adapter.clone();
        let base: Arc<dyn StorageAdapter> = concrete_adapter.clone();
        let base: Arc<dyn StorageAdapter> = if crate::cost::armed() {
            crate::lance_faults::install();
            Arc::new(crate::cost::CostStorage::new(base))
        } else {
            base
        };
        let lance_faults_state = self
            .faults
            .as_ref()
            .filter(|plan| plan.lance_realm)
            .map(crate::lance_faults::LanceFaultState::from_plan);
        let kill_state = self.die_at_write.map(KillState::new);
        if lance_faults_state.is_some() || kill_state.is_some() {
            crate::lance_faults::install();
        }
        crate::lance_faults::set_active(lance_faults_state.clone());
        crate::lance_faults::set_kill(kill_state.clone());
        let failing: Option<Arc<FailingStorage>> = if self.faults.is_some() || kill_state.is_some()
        {
            Some(Arc::new(FailingStorage::new(
                base.clone(),
                self.faults.clone().unwrap_or_else(FaultPlan::none),
                lance_faults_state.clone(),
                kill_state.clone(),
            )))
        } else {
            None
        };
        let storage: Arc<dyn StorageAdapter> = match &failing {
            Some(f) => f.clone(),
            None => base,
        };
        let _storage_seam = failing.as_ref().map(|f| {
            omnigraph::storage::STORAGE.install(Arc::new(FailingStorageDecorator(f.clone())))
        });

        Ok(RustResources {
            memory,
            storage,
            failing,
            lance_faults_state,
            kill_state,
            _storage_seam,
        })
    }

    async fn teardown(&self, resources: &mut RustResources) -> Result<(), String> {
        crate::lance_faults::set_active(None);
        crate::lance_faults::set_kill(None);
        self.memory.teardown(&mut resources.memory).await
    }
}

pub fn run_universe(root: &str, scenario: &Scenario) -> UniverseReport {
    match run_universe_caught(root, scenario) {
        Ok(report) => report,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// Like [`run_universe`], but returns a panic with its original payload, so the caller
/// still sees a detector's violation.
pub fn run_universe_caught(root: &str, sc: &Scenario) -> std::thread::Result<UniverseReport> {
    assert!(
        cfg!(feature = "failpoints")
            || sc
                .faults
                .as_ref()
                .is_none_or(|plan| plan.engine_effect_error_pct == 0),
        "engine effect weather requires --features failpoints"
    );
    assert!(
        !(sc.keep_handle
            && (sc.crash_at.is_some()
                || sc.crash_on_match.is_some()
                || sc.setup_crash.is_some()
                || sc.die_at_write.is_some()
                || sc.recovery_crash.is_some())),
        "keep_handle is a live-handle liveness mode; a crash universe has no handle to keep"
    );
    assert!(
        !(sc.writer_claims
            && (sc.faults.is_some()
                || sc.crash_at.is_some()
                || sc.crash_on_match.is_some()
                || sc.setup_crash.is_some()
                || sc.die_at_write.is_some()
                || sc.recovery_crash.is_some())),
        "writer_claims runs without faults and crashes: a failed claim changes no rendered state, so no failure path can arbitrate it"
    );
    assert!(
        !(sc.keyed_edges && sc.schema_ops),
        "keyed_edges and schema_ops are refused together: an apply of the extras schema would drop the keyed edge"
    );
    println!(
        "dst universe [root={root} seed={} ops={} crash={:?} setup_crash={:?} crash_on_match={:?} faults={} kill={:?}]",
        sc.seed,
        sc.ops,
        sc.crash_at,
        sc.setup_crash,
        sc.crash_on_match,
        sc.faults
            .as_ref()
            .map(|p| format!(
                "seed={} error_pct={} lance_realm={}",
                p.seed, p.error_pct, p.lance_realm
            ))
            .unwrap_or_else(|| "none".to_string()),
        sc.die_at_write,
    );

    detectors::install_violation_panic_hook();
    crate::env_knobs::require_pool_env();
    let environment = RustEnvironment {
        memory: MemoryEnvironment::new(root, sc.seed, UniverseProcess::Shared),
        faults: sc.faults.clone(),
        die_at_write: sc.die_at_write,
    };
    let run = crate::environment::run_universe(&environment, sc);
    let cleanup = run
        .cleanup
        .map_err(|panic| panic_message(panic.as_ref()))
        .and_then(|result| result);
    match run.result {
        Err(panic) => {
            if let Err(error) = cleanup {
                eprintln!(
                    "universe cleanup failed: {error}; original panic: {}",
                    panic_message(panic.as_ref())
                );
            }
            Err(panic)
        }
        Ok(result) => match cleanup {
            Ok(()) => result.map_err(|error| Box::new(error) as Box<dyn std::any::Any + Send>),
            Err(error) => Err(Box::new(format!(
                "universe cleanup failed: {error}; original={result:?}"
            ))),
        },
    }
}

impl UniverseScenario<RustResources> for Scenario {
    type Output = UniverseReport;

    async fn run<'a>(
        &'a self,
        resources: &'a mut RustResources,
        workload_seed: u64,
    ) -> UniverseReport {
        let sc = self;
        let root = resources.memory.root.as_str();
        let concrete_adapter = &resources.memory.adapter;
        let storage = resources.storage.clone();
        let failing = resources.failing.clone();
        let lance_faults_state = resources.lance_faults_state.clone();
        let kill_state = resources.kill_state.clone();

        let mut db = Session::from_defaults(
            Arc::new(
                Omnigraph::init_with_storage(
                    root,
                    &schema_for(0, sc.keyed_edges),
                    storage.clone(),
                    InitOptions::default(),
                )
                .await
                .expect("init universe root"),
            ),
            SessionSettings::default(),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite)
            .await
            .expect("load fixture");

        let mut world = WorldModel::default();
        for (name, age, ver) in person_rows(&db).await {
            world.main.persons.insert(name, (age, ver));
        }
        let seeded = knows_pairs(&db).await;
        debug_assert_eq!(
            seeded.len(),
            fixture_knows().len(),
            "fixture Knows rows must be distinct pairs: the seed reads the gated (deduped) channel"
        );
        for pair in seeded {
            world.add_edge_row("main", pair);
        }
        // The fixture's commit, captured before the faults start.
        let mut history: Vec<(String, Model)> = Vec::new();
        let mut fork_bases: BTreeMap<String, (String, Model)> = BTreeMap::new();
        let mut history_verified_from: usize = 0;
        Box::pin(capture_history(
            &db,
            &world.main,
            sc.keyed_edges,
            &mut history,
        ))
        .await;

        // The session oracle's bystander (see `check_sessions`).
        let bystander = Session::from_defaults(
            Arc::new(
                Box::pin(Omnigraph::open_with_storage(root, storage.clone()))
                    .await
                    .expect("open bystander session"),
            ),
            SessionSettings::default(),
        );
        let mut bystander_last: Option<usize> = None;
        let mut bystander_trail: Vec<usize> = Vec::new();
        let mut session_checks = 0usize;
        let mut force_session_check = false;

        if let Some(f) = &failing {
            f.enable();
        }

        let mut rng = SplitMix64(workload_seed);
        let mut next_ver: i64 = 0;
        let mut schema_extras = 0usize;
        let mut fresh_load = 0usize;
        let reach_steps: Vec<Milestone> = sc.reach_target.map(milestone_steps).unwrap_or_default();
        let mut reach_progress = 0usize;
        let mut crashes = 0usize;
        let mut verified = 0usize;
        let mut legal_rejections = 0usize;
        #[cfg(feature = "failpoints")]
        let mut engine_effects_injected = 0usize;
        #[cfg(not(feature = "failpoints"))]
        let engine_effects_injected = 0usize;
        let mut writes_after_engine_effect = 0usize;
        #[cfg(feature = "failpoints")]
        let mut effect_rng =
            SplitMix64(sc.faults.as_ref().map_or(0, |plan| plan.seed) ^ 0x4546_4645_4354_4453);
        let mut reopens = 0usize;
        let mut client_retries = 0usize;
        let mut maintenance_reruns = 0usize;
        let mut schema_applies = 0usize;
        let mut writer_claims = 0usize;
        let mut writes_on_claimed = 0usize;
        let mut reconcile_verdicts: Vec<(String, String, String)> = Vec::new();
        let known_issues: Vec<String> = Vec::new();
        let mut corruption_detections: Vec<String> = Vec::new();
        // The target is pending until one op is tried at it, the setup until a crash is
        // recorded.
        let (mut match_pending, mut match_skip) = match sc.crash_on_match {
            Some((_, skip)) => (true, skip),
            None => (false, 0),
        };
        let (mut setup_pending, mut setup_skip) = match sc.setup_crash {
            Some((_, skip)) => (true, skip),
            None => (false, 0),
        };
        let crossed_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // Held to the end, so that recoveries and audits count.
        #[cfg(feature = "failpoints")]
        let _persistent_probe = sc.probe_window.map(|w| {
            let flag = crossed_flag.clone();
            omnigraph::seams::catalog::decide(w)
                .unwrap_or_else(|| panic!("harness window {w} names no catalog seam"))
                .observe(move || flag.store(true, std::sync::atomic::Ordering::SeqCst))
        });

        for i in 0..sc.ops {
            if !sc.ablate_history {
                if let Some(f) = &failing {
                    f.suspend();
                }
                crate::cost::set_label("_history");
                Box::pin(capture_history(
                    &db,
                    &world.main,
                    sc.keyed_edges,
                    &mut history,
                ))
                .await;
                if let Some(f) = &failing {
                    f.resume();
                }
            }

            let wop = milestone_op(
                &reach_steps,
                &mut reach_progress,
                sc.ops - i,
                &mut rng,
                &world,
                &mut next_ver,
            )
            .unwrap_or_else(|| {
                // An Optimize would build the indexes and leave the recipe's own index
                // build nothing to do, so draw again.
                let owes_index_build =
                    reach_steps[reach_progress..].contains(&Milestone::EnsureIndicesMain);
                loop {
                    let wop = sample_world_op(
                        &mut rng,
                        &world,
                        &mut next_ver,
                        sc.hostile,
                        sc.wide,
                        sc.schema_ops,
                        sc.writer_claims,
                        &mut schema_extras,
                        &mut fresh_load,
                    );
                    if !(owes_index_build
                        && matches!(
                            wop,
                            WorldOp::Data {
                                op: Op::Optimize,
                                ..
                            }
                        ))
                    {
                        break wop;
                    }
                }
            });
            if matches!(
                wop,
                WorldOp::Data {
                    op: Op::SchemaAddProperty { .. },
                    ..
                }
            ) {
                schema_applies += 1;
            }
            // The retention horizon. `cleanup` with `keep_versions: 1` retires old
            // table versions, lazily and per table, so an older commit may or may not
            // still be readable. Any cleanup attempt, a crashed one included, moves the
            // start of the verified history to the current head.
            if matches!(
                &wop,
                WorldOp::Data {
                    op: Op::Cleanup,
                    ..
                }
            ) {
                // The entries stay in the list: the bystander check compares with the
                // model only, which retention does not affect.
                history_verified_from = history.len().saturating_sub(1);
            }

            crate::cost::set_label("_verify");
            if let Some(f) = &failing {
                f.suspend();
            }
            let fork_name = match &wop {
                WorldOp::BranchCreate { name } => Some(name),
                WorldOp::LoadFork { branch, .. } => Some(branch),
                _ => None,
            };
            if let Some(name) = fork_name.filter(|name| !world.branches.contains_key(*name)) {
                let head = Box::pin(db.resolve_snapshot("main"))
                    .await
                    .expect("resolve model fork base");
                fork_bases.insert(name.clone(), (head.to_string(), world.main.clone()));
            }
            let cleanup_images = if matches!(
                &wop,
                WorldOp::Data {
                    op: Op::Cleanup,
                    ..
                }
            ) {
                let images = collector_images(&db, &world, &fork_bases).await;
                assert_collector_images(&db, &images, i).await;
                images
            } else {
                Vec::new()
            };
            let cleanup_paths = if matches!(
                &wop,
                WorldOp::Data {
                    op: Op::Cleanup,
                    ..
                }
            ) {
                let report = db
                    .cleanup_plan(omnigraph::db::CleanupPolicyOptions {
                        keep_versions: Some(1),
                        older_than: None,
                    })
                    .await
                    .expect("capture retained roots before cleanup");
                let paths = db
                    .cleanup_plan_path_snapshot(&report)
                    .await
                    .expect("capture retained object paths");
                assert_collector_paths(&paths, i).await;
                Some(paths)
            } else {
                None
            };
            if let Some(f) = &failing {
                f.resume();
            }

            let expected_conflict = expects_merge_conflict(&world, &wop);
            // `DST_OP_LOG=1` prints each op, which makes a failing seed a full
            // transcript.
            if crate::harness::debug_knobs::OP_LOG.load(std::sync::atomic::Ordering::Relaxed)
                || std::env::var("DST_OP_LOG").is_ok()
            {
                println!("  op[{i}] conflict_predicted={expected_conflict} {wop:?}");
            }
            // The cost ledger books the coming storage calls under this op.
            crate::cost::set_label(&crate::cost::debug_head(&wop));

            // At most one crash per op: the fixed index, then the setup, then the
            // family match, which waits for the setup.
            let mut crash_now: Option<&'static str> = None;
            if let Some((crash_idx, failpoint)) = sc.crash_at {
                crash_now = (i == crash_idx).then_some(failpoint);
            }
            let mut setup_now: Option<&'static str> = None;
            if crash_now.is_none() && setup_pending {
                let (failpoint, _) = sc.setup_crash.expect("pending implies present");
                if window_matches(failpoint, &wop) {
                    if setup_skip == 0 {
                        setup_now = Some(failpoint);
                    } else {
                        setup_skip -= 1;
                    }
                }
            }
            if crash_now.is_none() && setup_now.is_none() && !setup_pending && match_pending {
                let (failpoint, _) = sc.crash_on_match.expect("pending implies present");
                if window_matches(failpoint, &wop) {
                    if match_skip == 0 {
                        match_pending = false;
                        crash_now = Some(failpoint);
                    } else {
                        match_skip -= 1;
                    }
                }
            }
            // The setup is a real crash even under `probe_only`.
            let probe_now = crash_now.filter(|_| sc.probe_only);
            let crash_now = setup_now.or(crash_now.filter(|_| !sc.probe_only));
            let heads_before = if failing.is_some() || crash_now.is_some() {
                branch_heads(&db, &world, i, &wop, failing.as_deref()).await
            } else {
                Vec::new()
            };
            if let Some(failpoint) = crash_now {
                let (new_db, outcome) = Box::pin(crash_op(
                    db,
                    storage.clone(),
                    root,
                    &wop,
                    failpoint,
                    &world,
                    i,
                    sc.recovery_crash,
                    expected_conflict,
                    failing.as_deref(),
                    &heads_before,
                ))
                .await;
                db = new_db;
                if setup_now.is_some() && matches!(&outcome, CrashOutcome::Crashed { .. }) {
                    setup_pending = false;
                }
                let owed = match outcome {
                    CrashOutcome::OpSucceeded => {
                        apply_world(&mut world, &wop);
                        None
                    }
                    CrashOutcome::LegalRejection => {
                        legal_rejections += 1;
                        None
                    }
                    CrashOutcome::CleanupDeferred => {
                        let context = format!("deferred:{failpoint}@op{i}");
                        reconcile_verdicts.push((
                            context.clone(),
                            "Deferred".to_string(),
                            "cleanup".to_string(),
                        ));
                        apply_world(&mut world, &wop);
                        Some(context)
                    }
                    CrashOutcome::Crashed { outcome, channel } => {
                        reopens += 1;
                        crashes += 1;
                        let context = format!("crash:{failpoint}@op{i}");
                        reconcile_verdicts.push((
                            context.clone(),
                            format!("{outcome:?}"),
                            channel.to_string(),
                        ));
                        outcome.apply(&mut world, &wop);
                        Some(context)
                    }
                };
                // An op whose target is gone owes nothing: its rerun would only fail as
                // not found.
                if let Some(context) = owed {
                    if let Some(f) = &failing {
                        f.suspend();
                    }
                    let ran = if op_targets_live(&world, &wop) {
                        Box::pin(maintenance_obligations(
                            &db,
                            &world,
                            &wop,
                            &context,
                            i,
                            sc.fail_maintenance_rerun,
                            CleanupEvidence {
                                images: &cleanup_images,
                                paths: cleanup_paths.as_ref(),
                            },
                        ))
                        .await
                    } else {
                        false
                    };
                    if let Some(f) = &failing {
                        f.resume();
                    }
                    if ran {
                        maintenance_reruns += 1;
                        if matches!(
                            &wop,
                            WorldOp::Data {
                                op: Op::Cleanup,
                                ..
                            }
                        ) {
                            // The rerun is a cleanup attempt too and moves the horizon.
                            history_verified_from = history.len().saturating_sub(1);
                        }
                    }
                }
                if matches!(
                    &wop,
                    WorldOp::Data {
                        op: Op::Cleanup,
                        ..
                    }
                ) {
                    crate::cost::set_label("_verify");
                    if let Some(f) = &failing {
                        f.suspend();
                    }
                    assert_collector_images(&db, &cleanup_images, i).await;
                    assert_collector_paths(
                        cleanup_paths.as_ref().expect("Cleanup captured paths"),
                        i,
                    )
                    .await;
                    assert_collector_invariants(&db, i, true, false).await;
                    if let Some(f) = &failing {
                        f.resume();
                    }
                }
                continue;
            }

            // An engine error from damaged content carries no marker, so it is
            // attributed by overlap: the op met damage if this count moves while it
            // runs.
            let damage_before = failing.as_ref().map(|f| f.damage_events()).unwrap_or(0);

            // The probe covers the op alone, so the verification reads cannot cross the
            // window.
            #[cfg(feature = "failpoints")]
            let exec_result = {
                let _probe_guard = match probe_now {
                    Some(failpoint) => {
                        let flag = crossed_flag.clone();
                        Some(
                            omnigraph::seams::catalog::decide(failpoint)
                                .unwrap_or_else(|| {
                                    panic!("harness window {failpoint} names no catalog seam")
                                })
                                .observe(move || {
                                    flag.store(true, std::sync::atomic::Ordering::SeqCst)
                                }),
                        )
                    }
                    _ => None,
                };
                let effect_window = sc.faults.as_ref().and_then(|plan| {
                    if plan.engine_effect_error_pct == 0
                        || sc.probe_window.is_some()
                        || probe_now.is_some()
                        || !matches!(&wop, WorldOp::Data { op, .. } if is_mutation_op(op) || is_load_op(op))
                        || effect_rng.below(100) >= plan.engine_effect_error_pct
                    {
                        return None;
                    }
                    let windows = [
                        "mutation.post_table_commit",
                        "graph_publish.before_commit_append",
                    ];
                    Some(windows[effect_rng.below(windows.len() as u64) as usize])
                });
                let effect_guard = effect_window.map(|window| {
                    omnigraph::seams::catalog::decide(window)
                        .expect("engine effect weather names a catalog seam")
                        .count_and_fire_at(1)
                });
                let result = exec_world_op(&db, &wop).await;
                let fired = effect_guard
                    .as_ref()
                    .is_some_and(|(_, count)| count.fired());
                drop(effect_guard);
                if fired {
                    let window = effect_window.expect("a counted injection has a selected seam");
                    let error = result.expect_err("pre-publication effect failure was absorbed");
                    assert!(
                        matches!(&error, OmniError::Manifest(detail)
                            if detail.kind == omnigraph::error::ManifestErrorKind::BadRequest
                                && detail.details.is_none()
                                && detail.publication_in_doubt.is_none()
                                && detail.message == format!("injected failpoint triggered: {window}")),
                        "counted effect fired but an unrelated error escaped: {error}"
                    );
                    engine_effects_injected += 1;
                    Err(OmniError::manifest(format!(
                        "{FAULT_MARKER}: engine effect {window}: {error}"
                    )))
                } else {
                    result
                }
            };
            #[cfg(not(feature = "failpoints"))]
            let exec_result = {
                let _ = probe_now;
                exec_world_op(&db, &wop).await
            };

            // The dead flag decides, not the error and not even the op's verdict. A
            // dying op may return the error of a later write, or swallow the loss of a
            // best-effort write and succeed. Either way the process is revived, for the
            // only time in this universe, and reconcile decides what landed.
            let killed_now = kill_state.as_ref().map(|s| s.dead()).unwrap_or(false);
            if killed_now {
                let ks = kill_state.as_ref().expect("dead implies kill state");
                println!(
                    "dst crash state: write #{} ({}) {} op {:?}",
                    ks.writes_observed(),
                    ks.killed_label().unwrap_or_default(),
                    if exec_result.is_ok() {
                        "ABSORBED by"
                    } else {
                        "killed"
                    },
                    wop
                );
                if exec_result.is_err() {
                    legal_rejections += 1;
                }
                ks.revive_and_disarm();
                let (outcome, channel) = {
                    if let Some(f) = &failing {
                        f.suspend();
                    }
                    let (new_db, outcome, channel) = Box::pin(reconcile_after_failure(
                        db,
                        storage.clone(),
                        root,
                        &wop,
                        &world,
                        Arbitration {
                            label: "crash-state death",
                            at_op: i,
                            retry: RetryEffect::None,
                            recovery_crash: None,
                            heads_before: &heads_before,
                            keep_handle: false,
                        },
                    ))
                    .await;
                    db = new_db;
                    reopens += 1;
                    if let Some(f) = &failing {
                        f.resume();
                    }
                    outcome.apply(&mut world, &wop);
                    (outcome, channel)
                };
                reconcile_verdicts.push((
                    format!("crash-state:write#{}@op{i}", ks.writes_observed()),
                    format!("{outcome:?}"),
                    channel.to_string(),
                ));
                if let Some(f) = &failing {
                    f.suspend();
                }
                let ran = if op_targets_live(&world, &wop) {
                    Box::pin(maintenance_obligations(
                        &db,
                        &world,
                        &wop,
                        &format!("crash-state:write#{}@op{i}", ks.writes_observed()),
                        i,
                        sc.fail_maintenance_rerun,
                        CleanupEvidence {
                            images: &cleanup_images,
                            paths: cleanup_paths.as_ref(),
                        },
                    ))
                    .await
                } else {
                    false
                };
                if let Some(f) = &failing {
                    f.resume();
                }
                if ran {
                    maintenance_reruns += 1;
                    if matches!(
                        &wop,
                        WorldOp::Data {
                            op: Op::Cleanup,
                            ..
                        }
                    ) {
                        history_verified_from = history.len().saturating_sub(1);
                    }
                }
            } else {
                match exec_result {
                    Ok(()) => {
                        if expected_conflict {
                            detectors::violation(
                                DET_MERGE_PREDICTION,
                                i,
                                format!(
                                    "engine ACCEPTED a merge the model predicts conflicts (op={wop:?})"
                                ),
                                "the engine's accept/conflict decision matches the three-way prediction",
                            );
                        }
                        // Maintenance rewrites the physical layout, which is when a
                        // cache goes stale.
                        if matches!(
                            &wop,
                            WorldOp::Data {
                                op: Op::Optimize | Op::Cleanup | Op::EnsureIndices,
                                ..
                            }
                        ) {
                            force_session_check = true;
                        }
                        if matches!(
                            &wop,
                            WorldOp::Data {
                                op: Op::Cleanup,
                                ..
                            }
                        ) {
                            let damaged = failing.as_ref().map(|f| f.damage_events()).unwrap_or(0)
                                > damage_before;
                            if let Some(f) = &failing {
                                f.suspend();
                            }
                            crate::cost::set_label("_verify");
                            assert_collector_images(&db, &cleanup_images, i).await;
                            assert_collector_paths(
                                cleanup_paths.as_ref().expect("Cleanup captured paths"),
                                i,
                            )
                            .await;
                            assert_collector_invariants(&db, i, true, damaged).await;
                            if let Some(f) = &failing {
                                f.resume();
                            }
                        }
                        let prior_data = (engine_effects_injected > 0
                            && matches!(&wop, WorldOp::Data { op, .. } if is_mutation_op(op) || is_load_op(op)))
                            .then(|| world.render());
                        if matches!(&wop, WorldOp::WriterClaim { .. }) {
                            writer_claims += 1;
                        }
                        let on_claimed = published_branch(&wop)
                            .filter(|branch| world.is_claimed(branch))
                            .map(|_| world.render());
                        apply_world(&mut world, &wop);
                        if prior_data.is_some_and(|before| before != world.render()) {
                            writes_after_engine_effect += 1;
                        }
                        if on_claimed.is_some_and(|before| before != world.render()) {
                            writes_on_claimed += 1;
                        }
                    }
                    Err(err) => {
                        // Taken once for the whole failure. Reads of stored damage
                        // count even while faults are suspended, so a later look would
                        // blame this op for reconcile's own reads.
                        let damaged_now = failing.as_ref().map(|f| f.damage_events()).unwrap_or(0)
                            > damage_before;
                        // The op met damage and failed, so the engine detected it. That
                        // is legal. It is recorded to show how well the error names the
                        // cause.
                        if damaged_now {
                            // The root is replaced so that reports of two roots compare
                            // equal.
                            let text = format!("{err:?}").replace(root, "<root>");
                            let snippet: String = text.chars().take(240).collect();
                            corruption_detections.push(format!("op{i} {wop:?}: {snippet}"));
                        }
                        // A `RecoveryRequired` here is a violation: every failure is
                        // reconciled in its own iteration, and no writer of the
                        // workload leaves a recovery pending.
                        if !(damaged_now
                            || is_legal_rejection(&err, &world, &wop, expected_conflict))
                        {
                            detectors::violation(
                                DET_LEGAL_CLAIM,
                                i,
                                format!("illegal op failure (op={wop:?}): {err:?}"),
                                "every op failure matches the definite-error catalog",
                            );
                        }
                        legal_rejections += 1;
                        let failed_cleanup = matches!(
                            &wop,
                            WorldOp::Data {
                                op: Op::Cleanup,
                                ..
                            }
                        );
                        if failed_cleanup {
                            if let Some(f) = &failing {
                                f.suspend();
                            }
                            crate::cost::set_label("_verify");
                            assert_collector_images(&db, &cleanup_images, i).await;
                            assert_collector_paths(
                                cleanup_paths.as_ref().expect("Cleanup captured paths"),
                                i,
                            )
                            .await;
                            crate::cost::set_label(&crate::cost::debug_head(&wop));
                            if let Some(f) = &failing {
                                f.resume();
                            }
                        }
                        let mut retry_effect = RetryEffect::None;
                        let mut retry_saw_branch = false;
                        if format!("{err:?}").contains(ACK_LOSS_MARKER)
                            && let Some(faults) = failing.as_deref().filter(|f| f.plan.client_retry)
                        {
                            client_retries += 1;
                            let retry = Box::pin(retry_after_ack_loss(
                                &db,
                                &wop,
                                &world,
                                expected_conflict,
                                faults,
                                i,
                            ))
                            .await;
                            // A create can lose the acknowledgement of its branch-row
                            // commit. Reconcile below must then find the very branch
                            // the retry says exists.
                            retry_saw_branch = matches!((&wop, &retry),
                                (WorldOp::BranchCreate { name }, Err(OmniError::BranchExists { branch, live }))
                                if branch == name && live == name);
                            retry_effect = RetryEffect::from_result(&err, &retry);
                        }
                        // The effect of an op with a lost acknowledgement is usually
                        // durable, so its failure does not mean that nothing happened.
                        let fault_verdict: Option<(ReconcileOutcome, &'static str, &'static str)> =
                            if format!("{err:?}").contains(FAULT_MARKER)
                                || format!("{err:?}").contains(ACK_LOSS_MARKER)
                                || damaged_now
                            {
                                if let Some(f) = &failing {
                                    f.suspend();
                                }
                                let (new_db, outcome, channel) = Box::pin(reconcile_after_failure(
                                    db,
                                    storage.clone(),
                                    root,
                                    &wop,
                                    &world,
                                    Arbitration {
                                        label: "injected-fault failure",
                                        at_op: i,
                                        retry: retry_effect,
                                        recovery_crash: None,
                                        heads_before: &heads_before,
                                        keep_handle: sc.keep_handle,
                                    },
                                ))
                                .await;
                                db = new_db;
                                if !sc.keep_handle {
                                    reopens += 1;
                                }
                                if let Some(f) = &failing {
                                    f.resume();
                                }
                                if retry_saw_branch
                                    && !matches!(
                                        outcome,
                                        ReconcileOutcome::Registered | ReconcileOutcome::Applied
                                    )
                                {
                                    detectors::violation(
                                        DET_ACK_LOSS,
                                        i,
                                        format!(
                                            "retry reported an existing branch for {wop:?} and reopen observed {outcome:?}"
                                        ),
                                        "the branch exists after a duplicate-create refusal",
                                    );
                                }
                                outcome.apply(&mut world, &wop);
                                Some((outcome, channel, "fault"))
                            } else {
                                None
                            };
                        if failed_cleanup && op_targets_live(&world, &wop) {
                            if let Some(f) = &failing {
                                f.suspend();
                            }
                            let ran = Box::pin(maintenance_obligations(
                                &db,
                                &world,
                                &wop,
                                &format!("fault@op{i}"),
                                i,
                                sc.fail_maintenance_rerun,
                                CleanupEvidence {
                                    images: &cleanup_images,
                                    paths: cleanup_paths.as_ref(),
                                },
                            ))
                            .await;
                            if ran {
                                maintenance_reruns += 1;
                                history_verified_from = history.len().saturating_sub(1);
                            }
                            if let Some(f) = &failing {
                                f.resume();
                            }
                        }
                        if let Some((outcome, channel, context)) = fault_verdict {
                            reconcile_verdicts.push((
                                format!("{context}@op{i}"),
                                format!("{outcome:?}"),
                                channel.to_string(),
                            ));
                        }
                    }
                }
            }

            // Every third op the whole world must equal the model, and one query must
            // agree on one person.
            if i % 3 == 2 || force_session_check {
                if let Some(f) = &failing {
                    f.suspend();
                }
                crate::cost::set_label("_verify");
                if i % 3 == 2 && !sc.ablate_verify {
                    let world_match_here = match (
                        sc.world_match_only_at,
                        sc.world_match_from,
                        sc.world_match_until,
                    ) {
                        (Some(k), _, _) => i == k,
                        (None, Some(from), _) => i >= from,
                        (None, None, Some(until)) => i < until,
                        (None, None, None) => !sc.ablate_world_match,
                    };
                    if world_match_here {
                        detectors::tagged(
                            DET_WORLD,
                            i,
                            assert_world_matches(&db, &world, &format!("mid-run (op {i})")),
                        )
                        .await;
                    }
                    if let Some(name) = world.main.persons.keys().next().cloned() {
                        let qr = query_main(
                            &db,
                            MUTATION_QUERIES,
                            "get_person",
                            &mixed_params(&[("$name", &name)], &[]),
                        )
                        .await
                        .expect("mid-run read query");
                        if qr.num_rows() != 1 {
                            detectors::violation(
                                DET_MEMBERSHIP,
                                i,
                                format!(
                                    "mid-run get_person for '{name}' returned {} rows",
                                    qr.num_rows()
                                ),
                                "exactly 1 row (the model holds the person)",
                            );
                        }
                    }
                    verified += 1;
                }
                if !sc.ablate_mode_arms {
                    detectors::tagged(
                        DET_TRAVERSAL,
                        i,
                        Box::pin(assert_traversal_modes_agree(
                            &db,
                            &world,
                            std::slice::from_ref(&MAIN_BRANCH),
                            &format!("mode check (op {i})"),
                        )),
                    )
                    .await;
                }
                // Also right after maintenance. Every third check runs the catch-up.
                if !sc.ablate_sessions {
                    session_checks += 1;
                    detectors::tagged(
                        DET_SESSION,
                        i,
                        Box::pin(check_sessions(
                            &db,
                            &bystander,
                            root,
                            &storage,
                            &world,
                            &history,
                            &mut bystander_last,
                            &mut bystander_trail,
                            session_checks.is_multiple_of(3),
                            &format!("session check (op {i})"),
                        )),
                    )
                    .await;
                }
                force_session_check = false;
                if let Some(f) = &failing {
                    f.resume();
                }
            }
        }

        crate::cost::set_label("_close");

        // The closing reads get a label of their own, so that the last op's cost row
        // does not take them.
        crate::cost::set_label("_close");
        if let Some(f) = &failing {
            f.suspend();
        }
        // Convergence must also finish. A store that is consistent but deadlocked
        // passes every other oracle.
        //
        // The bound runs on the real clock. Under `start_paused` tokio advances virtual
        // time whenever the runtime is idle, and index work runs on a `lance-cpu`
        // thread tokio does not know, so a virtual timeout would pass at once while
        // that work still runs (`dst_liveness_oracle_survives_cross_thread_work`).
        tokio::time::resume();
        let lively = tokio::time::timeout(
            std::time::Duration::from_secs(120),
            Box::pin(db.ensure_indices_as(None)),
        )
        .await;
        tokio::time::pause();
        let lively = match lively {
            Ok(inner) => inner,
            Err(_elapsed) => detectors::violation(
                DET_LIVENESS,
                sc.ops,
                "LIVENESS: ensure_indices did not converge within bound".to_string(),
                "convergence completes within the 120 s real-clock bound",
            ),
        };
        if let Err(err) = lively {
            panic!("ensure_indices in-universe: {err:?}");
        }
        // The last op's commit, and the one `ensure_indices` may have made.
        Box::pin(capture_history(
            &db,
            &world.main,
            sc.keyed_edges,
            &mut history,
        ))
        .await;

        // Injected lost deletes and misdirected writes can leave objects under
        // `__recovery/` without any op failing. Record them before the final reopen;
        // the check after it holds for them too.
        let mut attributed_residue: Vec<String> = Vec::new();
        if let Some(f) = &failing {
            let ledger = f.persisted_damage_snapshot();
            if !ledger.is_empty() {
                for uri in recovery_residue(&storage, root).await {
                    if let Some(verb) = ledger.get(&uri) {
                        attributed_residue.push(format!("{verb} {}", uri.replace(root, "<root>")));
                    }
                }
            }
        }

        // A fresh read-write handle also proves durability.
        crate::cost::set_label("_audit");
        drop(db);
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::open_with_storage(root, storage.clone())
                    .await
                    .expect("final reopen"),
            ),
            SessionSettings::default(),
        );
        detectors::tagged(
            DET_WORLD,
            sc.ops,
            assert_world_matches(&db, &world, "final reopen"),
        )
        .await;
        // Reconcile makes this check only after a failure it handled, so a universe
        // could otherwise end with recovery work left over.
        let final_residue = recovery_residue(&storage, root).await;
        if !final_residue.is_empty() {
            let ledger = failing
                .as_ref()
                .map(|f| f.persisted_damage_snapshot())
                .unwrap_or_default();
            let tagged: Vec<String> = final_residue
                .iter()
                .map(|uri| match ledger.get(uri) {
                    Some(verb) => format!("{uri} (injected: {verb} — reopen did NOT heal it)"),
                    None => uri.clone(),
                })
                .collect();
            detectors::violation(
                DET_RESIDUE,
                sc.ops,
                format!("final audit: sidecar residue at quiesce: {tagged:?}"),
                "no universe ends owing recovery work (__recovery/ empty at quiesce)",
            );
        }
        detectors::tagged(
            DET_PHYSICAL,
            sc.ops,
            Box::pin(assert_physical_matches(&db, &world, "final reopen")),
        )
        .await;
        assert_collector_invariants(&db, sc.ops, false, false).await;
        detectors::tagged(
            DET_TRAVERSAL,
            sc.ops,
            Box::pin(assert_traversal_modes_agree(
                &db,
                &world,
                &world.ready_branch_names(),
                "final reopen",
            )),
        )
        .await;
        detectors::tagged(
            DET_HISTORY,
            sc.ops,
            Box::pin(assert_history_matches(
                &db,
                &history[history_verified_from..],
                "final reopen",
            )),
        )
        .await;
        // No session may end the universe stuck, so the bystander must catch up.
        detectors::tagged(
            DET_SESSION,
            sc.ops,
            Box::pin(check_sessions(
                &db,
                &bystander,
                root,
                &storage,
                &world,
                &history,
                &mut bystander_last,
                &mut bystander_trail,
                true,
                "final quiesce",
            )),
        )
        .await;
        drop(bystander);

        // Main only; the branches are not read through the read-only open.
        let ro = Session::from_defaults(
            Arc::new(
                Omnigraph::open_read_only_with_storage(root, storage)
                    .await
                    .expect("read-only reopen"),
            ),
            SessionSettings::default(),
        );
        detectors::tagged(
            DET_RO_AUDIT,
            sc.ops,
            assert_matches_model(&ro, &world.main, "read-only view"),
        )
        .await;
        drop(ro);

        let query_digest = query_main(&db, MUTATION_QUERIES, "all_persons", &Default::default())
            .await
            .expect("query-digest read must succeed on a quiesced universe")
            .to_rust_json()
            .expect("query-digest rows render as JSON")
            .to_string();

        // Within one branch only: branches share the ids of their common history.
        let mut ids: Vec<String> = Vec::new();
        for name in world.ready_branch_names() {
            let commits = db
                .list_commits(Some(name.as_str()))
                .await
                .expect("list commits");
            let branch_ids: Vec<String> =
                commits.iter().map(|c| c.graph_commit_id.clone()).collect();
            let unique: BTreeSet<&String> = branch_ids.iter().collect();
            if unique.len() != branch_ids.len() {
                detectors::violation(
                    DET_OCC,
                    sc.ops,
                    format!(
                        "OCC invariant: duplicate graph_commit_id on '{name}' \
                             ({} ids, {} unique)",
                        branch_ids.len(),
                        unique.len()
                    ),
                    "graph_commit_ids are unique within one branch's history",
                );
            }
            if name == "main" {
                ids = branch_ids;
            }
        }

        omnigraph::dst_clock::CLOCK.clear();
        omnigraph::dst_ids::IDS.clear();
        crate::lance_faults::set_active(None);
        crate::lance_faults::set_kill(None);
        // List each realm's store from below, which a write that went past the recorder
        // cannot avoid, so the census test can compare the recorded writes with what is
        // there. The faults and the kill are off by now.
        if crate::write_census::recording() {
            let adapter_keys = concrete_adapter
                .dst_list_all_keys()
                .await
                .unwrap_or_default();
            let lance_keys = crate::lance_faults::list_realm_keys(root).await;
            crate::write_census::set_final_keys(adapter_keys, lance_keys);
        }
        let lance_realm_injected = lance_faults_state
            .as_ref()
            .map(|s| s.injected())
            .unwrap_or(0);
        let lance_acks_lost = lance_faults_state
            .as_ref()
            .map(|s| s.acks_lost())
            .unwrap_or(0);
        let writes_observed = kill_state
            .as_ref()
            .map(|s| s.writes_observed())
            .unwrap_or(0);
        let crash_state_hit = kill_state.as_ref().map(|s| s.hit()).unwrap_or(false);
        let acks_lost = failing.as_ref().map(|f| f.acks_lost()).unwrap_or(0);
        let reads_corrupted = failing.as_ref().map(|f| f.reads_corrupted()).unwrap_or(0);
        let reads_truncated = failing.as_ref().map(|f| f.reads_truncated()).unwrap_or(0);
        let latent_errors = failing.as_ref().map(|f| f.latent_errors()).unwrap_or(0);
        let writes_corrupted = failing.as_ref().map(|f| f.writes_corrupted()).unwrap_or(0);
        let writes_lost = failing.as_ref().map(|f| f.writes_lost()).unwrap_or(0);
        let writes_misdirected = failing
            .as_ref()
            .map(|f| f.writes_misdirected())
            .unwrap_or(0);
        let persisted_consumed = failing
            .as_ref()
            .map(|f| f.persisted_consumed())
            .unwrap_or(0);
        let persisted_consumed_reads = failing
            .as_ref()
            .map(|f| f.persisted_consumed_reads(root))
            .unwrap_or_default();
        let stale_reads_served = failing.as_ref().map(|f| f.stale_reads_count()).unwrap_or(0);
        let stale_lists_served = failing.as_ref().map(|f| f.stale_lists_count()).unwrap_or(0);
        UniverseReport {
            end_state: world.main.person_rows(),
            edges: world.main.edge_pairs(),
            world: world.render(),
            commit_ids: ids,
            query_digest,
            crashes,
            crossed: crossed_flag.load(std::sync::atomic::Ordering::SeqCst),
            ghost_edges: world.main.ghosts.iter().cloned().collect(),
            history_commits: history[history_verified_from..]
                .iter()
                .map(|(id, _)| id.clone())
                .collect(),
            bystander_trail,
            verified,
            legal_rejections,
            engine_effects_injected,
            writes_after_engine_effect,
            lance_realm_injected,
            writes_observed,
            crash_state_hit,
            acks_lost,
            lance_acks_lost,
            schema_applies,
            writer_claims,
            writes_on_claimed,
            reopens,
            client_retries,
            maintenance_reruns,
            reads_corrupted,
            reads_truncated,
            latent_errors,
            corruption_detections,
            writes_corrupted,
            writes_lost,
            writes_misdirected,
            persisted_consumed,
            persisted_consumed_reads,
            attributed_residue,
            reconcile_verdicts,
            known_issues,
            stale_reads_served,
            stale_lists_served,
        }
    }
}

// The per-verb proofs that a universe meets this damage are in `tests/scenarios.rs`.
#[cfg(test)]
mod corruption_verb_tests {
    use super::{bit_rot_text, truncate_text};

    #[test]
    fn bit_rot_always_changes_and_respects_char_boundaries() {
        // Multi-byte text, so a change inside a code point would show.
        for text in ["{\"k\":1}", "\u{00e9}\u{00e8}\u{00ea}", "x", "##", "12345"] {
            let count = text.chars().count() as u64;
            for pos in 0..count {
                let rotted = bit_rot_text(text, pos).expect("non-empty");
                assert_ne!(rotted, text, "pos {pos} of {text:?} must change");
                assert_eq!(rotted.chars().count(), text.chars().count());
            }
        }
        assert_eq!(bit_rot_text("", 0), None);
    }

    #[test]
    fn truncate_is_a_strict_prefix() {
        for text in ["{\"k\":1}", "\u{00e9}\u{00e8}\u{00ea}", "x"] {
            let count = text.chars().count() as u64;
            for pos in 0..count {
                let cut = truncate_text(text, pos).expect("non-empty");
                assert!(cut.chars().count() < text.chars().count());
                assert!(text.starts_with(&cut));
            }
        }
        assert_eq!(truncate_text("", 3), None);
    }

    #[test]
    fn mutations_are_deterministic() {
        assert_eq!(bit_rot_text("abcdef", 3), bit_rot_text("abcdef", 3));
        assert_eq!(truncate_text("abcdef", 3), truncate_text("abcdef", 3));
    }

    #[test]
    fn put_row_admits_only_hook_actions() {
        let row = crate::store_places::store_place("storage.put").expect("put row");
        for action in row.admitted {
            assert!(
                super::FailingStorage::PUT_HOOK_ACTIONS.contains(action),
                "{}",
                action.as_str()
            );
        }
    }

    /// Drive every (place, admitted action) pair through the real hooks. A pair that
    /// the table admits and no hook applies would otherwise be a case that never
    /// delivers.
    #[tokio::test]
    async fn every_admitted_action_lands_through_its_hooks() {
        use std::sync::Arc;

        use omnigraph::storage::{ObjectStorageAdapter, StorageAdapter};

        use crate::store_places::{STORE_PLACES, StoreAction, Subject, TargetedRule};

        let root = "shared-memory://dst-admitted-actions/graph";
        for row in STORE_PLACES {
            for action in row.admitted {
                let base = Arc::new(ObjectStorageAdapter::in_memory());
                let inner: Arc<dyn StorageAdapter> = base.clone();
                let storage = super::FailingStorage::quiet(inner, root.to_string());
                for method in row.methods {
                    storage.targets().install_rule(TargetedRule::new(
                        row.place,
                        Subject::parse("**").expect("glob"),
                        1,
                        *action,
                    ));
                    let uri = format!("{root}/__recovery/{method}.json");
                    let text = format!("text-{method}");
                    let absent = format!("absent-{method}");
                    match *method {
                        "write_text" => storage.write_text(&uri, &text).await.expect("write_text"),
                        "write_bytes" => storage
                            .write_bytes(&uri, b"bytes")
                            .await
                            .expect("write_bytes"),
                        "write_text_if_absent" => assert!(
                            storage
                                .write_text_if_absent(&uri, &absent)
                                .await
                                .expect("write_text_if_absent")
                        ),
                        other => unreachable!(
                            "{} admits {} but {other} has no call here",
                            row.name,
                            action.as_str()
                        ),
                    }
                    let hits = storage.targets().clear().hits;
                    let label = format!("{} {} {method}", row.name, action.as_str());
                    assert_eq!(hits.len(), 1, "{label}");
                    assert!(hits[0].landed, "{label}");
                    assert_eq!(hits[0].action, *action, "{label}");
                    assert_eq!(hits[0].method, *method, "{label}");
                    if *action == StoreAction::Misdirect {
                        let stored = super::misdirect_uri(&uri);
                        assert!(!base.exists(&uri).await.expect("exists"), "{label}");
                        assert!(base.exists(&stored).await.expect("exists"), "{label}");
                        match *method {
                            "write_text" => assert_eq!(
                                base.read_text(&stored).await.expect("read_text"),
                                text,
                                "{label}"
                            ),
                            "write_text_if_absent" => assert_eq!(
                                base.read_text(&stored).await.expect("read_text"),
                                absent,
                                "{label}"
                            ),
                            _ => {}
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn misdirect_keeps_directory_and_extension() {
        assert_eq!(
            super::misdirect_uri("shared-memory://r/__recovery/op123.json"),
            "shared-memory://r/__recovery/dstm-op123.json"
        );
        assert_eq!(super::misdirect_uri("bare"), "dstm-bare");
    }
}

#[cfg(test)]
mod retry_tests {
    use super::{ACK_LOSS_MARKER, EdgePair, OmniError, ReconcileOutcome, RetryEffect};

    #[cfg(feature = "failpoints")]
    #[tokio::test]
    #[serial_test::serial]
    async fn branch_create_retry_preserves_registered_and_ready_branches() {
        use super::*;
        use futures::FutureExt;
        use omnigraph::seams::catalog::{BRANCH_CREATE_POST_ROW, BRANCH_CREATE_POST_TREE};

        let _scenario = omnigraph::seams::FailScenario::setup();
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("branches.omni");
        let root = root.to_str().unwrap();
        let db = Session::from_defaults(
            Arc::new(Box::pin(Omnigraph::init(root, TEST_SCHEMA)).await.unwrap()),
            SessionSettings::default(),
        );
        let faults = FailingStorage::quiet(Arc::new(ObjectStorageAdapter::local()), root.into());
        let mut world = WorldModel::default();
        for (name, window, ready) in [
            ("registered", &BRANCH_CREATE_POST_ROW, false),
            ("ready", &BRANCH_CREATE_POST_TREE, true),
        ] {
            let source = db.resolve_snapshot("main").await.unwrap();
            let create = WorldOp::BranchCreate { name: name.into() };
            {
                let _stop = window.fire_always();
                let err = Box::pin(exec_world_op(&db, &create)).await.unwrap_err();
                assert!(err.to_string().contains(window.name()), "{err}");
            }
            let before = Box::pin(Omnigraph::open_read_only(root)).await.unwrap();
            let version = before
                .graph_manifest_version_of(ReadTarget::branch("main"))
                .await
                .unwrap();
            let retry = Box::pin(retry_after_ack_loss(
                &db, &create, &world, false, &faults, 0,
            ))
            .await;
            assert!(
                matches!(retry, Err(OmniError::BranchExists { branch, live }) if branch == name && live == name)
            );

            let fresh = Box::pin(Omnigraph::open_read_only(root)).await.unwrap();
            assert_eq!(
                fresh
                    .graph_manifest_version_of(ReadTarget::branch("main"))
                    .await
                    .unwrap(),
                version
            );
            assert!(
                fresh
                    .branch_list()
                    .await
                    .unwrap()
                    .iter()
                    .any(|branch| branch == name)
            );
            let read = Box::pin(fresh.snapshot_of(ReadTarget::branch(name))).await;
            if ready {
                assert!(read.is_ok(), "{read:?}");
                assert_eq!(fresh.resolve_snapshot(name).await.unwrap(), source);
                apply_world(&mut world, &create);
            } else {
                assert!(matches!(read, Err(OmniError::BranchNotReady { .. })));
                apply_registered(&mut world, &create);
            }
        }

        // Another live branch can also cause `BranchExists`. It does not prove that the
        // lost request registered its own branch.
        let child = WorldOp::BranchCreate {
            name: "ready/child".into(),
        };
        let refused = std::panic::AssertUnwindSafe(retry_after_ack_loss(
            &db, &child, &world, false, &faults, 0,
        ))
        .catch_unwind()
        .await;
        let violation = refused
            .expect_err("a prefix collision cannot prove the original create")
            .downcast::<detectors::Violation>()
            .unwrap();
        assert_eq!(violation.detector, DET_ACK_LOSS);
    }

    #[test]
    fn retry_effect_distinguishes_pending_original_from_new_attempt() {
        let pending = |id: &str| OmniError::RecoveryRequired {
            operation_id: id.into(),
            reason: ACK_LOSS_MARKER.into(),
        };
        let original = pending("original");
        assert_eq!(
            RetryEffect::from_result(&original, &Ok(())),
            RetryEffect::Applied
        );
        assert_eq!(
            RetryEffect::from_result(&original, &Err(pending("original"))),
            RetryEffect::None
        );
        assert_eq!(
            RetryEffect::from_result(&original, &Err(pending("retry"))),
            RetryEffect::Possible
        );
        assert_eq!(
            RetryEffect::from_result(
                &original,
                &Err(OmniError::manifest_internal(ACK_LOSS_MARKER))
            ),
            RetryEffect::Possible
        );
        assert_eq!(
            RetryEffect::from_result(&original, &Err(OmniError::manifest_internal("rejected"))),
            RetryEffect::None
        );
    }

    #[test]
    fn retry_row_oracle_rejects_lost_success_and_excess_or_foreign_rows() {
        let pair = ("Alice".into(), "Charlie".into());
        for existing in [0, 1] {
            let rows: Vec<Vec<EdgePair>> = (existing..=existing + 3)
                .map(|n| vec![pair.clone(); n])
                .collect();
            for (effect, expected) in [
                (
                    RetryEffect::None,
                    [
                        Some(ReconcileOutcome::NotApplied),
                        Some(ReconcileOutcome::Applied),
                        None,
                        None,
                    ],
                ),
                (
                    RetryEffect::Possible,
                    [
                        Some(ReconcileOutcome::NotApplied),
                        Some(ReconcileOutcome::Applied),
                        Some(ReconcileOutcome::AppliedTwice),
                        None,
                    ],
                ),
                (
                    RetryEffect::Applied,
                    [
                        None,
                        Some(ReconcileOutcome::Applied),
                        Some(ReconcileOutcome::AppliedTwice),
                        None,
                    ],
                ),
            ] {
                for (actual, expected) in rows.iter().zip(expected) {
                    assert_eq!(
                        effect.edge_outcome(actual, &rows[0], &rows[1], &rows[2]),
                        expected,
                        "retry={effect:?}, actual={actual:?}"
                    );
                }
                let foreign = vec![pair.clone(), ("Bob".into(), "Diana".into())];
                assert_eq!(
                    effect.edge_outcome(&foreign, &rows[0], &rows[1], &rows[2]),
                    None
                );
            }
        }
    }

    #[test]
    fn retry_reconciliation_preserves_visible_insertions() {
        let pair: EdgePair = ("Alice".into(), "Charlie".into());
        for existing in [0, 1] {
            let rows: Vec<Vec<EdgePair>> = (existing..=existing + 2)
                .map(|n| vec![pair.clone(); n])
                .collect();
            let expected = [rows[0].as_slice(), rows[1].as_slice(), rows[2].as_slice()];
            for before in 0..=2 {
                for after in 0..=2 {
                    let result = std::panic::catch_unwind(|| {
                        RetryEffect::Possible.reconcile_edges(
                            Some(&rows[before]),
                            &rows[after],
                            expected,
                            "retry test",
                            7,
                        )
                    });
                    if after < before {
                        let panic =
                            result.expect_err("recovery must reject lost visible insertions");
                        let violation = panic
                            .downcast::<super::detectors::Violation>()
                            .expect("recovery loss must report a detector violation");
                        assert_eq!(violation.detector, super::DET_CRASH_CONTRACT);
                        assert_eq!(violation.at_op, 7);
                    } else {
                        assert_eq!(
                            result.unwrap(),
                            [
                                ReconcileOutcome::NotApplied,
                                ReconcileOutcome::Applied,
                                ReconcileOutcome::AppliedTwice
                            ][after]
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn refused_retry_preserves_the_original_visible_insertion() {
        let original = OmniError::RecoveryRequired {
            operation_id: "original".into(),
            reason: ACK_LOSS_MARKER.into(),
        };
        let refused = OmniError::RecoveryRequired {
            operation_id: "original".into(),
            reason: "pending recovery".into(),
        };
        let retry = RetryEffect::from_result(&original, &Err(refused));
        assert_eq!(retry, RetryEffect::None);
        let wop = super::WorldOp::Data {
            branch: "main".into(),
            op: super::Op::AddFriend {
                from: "Alice".into(),
                to: "Charlie".into(),
            },
        };
        let world = super::WorldModel::default();
        let pair: EdgePair = ("Alice".into(), "Charlie".into());
        let absent = vec![pair.clone()];
        let once = vec![pair.clone(), pair.clone()];
        let twice = vec![pair.clone(), pair.clone(), pair];
        let before = super::insertion_branch(&wop, &world).map(|_| once.as_slice());
        let result = std::panic::catch_unwind(|| {
            retry.reconcile_edges(
                before,
                &absent,
                [&absent, &once, &twice],
                "refused retry",
                7,
            )
        });
        let violation = result
            .expect_err("refused retry must retain the original visible insertion")
            .downcast::<super::detectors::Violation>()
            .expect("lost insertion must report a detector violation");
        assert_eq!(violation.detector, super::DET_CRASH_CONTRACT);
        assert_eq!(retry.edge_outcome(&twice, &absent, &once, &twice), None);
    }
}

#[cfg(test)]
mod history_schema_tests {
    use super::*;
    use futures::FutureExt;

    struct HistorySchemaFixture;

    impl UniverseScenario<MemoryStorage> for HistorySchemaFixture {
        type Output = ();

        async fn run(&self, resources: &mut MemoryStorage, _seed: u64) {
            let db = Session::from_defaults(
                Arc::new(
                    Omnigraph::init_with_storage(
                        &resources.root,
                        TEST_SCHEMA,
                        resources.adapter.clone(),
                        InitOptions::default(),
                    )
                    .await
                    .unwrap(),
                ),
                SessionSettings::default(),
            );
            db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
            let mut world = WorldModel::default();
            for (name, age, ver) in person_rows(&db).await {
                world.main.persons.insert(name, (age, ver));
            }
            for pair in knows_pairs(&db).await {
                world.add_edge_row("main", pair);
            }
            let mut history = Vec::new();
            capture_history(&db, &world.main, false, &mut history).await;
            db.apply_schema(&schema_with_extras(1)).await.unwrap();
            world.main.schema_extras = 1;
            capture_history(&db, &world.main, false, &mut history).await;
            assert_eq!(
                history.len(),
                2,
                "schema publication must advance recorded history"
            );
            assert_history_matches(&db, &history, "accepted schema transition").await;

            let mut wrong_epoch = history.clone();
            wrong_epoch[1].1.schema_extras = 0;
            let rejected = std::panic::AssertUnwindSafe(assert_history_matches(
                &db,
                &wrong_epoch,
                "missing schema transition",
            ))
            .catch_unwind()
            .await;
            assert!(
                rejected.is_err(),
                "a typed boundary without model evidence must fail"
            );

            db.branch_create("blocks-schema").await.unwrap();
            assert!(db.apply_schema(&schema_with_extras(2)).await.is_err());
            assert_eq!(
                schema_apply_outcome(1, 2, &db.schema_source()),
                Some(ReconcileOutcome::NotApplied),
                "equal rows cannot turn a rejected schema attempt into accepted history"
            );
            db.branch_delete("blocks-schema").await.unwrap();
            db.load_jsonl(
                r#"{"type":"Person","data":{"name":"after-schema","age":61,"ver":7}}"#,
                LoadMode::Replace,
            )
            .await
            .unwrap();
            world.main.persons.insert("after-schema".into(), (61, 7));
            capture_history(&db, &world.main, false, &mut history).await;
            assert_history_matches(&db, &history, "same-schema write after rejection").await;
            assert_eq!(schema_apply_outcome(1, 2, &schema_with_extras(3)), None);
        }
    }

    #[test]
    #[serial_test::serial]
    fn history_accepts_only_proven_schema_boundaries() {
        let environment = MemoryEnvironment::new(
            "shared-memory://dst-history-schema-boundary",
            22_940,
            UniverseProcess::Shared,
        );
        let run = crate::environment::run_universe(&environment, &HistorySchemaFixture);
        run.cleanup.unwrap().unwrap();
        run.result.unwrap().unwrap();
    }
}

#[cfg(all(test, feature = "failpoints"))]
mod collector_oracle_tests {
    use super::*;
    use futures::{FutureExt, TryStreamExt};
    use lance_io::object_store::ObjectStoreParams;
    use lance_io::object_store::ObjectStoreProvider;
    use lance_io::object_store::providers::shared_memory::SharedMemoryStoreProvider;
    use object_store::ObjectStoreExt;
    use object_store::path::Path;
    use url::Url;

    async fn objects(store: &dyn object_store::ObjectStore) -> BTreeMap<Path, bytes::Bytes> {
        let mut objects = BTreeMap::new();
        for meta in store.list(None).try_collect::<Vec<_>>().await.unwrap() {
            objects.insert(
                meta.location.clone(),
                store
                    .get(&meta.location)
                    .await
                    .unwrap()
                    .bytes()
                    .await
                    .unwrap(),
            );
        }
        objects
    }

    async fn fixture(resources: &MemoryStorage) -> (Session, WorldModel) {
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::init_with_storage(
                    &resources.root,
                    TEST_SCHEMA,
                    resources.adapter.clone(),
                    InitOptions::default(),
                )
                .await
                .unwrap(),
            ),
            SessionSettings::default(),
        );
        db.load_jsonl(TEST_DATA, LoadMode::Overwrite).await.unwrap();
        let mut world = WorldModel::default();
        for (name, age, ver) in person_rows(&db).await {
            world.main.persons.insert(name, (age, ver));
        }
        for pair in knows_pairs(&db).await {
            world.add_edge_row("main", pair);
        }
        (db, world)
    }

    struct CollectorFixture {
        saved_base: bool,
    }

    impl UniverseScenario<MemoryStorage> for CollectorFixture {
        type Output = ();

        async fn run(&self, resources: &mut MemoryStorage, _seed: u64) {
            let (db, mut world) = fixture(resources).await;
            let store = SharedMemoryStoreProvider::default()
                .new_store(
                    Url::parse(&resources.root).unwrap(),
                    &ObjectStoreParams::default(),
                )
                .await
                .unwrap()
                .inner;
            if self.saved_base {
                let head = db.resolve_snapshot("main").await.unwrap().to_string();
                let images = vec![(head, world.main.clone())];
                let snapshot = db.snapshot_of(ReadTarget::branch("main")).await.unwrap();
                let table = snapshot
                    .dataset("node:Person")
                    .unwrap()
                    .dataset_path
                    .clone();
                let pinned = snapshot
                    .open_dataset("node:Person")
                    .await
                    .unwrap()
                    .published_dataset_version();
                // The base is the manifest main pins. A table's first write also leaves
                // the effect beneath its full-text declaration, a link no commit pins.
                let initial = objects(store.as_ref()).await;
                let base_manifests: Vec<_> = initial
                    .keys()
                    .filter(|path| {
                        path.as_ref()
                            .ends_with(&format!("{table}/_versions/d{pinned}.manifest"))
                    })
                    .cloned()
                    .collect();
                assert_eq!(
                    base_manifests.len(),
                    1,
                    "fixture captures its actual Person base manifest"
                );
                let create = WorldOp::BranchCreate {
                    name: "saved-base".into(),
                };
                exec_world_op(&db, &create).await.unwrap();
                apply_world(&mut world, &create);
                for branch in ["main", "saved-base"] {
                    let op = WorldOp::Data {
                        branch: branch.into(),
                        op: Op::InsertV {
                            name: format!("new-{branch}"),
                            age: 41,
                            ver: 9,
                        },
                    };
                    exec_world_op(&db, &op).await.unwrap();
                    apply_world(&mut world, &op);
                }
                exec_op(&db, "main", &Op::Cleanup).await.unwrap();
                assert_collector_images(&db, &images, 0).await;
                store.delete(&base_manifests[0]).await.unwrap();
                drop(db);
                let fresh = Session::from_defaults(
                    Arc::new(
                        Omnigraph::open_with_storage(&resources.root, resources.adapter.clone())
                            .await
                            .unwrap(),
                    ),
                    SessionSettings::default(),
                );
                assert_world_matches(&fresh, &world, "current tips survive seeded base loss").await;
                let red = std::panic::AssertUnwindSafe(assert_collector_images(&fresh, &images, 0))
                    .catch_unwind()
                    .await;
                assert!(
                    red.is_err(),
                    "saved-base oracle must catch loss outside readable current tips"
                );
                return;
            }

            let before = objects(store.as_ref()).await;
            {
                let _fp = omnigraph::seams::catalog::MUTATION_POST_TABLE_COMMIT.fail_once_at(1);
                assert!(
                    exec_op(
                        &db,
                        "main",
                        &Op::InsertV {
                            name: "stranded".into(),
                            age: 30,
                            ver: 1,
                        }
                    )
                    .await
                    .is_err()
                );
            }
            let staged: BTreeMap<_, _> = objects(store.as_ref())
                .await
                .into_iter()
                .filter(|(path, _)| !before.contains_key(path))
                .collect();
            let staged_manifests: Vec<_> = staged
                .keys()
                .filter(|path| {
                    path.as_ref().contains("/_versions/d") && path.as_ref().ends_with(".manifest")
                })
                .cloned()
                .collect();
            assert!(
                !staged_manifests.is_empty(),
                "real interrupted write must strand a manifest"
            );
            exec_op(&db, "main", &Op::Cleanup).await.unwrap();
            assert_collector_invariants(&db, 0, true, false).await;
            for path in &staged_manifests {
                assert!(store.head(path).await.is_ok(), "live staging retained");
            }
            exec_op(
                &db,
                "main",
                &Op::InsertV {
                    name: "advanced".into(),
                    age: 31,
                    ver: 2,
                },
            )
            .await
            .unwrap();
            exec_op(&db, "main", &Op::Cleanup).await.unwrap();
            let mut removed = Vec::new();
            for (path, bytes) in &staged {
                if store.head(path).await.is_err() {
                    removed.push(path.clone());
                    store.put(path, bytes.clone().into()).await.unwrap();
                }
            }
            assert!(
                removed.iter().any(|path| path.as_ref().contains("/data/")),
                "cleanup reclaimed unique staged payload"
            );
            let report = db
                .cleanup_plan(omnigraph::db::CleanupPolicyOptions {
                    keep_versions: Some(1),
                    older_than: None,
                })
                .await
                .unwrap();
            assert!(
                report
                    .tables
                    .iter()
                    .all(|plan| plan.would_remove().is_empty()),
                "seeded leak is only dead staging"
            );
            assert!(
                report
                    .tables
                    .iter()
                    .any(|plan| !plan.dead_stagings().is_empty())
            );
            let red =
                std::panic::AssertUnwindSafe(assert_collector_invariants(&db, 0, true, false))
                    .catch_unwind()
                    .await;
            assert!(
                red.is_err(),
                "dead staging alone must redden the progress oracle"
            );
            exec_op(&db, "main", &Op::Cleanup).await.unwrap();
            assert_collector_invariants(&db, 0, true, false).await;
            for path in &removed {
                assert!(
                    store.head(path).await.is_err(),
                    "retry removes seeded leak: {path}"
                );
            }
        }
    }

    #[test]
    #[serial_test::serial]
    fn collector_oracle_rejects_dead_staging_leak_and_saved_base_loss() {
        let _scenario = omnigraph::seams::FailScenario::setup();
        for saved_base in [false, true] {
            let environment = MemoryEnvironment::new(
                format!("shared-memory://dst-collector-oracle-{saved_base}"),
                22_913,
                UniverseProcess::Shared,
            );
            let run =
                crate::environment::run_universe(&environment, &CollectorFixture { saved_base });
            run.cleanup.unwrap().unwrap();
            run.result.unwrap().unwrap();
        }
    }
}
