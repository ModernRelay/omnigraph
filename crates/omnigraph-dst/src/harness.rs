//! The universe runner.
//!
//! One universe = one seeded, single-threaded, in-memory world driving a real
//! `Omnigraph` through its production write path, checked by an edge-aware
//! differential model + referential-integrity oracle, CONTINUOUS verification
//! (exact-model equality every third op), versioned values, seeded storage
//! faults at the StorageAdapter seam (latency sleeps VIRTUAL time), a
//! read-only third audit view, and seed logging for CI reproducibility.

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
use omnigraph::storage::{ObjectStorageAdapter, StorageAdapter};

use crate::detectors::{self, Channel, Detector, ObservationSource, Oracle};
use crate::environment::{UniverseEnvironment, UniverseProcess, UniverseScenario};
use crate::fixtures::{
    MUTATION_QUERIES, TEST_DATA, TEST_SCHEMA, fixture_knows, knows_pairs, knows_pairs_bound_target,
    knows_pairs_on, knows_pairs_target, knows_pairs_target_mode, knows_rows_bound_target,
    mixed_params, mutate_on, person_jsonl, person_rows, person_rows_on, person_rows_target,
    physical_view_on, query_main, schema_with_extras,
};
use crate::memory::{MemoryEnvironment, MemoryStorage};
use crate::rand::SplitMix64;

/// Process-static debug toggles; the DST_PREDICT_LOG / DST_OP_LOG env
/// vars are also honored when set before process start.
pub mod debug_knobs {
    use std::sync::atomic::AtomicBool;
    pub static PREDICT_LOG: AtomicBool = AtomicBool::new(false);
    pub static OP_LOG: AtomicBool = AtomicBool::new(false);
}

/// Stack size for every universe-running thread (in-suite and the lane B
/// child): engine futures overflow the 2 MiB default test stack, and a
/// dedicated big thread is the systemic fix — spawn sites use this
/// constant instead of re-minting the number.
pub const UNIVERSE_STACK_BYTES: usize = 16 * 1024 * 1024;

/// Reset every process-global fault/schedule slot a PREVIOUS universe
/// could have leaked. Runs at the TOP of every universe runner: the
/// end-of-universe clears sit after the judged block and are skipped
/// when a violation panics, and libtest continues past a failed
/// `#[serial]` test — so without this, a panicked faulty universe arms
/// the next universe's realm (weather/kill into a concurrent race, an
/// arbiter into a sequential universe, a bytes canary into anything).
/// ALSO runs at `run_universe_caught`'s exit (both outcomes): the
/// start-side clear only protects the next UNIVERSE, and a manual
/// (non-universe) test following a panicked faulty universe would
/// otherwise inherit its armed weather.
pub(crate) fn clear_process_slots() {
    crate::lance_faults::set_active(None);
    crate::lance_faults::set_kill(None);
    crate::lance_faults::set_seam_scheduler(None);
    crate::lance_faults::set_bytes_canary(None);
    omnigraph::storage::STORAGE.clear();
}

/// The plain (unpaused, unseeded) current-thread tokio runtime used by
/// lane B parents and the dst_child binary — real time, enable_time only.
/// The in-suite seeded/paused builders stay per-site: their extra knobs
/// (`start_paused`, `rng_seed`, `build_local`) are scenario-specific.
pub fn plain_current_thread_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("current-thread tokio runtime")
}

// --------------------------------------------- detector tags --
// One const per firing site family: recorded violations carry these by
// construction (a red without a detector does not exist — guard 2 in `detectors.rs`). The
// census golden file (`detector_census.txt`) is generated from the same
// enums; sources here must match the oracle's census row.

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
/// The load alphabet — names the replacement loads write. Distinct from
/// the mutation alphabets so load/mutation interference stays diagnosable in
/// op logs.
const LOAD_NAMES: [&str; 4] = ["l0", "l1", "l2", "l3"];
/// HOSTILE-ALPHABET lever — valid but nasty keys.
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
/// Latent sector errors: honest like `FAULT_MARKER`, but LOCATION-indexed
/// and PERSISTENT (semantics on `FaultPlan::latent_read_pct`).
pub(crate) const LATENT_MARKER: &str = "latent sector error (dst)";

// ---------------------------------------------------------------- scenario --

/// Seeded storage-fault plan: each write-class storage call rolls the plan's
/// own SplitMix64 stream — `error_pct` of them fail with a marked error,
/// `latency_pct` sleep 1..=max_latency_ms of VIRTUAL time first.
#[derive(Clone, Debug)]
pub struct FaultPlan {
    pub seed: u64,
    pub error_pct: u64,
    /// Seeded failures at current engine pre-publication effect boundaries.
    /// Unlike Lance IO weather, selection follows the sequential workload,
    /// not internal call order, so these universes retain strict replay.
    /// Requires failpoints and a serialized `FailScenario`; zero leaves
    /// the existing schedule unchanged.
    pub engine_effect_error_pct: u64,
    /// Slatedb-derived doctrine (probe/list failpoints): faults on READ-class
    /// calls too — reads and listings (`read_fault` call sites) — one seam knob instead of
    /// per-point instrumentation.
    pub read_error_pct: u64,
    pub latency_pct: u64,
    pub max_latency_ms: u64,
    /// also storm the LANCE realm (table IO through the
    /// interposed provider). Opt-in: lance-realm universes sit outside the
    /// replay envelope (the REPLAY-ENVELOPE NOTE on `UniverseReport`).
    /// Oracles hold either way; adapter-realm-only plans stay fully
    /// replayable.
    pub lance_realm: bool,
    /// ack-loss: this % of SUCCESSFUL write-class calls have
    /// their acknowledgement lost — the effect is DURABLE (delegation
    /// happened), but the caller receives a marked error. The inverse of
    /// `error_pct`'s clean loss. Pressure-tests retry idempotency (see
    /// `client_retry` and the CAS note on `write_text_if_match`). Both
    /// realms: the adapter realm always; the Lance realm too when
    /// `lance_realm` is on — put/copy/per-item delete, which includes the
    /// `__manifest` dataset's commit puts, the graph-publication door
    /// (RFC 0067). Rolls draw from the plan's rng stream ONLY when this
    /// knob is nonzero (the Lance hook draws from its own self-synchronized
    /// counter namespace), so zero-knob plans keep their exact pre-existing
    /// draw sequences (pinned tests unchanged).
    pub ack_loss_pct: u64,
    /// CLIENT RETRY: when a workload op fails with a lost
    /// acknowledgement, the harness plays the real client's move and
    /// retries the SAME op once. The retry runs against the client's own
    /// (usually durable) success — upserts must converge, a re-merge is
    /// an empty-delta merge. The retry's error surface is held to
    /// `is_legal_rejection` STRICTLY: any novel
    /// retry-after-own-success error shape is a first-contact verdict, not
    /// a tolerated blur. Reconcile accounts for both attempts; unkeyed
    /// edge inserts can apply twice.
    pub client_retry: bool,
    /// CORRUPTION AXIS (read tier) — READ-TIME BIT ROT: this % of successful
    /// content-read calls (adapter realm) return MUTATED text — the store
    /// lies, no error anywhere. Read-path-only by design: stored bytes stay
    /// true, so oracle suspension keeps every judged read clean and
    /// the model needs no damage ledger yet (persisted verbs carry the damage ledger below).
    /// The engine's response is judged detected-or-harmless: an op failure
    /// whose reads crossed the damage ledger is an ATTRIBUTED DETECTION
    /// (legal, recorded in `UniverseReport.corruption_detections` for
    /// typed-vs-raw triage); silent model divergence is a violation. Same
    /// draw discipline as `ack_loss_pct`.
    pub corrupt_read_pct: u64,
    /// CORRUPTION AXIS (read tier) — TRUNCATED READS: this % of successful
    /// content-read calls return a strict prefix (a partial read presented
    /// as complete). Same draw discipline and judgment as bit rot.
    pub truncate_read_pct: u64,
    /// CORRUPTION AXIS (read tier) — LATENT SECTOR ERRORS: this % of content-read
    /// calls permanently POISON their URI — that read and every later read
    /// of the same URI fail with `LATENT_MARKER` while faults are active.
    /// Honest-but-located: an error the caller sees, but persistent and
    /// location-indexed, so retrying cannot outrun it. Same draw discipline.
    pub latent_read_pct: u64,
    /// CORRUPTION AXIS (persisted tier) — WRITE-TIME CORRUPTION: this % of content
    /// writes store MUTATED text (digit-aware bit rot on the payload,
    /// pre-delegation). PERSISTED damage: every later reader — including
    /// fault-suspended recovery reads, which the call-path gates cannot
    /// protect — receives the same wrong bytes. A write census measured:
    /// a standard universe's adapter-realm content writes are exactly the
    /// `__recovery/` sidecars, so this verb IS sidecar weather. Same
    /// draws-only-when-nonzero discipline as every read-tier knob.
    pub corrupt_write_pct: u64,
    /// CORRUPTION AXIS (persisted tier) — LOST WRITES: this % of eligible write-class
    /// calls are silently dropped — the decorator returns SUCCESS without
    /// delegating (success reported, effect absent: the exact inverse of
    /// `ack_loss_pct`, the claim channel's claimed-but-invisible /
    /// Lost Write phenomenon). Applies to write_text / write_text_if_absent
    /// / rename_text / delete / delete_prefix; the CAS
    /// (`write_text_if_match`) is EXCLUDED — losing it would require
    /// fabricating a version token, a consistency lie that belongs with
    /// the staleness axis. A lost write never reaches the store, so it is NOT
    /// counted by the kill enumerator (count-landed-writes-only). A lost
    /// DELETE plants sidecar residue — judged by the attributed-residue
    /// reopen-heal assert at the final audit, not excused.
    pub lose_write_pct: u64,
    /// CORRUPTION AXIS (persisted tier) — MISDIRECTED WRITES: this % of content writes
    /// land at the WRONG key — same directory, filename prefixed
    /// `dstm-` (extension preserved) — so the intended object is missing
    /// AND a foreign object appears in the same keyspace (a sidecar
    /// listing will SEE it — filename-robustness probe for recovery).
    /// write_text / write_text_if_absent only in v1.
    pub misdirect_write_pct: u64,
    /// BOUNDED STALENESS on content reads: this % of eligible
    /// reads (read_text / read_text_if_exists(_bounded) / exists /
    /// read_text_versioned) serve the key's state AS OF an earlier store
    /// tick (lag drawn 1..=max_lag_ticks) instead of the head. The store
    /// LIES about recency, never about content: values are true old values
    /// (`read_text_versioned` serves the pair-consistent old (content,
    /// token) — see the method). A stale read may RESURRECT a deleted key
    /// (zombie read) or serve absence for a young key. Keys with no
    /// recorded history at the as-of tick serve fresh (pre-armed world
    /// unknown). The CAS itself and all writes stay STRICT at head (the
    /// real providers' contract). Models: a cache layer, replicated
    /// deployments (S3 CRR, multisite secondaries), weak S3-compatible
    /// dialects. Draws only when nonzero.
    pub stale_read_pct: u64,
    /// BOUNDED STALENESS on listings: this % of
    /// list_dir(_bounded) calls serve membership AS OF an earlier tick —
    /// keys deleted since then still listed (zombie listings), keys created
    /// since then absent. One lag draw per call (the whole listing is an
    /// internally consistent old world; different calls may disagree — the
    /// load-balanced-frontend shape). Same draw discipline.
    pub stale_list_pct: u64,
    /// the staleness bound: max ticks of lag a stale serving
    /// may carry (a tick = one landed write-class call). Bounded staleness
    /// is a DECLARED modeling choice: the oracle always knows what the
    /// store converges to; "correct up to lag k" is the checked claim.
    pub max_lag_ticks: u64,
}

/// Zero-fault plan — identical to `FaultPlan::none()`, exposed so tests can
/// spell partial plans as `FaultPlan { seed, corrupt_read_pct: 8, ..Default::default() }`
/// without chasing every new knob.
impl Default for FaultPlan {
    fn default() -> Self {
        Self::none()
    }
}

impl FaultPlan {
    /// All-zero plan: used when the crash-state enumeration needs the
    /// storage wrapper installed but no fault weather was requested.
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

/// The ALICE-style crash-state enumerator's switch (mechanism:
/// kill-at-kth-write). One counter counts durable write-class storage calls
/// across BOTH realms (adapter + Lance); at write #k the switch turns DEAD —
/// the k-th write is LOST and every later storage call in either realm fails
/// — until the harness revives it for recovery (the process-restart analog).
/// Counting shares the fault gates: armed after init/fixtures, suspended
/// during oracle checks and reconcile, so recovery's own writes are not kill
/// candidates in v1 (the `recovery_crash` double fault covers that axis).
/// `k = usize::MAX` never fires: the count-only probe that learns a
/// workload's total write count W.
#[derive(Debug)]
pub struct KillState {
    k: usize,
    /// LANE B whitebox: COMPLETION-CUT mode. The counter counts
    /// SUCCESSFUL DURABLE COMPLETIONS — that count is the completion-cut
    /// coordinate N used everywhere in lane B (attempts, precondition
    /// misses, and backend errors never count). At completion #c the
    /// state fsyncs a barrier line and PARKS the thread: the write is
    /// durable, the engine never hears the return, nothing else is in
    /// flight (single-threaded child, awaited calls). The PARENT then
    /// delivers the real SIGKILL to the frozen child. c = 0 parks before
    /// the first mutating call is forwarded. Only ever true in the
    /// dst_child binary, never in-suite.
    real: bool,
    writes: std::sync::atomic::AtomicUsize,
    completions: std::sync::atomic::AtomicUsize,
    /// Mutating calls currently between admission and return, both
    /// realms. The completion-cut barrier asserts this is exactly 1
    /// (the parked call itself): the zero-in-flight claim is CHECKED at
    /// every cut, not argued from single-threadedness (Lance pools and
    /// spawn_blocking threads exist even under a current_thread runtime).
    in_flight: std::sync::atomic::AtomicUsize,
    /// Where the barrier line is appended (the child's op log). Set by
    /// the rig in real mode; the fsync makes the line SIGKILL-proof.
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

    /// LANE B whitebox: a kill state that cuts at durable completion #c
    /// via barrier-and-park (see the `real` field doc).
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

    /// Real mode: where to append the barrier line.
    pub(crate) fn set_barrier_path(&self, path: &str) {
        *self.barrier_path.lock().unwrap() = Some(path.to_string());
    }

    /// Freeze at the cut: write the barrier evidence, then park forever;
    /// the parent's SIGKILL is the only exit (the loop re-parks on
    /// spurious wakeups). Line durability rationale: `oplog` module doc.
    /// The line is appended via a second O_APPEND handle on the op-log
    /// file; safe because this function diverges on a single-threaded
    /// child, so the main handle (non-append, own offset) never writes
    /// afterward. Unlike `oplog::emit`, a failed barrier write here parks
    /// silently and surfaces as the parent's watchdog panic — a panic in
    /// the parked child would exit it and forge a non-barrier death.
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
            // ONE write syscall for the whole line (oplog's contract):
            // per-fragment writes would let the polling parent observe a
            // torn prefix, kill, and strand an unparseable barrier line.
            let line = format!("{}\n", crate::oplog::barrier_line(c, op, uri, in_flight));
            let _ = f.write_all(line.as_bytes());
            let _ = f.sync_data();
        }
        loop {
            std::thread::park();
        }
    }

    /// RAII admission gauge for one mutating call (see `in_flight`).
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

    /// Whether the counter is currently armed (enabled and not suspended)
    /// — the workload window. Read by the write census to tag rows.
    pub(crate) fn counting(&self) -> bool {
        self.enabled.load(std::sync::atomic::Ordering::SeqCst)
            && !self.suspended.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Modeled process-restart analog: storage answers again, and the
    /// enumerator is done for this universe (one death per universe, like
    /// crash windows). Same process, same caches — lane B's real death
    /// has no revive; its recovery runs in a fresh process.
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

    /// Count a durable write that is actually REACHING the store — call
    /// AFTER any fault roll (ordering rationale on `write_fault`).
    /// `Ok` = the write may proceed; `Err` = the write is LOST (death fires
    /// here, or the process is already dead).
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
            // Completion-cut mode: attempts never kill. The one attempt-side
            // duty is c = 0 — block before forwarding the FIRST mutating
            // call: park at the first attempt, before delegation.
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

    /// COMPLETION ordinal (real mode only): count a SUCCESSFUL durable
    /// completion — called AFTER the inner store confirmed the write. At
    /// completion #c: barrier-and-park (the write is durable; the return
    /// never reaches the engine). Errors never get here, so N counts
    /// successful durable completions by construction. Lane A's modeled
    /// enumeration is attempt-based (`on_write`); TODO(#527): migrate it
    /// to completion ordinals plus a lane A/B agreement check (a v2
    /// tracking issue renumbers this marker).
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

    /// Successful durable completions counted so far (the completion-cut
    /// coordinate N — see the `real` field doc).
    pub(crate) fn completions_observed(&self) -> usize {
        self.completions.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Post-mortem refusal, any call class — a dead process performs nothing.
    /// Checked FIRST on every call (before fault rolls and counting).
    pub(crate) fn refuse_if_dead(&self, op: &str, uri: &str) -> Result<(), String> {
        if self.dead() {
            return Err(format!("{KILL_MARKER}: post-mortem {op} {uri}"));
        }
        Ok(())
    }
}

/// Held for the duration of one mutating call; drop = the call returned
/// (either way). See `KillState::in_flight`.
pub(crate) struct InFlightWrite(Arc<KillState>);

impl Drop for InFlightWrite {
    fn drop(&mut self) {
        self.0
            .in_flight
            .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// LANE B rig — the dst_child binary's composition of an optional
/// completion-cut kill and optional fault weather over the base adapter,
/// exposing the shared `KillState` and weather state for the Lance realm
/// (`lance_faults::set_kill` / `set_active` + `install_file`). One
/// counter, both realms; arming discipline on [`RealKillRig::arm`].
/// There is deliberately no disarm/revive dual: the rig lives in a child
/// whose only exit is SIGKILL or process exit — the process boundary IS
/// the disarm (unlike the modeled lane's `revive_and_disarm`).
pub struct RealKillRig {
    failing: Arc<FailingStorage>,
    kill: Option<Arc<KillState>>,
    lance_weather: Option<Arc<crate::lance_faults::LanceFaultState>>,
}

impl RealKillRig {
    /// Weather + optional whitebox kill: transient faults compose with
    /// real death — a mid-op storage error followed (or not) by SIGKILL.
    /// Lane B weather stays in the CLEAN classes (errors/latency); the
    /// honesty-axis and corruption knobs remain lane A's, because the
    /// replay judge's `err`-must-not-apply reading is strict and ack
    /// loss would legitimately break it.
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

    /// The wrapped adapter the child hands to `init_with_storage`.
    pub fn storage(&self) -> Arc<dyn StorageAdapter> {
        self.failing.clone()
    }

    /// The kill state for `lance_faults::set_kill` (Lance realm counting).
    pub fn kill_state(&self) -> Option<Arc<KillState>> {
        self.kill.clone()
    }

    /// The Lance-realm weather state for `lance_faults::set_active`.
    pub fn lance_weather(&self) -> Option<Arc<crate::lance_faults::LanceFaultState>> {
        self.lance_weather.clone()
    }

    /// Arm counting and weather. The one home of the arming discipline:
    /// workload children arm after init+fixtures (the lane A gate); the
    /// recover-mode child arms BEFORE its open, so recovery's own writes
    /// become kill candidates (the real `recovery_crash` cell).
    pub fn arm(&self) {
        self.failing.enable();
    }

    /// Successful durable completions counted so far: the completion-cut
    /// coordinate N (the probe logs it as the `N ` op-log line).
    pub fn completions_observed(&self) -> usize {
        self.kill
            .as_ref()
            .map(|k| k.completions_observed())
            .unwrap_or(0)
    }

    /// Real mode: where the barrier line is appended (the child's op log).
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
    /// Deterministic crash: before op `.0`, schedule a crash at failpoint
    /// `.1` ("return").
    pub crash_at: Option<(usize, &'static str)>,
    /// TARGETED SCHEDULING: schedule the crash at failpoint
    /// `.0` on the `.1`-th sampled op whose KIND matches the window's family
    /// (`window_matches`), instead of a blind fixed index — merge windows get
    /// hit by actual merges. At most one targeted attempt per universe,
    /// in addition to any setup crash; the trigger is a pure function of
    /// the seeded op stream.
    pub crash_on_match: Option<(&'static str, usize)>,
    /// SETUP CRASH: skip `.1` matching ops, then attempt failpoint `.0`
    /// before `crash_on_match`. Successful, legally rejected and deferred
    /// attempts leave setup pending until a recorded crash. A window whose
    /// precondition is an earlier crash's aftermath takes its setup from
    /// [`setup_crash_for`]. The target starts matching on the following op,
    /// so its skip counts ops that can see the aftermath; `probe_only`
    /// leaves the setup as a real crash attempt.
    pub setup_crash: Option<(&'static str, usize)>,
    /// CROSSING PROBE: with `crash_on_match` set, install a
    /// RECORD-ONLY callback instead of an injected failure — the op executes
    /// normally and `UniverseReport.crossed` says whether execution actually
    /// walked through the window. The hunt uses this to tell
    /// "scheduled-but-never-reached" apart from "crossed-but-ABSORBED":
    /// windows whose injected error the engine heals transparently (the
    /// branch post_native ambiguity classifiers) are
    /// invisible to the `crashes > 0` signal yet fully exercised.
    pub probe_only: bool,
    /// Storage-fault plan for the whole universe (None = clean storage).
    pub faults: Option<FaultPlan>,
    /// DOUBLE-FAULT lever: schedule this failpoint DURING the post-crash
    /// recovery sweep (the reopen), one time, then let a second reopen
    /// finish clean. Tests "does recovery recover from its own death?".
    pub recovery_crash: Option<&'static str>,
    /// HOSTILE-ALPHABET lever: draw workload names from a hostile alphabet (unicode, long,
    /// keyword-like, whitespace) instead of the clean w0..w7 set.
    pub hostile: bool,
    /// widened workload: adds schema-evolution, mid-life bulk
    /// load (replace/append/fork-from-base), and refresh/sync ops to the
    /// sampler (die 12 → 16). Gated so every pre-existing pinned seed keeps
    /// its exact op stream.
    pub wide: bool,
    /// schema-op workload: adds one die face emitting
    /// `SchemaAddProperty` (a monotone additive apply on main, bounded by
    /// `MAX_SCHEMA_EXTRAS`), the randomized requalification the roll-12
    /// quarantine deferred. Gated like `wide` so every pre-existing pinned
    /// seed keeps its exact op stream; composes with either die.
    pub schema_ops: bool,
    /// writer-claim workload: one more die face emitting `WriterClaim` on a
    /// uniformly sampled live branch, gated like `schema_ops` so no pinned
    /// seed moves. Refused together with faults or a scheduled crash. The
    /// process's holders outlive a universe, so each universe with this face
    /// takes a root no earlier one in the process claimed on.
    pub writer_claims: bool,
    /// LIVENESS mode: judge every failed op's aftermath on the SAME live
    /// handle instead of reopening — the whole universe runs on one handle,
    /// like a real client under a fault storm, and the report's `reopens`
    /// stays zero. Incompatible with the crash knobs (`crash_at`,
    /// `setup_crash`, `crash_on_match`, `die_at_write`, `recovery_crash`): a dead process
    /// has no handle to keep.
    pub keep_handle: bool,
    /// Kill-at-kth-write: die at durable write #k (1-based). `usize::MAX`
    /// = count-only probe (learns W, never dies). Mechanism: `KillState`.
    pub die_at_write: Option<usize>,
    /// MILESTONE-CONSTRAINED REACH: build the precondition state
    /// this window needs by WEAVING its milestone ops into the seeded stream
    /// (positions and parameters still seeded). One
    /// seeded universe reaches the window by construction instead of by
    /// luck. `None` = ordinary sampling.
    pub reach_target: Option<&'static str>,
    /// PERSISTENT crossing probe: a record-only
    /// callback on this window held for the WHOLE universe (workload ops,
    /// reconcile recoveries, final audit), feeding `UniverseReport.crossed`.
    /// Unlike `probe_only` (which scopes the probe to the single matched op
    /// for the hunt's per-op attribution), this answers the census question
    /// "did ANY execution in this universe walk the line" — and it composes
    /// with a real `setup_crash`, which can strand unpublished staging for
    /// cleanup. Cleanup workloads obtain unused forks through ordinary
    /// branch deletion.
    pub probe_window: Option<&'static str>,
    /// SENSITIVITY KNOB (test-only red proof): force
    /// the maintenance-obligation RERUN to fail through a real engine
    /// failpoint, proving the idempotent-convergence oracle can go red.
    /// Never set outside the sensitivity test.
    pub fail_maintenance_rerun: bool,
    /// READER-ABLATION knobs (reborn-branch cache-poison triage), default off
    /// (all read machinery runs). Ablation localized the read-corruption class's trigger to the
    /// harness's between-op read traffic: a faithful op-level hand replay
    /// PASSES while the seeded universe FAILS, so one of the readers arms
    /// the trigger. Each knob removes exactly one reader so the ablation
    /// matrix (`dst_reborn_branch_cache_poison_reader_ablation`) can name it. TRIAGE-ONLY:
    /// pins never set these — ablated universes waive the corresponding
    /// oracles.
    /// Skip the per-op history snapshot capture (reads).
    /// NOTE: the session oracle's legality set shrinks to current-state
    /// when history is empty — interpret session reds in this cell with
    /// that in mind.
    pub ablate_history: bool,
    /// Skip the mid-run session checks (fresh read-only
    /// opens plus bystander reads). The bystander handle itself still opens once at
    /// setup.
    pub ablate_sessions: bool,
    /// Skip the mid-run three-arm traversal differential (the
    /// forced-indexed / forced-CSR / bound arms — incl. the documented
    /// graph-index cache warming).
    pub ablate_mode_arms: bool,
    /// Skip the every-3rd-op whole-world verification + membership query
    /// (the continuous-verification traversals).
    pub ablate_verify: bool,
    /// Finer split of `ablate_verify` (the matrix named verify as the
    /// arming reader): skip ONLY the whole-world model compare (the
    /// every-branch traversals) while keeping the main-only membership
    /// query — a green here pins the arming read to the BRANCH traversal.
    pub ablate_world_match: bool,
    /// Positional pin: run the whole-world compare at EXACTLY this op
    /// index and nowhere else (overrides the cadence; `ablate_world_match`
    /// ignored when set). A red with a single position = the arming is one
    /// read of one specific state — the minimal repro's coordinates.
    /// (Measured 2026-08-14: GREEN at 26 and at 2 on seed 10177 — one
    /// read never arms it; the trigger needs ACCUMULATED reads.)
    pub world_match_only_at: Option<usize>,
    /// Dose-response: world-match at the normal cadence but only for ops
    /// at or after this index (None = from the start). Walking this down
    /// from the victim op bounds HOW MANY accumulated reads the trigger
    /// needs. (Measured 2026-08-14: from-14 still GREEN on both faces
    /// while the full cadence is RED — the arming reads are EARLY,
    /// before op 14.)
    pub world_match_from: Option<usize>,
    /// The bracket's other jaw: world-match at the normal cadence but only
    /// for ops < this index. Early-only RED + late-only GREEN = the
    /// arming reads are entirely in the FIRST LIFE's window.
    pub world_match_until: Option<usize>,
}

/// the milestone steps a window's family needs before its op
/// can execute through the target line. Each step forces one op (with
/// seeded parameters) into the stream; the sampler emits pending steps at
/// seeded positions and force-drains any remainder near the loop end, so
/// the precondition is GUARANTEED while the surrounding life stays random.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Milestone {
    /// Ensure the milestone branch exists (create from main).
    EnsureBranch,
    /// Put divergent data on the milestone branch (an insert).
    DataOnBranch,
    /// Merge the milestone branch into main (the branch_merge families).
    MergeBranch,
    /// Delete the milestone branch (the branch_delete families).
    DeleteBranch,
    /// A load-fork op (the fork/load-fork families).
    ForkLoad,
    /// A plain mutation on main (mutation/publish/classify families).
    MutateMain,
    /// Delete a base-fixture person on main (delete-shaped windows).
    DeleteFixtureOnMain,
    /// Delete a base-fixture person on the milestone branch — puts a DELETE
    /// in the branch's merge delta (the rewrite-with-deletes merge route).
    DeleteFixtureOnBranch,
    /// `ensure_indices` on main.
    EnsureIndicesMain,
    /// `cleanup` on main (branch-snapshot resolution / fork reconciliation /
    /// table GC run against whatever state earlier milestones built).
    CleanupMain,
}

const MILESTONE_BRANCH: &str = "mstone";

/// Return the setup milestones that reach a target failpoint window.
fn milestone_steps(window: &str) -> Vec<Milestone> {
    use Milestone::*;
    // Window-specific recipes (2026-08-12).
    match window {
        // Delete-shaped mutation window: guarantee a DeletePerson exists.
        "mutation.delete_node_pre_primary_delete" => {
            return vec![MutateMain, DeleteFixtureOnMain];
        }
        "classify.fresh_read" | "cleanup.reconcile_fork" => {
            return vec![EnsureBranch, DataOnBranch, DeleteBranch, CleanupMain];
        }
        // Merge whose delta carries a DELETE — the rewrite-with-deletes
        // route. The MutateMain runs BEFORE the branch is cut so the branch
        // base holds an edge-free person the branch can delete without the
        // merge becoming predicted-conflict.
        "branch_merge.rewrite_after_delete_pre_confirm" => {
            return vec![
                MutateMain,
                EnsureBranch,
                DataOnBranch,
                DeleteFixtureOnBranch,
                MergeBranch,
            ];
        }
        // Diverge main after the branch insert so this reaches the general
        // rewrite publisher, whose insert commit precedes the update phase.
        // The hook also fires when that phase has no update payload. A merge
        // into an unchanged main only switches pins, so the rewrite is also
        // the route that stages a table effect.
        "branch_merge.rewrite_after_insert_pre_update" | "branch_merge.post_table_effect" => {
            return vec![EnsureBranch, DataOnBranch, MutateMain, MergeBranch];
        }
        // cleanup with state to work on: a live branch fork.
        "cleanup.resolve_branch_snapshot" => {
            return vec![EnsureBranch, DataOnBranch, CleanupMain];
        }
        "cleanup.table_gc" | "cleanup.pre_gates" => {
            return vec![MutateMain, DeleteFixtureOnMain, CleanupMain];
        }
        // A dead staging for cleanup to reclaim: `setup_crash_for`'s crash
        // stops the index build after its first table effect, stranding a
        // detached commit whose witness records main's head; the second
        // insert moves that head on, so the next cleanup judges the staging
        // dead and deletes its files before its manifest.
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
        "load" => vec![DataOnBranch], // LoadReplace/Append on main
        "mutation" | "graph_publish" | "publish" | "classify" => vec![MutateMain],
        // Index maintenance builds only missing indexes, and so does an
        // Optimize; the sampler holds Optimize back while a recipe still
        // owes its index build, so an EnsureIndices is the first index build
        // and has the fixture's unbuilt indexes to build.
        "ensure_indices" => vec![MutateMain, EnsureIndicesMain],
        "cleanup" => vec![MutateMain, CleanupMain],
        "optimize" => vec![MutateMain],
        _ => Vec::new(),
    }
}

/// The setup crash a window needs (`Scenario::setup_crash`), shared by the
/// reach census, the hunt and the fleet. The setup window must be crossed
/// only once its aftermath exists, since a recorded setup crash arms the
/// target.
/// - the window before the dead stagings' manifests: an index build crashed
///   after its first table effect leaves the unpublished staging that the
///   window's recipe then makes dead and reclaims. Its pre-manifest window
///   would not do: an index build with nothing to build crosses that too.
pub fn setup_crash_for(window: &str) -> Option<(&'static str, usize)> {
    match window {
        "cleanup.sweep_pre_dead_manifest_delete" => Some(("ensure_indices.post_table_effect", 0)),
        _ => None,
    }
}

/// The windows no seeded universe can cross, each with its reason. The
/// reach census fails, naming the window, when another window stays dark or
/// a listed one crosses; the hunt and the fleet do not schedule these.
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
        "branch_merge.between_delete_chunks",
        "needs a merge that deletes more than one chunk of rows",
    ),
    (
        "classify.fresh_read",
        "crossed only for a table with native fork trees, a table fork from before format v11",
    ),
    (
        "cleanup.resolve_branch_snapshot",
        "crossed only for a table with native fork trees, a table fork from before format v11",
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
    (
        "branch_create.post_native",
        "the ref protocol this seam guarded is gone (RFC 2026-11-19)",
    ),
    (
        "branch_delete.post_native",
        "the ref protocol this seam guarded is gone (RFC 2026-11-19)",
    ),
    (
        "branch_delete.post_archive",
        "the ref protocol this seam guarded is gone (RFC 2026-11-19)",
    ),
];

/// Why `window` is in [`REACH_EXPECTED_DARK`], if it is.
pub fn expected_dark_reason(window: &str) -> Option<&'static str> {
    REACH_EXPECTED_DARK
        .iter()
        .find(|(dark, _)| *dark == window)
        .map(|(_, reason)| *reason)
}

/// Emit the next pending milestone op if it is due (seeded coin, or forced
/// when the remaining op budget is tight), else `None` to fall through to
/// ordinary sampling. `progress` is advanced as steps are emitted.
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
    // Force when the budget would not otherwise fit the remaining steps
    // (leave one slot for the target op itself); else a seeded coin.
    let due = ops_left <= remaining + 1 || rng.below(2) == 0;
    if !due {
        return None;
    }
    let step = steps[*progress];
    let wop = match step {
        Milestone::EnsureBranch => {
            if world.branches.contains_key(MILESTONE_BRANCH) {
                *progress += 1; // already satisfied — advance, no op this tick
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
                // Every recipe puts EnsureBranch before MergeBranch, so an
                // absent slot here means deleted (or create ruled NotApplied)
                // — and BRANCH_POOL never recreates the milestone branch, so
                // the merge is permanently unreachable. Advance, don't stall.
                *progress += 1;
                return None;
            };
            if slot.merged {
                // Merge-and-close ([`BranchSlot::merged`]): a sampler-emitted
                // merge already consumed this branch — a SECOND merge is the
                // shape the model declares unpredictable, and the sampler's
                // own filter refuses it. Satisfied — advance, no op this tick.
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
        Milestone::DeleteFixtureOnMain => {
            // Prefer a base-fixture person; fall back to any survivor. If
            // main is empty (hostile filler), skip the step honestly.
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
            // A delete of a row COMMON to base and branch puts a delete in
            // the merge delta (the rewrite-with-deletes route). Prefer an
            // EDGE-FREE common row: deleting a person with live edges makes
            // the eventual merge predicted-conflict (referential repair),
            // which legally rejects before the rewrite route runs. Wait for
            // the branch; skip if no common row survives.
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

/// (branch, persons, edges) triples, main first then branches in name order —
/// the whole observable store.
pub type WorldState = Vec<(String, Vec<(String, i64, i64)>, Vec<(String, String)>)>;

/// Everything observable about a finished universe; same-seed universes must
/// produce EQUAL reports.
///
/// REPLAY-ENVELOPE NOTE (2026-08-12): universes with `FaultPlan.lance_realm`
/// are NOT replay-compared at all — Lance's jittered retry backoff
/// (`lance-core utils/backoff.rs:65` draws `rand::rng()`) plus the entropy
/// shim's cross-thread draw-order limit can flip retry OUTCOMES between
/// same-seed runs (per-universe `entropy::arm` + `ThreadRng::reseed` and
/// self-synchronizing fault decisions shrank but did not close it). Full
/// report equality is the contract for every other universe class and
/// restores for lance-realm ones when the upstream Lance deterministic-mode
/// PR lands.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UniverseReport {
    pub end_state: Vec<(String, i64, i64)>,
    pub edges: Vec<(String, String)>,
    /// The full world (main + surviving branches).
    pub world: WorldState,
    pub commit_ids: Vec<String>,
    /// Raw JSON of a full compiler→DataFusion read, ROW ORDER INCLUDED.
    pub query_digest: String,
    pub crashes: usize,
    /// Crossing probe (`Scenario::probe_only`): execution walked through the
    /// scheduled window at least once.
    pub crossed: bool,
    /// main's physical-vs-logical edge delta at universe end — EMPTY by
    /// construction since the #474 fix (self-loops are ordinary visible
    /// edges); the oracle pins it at zero, so a nonempty value is a
    /// regression to stored-but-traversal-hidden rows.
    pub ghost_edges: Vec<(String, String)>,
    /// main's recorded commit history (every head advance during
    /// the universe) — the commits the history oracle re-read and
    /// verified against the model's memory of each moment (the slice at or
    /// after the retention horizon).
    pub history_commits: Vec<String>,
    /// the bystander session's observed-history-index trail —
    /// one entry per session check (the session-level `commit_mins`);
    /// replay-compared like everything else in the report.
    pub bystander_trail: Vec<usize>,
    /// Continuous-verification passes performed during the run.
    pub verified: usize,
    /// Ops that failed for a LEGAL reason (injected fault, RI rejection,
    /// model-predicted merge conflict, keep-serving deferral refusals —
    /// the watched streak and the maintenance-barrier spelling).
    pub legal_rejections: usize,
    /// Counted engine effect seams that fired and returned their exact error.
    pub engine_effects_injected: usize,
    /// Successful model-changing data writes after at least one such failure.
    pub writes_after_engine_effect: usize,
    /// errors the Lance-realm injector actually delivered —
    /// evidence the table realm saw weather (0 in clean universes).
    pub lance_realm_injected: usize,
    /// durable writes counted across both realms while the kill
    /// enumerator was armed (0 without a kill/count state). For a count-only
    /// probe this is the workload's total write count W.
    pub writes_observed: usize,
    /// the crash state was actually manufactured (write #k was
    /// reached and the death fired).
    pub crash_state_hit: bool,
    /// acknowledgements the adapter realm actually lost —
    /// evidence the inverse fault direction (effect durable, ack lost)
    /// saw action (0 without `ack_loss_pct`).
    pub acks_lost: usize,
    /// acknowledgements the LANCE realm actually lost — the same fault
    /// direction on table IO and the `__manifest` commit puts (0 without
    /// `ack_loss_pct` + `lance_realm`).
    pub lance_acks_lost: usize,
    /// schema-face ops the sampler actually emitted (attempts, not
    /// successes) — evidence the `schema_ops` workload reached the
    /// schema_apply/schema_reload families (0 without `Scenario::schema_ops`).
    pub schema_applies: usize,
    /// `WriterClaim` ops that succeeded (0 without `Scenario::writer_claims`).
    pub writer_claims: usize,
    /// mutations, loads and merges that changed the model of a branch the
    /// process had claimed: the fence check passing for the holder.
    pub writes_on_claimed: usize,
    /// write-handle reopens performed while judging failures (reconcile and
    /// crash recovery). A `Scenario::keep_handle` universe must report zero:
    /// the whole storm ran on one live handle.
    pub reopens: usize,
    /// Client retries performed after ack-lost ops
    /// (0 without `client_retry`).
    pub client_retries: usize,
    /// Failed maintenance attempts whose obligation pass ran (rerun
    /// converged + per-op obligation held), including returned Cleanup errors
    /// and cleanups a scheduled window left owing a table.
    pub maintenance_reruns: usize,
    /// content reads returned with read-time bit rot (0 without
    /// `corrupt_read_pct`). Bite evidence for the corruption axis; the
    /// crossing discipline — injected damage an engine read never consumed
    /// is a structural miss, not a trial, so these count DELIVERED lies.
    pub reads_corrupted: usize,
    /// content reads returned truncated (0 without
    /// `truncate_read_pct`).
    pub reads_truncated: usize,
    /// latent sector errors delivered — first poisonings AND
    /// every later refused read of a poisoned URI.
    pub latent_errors: usize,
    /// ATTRIBUTED DETECTIONS — op failures whose reads crossed
    /// the damage ledger during the op, so the (unmarkable, engine-born)
    /// error is attributed to injected corruption by overlap. Each row is
    /// `op<i> <op-kind>: <error-snippet>`; first-contact triage classifies
    /// typed vs raw detection per row (the retention-horizon precedent:
    /// raw untyped Lance leaks are issue-candidates, not violations).
    pub corruption_detections: Vec<String>,
    /// Persisted-verb bite counters — content writes
    /// stored mutated, write-class calls silently dropped (success
    /// fabricated), writes landed at the wrong key.
    pub writes_corrupted: usize,
    pub writes_lost: usize,
    pub writes_misdirected: usize,
    /// Reads that touched a persisted-damage URI —
    /// the CONSUMPTION count (a stored lie nothing reads is a
    /// structural miss, not a trial). Counts through suspension, since
    /// stored damage flows through any read.
    pub persisted_consumed: usize,
    /// The consumed reads themselves, `<verb> <op> <uri>` with the root
    /// normalized, so a pin can name WHICH stale object the engine read.
    pub persisted_consumed_reads: Vec<String>,
    /// Sidecar residue at the final audit attributed
    /// to injected lost/misdirected writes — recorded (never silently
    /// excused) and then REQUIRED to heal on one reopen (the
    /// reopen-heals contract, asserted on injected residue too).
    pub attributed_residue: Vec<String>,
    /// Every reconcile arbitration this universe performed —
    /// (context, verdict, channel) where context names what died or was
    /// deferred (`crash:<window>@op<i>`, `crash-state:write#k@op<i>`,
    /// `fault@op<i>`, `watch-interrupt@op<i>` for a watch-ending op judged
    /// inside the resolution, `keep-serving-deferred@op<i>`,
    /// `deferred:<window>@op<i>` for a cleanup the window left owing a
    /// table, verdict `Deferred` on channel `cleanup`),
    /// verdict is `Applied` / `AppliedTwice` / `ForkOnly` / `NotApplied`; the
    /// keep-serving-deferred rows append ` matched=<composition>`
    /// provenance (e.g. `Applied matched=A+E`), a human-triage surface,
    /// deliberately unasserted (lance-realm compositions are
    /// process-context-sensitive) —
    /// and channel is the observation surface the ruling rested on
    /// ("query", or "query+bound" when the raw Knows rows of the branch
    /// the op moved were consulted, which can overrule the query
    /// picture). The per-death RESULT the ledger records for
    /// hits. Deterministic and replay-compared for adapter-realm one-op
    /// rows — an arbitration that flips between same-seed runs is itself
    /// a caught bug; the keep-serving rows carry the lance-realm envelope
    /// carve-out.
    pub reconcile_verdicts: Vec<(String, String, String)>,
    /// Known-defect encounters AND experiment bookkeeping this universe
    /// had — carve-outs and by-design behaviors firing during workload
    /// ops, each tagged with its tracking reference (e.g.
    /// `reopen-heals-barrier@op12`),
    /// plus the keep-serving rows: `keep-serving-defer@op<i>:<id>` (or
    /// `:recovery-barrier` for the clean-recovery-state spelling that
    /// names no id; consumed by the pinned panel's shape assert) and the
    /// resolution rows (`keep-serving-healed@/interrupted@/expired@end`,
    /// asserted defer-implies-resolution by the widened regression pin).
    pub known_issues: Vec<String>,
    /// bounded-staleness bite counters — content reads served
    /// as-of an earlier tick, listings served with as-of membership
    /// (0 without the staleness knobs). These count DELIVERED lies.
    pub stale_reads_served: usize,
    pub stale_lists_served: usize,
}

// ------------------------------------------------------------------- model --

/// One physical `Knows` row, keyed the way the engine's merge walk keys it:
/// minted at insert time, never reused, copied as-is by a fork.
type EdgeRowId = u64;

#[derive(Clone, Debug, Default)]
struct Model {
    /// Optional Person properties in the accepted schema, not attempted applies.
    schema_extras: usize,
    /// name → (age, ver); ver = -1 for rows written without one.
    persons: BTreeMap<String, (i64, i64)>,
    /// Physical rows by id — the multiset default: re-inserting a pair is
    /// a second row (`@key(@src, @dst)` opts a type out, RFC 0044).
    edges: BTreeMap<EdgeRowId, (String, String)>,
    /// The physical-vs-logical edge delta — EMPTY by construction since
    /// the #474 fix made self-loops ordinary visible edges. Kept (with its
    /// vestigial cascade/remove/fork/merge carries) so the physical-channel
    /// oracle keeps proving raw == logical ∪ ghosts, which now means
    /// raw == logical; anything entering this set again is a regression.
    ghosts: BTreeSet<(String, String)>,
}

impl Model {
    fn person_rows(&self) -> Vec<(String, i64, i64)> {
        self.persons
            .iter()
            .map(|(name, (age, ver))| (name.clone(), *age, *ver))
            .collect()
    }
    /// Membership view: the distinct pairs with at least one live row. The
    /// query channels dedupe rows (the gated traversal's visited set, the
    /// bound reader's set), so their oracles compare at this level.
    fn edge_pair_set(&self) -> BTreeSet<(String, String)> {
        self.edges.values().cloned().collect()
    }
    /// The query-channel expectation at pair grain: logical edges ∪ ghosts,
    /// sorted (BTreeSet union) — what the bound reader must show.
    fn edges_with_ghosts(&self) -> Vec<(String, String)> {
        let mut pairs = self.edge_pair_set();
        pairs.extend(self.ghosts.iter().cloned());
        pairs.into_iter().collect()
    }
    /// The physical-channel expectation at ROW grain: every row plus every
    /// ghost, sorted with duplicates — what `export_jsonl` must show, the one
    /// oracle that observes the multiset.
    fn physical_rows(&self) -> Vec<(String, String)> {
        let mut rows: Vec<(String, String)> = self.edges.values().cloned().collect();
        rows.extend(self.ghosts.iter().cloned());
        rows.sort();
        rows
    }
    /// The one minting site: a fresh id from the world-wide counter.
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

/// Branch pool for the workload — fixed, small, clean names. Branch NAMING is
/// not the axis under test (hostile keys stay in data); a bounded pool keeps
/// the model's bookkeeping trivial while still cycling create/merge/delete.
const BRANCH_POOL: [&str; 2] = ["b0", "b1"];
/// How [`WorldModel::render`] and [`observe_world`] spell a branch whose
/// row is live and whose tree a failed create never wrote.
const NOT_READY_SUFFIX: &str = " (not ready)";
/// How they spell a branch whose tree a delete tombstoned before its
/// retired row landed.
const RETIREMENT_PENDING_SUFFIX: &str = " (retirement pending)";

/// Where a branch stands in the engine (RFC "Branch existence in the
/// catalog"): row and tree, the row alone, or a tombstoned tree under a
/// live row; the two half-states refuse reads and only a delete moves them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BranchPhase {
    Ready,
    NotReady,
    RetirementPending,
}
/// Owned "main" for call sites needing `&[String]` (per-check
/// mode differential runs main-only; final audit covers every branch).
static MAIN_BRANCH: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| "main".to_string());

#[derive(Clone, Debug)]
struct BranchSlot {
    state: Model,
    /// Main's state at `branch_create` time — the three-way merge base.
    base: Model,
    /// Merge-and-close workflow: a merged branch is never merged AGAIN (the
    /// engine's second-merge base is lineage-dependent; the model stays out
    /// of that ambiguity). It may still be mutated and is eventually deleted.
    merged: bool,
    /// The process claimed this incarnation's writer epoch. Evidence only:
    /// `render` does not read it.
    claimed: bool,
    /// Ready, or the half-state a failed create or delete left; `state` and
    /// `base` are read only while ready.
    phase: BranchPhase,
}

/// The differential model made branch-aware: main plus one replica per live
/// branch, each remembering its fork-point state as the merge base.
#[derive(Clone, Debug, Default)]
struct WorldModel {
    main: Model,
    branches: BTreeMap<String, BranchSlot>,
    /// Row-id counter shared by every branch, so a row minted on one side
    /// of a fork never collides with one minted on the other.
    edge_rows_minted: EdgeRowId,
    /// [`BranchSlot::claimed`] for main.
    main_claimed: bool,
}

impl WorldModel {
    fn state_of(&self, branch: &str) -> &Model {
        self.state_of_opt(branch).expect("live branch")
    }
    /// A branch's state together with the row-id counter, borrowed apart
    /// so an op can mint a row into the branch it targets. Panics on an absent
    /// branch: callers hold a live target; lagging state reads `state_of_opt`.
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
    /// Branch-absence-safe sibling of [`Self::state_of`]: `None` for a branch
    /// the model does not hold or holds in a half-state, for callers judging
    /// state that can lag or lead the model (a keep-serving ruling).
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
    /// Deterministic observation order: main first, then the ready branches
    /// by name; the half-state branches answer no read.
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

/// The engine's three-way merge per row key (persons by name, `Knows` rows by
/// [`EdgeRowId`]): the unchanged side yields, both-changed-differently is a
/// `MergeConflict` (`None`); H-B then rejects a merged edge whose endpoint is gone.
fn predict_merge(base: &Model, source: &Model, target: &Model) -> Option<Model> {
    // Predict-triage aid (env-gated): DST_PREDICT_LOG=1
    // prints WHICH rule rejected and on what evidence, so a
    // model-vs-engine disagreement names its own rule instead of just
    // its op.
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
                return None; // both changed, differently → MergeConflict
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
            return None; // H-B: merged state referentially broken
        }
    }
    // Ghosts are carried by the CALLER (`apply_world`'s merge arm, via
    // `three_way_ghosts`) — predict_merge stays a purely logical judgment.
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
    /// Maintenance ops (a cheap translation of slatedb's background
    /// actors): they must NEVER change logical state — a new free invariant,
    /// since the model is untouched and continuous verification still holds.
    Optimize,
    Cleanup,
    EnsureIndices,
    /// Monotone additive schema evolution (extra optional Person props), so
    /// it joins the logically-invisible set the model ignores. Sampled only
    /// under `Scenario::schema_ops` (the randomized requalification the
    /// roll-12 quarantine deferred; the focused regression is
    /// `dst_schema_add_property_after_mutation_preserves_traversal`).
    SchemaAddProperty {
        count: usize,
    },
    /// Mid-life bulk load, `LoadMode::Replace` (whole rows by @key) over the load
    /// alphabet. Model: upsert each payload row.
    LoadReplace {
        people: Vec<(String, i64, i64)>,
    },
    /// Mid-life bulk load, `LoadMode::Append` (StrictInsert) — names are
    /// fresh-by-construction (`ld{n}` counter) so the insert can't collide.
    LoadAppend {
        people: Vec<(String, i64, i64)>,
    },
    /// `db.refresh()` — runs the roll-forward healer (the roll-forward-heal finding);
    /// logically invisible.
    Refresh,
    /// `db.sync_branch(branch)` — view sync; logically invisible.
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
            // Endpoints drawn from the model's live population when possible.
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

/// One full optimize run, whose failed table is the run's failure to the
/// oracles: an op must finish every table it considers.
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
            // A constant Company row rides along so the load stages TWO
            // tables (node:Person + node:Company) — otherwise
            // `load.between_table_stages` can never be crossed. Invisible to
            // the model by design (oracles observe persons + Knows edges);
            // Replace writes it idempotently by @key.
            let payload = format!(
                "{}\n{{\"type\": \"Company\", \"data\": {{\"name\": \"lc0\"}}}}",
                person_jsonl(people)
            );
            Box::pin(db.load_jsonl(&payload, LoadMode::Replace))
                .await
                .map(|_| ())
        }
        Op::LoadAppend { people } => {
            // Two-table payload like LoadReplace, but Append (StrictInsert)
            // can't reuse a constant Company — derive a fresh one from the
            // op's own fresh person name (unique by construction).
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
        // Always "main": non-main sync switches the handle's write base and
        // with it every later fork base / load target (see the sampler note).
        Op::SyncBranch => {
            let _ = branch;
            Box::pin(db.sync_branch("main")).await
        }
    }
}

/// Mirror one SUCCESSFUL op into the model. Delete cascades edges touching
/// the person (dual-hypothesis discovery: if the engine instead preserves or
/// forbids, continuous verification fails loudly on first contact and the
/// policy gets corrected with evidence in hand).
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
            // Vestigial post-#474 (ghosts is empty by construction):
            model.ghosts.retain(|(from, to)| from != name && to != name);
        }
        Op::AddFriend { from, to } => {
            // Self-loops are ordinary visible edges since the #474 fix
            // (traversal emits the self-edge; it no longer enters the
            // frontier). The pre-fix ghost class — stored but hidden from
            // traversal — is dead; `ghosts` stays as the (now empty)
            // physical-vs-logical delta so the physical-channel oracle
            // still proves raw == logical by construction.
            model.mint_edge_row(rows, (from.clone(), to.clone()));
        }
        Op::RemoveFriendshipsFrom { from } => {
            model.edges.retain(|_, (f, _)| f != from);
            // Vestigial post-#474 (ghosts is empty by construction):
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
        // Maintenance is logically invisible by contract; schema evolution is
        // additive-only; refresh/sync only move the handle's view.
        Op::SchemaAddProperty { count } => model.schema_extras = *count,
        Op::Optimize | Op::Cleanup | Op::EnsureIndices | Op::Refresh | Op::SyncBranch => {}
    }
}

// --------------------------------------------------------------- world ops --

/// One workload step against the whole store: a data/maintenance op on a
/// chosen branch, or a branch-lifecycle verb. Merge target is always main
/// (the modeled workflow: fork from main, work, merge back, close).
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
    /// `load_as(branch, base=Some("main"), …)` with a missing
    /// target: the implicit fork-if-missing path (the fork-if-missing gap), the ONLY
    /// route to `load.post_branch_create_pre_stage` and the fork-survives state (a
    /// failed load's surviving empty branch).
    LoadFork {
        branch: String,
        people: Vec<(String, i64, i64)>,
    },
    /// `claim_branch_writer(branch)`, sampled only under
    /// `Scenario::writer_claims`.
    WriterClaim {
        branch: String,
    },
}

/// The most extra optional properties one universe's schema-op face may
/// stack onto Person: keeps a long universe's schema (and each apply's
/// staged rewrite) bounded; past the cap the face falls back to a data op.
const MAX_SCHEMA_EXTRAS: usize = 5;

/// 12-sided sampler (16-sided under `wide`; one more face under
/// `schema_ops`): rolls 9–11 are the branch verbs (falling back to a data op
/// when their precondition doesn't hold), rolls 12–15 the loader-walk
/// families (mid-life load / refresh / sync), the extra `schema_ops` face a
/// monotone `SchemaAddProperty` on main, everything else the existing 9-op
/// mix on a uniformly-sampled live branch (main included).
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
        // The schema face: one more optional property, monotone (`count` is
        // cumulative, so every apply is additive over the last — never a
        // drop). Bounded; at the cap the face degrades to the ordinary
        // uniform-branch data op below.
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
        // Rolls 12|13 are the mid-life load family. (Roll 12 was the
        // quarantined SchemaAddProperty slot; the randomized schema-op
        // requalification now lives on the dedicated `schema_ops` face
        // above, keeping this family's frequency and the RNG stream of
        // every schema-less plan unchanged for the substrate cost
        // comparison.)
        12 | 13 => {
            let _ = &schema_extras;
            // Loads run on main (`load_jsonl` targets the active branch)
            // except the fork flavor, which creates a free pool branch from
            // main via the implicit fork-if-missing path.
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
            // Distinct names by construction: the engine REJECTS a payload
            // carrying the same @key twice even in Replace mode (BadRequest
            // "@unique violation on Person.name: value 'l1' held by 'l1' and
            // 'l1'", observed 2026-08-11).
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
            // MAIN-ONLY by discovery (2026-08-11, first wide hunt universe):
            // `sync_branch` SWITCHES the handle's write base (documented:
            // "Synchronize this handle's write base to the latest head of
            // the named branch"), so a non-main sync silently redirects every
            // later `branch_create` fork base and `load_jsonl` target — the
            // world model caught engine-b1 == engine-b0 within one universe.
            // Modeling the active-branch state (per-branch fork parents) is a
            // deferred widening; until then the op pins to main, which still
            // exercises the coordinator-swap path.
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

/// Mutation-class data ops — everything that walks the mutation write path
/// (stage → effect gates → table commit → manifest publish).
fn is_mutation_op(op: &Op) -> bool {
    matches!(
        op,
        Op::InsertV { .. }
            | Op::UpdateV { .. }
            | Op::DeletePerson { .. }
            | Op::AddFriend { .. }
            | Op::RemoveFriendshipsFrom { .. }
            | Op::InsertLegacy { .. }
    )
}

/// Mid-life bulk-load ops — they route through the loader pipeline and the
/// shared `commit_all` machinery (the shared load/mutation boundary).
fn is_load_op(op: &Op) -> bool {
    matches!(op, Op::LoadReplace { .. } | Op::LoadAppend { .. })
}

/// Window family (failpoint name prefix) → the op kinds that can execute
/// through it. Mutation and load ops share graph publication, detached
/// staging and fork classification. Maintenance and branch families have
/// their own verbs. Precision rules below narrow individual windows whose
/// preconditions require a particular op within a family.
/// Families the workload has NO op for return false everywhere (init/open →
/// schedule-scope).
fn window_matches(window: &str, wop: &WorldOp) -> bool {
    // Precision rules first: windows whose NAME pins them to one op kind
    // tighter than their family (scheduling a delete-only window on inserts
    // is a guaranteed miss).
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
        // Only the implicit fork-if-missing path crosses this one.
        return matches!(wop, WorldOp::LoadFork { .. });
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

/// Does scheduling this window require the WIDE workload? The hunt uses the
/// narrow (12-die) workload everywhere else: the wide die dilutes branch-verb
/// frequency (1/16 vs 1/12 per verb, plus 4 diverting rolls), which measured
/// as ALL `branch_merge.*` windows going dark in the first all-wide hunt pass —
/// dilution costs more coverage than the new families add, so wide is scoped
/// to the windows only its ops can reach.
pub fn window_needs_wide(window: &str) -> bool {
    matches!(window.split('.').next().unwrap_or(window), "load")
        || setup_crash_for(window).is_some_and(|(setup, _)| window_needs_wide(setup))
}

/// Does scheduling this window require the schema-op face
/// (`Scenario::schema_ops`)? Scoped like `window_needs_wide`, and for the
/// same dilution reason: only the schema families need the extra face.
pub fn window_needs_schema_ops(window: &str) -> bool {
    matches!(
        window.split('.').next().unwrap_or(window),
        "schema_apply" | "schema_reload"
    ) || setup_crash_for(window).is_some_and(|(setup, _)| window_needs_schema_ops(setup))
}

/// Can the CURRENT workload produce any op reaching this window's family?
/// The hunt uses this to SKIP unschedulable windows instead of burning matrix
/// cells on them — the miss is reported as "unschedulable", not "never
/// reached", which keeps the coverage report honest about WHY a window
/// stayed dark.
/// Whitelist mirrors `window_matches` exactly.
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
            // schema_apply/schema_reload need the schema-op face
            // (`window_needs_schema_ops`), the way "load" needs `wide`.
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
        // Boxed like the maintenance futures: the merge/delete state machines
        // are deep (2 MiB test stack).
        WorldOp::BranchMerge { source } => {
            Box::pin(db.branch_merge(source, "main")).await.map(|_| ())
        }
        WorldOp::BranchDelete { name } => Box::pin(db.branch_delete(name)).await,
        WorldOp::LoadFork { branch, people } => {
            // Same two-table payload trick as LoadReplace (see there).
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

/// Mirror one SUCCESSFUL world op into the model. A merge the model predicts
/// as conflicting is a no-op here — the engine rejects it wholesale, so the
/// caller records it as a legal rejection (and asserts the engine actually
/// DID reject; see the success-path assert in `run_universe`).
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
            // Merge-and-close chokepoint: prediction is only defined for a
            // branch's FIRST merge; an emitter bug reaching here would fold
            // a stale-base prediction into `world.main` silently.
            debug_assert!(
                !slot.merged,
                "emitter bug: second BranchMerge of merged branch {source:?} reached apply_world"
            );
            if let Some(mut merged) = predict_merge(&slot.base, &slot.state, &world.main) {
                // H: ghost rows ride merges like ordinary rows
                // (ghosts are set-level; a bare (X,X) pair has no conflict
                // shape at set level). predict_merge builds the merged model
                // from logical state only, so the ghost set is carried here.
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

/// The branch a successful `wop` publishes data on: a mutation's or a load's
/// own branch, main for a merge, none for every other op.
fn published_branch(wop: &WorldOp) -> Option<&str> {
    match wop {
        WorldOp::Data { branch, op } if is_mutation_op(op) || is_load_op(op) => {
            Some(branch.as_str())
        }
        WorldOp::BranchMerge { .. } => Some("main"),
        _ => None,
    }
}

/// Apply the fork-survives half-state (see `ReconcileOutcome::ForkOnly`).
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

/// Apply the registered half-state (see `ReconcileOutcome::Registered`).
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

/// Apply the tombstoned half-state (see `ReconcileOutcome::Tombstoned`).
fn apply_tombstoned(world: &mut WorldModel, wop: &WorldOp) {
    if let WorldOp::BranchDelete { name } = wop
        && let Some(slot) = world.branches.get_mut(name.as_str())
    {
        slot.phase = BranchPhase::RetirementPending;
    }
}

/// set-level three-way for the ghost set: a pair survives the
/// merge iff added on either side, or present at base and removed on
/// neither. (Changed side wins; both-added is idempotent at set level.)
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

/// Does the model expect the engine to reject this op as a merge conflict?
fn expects_merge_conflict(world: &WorldModel, wop: &WorldOp) -> bool {
    match wop {
        // `get`, not the panicking index: a keep-serving ruling can remove
        // the source branch between the op's sampling and a post-ruling
        // recompute. A merge on an absent branch predicts no conflict — its
        // refusal is legalized by `is_legal_rejection`'s dead-target member.
        WorldOp::BranchMerge { source } => world
            .branches
            .get(source.as_str())
            .map(|slot| {
                // Merge-and-close: prediction is undefined for a second
                // merge; an emitter bug would surface here as a stale-base
                // misprediction red instead of naming the emitter. The
                // keep-serving post-ruling re-derive never predicts an op
                // the ruling itself judged (the ruling's world holds that
                // op's own effect), so a merged slot here names an emitter.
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

/// Storage wrapper injecting the full `FaultPlan` at the adapter seam:
/// marked errors (so the workload can classify them as legal rejections)
/// and VIRTUAL-time latency on both read- and write-class calls, plus the
/// corruption (read + persisted tiers) and bounded-staleness axes.
#[derive(Debug)]
pub struct FailingStorage {
    inner: Arc<dyn StorageAdapter>,
    rng: Mutex<SplitMix64>,
    plan: FaultPlan,
    /// The per-step targeting a logic test installs (store places and the
    /// one-shot a store effect arms); consulted before every gate below.
    targets: crate::store_places::Targets,
    /// Faults apply only once enabled — init and fixture load stay clean so
    /// every universe starts from the same healthy world.
    enabled: std::sync::atomic::AtomicBool,
    /// Oracle windows suspend faults: verification measures ENGINE state,
    /// not the checker's own fault tolerance.
    suspended: std::sync::atomic::AtomicBool,
    /// the Lance-realm injector rides the same gates — every
    /// enable/suspend/resume call site toggles both realms at once.
    lance: Option<Arc<crate::lance_faults::LanceFaultState>>,
    /// the crash-state switch rides the same gates too, and its
    /// adapter-realm write/read hooks live in `write_fault`/`read_fault`.
    kill: Option<Arc<KillState>>,
    /// Feeds `UniverseReport::acks_lost`.
    acks_lost: std::sync::atomic::AtomicUsize,
    /// the DAMAGE LEDGER's read-tier form: URIs poisoned by
    /// latent sector errors (persistent, location-indexed), plus delivery
    /// counters. The ledger serves attribution (an op failure is attributed
    /// to corruption iff `damage_events()` advanced during the op) and the
    /// crossing story (delivered lies, not injected intent).
    poisoned: Mutex<BTreeSet<String>>,
    reads_corrupted: std::sync::atomic::AtomicUsize,
    reads_truncated: std::sync::atomic::AtomicUsize,
    latent_errors: std::sync::atomic::AtomicUsize,
    /// CORRUPTION AXIS (persisted tier) — the PERSISTED damage ledger: uri → verb for
    /// every stored lie (corrupt-write / lost-write / lost-delete /
    /// misdirect-source / misdirect-target). Read methods consult it to
    /// count CONSUMPTION (a read of a damaged URI — the bytes flow even
    /// under suspension, so consumption counts regardless of gates); the
    /// final audit consults it to attribute residue.
    persisted_damage: Mutex<std::collections::BTreeMap<String, &'static str>>,
    writes_corrupted: std::sync::atomic::AtomicUsize,
    writes_lost: std::sync::atomic::AtomicUsize,
    writes_misdirected: std::sync::atomic::AtomicUsize,
    persisted_consumed: std::sync::atomic::AtomicUsize,
    persisted_consumed_reads: Mutex<Vec<String>>,
    /// the staleness clock and memory. `staleness_tick`
    /// advances on every LANDED write-class call (count-landed-only, the
    /// kill enumerator's lesson); `key_history` keeps, per URI, the
    /// (tick, content, version-token) states the store has moved through —
    /// entries with content None are deletes, the base entry (tick 0)
    /// captures the pre-armed value so "as of before my first write" is
    /// answerable. Recorded only when a staleness knob is on. Serving rule:
    /// state as of tick T−k; a key with NO entry ≤ the as-of tick serves
    /// FRESH (world before the wrapper's knowledge is unknowable, and lying
    /// about it would be unbounded).
    staleness_tick: std::sync::atomic::AtomicU64,
    #[allow(clippy::type_complexity)] // per-key (tick, content, token) history, as documented
    key_history:
        Mutex<std::collections::BTreeMap<String, Vec<(u64, Option<String>, Option<String>)>>>,
    stale_reads_served: std::sync::atomic::AtomicUsize,
    stale_lists_served: std::sync::atomic::AtomicUsize,
}

/// CORRUPTION AXIS (persisted tier) — what `write_fault` decided about a write-class
/// call: proceed to the inner store, or the write is LOST (fabricate
/// success, no delegation, not kill-counted — it never reached the store).
enum WriteFate {
    Proceed,
    Lost,
}

impl FailingStorage {
    /// A zero plan, never enabled, so nothing is drawn from the generator:
    /// only a targeted rule or an armed one-shot acts; `root` is what a
    /// rule's subject is relative to.
    pub fn quiet(inner: Arc<dyn StorageAdapter>, root: String) -> Arc<Self> {
        let mut storage = Self::new(inner, FaultPlan::none(), None, None);
        storage.targets = crate::store_places::Targets::new(Some(root));
        Arc::new(storage)
    }

    /// The targeting state a runner installs rules on and drains hits from.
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

    /// total delivered damage events, the attribution counter:
    /// the universe loop snapshots this before each op; an op failure with
    /// the counter advanced is an attributed detection. Monotone. The persisted tier
    /// widens it: write-time injections AND consumptions of persisted
    /// damage count (a failure while an unrelated sidecar write was lost
    /// over-attributes mildly — recorded, never hidden).
    fn damage_events(&self) -> usize {
        self.reads_corrupted()
            + self.reads_truncated()
            + self.latent_errors()
            + self.writes_corrupted()
            + self.writes_lost()
            + self.writes_misdirected()
            + self.persisted_consumed()
    }

    /// CORRUPTION AXIS (persisted tier) — the residue-attribution view: URIs whose
    /// stored object is damaged-or-absent by INJECTION (lost/misdirected
    /// writes and lost deletes). The final audit partitions sidecar residue
    /// against this set.
    fn persisted_damage_snapshot(&self) -> std::collections::BTreeMap<String, &'static str> {
        self.persisted_damage.lock().unwrap().clone()
    }

    fn record_persisted(&self, uri: &str, verb: &'static str) {
        self.persisted_damage
            .lock()
            .unwrap()
            .insert(uri.to_string(), verb);
    }

    /// Every consumed read as `<verb> <op> <uri>`, root-normalized so the
    /// report replay-compares across roots.
    fn persisted_consumed_reads(&self, root: &str) -> Vec<String> {
        self.persisted_consumed_reads
            .lock()
            .unwrap()
            .iter()
            .map(|read| read.replace(root, "<root>"))
            .collect()
    }

    /// CORRUPTION AXIS (persisted tier) — consumption tracking: a read touching a URI in
    /// the persisted ledger consumed damaged (or injected-absent) state.
    /// Counts regardless of the fault gates — suspension stops CALL-PATH
    /// faults, but stored damage flows through any read. No draws, no
    /// behavior change; zero-knob plans have an empty ledger.
    fn note_persisted_read(&self, op: &str, uri: &str) {
        if let Some(verb) = self.consume_persisted(uri) {
            self.record_consumed_read(verb, op, uri, None);
        }
    }

    /// The damage verb last injected on `uri`, counted as consumed; `None`
    /// when the URI carries no persisted damage.
    fn consume_persisted(&self, uri: &str) -> Option<&'static str> {
        let verb = { self.persisted_damage.lock().unwrap().get(uri).copied() }?;
        self.persisted_consumed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Some(verb)
    }

    /// One consumed read in the report; `detail` says what the read returned
    /// when the verb alone cannot (a sidecar's `effect_phase`).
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

    /// Capture a key's PRE-ARMED state as the tick-0 base entry the first
    /// time the staleness memory meets it (before its first tracked write),
    /// so "as of before my first write" is answerable with truth instead of
    /// an unbounded lie. Reads the inner store directly — never faulted.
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

    /// Record a landed content write (or delete, content=None) at the next
    /// tick. Count-landed-only: callers invoke this AFTER successful
    /// delegation. History rings are capped; the base entry never rotates
    /// out (truthful floor).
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
            // keep the base (index 0) + the newest `cap` entries
            let drop_from = 1;
            let drop_count = entries.len() - cap - 1;
            entries.drain(drop_from..drop_from + drop_count);
        }
    }

    /// Roll one staleness decision for an eligible call. Same gates as every
    /// call-path fault (suspension keeps oracle reads truthful); draws from
    /// the plan rng only when the knob is nonzero.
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

    /// The key's state as of a tick: the last entry at-or-before it.
    /// `None` = the memory has no knowledge that old (pre-armed world) —
    /// callers serve FRESH. `Some((content, token))` with content `None`
    /// = the key did not exist at that tick (stale absence / it had been
    /// deleted); content `Some` may be a ZOMBIE if the head has since
    /// deleted the key.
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

    /// CORRUPTION AXIS (persisted tier) — write-time corruption hook (pre-delegation):
    /// returns the (possibly mutated) contents to store. Persisted lie —
    /// recorded in the ledger, printed to the damage log.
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

    /// CORRUPTION AXIS (persisted tier) — misdirected-write hook: returns the WRONG
    /// target URI to write to (`misdirect_uri`). Ledger records BOTH halves of the damage: the
    /// intended object is absent (misdirect-source), the foreign object
    /// exists (misdirect-target).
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

    /// The rule or one-shot decision for this put, consulted before every
    /// gate so an inactive decoration still honors it; `settle_put` records
    /// the hit once the store has answered.
    #[track_caller]
    fn targeted_put(&self, uri: &str) -> Option<crate::store_places::Targeted> {
        self.targets
            .on_call(crate::store_places::StorePlace::Put, uri)
    }

    /// The store actions the three put hooks have an arm for; `admitted` on
    /// the put row must stay within it.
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
        // The census recorded the ORIGINAL uri at write_fault entry; the
        // store gains the redirected key — record it too, so a censused
        // misdirect universe reconciles instead of flagging its own
        // injected damage as a bypass write.
        crate::write_census::record("adapter", op, &target, self.active());
        println!("dst s11 damage: misdirect {op} {uri} -> {target}");
        target
    }

    /// latent sector check, called AFTER the per-call fault
    /// rolls on content-read methods only (a poisoned "sector" underlies an
    /// object's bytes; listings and existence probes are metadata, and
    /// corrupting THOSE is the consistency territory). Membership
    /// first (no draw — persistence must not consume stream position), then
    /// a seeded poisoning roll. Suspension bypasses both: the poison lives
    /// in the call path, not the stored bytes, so oracle reads stay clean.
    fn latent_fault(&self, op: &str, uri: &str) -> OmniResult<()> {
        if self.plan.latent_read_pct == 0 || !self.active() {
            return Ok(());
        }
        if self.poisoned.lock().unwrap().contains(uri) {
            self.latent_errors
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            return Err(OmniError::manifest(format!(
                "{LATENT_MARKER}: post-poison {op} {uri}"
            )));
        }
        let roll = { self.rng.lock().unwrap().below(100) };
        if roll < self.plan.latent_read_pct {
            self.poisoned.lock().unwrap().insert(uri.to_string());
            self.latent_errors
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            println!("dst s11 damage: latent-poison {op} {uri}");
            return Err(OmniError::manifest(format!("{LATENT_MARKER}: {op} {uri}")));
        }
        Ok(())
    }

    /// the post-delegation LIE hook for content reads: seeded
    /// read-time bit rot (one substituted char) and/or truncation (strict
    /// prefix), applied to the text the inner store truthfully returned.
    /// No error, no marker — the caller cannot know. Each knob draws only
    /// when nonzero; the position draw happens only on a hit. Every
    /// delivered lie prints a `dst s11 damage` line (the damage-location
    /// log — the misdirect double-check needs to SEE which artifact class each
    /// lie landed on to judge whether green is earned or structural).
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

    /// the ack-loss hook, called AFTER delegation on every
    /// write-class method: the position IS the semantics. `write_fault`
    /// (pre-delegation) can only model "the write never happened"; this
    /// hook receives the inner store's SUCCESS and converts it to a marked
    /// error — the effect is durable, only the acknowledgement is lost
    /// (the shape a dropped S3 200 produces). The dropped `T` (a CAS
    /// version, an if-absent verdict) models the response bytes that never
    /// arrived.
    async fn lose_ack<T>(&self, op: &str, uri: &str, out: OmniResult<T>) -> OmniResult<T> {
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
            return Err(OmniError::manifest(format!(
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

    /// COMPLETION-CUT hook (real lane B only; no-op otherwise): count a
    /// successful durable completion AFTER the inner store confirmed it.
    /// Known ordinal imprecisions, TODO(#527): both wait on the v2
    /// per-stage sequencer below the adapter — delete_prefix and
    /// rename_text count ONE completion though they expand into several
    /// lower stages; and the adapter maps a NotFound delete to Ok, so a
    /// no-op delete counts as a completion.
    fn count_completion(&self, op: &str, uri: &str) {
        if let Some(k) = &self.kill {
            k.on_completion(op, uri);
        }
    }

    async fn read_fault(&self, op: &str, uri: &str) -> OmniResult<()> {
        if let Some(k) = &self.kill
            && let Err(msg) = k.refuse_if_dead(op, uri)
        {
            return Err(OmniError::manifest(msg));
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
            return Err(OmniError::manifest(format!("{FAULT_MARKER}: {op} {uri}")));
        }
        Ok(())
    }

    /// Death first (a dead process performs nothing), fault rolls second,
    /// the persisted-tier LOSE roll third, the kill COUNT last — a fault-rejected
    /// call never reaches the store, and neither does a LOST write, so
    /// neither is a crash-distinguishable durable write (count-landed-
    /// writes-only, audit improvement 2026-08-12; extended for lost writes
    /// 08-13). `lose_eligible` is false for the CAS (see the knob's doc).
    async fn write_fault(&self, op: &str, uri: &str, lose_eligible: bool) -> OmniResult<WriteFate> {
        if let Some(k) = &self.kill
            && let Err(msg) = k.refuse_if_dead(op, uri)
        {
            return Err(OmniError::manifest(msg));
        }
        // Census after the dead-check (post-mortem refusals are not
        // writes), mirroring the Lance-realm hook's placement. Counting
        // authority: this realm tags rows via `active()`, the Lance realm
        // via `KillState::counting()` — they agree because `enable()`
        // fans out to the kill state, so the census's counting==W
        // identity requires a kill state armed (the count-only probe).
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
            return Err(OmniError::manifest(format!("{FAULT_MARKER}: {op} {uri}")));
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
            return Err(OmniError::manifest(msg));
        }
        Ok(WriteFate::Proceed)
    }
}

pub use crate::store_places::misdirect_uri;

/// pure, seeded read-time bit rot: substitute exactly one char
/// (index = `pos_roll`, already reduced modulo the char count by the caller's
/// draw). DIGIT-AWARE: a digit becomes a DIFFERENT
/// digit — a VALUE lie that survives every syntax check (the class a real
/// flipped byte produces when it lands in a numeric field, and the only
/// lie that can probe the silent tier); any other char becomes `'#'`
/// (syntax-hostile, exercising the detected tier), or `'%'` when it
/// already IS `'#'`, so the mutation is guaranteed to change the text.
/// Char-indexed, never byte-indexed: the adapter realm's content is UTF-8
/// `String`s and a mid-codepoint flip would be the HARNESS panicking, not
/// the store lying. `None` for empty text (nothing to rot — the caller
/// records no damage event).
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

/// pure, seeded truncation: keep a STRICT char prefix
/// (`pos_roll % count` chars — always at least one char shorter), the
/// partial-read-presented-as-complete lie. `None` for empty text.
pub(crate) fn truncate_text(text: &str, pos_roll: u64) -> Option<String> {
    let count = text.chars().count();
    if count == 0 {
        return None;
    }
    let keep = (pos_roll as usize) % count;
    Some(text.chars().take(keep).collect())
}

/// `phase=<effect_phase>` of a `__recovery/` sidecar body the engine read, the
/// evidence a pin needs to tell a stale Armed sidecar from a confirmed one.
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
    async fn read_text(&self, uri: &str) -> OmniResult<String> {
        self.read_fault("read_text", uri).await?;
        self.latent_fault("read_text", uri)?;
        self.note_persisted_read("read_text", uri);
        // a stale roll serves the as-of value (possibly a zombie
        // — head deleted, old value served). Stale ABSENCE falls through to
        // fresh on this method (no error fabrication in v1).
        if let Some(as_of) = self.roll_stale(self.plan.stale_read_pct)
            && let Some((Some(text), _)) = self.state_as_of(uri, as_of)
        {
            self.count_stale_read("read_text", uri, as_of);
            return Ok(self.maybe_corrupt("read_text", uri, text));
        }
        let out = self.inner.read_text(uri).await?;
        Ok(self.maybe_corrupt("read_text", uri, out))
    }
    async fn read_text_if_exists(&self, uri: &str) -> OmniResult<Option<String>> {
        self.read_fault("read_text_if_exists", uri).await?;
        self.latent_fault("read_text_if_exists", uri)?;
        let consumed = self.consume_persisted(uri);
        // both polarities are legal lies here — an old value
        // (possibly a zombie) or a stale absence (`None` before the key's
        // creation reached "the replica").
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
    ) -> OmniResult<Option<String>> {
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
    ) -> OmniResult<Option<Vec<u8>>> {
        self.read_fault("read_bytes_if_exists_bounded", uri).await?;
        self.latent_fault("read_bytes_if_exists_bounded", uri)?;
        self.note_persisted_read("read_bytes_if_exists_bounded", uri);
        // Stale-read replay and `maybe_corrupt` stay text-only: `key_history`
        // and the corruption helpers are `String`-typed, and a binary body has
        // no lossless representation there. Every other read fault applies.
        self.inner
            .read_bytes_if_exists_bounded(uri, max_bytes)
            .await
    }
    async fn write_text(&self, uri: &str, contents: &str) -> OmniResult<()> {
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
    async fn write_bytes(&self, uri: &str, contents: &[u8]) -> OmniResult<()> {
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
        // Write corruption and the staleness history stay text-only (see
        // `read_bytes_if_exists_bounded`): both are `String`-typed. Kill,
        // write faults, misdirection, completion counting and ack loss apply.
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
    async fn write_text_if_absent(&self, uri: &str, contents: &str) -> OmniResult<bool> {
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
            // The engine believes the if-absent insert landed.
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
    async fn exists(&self, uri: &str) -> OmniResult<bool> {
        // DOCUMENTED EXCLUSION: no `read_fault` here — existence probes
        // are metadata, like the latent-sector carve-out on content
        // reads, so `read_error_pct`/latency never touch them and a
        // probe consuming a lost-write's absence goes uncounted.
        // Widening this to transient faults would add draws to every
        // existing fault universe (pinned seeds shift); it rides the
        // fault-vocabulary work, not a quiet edit.
        // as-of membership (stale absence or zombie presence).
        if let Some(as_of) = self.roll_stale(self.plan.stale_read_pct)
            && let Some((state, _)) = self.state_as_of(uri, as_of)
        {
            self.count_stale_read("exists", uri, as_of);
            return Ok(state.is_some());
        }
        self.inner.exists(uri).await
    }
    async fn rename_text(&self, from_uri: &str, to_uri: &str) -> OmniResult<()> {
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
            // write_fault's census entry carried from_uri; the store also
            // GAINS to_uri — record it too, or the bottom-listing
            // reconciliation misreads the destination as a bypass write.
            crate::write_census::record("adapter", "rename_text", to_uri, self.active());
            self.staleness_record(from_uri, None, None);
            self.staleness_record(to_uri, moved, None);
        }
        self.lose_ack("rename_text", from_uri, out).await
    }
    async fn delete(&self, uri: &str) -> OmniResult<()> {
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
    async fn list_dir(&self, dir_uri: &str) -> OmniResult<Vec<String>> {
        self.read_fault("list_dir", dir_uri).await?;
        let mut listed = self.inner.list_dir(dir_uri).await?;
        // as-of membership (semantics on `stale_list_pct`); untracked keys
        // keep fresh membership (unknowable).
        if let Some(as_of) = self.roll_stale(self.plan.stale_list_pct) {
            // Collect candidates first, then query as-of state — state_as_of
            // takes the same lock (non-reentrant).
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
    ) -> OmniResult<Vec<String>> {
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
    async fn read_text_versioned(&self, uri: &str) -> OmniResult<(String, String)> {
        self.read_fault("read_text_versioned", uri).await?;
        self.latent_fault("read_text_versioned", uri)?;
        self.note_persisted_read("read_text_versioned", uri);
        // the stale (content, token) PAIR — consistent with
        // each other, both old. A later CAS with the stale token fails
        // cleanly at the strict head: the "read stale, CAS saves you"
        // path, exercised. Served only when the as-of state has BOTH
        // halves (a base entry captured pre-armed, or a CAS-recorded
        // write); content-only history serves fresh.
        if let Some(as_of) = self.roll_stale(self.plan.stale_read_pct)
            && let Some((Some(text), Some(token))) = self.state_as_of(uri, as_of)
        {
            self.count_stale_read("read_text_versioned", uri, as_of);
            return Ok((self.maybe_corrupt("read_text_versioned", uri, text), token));
        }
        // Corrupt the CONTENT only, never the version token: a lying version
        // string is a CAS-metadata consistency fault (a different fault realm,
        // with the staleness family), not a byte-level content lie.
        let (text, version) = self.inner.read_text_versioned(uri).await?;
        Ok((
            self.maybe_corrupt("read_text_versioned", uri, text),
            version,
        ))
    }
    async fn write_text_if_match(
        &self,
        uri: &str,
        contents: &str,
        expected_version: &str,
    ) -> OmniResult<Option<String>> {
        // Gauge BEFORE write_fault, like every other write method: a c=0
        // cut parks inside write_fault and asserts the gauge reads 1.
        let _in_flight = self.kill.as_ref().map(|k| k.enter_write());
        // CAS: lose/misdirect EXCLUDED (fabricating a version token is a
        // consistency lie); write-time corruption allowed
        // (content mutated, CAS semantics intact). The CAS itself is NEVER
        // stale — it executes at the strict head (the real providers'
        // contract, and the axis's judgeability anchor).
        let _ = self.write_fault("write_text_if_match", uri, false).await?;
        let stored = match self.maybe_corrupt_write("write_text_if_match", uri, contents) {
            Some(s) => s,
            None => contents.to_string(),
        };
        self.staleness_base(uri).await;
        // The CAS is ack-loss's crown jewel: lose the ack of a SUCCESSFUL
        // compare-and-swap and the caller's retry compares against a
        // version its own first attempt already advanced — the
        // self-collision scenario (does the engine misread it as a
        // conflict with another writer?).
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
    async fn delete_prefix(&self, prefix_uri: &str) -> OmniResult<()> {
        let _in_flight = self.kill.as_ref().map(|k| k.enter_write());
        if let WriteFate::Lost = self.write_fault("delete_prefix", prefix_uri, true).await? {
            return Ok(());
        }
        let out = self.inner.delete_prefix(prefix_uri).await;
        if out.is_ok() {
            self.count_completion("delete_prefix", prefix_uri);
        }
        if out.is_ok() && self.staleness_on() {
            // Every tracked key under the prefix is now deleted at head.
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

/// Read the WHOLE observable store — branch list plus every branch's persons
/// and edges — in the model's deterministic order. A branch that lists but
/// cannot be read (torn create/delete) panics inside the readers: that IS the
/// oracle for torn branch state.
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
        // Boxed: the read path's future state is large and this runs nested
        // inside crash/reconcile frames (2 MiB test stack).
        let persons = Box::pin(person_rows_on(db, &name)).await;
        let edges = Box::pin(knows_pairs_on(db, &name)).await;
        out.push((name, persons, edges));
    }
    out
}

/// The recovery-obligation observation channel: sidecar residue under
/// `__recovery/`. ONE lookup shared by reconcile, the final audit, and the
/// channel-validation test (`dst_residue_channel_sees_planted_file` — the
/// permanent canary: if the engine ever moves the sidecar directory, that
/// test goes red instead of this oracle silently reading an empty
/// nonexistent path forever, the exact trap an earlier audit of this oracle walked into).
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

/// record main's history as it happens: after each op (and at
/// the boundaries), read the head commit id; when it moved, snapshot the
/// model's CURRENT main state under that id. Self-synchronizing: it doesn't
/// matter which op kinds produce commits (mutations, loads, merges,
/// maintenance) — whatever advances the head gets an entry paired with the
/// model state the claim channel asserts for that moment.
/// Coherence dependency for keep-serving universes: a mid-watch capture
/// pairs the CURRENT head with a model that excludes the deferred op —
/// sound because a pending strand never advances the manifest head (a
/// partial multi-table commit does not publish), and every head-advancing
/// entry heal resolves the watch within its own iteration.
async fn capture_history(db: &Omnigraph, main: &Model, history: &mut Vec<(String, Model)>) {
    assert_eq!(
        db.schema_source().as_str(),
        schema_with_extras(main.schema_extras),
        "history capture must use the schema accepted by the workload model"
    );
    // Boxed: composes with the big engine op futures in run_universe's poll
    // frame (2 MiB test-stack trait).
    let head = Box::pin(db.resolve_snapshot("main"))
        .await
        .expect("resolve main head")
        .to_string();
    if history.last().map(|(id, _)| id != &head).unwrap_or(true) {
        history.push((head, main.clone()));
    }
}

/// the TIME-TRAVEL ORACLE: at final audit, RE-READ every
/// recorded commit through the engine's history surface and compare against
/// the model's memory of that moment. Two nets:
///
/// 1. **Snapshot equality** (unambiguous): persons via the raw scan and
///    edges via a REAL TRAVERSAL, both pinned to `ReadTarget::Snapshot`,
///    must equal the recorded model state — for EVERY commit in the
///    universe's history. A recovery or maintenance op that corrupts the
///    PAST while preserving the head passed every oracle before this one.
/// 2. **Conservative Person diff** over adjacent commits via the graph diff
///    (`diff_page`, every page): every model-changed name must appear in the
///    engine's changes, every engine-reported Delete must be a model delete, and
///    engine deletes may not exceed model deletes. Deliberately one-sided
///    where semantics are ambiguous (a value-equal upsert may legitimately
///    surface as an engine Update the model-diff can't see) — no guessing,
///    per the ghost-tie-break lesson. Edge diffs ride on net 1 (edge change
///    ids are ULIDs, not model-addressable pairs).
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

/// Every change of the graph diff `from` → `to` within `scope`, page by page.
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

/// PHYSICAL-CHANNEL ORACLE (third audit channel, the one that counts rows): per
/// branch, `export_jsonl` (no query machinery) must equal the model's physical
/// expectation — persons exactly, Knows = every row ∪ ghosts, duplicates kept.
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

/// INPUT CONTRACT — the catalog reads `world` to judge the refusal; a
/// post-ruling world is the correct input (the engine state that produced
/// the refusal included the healed strand). Every member must be an
/// ENTRY-TIME refusal with no durable effects: the no-interrupt resolution
/// path relies on that property, and a future member with durable effects
/// would silently break it. The dead-target member below covers ops whose
/// model target a ruling removed.
fn is_legal_rejection(
    err: &OmniError,
    world: &WorldModel,
    wop: &WorldOp,
    expected_conflict: bool,
) -> bool {
    // Dead-target member: an op whose target is absent from the (post-
    // ruling) world fails legally per se — the engine refuses a missing
    // branch with its not-found/already-exists spellings, entry-time and
    // effect-free. Without this member a mid-watch heal that changes
    // branch topology turns a correct refusal into a false LegalClaim red.
    if !op_targets_live(world, wop) {
        return true;
    }
    let text = format!("{err:?}");
    if text.contains(FAULT_MARKER) {
        return true;
    }
    // a lost acknowledgement is a legal failure — the op's
    // effects may well be durable; reconcile arbitrates which picture holds.
    if text.contains(ACK_LOSS_MARKER) {
        return true;
    }
    // a latent sector error is an injected (honest, marked)
    // fault — legal like FAULT_MARKER. Engine-born detection errors from
    // CORRUPTED reads carry no marker by construction; those are legalized
    // by ledger-overlap attribution at the call site, not here.
    if text.contains(LATENT_MARKER) {
        return true;
    }
    if expected_conflict && is_merge_conflict_err(err) {
        return true;
    }
    // RI hypothesis: deleting a person with live edges may be refused.
    // `state_of_opt`: the branch can be absent from a post-ruling world.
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
    // Mono-branch hypothesis: the engine refuses a schema apply while any
    // non-main branch exists (entry-time, effect-free — discovered by the
    // schema-face requalification's first seed scan). Predictable from the
    // model's branch map, so the refusal is legal exactly when the model
    // agrees a branch exists; a refusal on a branchless world stays red.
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

/// A read-only observer cannot refresh the writer or run its recovery. In this
/// serial universe, the same main manifest version pins the same branch row,
/// including its native name, attempt ID, Lance identifier and fork point.
/// A registered branch may still be waiting for its tree.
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
        // A new create request can only refuse the name the original create
        // registered. The refusal must leave the same lifetime on disk.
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

/// Classify schema settlement against the two schemas the workload permits.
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

/// How a failed op's world state settled after reconcile + recovery reopen.
/// Declaration order IS the arbitration's preference order (`Ord`):
/// more-applied wins ties.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ReconcileOutcome {
    /// The op left no trace (rolled back / never landed).
    NotApplied,
    /// A create's row landed and its tree did not: the branch is listed by
    /// name and refuses reads `branch_not_ready` until a delete retires it.
    Registered,
    /// A delete's tombstone landed and its retired row did not: the branch is
    /// listed by name and refuses reads `branch_deleted` until a delete reruns.
    Tombstoned,
    /// The fork-survives half-state: a crashed `LoadFork`'s implicit fork
    /// survived while the load itself rolled back — a durable base-state
    /// branch with none of the payload. Known, documented behavior (Azim's
    /// pending fork-survives contract call), accepted for exactly this op kind.
    ForkOnly,
    /// The op survived recovery (rolled forward / was already durable).
    Applied,
    /// Both the original unkeyed edge insert and its retry survived.
    AppliedTwice,
}

impl ReconcileOutcome {
    /// Fold this outcome's effect into the model — the ONE spelling of the
    /// outcome→apply match.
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

/// MAINTENANCE-OBLIGATION ORACLES. For empty-model-delta
/// maintenance ops (Optimize/Cleanup/EnsureIndices) the two-sided crash
/// contract's hypotheses COINCIDE — their reconcile verdicts are ties
/// (measured: Optimize alone owns 44% of all crash states), so a maintenance
/// death was judged only on bricks and residue. These obligations give
/// those deaths content. Runs AFTER reconcile (recovery reopen done, world
/// model arbitrated), fault-suspended by the caller — the engine is judged,
/// not the injected weather. Returns true iff the dead op was maintenance
/// and the obligation pass ran (feeds `UniverseReport.maintenance_reruns`).
///
/// (1) IDEMPOTENT CONVERGENCE — rerun the SAME op; it must succeed. A
///     crashed maintenance op must never wedge its own retry (the
///     reopen-heals / cleanup-brick failure shape, this time asserted).
/// (2) HEAD READABLE AFTER CLEANUP — post-crashed-Cleanup, the whole
///     observable world must read back equal to the model via real
///     traversal: a partial GC that dropped a manifest-referenced version
///     dies here instead of hiding behind the tie-verdict.
/// (3) INDEX-DATA CONSISTENCY — post-crashed-Optimize/EnsureIndices, the
///     three-arm traversal differential must hold IMMEDIATELY (the
///     oracle, whose seeded-CSR-bug red proof carries over) — a corrupted
///     index can't wait for the next scheduled check where a heal might
///     mask it.
///
/// Sensitivity: `Scenario.fail_maintenance_rerun` arms a REAL
/// engine failpoint around the rerun so the convergence assert provably
/// fires — `dst_sensitivity_maintenance_rerun_failure_is_red`.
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
    // (1) Idempotent convergence.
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
            // (2) Whole observable world back via real traversal.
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
            // (3) Index-data consistency, immediately — the traversal funnel
            // reused under the MAINTENANCE tag (a red here is the obligation
            // firing, not the standalone differential).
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

/// Reopen over the same storage after a failure — the recovery sweep. The
/// caller drops the failed handle first. Carries the DOUBLE-FAULT lever
/// (kill the FIRST recovery sweep mid-pass, then prove a second clean
/// reopen still converges) and the bounded retry: the recovery sweep can
/// ITSELF hit injected faults (it writes sidecars) — a real client
/// retries. Bounded and seeded, so still deterministic. Used by
/// [`reconcile_after_failure`].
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
        // Best-effort double fault: if the window IS on this crash's recovery
        // path, the first recovery sweep dies here and we prove a SECOND clean reopen
        // still converges (below). If it isn't reached, no double fault
        // happened — window reachability is workload-dependent (the hunt's
        // lesson); fall through to the normal reopen either way.
        let _ = Box::pin(Omnigraph::open_with_storage(root, storage.clone())).await;
        // guard drops here → recovery crash no longer scheduled for the real reopen below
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

/// Per-table errors from the last Cleanup, retained for fault attribution.
static LAST_CLEANUP_DEFERRED: std::sync::LazyLock<
    Mutex<std::collections::HashMap<String, BTreeMap<String, String>>>,
> = std::sync::LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));

/// Compare workload-captured heads and fork bases without consulting collector roots.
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

/// Snapshot the model's current heads and the bases saved when its branches forked.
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

/// Retained paths stay readable, and successful table sweeps leave neither
/// published garbage nor provably dead staging manifests.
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

/// RECOVERY-OBLIGATION ORACLE (2026-08-12, from the seeded-recovery-no-op
/// honesty experiment): the state hypotheses alone CANNOT distinguish a
/// correct rollback from a recovery that silently did nothing — "not
/// applied" is always legal, and the barrier carve-out excuses subsequent
/// rejections. With heal_pending_sidecars_roll_forward stubbed to a
/// no-op, 25 of 26 tests stayed green; only the discovery-5 pin (which
/// asserts the healing SIDE-EFFECT) went red. So assert recovery's
/// obligation, not just state legality: a successful read-write reopen
/// leaves no sidecar residue (the reopen-heals contract).
/// Runs fault-suspended (callers suspend around reconcile), so this read
/// is clean. Used by [`reconcile_after_failure`].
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

/// Actor the engine signs rollback and legacy-sidecar recovery commits with; an
/// exact-protocol roll-forward (v3/v4/v7/v8, every sidecar the current writer
/// emits) publishes the writer's actor, so a writer commit is one NOT signed so.
const RECOVERY_ACTOR: &str = "omnigraph:recovery";

/// Newest graph commit id on `branch`, `None` when the branch has no readable
/// history (dead target, damaged store).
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
    /// Liveness mode (`Scenario::keep_handle`): judge the aftermath on the
    /// SAME live handle instead of reopening — a real client's view. Crash
    /// universes never set it (a dead process has no handle to keep).
    keep_handle: bool,
}

/// Judge the failed op and its optional retry, then reopen and enforce
/// recovery monotonicity. Unrelated unjudged ops require watch reconciliation.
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
    // A dead-target op has exactly one legal outcome — NotApplied — enforced
    // below at the outcome derivation and the tie-break gate, not just the
    // `as_with` build.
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
        // Liveness contract: the same live handle keeps serving and, once
        // faults pass, writing — the aftermath is judged through it with no
        // reopen anywhere in the universe.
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
        // Fork-survives oracle: the implicit fork is a fully published branch create;
        // recovery must never delete it (it may still roll the LOAD forward).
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
        // Includes the dead-target case: `as_with == as_model` there, and
        // the Applied arm above is gated off so the collapse cannot be
        // mislabeled Applied (and the caller's `outcome.apply` stays a
        // no-op instead of panicking or overwriting a slot).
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
    // Which channel the ruling rests on — recorded so the run tables carry
    // observed provenance, never an assumption (canary lesson).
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

/// TRAVERSAL-MODE DIFFERENTIAL: the engine's two complete
/// Expand implementations (per-hop INDEXED scans vs the in-memory CSR walk)
/// must agree with each other AND the model in every state a universe can
/// produce — post-crash, post-merge, post-optimize, fault survivors — not
/// just proptest's clean stores. The model arm covers the common-mode blind
/// spot (#474: both gated modes shared the visited gate and AGREED on the
/// wrong answer). The third arm is the BOUND-EDGE spelling, which scans
/// rows without the gate: its disagreement with the gated modes must equal
/// the ghost set EXACTLY — #474's known inconsistency as a modeled,
/// continuously-checked delta (flips to plain equality when the fix lands).
/// Observer note: a forced-CSR read may build/cache the graph index — a
/// deterministic cache-warming side effect auto mode could equally cause;
/// accepted and recorded.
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
        // Bound arm: gated ∪ ghosts, exactly.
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

/// Named anomaly classes for the session oracle (Elle-style: the failure
/// carries its own triage).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionAnomaly {
    /// The bystander's view matches NO recorded (or current) state — a view
    /// no version of the store ever had. Always a bug.
    FabricatedState,
    /// The bystander's view matches only states OLDER than one it already
    /// served — the session-guarantee "monotonic reads" violated.
    NonMonotonicRead,
}

/// One session's observed main view: (person rows, Knows pairs).
pub type PersonRow = (String, i64, i64);
pub type EdgePair = (String, String);
pub type SessionState = (Vec<PersonRow>, Vec<EdgePair>);

/// Pure classifier for the bystander contract: a never-writing session may
/// lawfully be BEHIND, never incoherent. Its view must equal SOME state in
/// `states` (searched newest-first, so duplicate states resolve to the
/// newest index), at an index not older than the last it served. Pure so
/// the honesty proofs can unit-test it without an engine.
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

/// the SESSION ORACLE: three sessions, three contracts.
///
/// - ACTOR (performed every op): strict equality with FRESH — it just did
///   the op, no excuse to differ. On mismatch the MODEL arbitrates (fresh
///   reads through the open path and is NOT read-path-independent; a
///   `fresh != model` verdict indicts the open path itself).
/// - BYSTANDER (born at universe start, never writes — the server's
///   warm-idle shape): COHERENCE — view ∈ recorded history ∪ {current},
///   monotone. The current world state is a legal member because the
///   history capture at loop top records the PREVIOUS op's head; a
///   read-time-fresh bystander lawfully sees the not-yet-captured present.
/// - FRESH (read-only open per check, dropped): the stateless control arm.
///
/// `do_catch_up` runs the SCHEDULED cure check: `sync_branch("main")` on
/// the bystander (side-effect-free resync — deliberately NOT `refresh()`,
/// whose roll-forward healer would perturb the world the oracle judges),
/// after which the bystander must equal fresh (`StaleAfterSync`).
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

    // Schema fingerprint — the dimension row equality cannot see
    // (the schema-add finding lives here).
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
    // The not-yet-captured present is a legal (and the newest) member.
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
        // Synced ⇒ at the newest known state.
        *bystander_last = Some(states.len().saturating_sub(1));
    }
}

// ------------------------------------------------------------ crash window --

/// What happened when an op ran under a scheduled crash window.
enum CrashOutcome {
    /// The window is not on this op's path — the op simply succeeded.
    OpSucceeded,
    /// The op failed for its OWN legal reason (model-predicted merge
    /// conflict), not the scheduled window — no crash to reconcile.
    LegalRejection,
    /// The window was hit inside cleanup's per-table pass: cleanup reported
    /// the table's error and returned, so nothing died, but the table is
    /// owed the retry a crashed cleanup gets.
    CleanupDeferred,
    /// The window was hit; reconcile ran; `outcome` = how the op settled,
    /// `channel` = the observation channel(s) the arbitration rested on
    /// (values documented on `UniverseReport::reconcile_verdicts`).
    Crashed {
        outcome: ReconcileOutcome,
        channel: &'static str,
    },
}

/// Was the scheduled window hit inside this cleanup? Cleanup catches a
/// table's error into that table's row, so the window's error text is in
/// the deferrals the op recorded rather than in its result. This covers
/// returned per-table errors only; warning-only native-fork reconciliation
/// failures are not exposed through this channel.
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
    // Reconcile runs FAULT-SUSPENDED like the kill and injected-fault
    // reconciles: its reopen-retry loop legalizes only FAULT_MARKER, so
    // composed weather (ack-loss, latent reads) landing inside the
    // reconcile would otherwise mint false crash-contract verdicts.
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

/// Classification of one die-during-birth universe against the BIRTH
/// CONTRACT: a store whose init died mid-sequence must open
/// cleanly, fail with a truthful diagnosis, or be cleanly re-initializable on
/// the same root — never a misdiagnosed permanent brick. Today's engine has
/// ONE known brick (#483's torn-init misdiagnosis); it is pinned as its
/// own variant so `dst_birth_contract_sweep` keeps hunting for NEW classes without
/// re-flagging the already-filed #483 brick.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BirthOutcome {
    /// Init reported success despite the scheduled window (not on the
    /// executed path, or absorbed) and the store is usable.
    InitSurvived,
    /// Init died; a plain reopen succeeds and the store is usable — the
    /// pure lost-acknowledgement shape (all durable steps completed).
    DiedThenOpensClean,
    /// Init died; reopen refuses; a plain re-init on the SAME root succeeds
    /// and the store is then usable — clean recovery.
    DiedThenReinitRecovers,
    /// Init died; reopen refuses with #483's KNOWN misdiagnosis ("created by
    /// omnigraph 0.3.1 or earlier") and re-init fails in its known phase-4
    /// shapes — the #483 brick, carved out like the version collision.
    KnownTornInitBrick,
    /// Init died; reopen AND re-init both refuse in a shape that is NOT the
    /// filed #483 brick — a new birth-contract violation class.
    /// `dst_birth_contract_sweep` treats any occurrence as a finding.
    /// Messages are root-normalized.
    Stuck { reopen: String, reinit: String },
}

#[cfg(feature = "failpoints")]
fn normalize_birth_msg(msg: &str, root: &str) -> String {
    let mut out = msg.replace(root, "<root>");
    out.truncate(160);
    out
}

/// Run ONE die-during-birth universe: schedule a crash at `window`, attempt
/// init on a fresh
/// in-memory world, then judge the resulting store against the birth
/// contract. Deterministic (fixed-seed runtime, no workload randomness);
/// `dst_birth_contract_sweep` runs each window twice and asserts identical outcomes.
#[cfg(feature = "failpoints")]
pub fn run_birth_universe(root: &'static str, window: &'static str) -> BirthOutcome {
    // DELIBERATELY NOT INSTALLED: seeded ULID/clock seams, entropy
    // arming, and the 16 MiB universe thread — birth universes run a
    // fixed handful of init calls with no workload randomness and no
    // deep engine futures; per-call Box::pin covers the stack.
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

        // Birth-contract reds route through DET_BIRTH like the sibling
        // open-crash universe, so fleet failure rows carry the detector.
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
                        // RO must agree with RW — a split-brain birth state
                        // (RW refuses, RO serves) would be its own finding.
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
                                // #483's filed brick: the ancient-version
                                // misdiagnosis + its known re-init refusals.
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

/// Death-during-OPEN sibling: init + load CLEAN, then schedule a crash at
/// `window` over a reopen. Contract: an injected open failure must be
/// EFFECT-FREE — the next (no-crash) open must succeed with the data intact.
/// Returns whether the crash-scheduled open actually failed (false = window
/// not on the open path).
#[cfg(feature = "failpoints")]
pub fn run_open_crash_universe(root: &'static str, window: &'static str) -> bool {
    // Same deliberate omissions as `run_birth_universe` (its note).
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

/// Can `wop` be applied to this model at all? Guards every panic
/// `apply_world` can raise ("live branch" on `Data`, the `BranchMerge`
/// source index, `BranchDelete` of an absent name) plus the create dual:
/// a `BranchCreate` of a name the model already holds is physically
/// impossible (the engine refuses an existing name), and building it
/// would overwrite the slot and rule provenance on a phantom composition.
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

/// META ORACLE — strict replay, detector-tagged: two same-seed
/// reports must be equal, row order included. The pins' comparison funnel;
/// a red names (HarnessOutput, StrictReplay) in its recorded row.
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

/// Render a caught universe panic as a repro-bearing message. MAY SPAN
/// LINES (a violation's `observed` can embed newlines — e.g. the strict
/// replay diff); the fleet's FAILURE_JSON row is the single-line form.
/// Detector-tagged violations render their `detector=` field —
/// the fleet's failure records carry it without any caller change.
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
    /// Holds the storage seam for the universe's lifetime: every handle the
    /// engine opens (init, reopen, read-only bystander) is decorated with the
    /// same `FailingStorage` the universe built.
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

/// The storage-seam behavior: hands back the universe's one `FailingStorage`,
/// ignoring the base adapter the engine offers (the instance already wraps it).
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

/// Run the Rust recipe using its existing root seed and fault-plan seeds.
pub fn run_universe(root: &str, scenario: &Scenario) -> UniverseReport {
    match run_universe_caught(root, scenario) {
        Ok(report) => report,
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

/// Retain detector panic payloads while the shared executor finalizes resources.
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
                    TEST_SCHEMA,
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

        // Model = the loaded fixture, edges included; branch-aware world.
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
        // history baseline (the fixture-load commit) — captured
        // before fault injection enables so the baseline read is clean.
        let mut history: Vec<(String, Model)> = Vec::new();
        let mut fork_bases: BTreeMap<String, (String, Model)> = BTreeMap::new();
        let mut history_verified_from: usize = 0;
        Box::pin(capture_history(&db, &world.main, &mut history)).await;

        // the BYSTANDER session — born now (clean store), never
        // writes, read at every session check. The server's warm-idle shape.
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
        // milestone plan for a reach target (empty otherwise).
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
        // Reopens performed while judging failures (reconcile / crash
        // recovery). A `keep_handle` universe must end with zero.
        let mut reopens = 0usize;
        let mut client_retries = 0usize;
        let mut maintenance_reruns = 0usize;
        let mut schema_applies = 0usize;
        let mut writer_claims = 0usize;
        let mut writes_on_claimed = 0usize;
        let mut reconcile_verdicts: Vec<(String, String, String)> = Vec::new();
        let known_issues: Vec<String> = Vec::new();
        // attributed detections — op failures whose reads
        // crossed the damage ledger (see the exec-site snapshot below).
        let mut corruption_detections: Vec<String> = Vec::new();
        // Targeted-scheduling state: pending until the (skip+1)-th
        // family-matching op has been crash-executed (or probe-executed).
        let (mut match_pending, mut match_skip) = match sc.crash_on_match {
            Some((_, skip)) => (true, skip),
            None => (false, 0),
        };
        let (mut setup_pending, mut setup_skip) = match sc.setup_crash {
            Some((_, skip)) => (true, skip),
            None => (false, 0),
        };
        let crossed_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // The persistent record-only census probe over the whole
        // universe — recoveries and audits included. Held to universe end.
        #[cfg(feature = "failpoints")]
        let _persistent_probe = sc.probe_window.map(|w| {
            let flag = crossed_flag.clone();
            omnigraph::seams::catalog::decide(w)
                .unwrap_or_else(|| panic!("harness window {w} names no catalog seam"))
                .observe(move || flag.store(true, std::sync::atomic::Ordering::SeqCst))
        });

        for i in 0..sc.ops {
            // record the PREVIOUS op's head advance (oracle read,
            // fault-suspended; consecutive same-head captures dedupe).
            if !sc.ablate_history {
                if let Some(f) = &failing {
                    f.suspend();
                }
                crate::cost::set_label("_history");
                Box::pin(capture_history(&db, &world.main, &mut history)).await;
                if let Some(f) = &failing {
                    f.resume();
                }
            }

            // Emit any due milestone op (see `Scenario::reach_target`),
            // else fall through to ordinary sampling.
            let wop = milestone_op(
                &reach_steps,
                &mut reach_progress,
                sc.ops - i,
                &mut rng,
                &world,
                &mut next_ver,
            )
            .unwrap_or_else(|| {
                // An Optimize builds missing indexes too: while the recipe
                // still owes its index build, a sampled one would leave that
                // build nothing to do, so the sampler draws again.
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
            // RETENTION HORIZON: `cleanup(keep_versions: 1)`
            // retires old table versions, so history recorded before a
            // cleanup is no longer RELIABLY readable (GC is lazy and
            // per-table — older entries are neither provably readable nor
            // provably gone). Truncate the verified history to the current
            // head instead of guessing; conservative on any cleanup ATTEMPT
            // (a crashed cleanup may have GC'd partially). Found by the
            // oracle's own first run. NOTE (issue candidate, Azim judges): a
            // time-travel read below the horizon surfaces a raw UNTYPED
            // Lance "Dataset ... manifest was not found" — no typed
            // retention error, nothing names cleanup as the cause.
            if matches!(
                &wop,
                WorldOp::Data {
                    op: Op::Cleanup,
                    ..
                }
            ) {
                // Marker, not a drain: the
                // history oracle re-reads STORAGE and must respect the
                // horizon, but the bystander-membership check is pure
                // model-side — retention can't invalidate it, so the full
                // list stays.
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
            // Debug aid: DST_OP_LOG=1 prints each sampled op — turns any
            // failing universe's seed line into a full repro transcript
            // (this is how the version collision and the liveness-oracle bug were
            // minimized).
            if crate::harness::debug_knobs::OP_LOG.load(std::sync::atomic::Ordering::Relaxed)
                || std::env::var("DST_OP_LOG").is_ok()
            {
                println!("  op[{i}] conflict_predicted={expected_conflict} {wop:?}");
            }
            // Bench counting pass: attribute the coming storage actions to
            // this op kind (no-op when the cost ledger is disarmed).
            crate::cost::set_label(&crate::cost::debug_head(&wop));

            // Unified crash trigger: blind index (`crash_at`), the setup
            // crash, or targeted family match (`crash_on_match`, which waits
            // for the setup) — at most one crash per op.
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
            // `probe_only` probes a scheduled window instead of crashing it;
            // the setup is always a real crash.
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
                // a maintenance death, or a cleanup the window left owing a
                // table, gets its obligations judged, fault-suspended. Gated
                // on the target still existing: a same-iteration ruling can
                // remove it, and the convergence rerun would fail "not
                // found" — a false red, not a divergence.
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
                            // The rerun is a cleanup ATTEMPT — same
                            // retention-horizon truncation as mainline.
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

            // attribution window: snapshot the damage ledger's
            // event counter around the op. Corruption-born engine errors are
            // unmarkable by construction (the error is the ENGINE's own
            // detection, born from parsing our damaged bytes), so
            // attribution is by overlap: the counter advanced during the op
            // iff at least one of its reads was damaged. Oracle windows are
            // fault-suspended, so between-op reads never advance it.
            let damage_before = failing.as_ref().map(|f| f.damage_events()).unwrap_or(0);

            // Crossing probe: install a record-only callback over exactly the
            // matched op, then run it through the NORMAL path — the guard
            // drops right after the op so verification reads can't blur the
            // attribution.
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

            // the dead flag — not the error text, not even the
            // op's verdict — is the authority. The dying op may surface a
            // LATER internal write's post-mortem error instead of the fatal
            // write's, or ABSORB the loss entirely and claim success (a
            // best-effort write, the reopen-heals class — observed on the
            // first enumeration run: k=1 landed in a swallowed write and the op
            // returned Ok). Either way: revive (the process-restart analog),
            // disarm (one death per universe, like crash windows), and let
            // reconcile arbitrate what actually landed.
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
                // a maintenance death gets its obligations
                // judged, fault-suspended. Gated on the target still
                // existing — same rule as the crash-window arm: a ruling
                // can remove it, and the rerun would false-red "not found".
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
                        // A merge the model predicted as conflicting MUST NOT
                        // succeed — dual-hypothesis assert (H-B lives here).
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
                        // maintenance rewrites physical layout —
                        // prime invalidation moment; force a session check.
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
                        // One damage snapshot for the WHOLE failure handling:
                        // persisted-damage consumption counts through
                        // suspension by design, so a post-resolution read of
                        // the ledger would blame this op for the resolution's
                        // own reads. Captured once, pre-resolution, shared by
                        // the uncertainty classifier and the attribution
                        // below.
                        let damaged_now = failing.as_ref().map(|f| f.damage_events()).unwrap_or(0)
                            > damage_before;
                        // attributed detection: this op's reads
                        // crossed the damage ledger, so its (engine-born,
                        // unmarked) failure is the detection half of the
                        // detected-or-harmless contract — legal, recorded
                        // for typed-vs-raw triage. Detection quality is
                        // first-contact evidence, not a pass/fail axis yet.
                        if damaged_now {
                            // Root-normalized: the report must stay
                            // root-independent so same-seed universes on
                            // different roots replay-compare equal.
                            let text = format!("{err:?}").replace(root, "<root>");
                            let snippet: String = text.chars().take(240).collect();
                            corruption_detections.push(format!("op{i} {wop:?}: {snippet}"));
                        }
                        // A typed `RecoveryRequired` reaching this check
                        // reds — a correct tripwire: no v1-shaped universe
                        // can produce one (every failure reconciles in its
                        // own iteration, and no workload writer arms a
                        // recovery operation).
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
                            // A lost acknowledgement may follow the create's
                            // branch-row CAS. Reconciliation below must prove
                            // the exact branch that the retry reports exists.
                            retry_saw_branch = matches!((&wop, &retry),
                                (WorldOp::BranchCreate { name }, Err(OmniError::BranchExists { branch, live }))
                                if branch == name && live == name);
                            retry_effect = RetryEffect::from_result(&err, &retry);
                        }
                        // ack-loss failures MUST reconcile —
                        // their effects are usually durable, and only the
                        // two-picture arbitration can decide Applied vs
                        // NotApplied (silently assuming "failed ⇒
                        // invisible" was v0's original bug).
                        let fault_verdict: Option<(ReconcileOutcome, &'static str, &'static str)> =
                            if format!("{err:?}").contains(FAULT_MARKER)
                                || format!("{err:?}").contains(ACK_LOSS_MARKER)
                                || damaged_now
                            {
                                // The engine arms recovery and bars
                                // writes until reopen — behave like a real client.
                                // Reconcile runs fault-suspended (reopen-under-storm
                                // resilience proven in the pre-suspension run).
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

            // CONTINUOUS VERIFICATION (slatedb's verify_* idea, exact-model
            // strength): every third op the WHOLE world — branch list plus
            // every branch's persons and edges — must equal the model NOW,
            // and one live query must agree on membership.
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
                    // (membership query below stays live under
                    // ablate_world_match — the split's whole point)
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
                // both Expand modes + the bound arm, on main,
                // in whatever state the universe is in right now.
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
                // the session oracle — on the verification
                // cadence AND immediately after maintenance ops; every 3rd
                // session check runs the scheduled catch-up (the cure as an
                // invariant).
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

        // Closing traffic: its reads bill to `_close`, never the last op's
        // row.
        crate::cost::set_label("_close");

        // Closing oracle phase runs on clean storage — under its own cost
        // label, so the loop's final op row never absorbs the closing
        // traffic (the 1-op floor cells made that pollution visible;
        // measured: ~36 l.put of closing ensure_indices landing on the
        // last op's row).
        crate::cost::set_label("_close");
        if let Some(f) = &failing {
            f.suspend();
        }
        // LIVENESS lever: convergence must COMPLETE, not merely be correct.
        // A hung future trips this bound; a consistent-but-deadlocked system
        // is the failure mode all the state oracles are blind to.
        //
        // BOUND ON THE REAL CLOCK (fix 2026-08-10, the virtual-timeout root cause):
        // under start_paused, tokio AUTO-ADVANCES virtual time whenever the
        // runtime idles — and since de-vendoring, index compute dispatches to
        // the foreign lance-cpu OS thread again, so a virtual-time timeout
        // elapses instantly while real cross-thread work is still running
        // (regression pins: dst_liveness_oracle_survives_cross_thread_work +
        // the zero-op control). resume() switches to the real clock for the
        // guarded await (deadlock-only detector; 120s wall on a toy fixture),
        // pause() restores virtual time for the rest of the universe.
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
        // closing capture — the loop's final op plus the closing
        // ensure_indices' own commit, if it made one.
        Box::pin(capture_history(&db, &world.main, &mut history)).await;

        // CORRUPTION AXIS (persisted tier) — pre-reopen residue evidence: injected lost
        // deletes / misdirected writes park sidecar residue with NO failure
        // routing through reconcile. Record what is parked and by which
        // verb (attributed against the persisted ledger) BEFORE the final
        // reopen heals; the post-reopen assert below then holds the
        // reopen-heals contract over injected residue too —
        // recorded, never excused.
        let mut attributed_residue: Vec<String> = Vec::new();
        if let Some(f) = &failing {
            let ledger = f.persisted_damage_snapshot();
            if !ledger.is_empty() {
                for uri in recovery_residue(&storage, root).await {
                    if let Some(verb) = ledger.get(&uri) {
                        // Root-normalized: the report replay-compares
                        // across roots.
                        attributed_residue.push(format!("{verb} {}", uri.replace(root, "<root>")));
                    }
                }
            }
        }

        // Durability + full oracle through a FRESH read-write handle.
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
        // Recovery obligation at QUIESCE (audit follow-up): reconcile
        // asserts residue-emptiness only when a failure routed through it —
        // a legal rejection without reconcile could park residue to the end
        // of the universe unexamined. No universe ends owing recovery work.
        // Persisted tier: injected residue must ALSO heal on this reopen — the
        // message names the injected verb when the survivor is attributed.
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
        // the physical channel (row dump via export_jsonl) must agree too.
        detectors::tagged(
            DET_PHYSICAL,
            sc.ops,
            Box::pin(assert_physical_matches(&db, &world, "final reopen")),
        )
        .await;
        assert_collector_invariants(&db, sc.ops, false, false).await;
        // both Expand modes + the bound arm, every branch.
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
        // the history channel — the PAST must still be intact,
        // not just the present; every recorded commit at or after the
        // retention horizon re-read through the time-travel surface.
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
        // convergence at quiesce (VOPR pattern): no session may
        // end the universe wedged; catch-up forced so the bystander must
        // land on the present.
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

        // Query-channel variant: the READ-ONLY open path must agree (main;
        // branch reads through the read-only path are a candidate widening).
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

        // Full-read-path digest: compiler→DataFusion read, row order included.
        let query_digest = query_main(&db, MUTATION_QUERIES, "all_persons", &Default::default())
            .await
            .expect("query-digest read must succeed on a quiesced universe")
            .to_rust_json()
            .expect("query-digest rows render as JSON")
            .to_string();

        // OCC invariant, per branch (cross-branch id reuse is legal — shared
        // fork lineage — so uniqueness is asserted within each history).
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
        // WRITE CENSUS bottom listings: with weather and kill cleared,
        // read each realm's store from below (the surface a bypass writer
        // cannot avoid) so the census test can reconcile recorded writes
        // against ground truth.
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

// Pure-classifier honesty (unit level): the mutation
// functions must provably change text, respect char boundaries, and be
// deterministic in their inputs. The universe-level per-verb non-vacuity
// pins live in `tests/scenarios.rs` (the corruption pins).
#[cfg(test)]
mod corruption_verb_tests {
    use super::{bit_rot_text, truncate_text};

    #[test]
    fn bit_rot_always_changes_and_respects_char_boundaries() {
        // Unicode content (the hostile-key alphabet's class): mutation must
        // land on a char, never mid-codepoint, at every position.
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

    /// Every `(place, admitted action)` pair the table offers a case is driven
    /// through the real hooks, so a pair the row admits and no hook applies is
    /// a red test rather than a case that silently never delivers.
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

        // A different live branch can also produce BranchExists. The lost
        // request could not have registered the requested child in this case.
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
            capture_history(&db, &world.main, &mut history).await;
            db.apply_schema(&schema_with_extras(1)).await.unwrap();
            world.main.schema_extras = 1;
            capture_history(&db, &world.main, &mut history).await;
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
            capture_history(&db, &world.main, &mut history).await;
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
                // The base is the manifest main pins; a table's first write
                // also leaves the effect beneath its full-text declaration,
                // a link no commit pins.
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
