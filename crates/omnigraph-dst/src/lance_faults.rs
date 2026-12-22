//! Lance-realm fault injection.
//!
//! `FaultPlan` weather reaches two realms: omnigraph's `StorageAdapter`
//! (manifest / write queue / sidecars) via `FailingStorage`, and — this
//! module — Lance's own table IO (data files, txn files, its commit
//! protocol), which resolves through the engine's process-wide Lance
//! `ObjectStoreRegistry`. The engine's `object_store_seam` hooks the stores;
//! this module installs the decorator, wrapping each store so it consults the
//! active universe's [`LanceFaultState`].
//!
//! Discipline mirrors the adapter-realm injector (`FailingStorage`):
//! - the state's OWN SplitMix64 stream (derived from `FaultPlan.seed` with a
//!   realm salt, so both realms ride one seed tree without sharing draws);
//! - marked errors (`FAULT_MARKER`) so the workload classifies injected
//!   failures as legal rejections;
//! - enable gate (init + fixture load run clean) and oracle suspension,
//!   both forwarded from `FailingStorage` so every existing call site
//!   toggles both realms at once;
//! - latency charged in VIRTUAL time (`tokio::time::sleep`) when the
//!   runtime's clock is paused — the in-suite universes; the lane B
//!   child runs an unpaused runtime, so its weather latency sleeps real
//!   (bounded) milliseconds.
//!
//! The decorator is installed once per process ([`install`]); with no active
//! state (or a disabled one) it is a pure passthrough, so clean universes
//! and non-fault tests are unaffected.

use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::BoxStream;
use omnigraph::object_store_seam::DecorateObjectStore;
use omnigraph::seams::{Behavior, Global, Installed};

use object_store::ObjectStoreExt as _;
use object_store::path::Path as OsPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use url::Url;

use crate::harness::{FAULT_MARKER, FaultPlan, KillState};
use crate::rand::SplitMix64;

/// Realm salt: the Lance-realm stream derives from the same plan seed as the
/// adapter realm but never shares draws with it (call orders differ between
/// realms; separate streams keep each realm's sequence self-consistent).
const LANCE_REALM_SALT: u64 = 0x4C41_4E43_455F_4453;

/// Per-universe fault state for the Lance realm. Same knobs and gates as the
/// adapter-realm `FailingStorage`, consulted globally by the installed
/// provider's stores (the registry outlives universes; the state does not).
///
/// SELF-SYNCHRONIZING randomness (first-run lesson): a single sequential
/// stream made the fault decisions a function of GLOBAL call order, and the
/// known ~2% residual scheduling flip reorders Lance-internal calls — one
/// swapped call cascaded into a different injection set and broke replay
/// identity. Each decision now derives from
/// `(seed, op, location, nth-call-to-that-(op,location))`, so a benign
/// reorder of DIFFERENT calls changes nothing and replay is robust to the
/// residual (same principle as the history oracle's self-synchronizing
/// recording).
#[derive(Debug)]
pub struct LanceFaultState {
    seed: u64,
    /// Per-(op, location) call counters — the self-synchronizing index.
    counters: Mutex<std::collections::HashMap<(String, String), u64>>,
    /// The ack-loss hook's OWN counter namespace: `lose_ack` decisions never
    /// consume `fault` indices, so enabling the verb cannot shift the
    /// error/latency draw sequence of an existing pinned plan.
    ack_counters: Mutex<std::collections::HashMap<(String, String), u64>>,
    error_pct: u64,
    read_error_pct: u64,
    latency_pct: u64,
    max_latency_ms: u64,
    ack_loss_pct: u64,
    enabled: AtomicBool,
    suspended: AtomicBool,
    injected: AtomicUsize,
    acks_lost: AtomicUsize,
}

/// FNV-1a — tiny, dependency-free, deterministic across processes (never
/// `DefaultHasher`, whose keys are per-process random).
fn fnv1a(s: &str) -> u64 {
    let mut h: u64 = 0xCBF2_9CE4_8422_2325;
    for b in s.as_bytes() {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01B3);
    }
    h
}

impl LanceFaultState {
    pub fn from_plan(plan: &FaultPlan) -> Arc<Self> {
        Arc::new(Self {
            seed: plan.seed ^ LANCE_REALM_SALT,
            counters: Mutex::new(std::collections::HashMap::new()),
            ack_counters: Mutex::new(std::collections::HashMap::new()),
            error_pct: plan.error_pct,
            read_error_pct: plan.read_error_pct,
            latency_pct: plan.latency_pct,
            max_latency_ms: plan.max_latency_ms,
            ack_loss_pct: plan.ack_loss_pct,
            enabled: AtomicBool::new(false),
            suspended: AtomicBool::new(false),
            injected: AtomicUsize::new(0),
            acks_lost: AtomicUsize::new(0),
        })
    }

    pub fn enable(&self) {
        self.enabled.store(true, Ordering::SeqCst);
    }

    pub fn suspend(&self) {
        self.suspended.store(true, Ordering::SeqCst);
    }

    pub fn resume(&self) {
        self.suspended.store(false, Ordering::SeqCst);
    }

    /// Injected-error count for the whole universe (report evidence that the
    /// realm actually saw weather).
    pub fn injected(&self) -> usize {
        self.injected.load(Ordering::SeqCst)
    }

    /// Acknowledgements this realm actually lost (report evidence the
    /// durable-but-denied direction saw action).
    pub fn acks_lost(&self) -> usize {
        self.acks_lost.load(Ordering::SeqCst)
    }

    /// The ack-loss hook, Lance realm: call AFTER the inner store confirmed a
    /// write-class call — the mirror of the adapter realm's `lose_ack`, and
    /// the position IS the semantics: the effect is DURABLE, only the
    /// acknowledgement is lost (the shape a dropped S3 200 produces). Covers
    /// data and txn files, and the `__manifest` dataset's commit puts — the
    /// graph-publication door itself. Self-synchronizing like `fault`, on its
    /// own counter namespace and with distinct rotations, so the decision
    /// depends only on `(seed, op, location, nth-ack-of-that-pair)`.
    fn lose_ack(&self, op: &str, location: &str) -> object_store::Result<()> {
        if self.ack_loss_pct == 0 || !self.active() {
            return Ok(());
        }
        let n = {
            let mut counters = self.ack_counters.lock().unwrap();
            let slot = counters
                .entry((op.to_string(), location.to_string()))
                .or_insert(0);
            let v = *slot;
            *slot += 1;
            v
        };
        let mut rng = SplitMix64(
            self.seed
                ^ fnv1a(op).rotate_left(17)
                ^ fnv1a(location).rotate_left(47)
                ^ n.wrapping_mul(0x9E37_79B9_7F4A_7C15),
        );
        if rng.below(100) < self.ack_loss_pct {
            self.acks_lost.fetch_add(1, Ordering::SeqCst);
            return Err(object_store::Error::Generic {
                store: "dst-lance-realm",
                source: format!("{}: lance {op} {location}", crate::harness::ACK_LOSS_MARKER)
                    .into(),
            });
        }
        Ok(())
    }

    fn active(&self) -> bool {
        self.enabled.load(Ordering::SeqCst) && !self.suspended.load(Ordering::SeqCst)
    }

    async fn fault(&self, read: bool, op: &str, location: &str) -> object_store::Result<()> {
        if !self.active() {
            return Ok(());
        }
        let (err_roll, lat_roll, lat_ms) = {
            let n = {
                let mut counters = self.counters.lock().unwrap();
                let slot = counters
                    .entry((op.to_string(), location.to_string()))
                    .or_insert(0);
                let v = *slot;
                *slot += 1;
                v
            };
            let mut rng = SplitMix64(
                self.seed
                    ^ fnv1a(op)
                    ^ fnv1a(location).rotate_left(31)
                    ^ n.wrapping_mul(0x9E37_79B9_7F4A_7C15),
            );
            (
                rng.below(100),
                rng.below(100),
                1 + rng.below(self.max_latency_ms.max(1)),
            )
        };
        if lat_roll < self.latency_pct {
            tokio::time::sleep(Duration::from_millis(lat_ms)).await;
        }
        let pct = if read {
            self.read_error_pct
        } else {
            self.error_pct
        };
        if err_roll < pct {
            self.injected.fetch_add(1, Ordering::SeqCst);
            return Err(object_store::Error::Generic {
                store: "dst-lance-realm",
                source: format!("{FAULT_MARKER}: lance {op} {location}").into(),
            });
        }
        Ok(())
    }
}

/// The active universe's Lance-realm state. Written by `run_universe`
/// (unconditionally at universe start, cleared at end); read by every store
/// call. Universes are sequential per process, so one slot suffices.
static ACTIVE: RwLock<Option<Arc<LanceFaultState>>> = RwLock::new(None);

pub fn set_active(state: Option<Arc<LanceFaultState>>) {
    *ACTIVE.write().unwrap() = state;
}

fn active_state() -> Option<Arc<LanceFaultState>> {
    ACTIVE.read().unwrap().clone()
}

/// The concurrent universe's arbiter,
/// reachable from this realm's decorator: (scheduler, writers count). Set
/// by `run_concurrent_universe` when `seam_schedule` is on, cleared before
/// the final audit. With the slot empty every call passes ungated (zero
/// change for sequential universes and clean tests).
static SEAM_SCHED: RwLock<Option<(Arc<crate::concurrent::SeamScheduler>, usize)>> =
    RwLock::new(None);

pub fn set_seam_scheduler(s: Option<(Arc<crate::concurrent::SeamScheduler>, usize)>) {
    *SEAM_SCHED.write().unwrap() = s;
}

fn seam_scheduler() -> Option<(Arc<crate::concurrent::SeamScheduler>, usize)> {
    SEAM_SCHED.read().unwrap().clone()
}

/// Thread-name attribution: the actors' OS threads carry their
/// identities — `dst-writer-N` (scheduler id N), `dst-branch-actor` (id =
/// writers), `dst-maintenance` (id = writers+1), `dst-schema-actor` (id =
/// writers+2). Lance-realm calls executed
/// INLINE on an actor's thread inherit its name and take turns; calls from
/// Lance's own pool threads (lance-cpu, lance-io) carry other names and run
/// UNGATED — the measured coverage gap (`note_unattributed`), never a
/// silent one.
fn actor_from_thread(writers: usize) -> Option<usize> {
    let t = std::thread::current();
    let name = t.name()?;
    if let Some(n) = name.strip_prefix("dst-writer-") {
        return n.parse::<usize>().ok();
    }
    match name {
        "dst-branch-actor" => Some(writers),
        "dst-maintenance" => Some(writers + 1),
        "dst-schema-actor" => Some(writers + 2),
        _ => None,
    }
}

/// The VIOLATION-TIER CANARY (Lance-realm bytes verb):
/// targeted one-shot corruption of a `get` RESPONSE — the cell where
/// silent acceptance is structurally possible, because the persisted-tier
/// census measured Lance has NO checksums on data pages or manifests.
/// The canary flips one seeded byte in the nth response whose path
/// contains `substring`; the instrument then proves the flipped byte
/// either reds a channel (silent lie CAUGHT — the canary's purpose) or
/// hits structural validation (the detection map fills). Slot-based and
/// default-None: zero cost and zero draw impact for every other test.
pub struct BytesCanary {
    pub substring: String,
    /// Corrupt the nth matching read (0-based).
    pub nth: usize,
    /// Seeded byte position (reduced modulo the payload length).
    pub offset_seed: u64,
    hits: AtomicUsize,
    fired_at: Mutex<Option<(String, usize)>>,
}

impl BytesCanary {
    pub fn new(substring: &str, nth: usize, offset_seed: u64) -> Arc<Self> {
        Arc::new(Self {
            substring: substring.to_string(),
            nth,
            offset_seed,
            hits: AtomicUsize::new(0),
            fired_at: Mutex::new(None),
        })
    }
    /// (path, byte offset) of the delivered lie, if it fired.
    pub fn fired_at(&self) -> Option<(String, usize)> {
        self.fired_at.lock().unwrap().clone()
    }
}

static BYTES_CANARY: RwLock<Option<Arc<BytesCanary>>> = RwLock::new(None);

pub fn set_bytes_canary(c: Option<Arc<BytesCanary>>) {
    *BYTES_CANARY.write().unwrap() = c;
}

fn bytes_canary() -> Option<Arc<BytesCanary>> {
    BYTES_CANARY.read().unwrap().clone()
}

/// the crash-state enumeration's Lance-realm hook — the same
/// `KillState` the adapter realm consults, so ONE counter sees every
/// durable write. Set/cleared by `run_universe` alongside `ACTIVE`.
static KILL: RwLock<Option<Arc<KillState>>> = RwLock::new(None);

pub fn set_kill(state: Option<Arc<KillState>>) {
    *KILL.write().unwrap() = state;
}

fn kill_state() -> Option<Arc<KillState>> {
    KILL.read().unwrap().clone()
}

/// Completion-cut hook, Lance realm — the mirror of
/// `FailingStorage::count_completion`: call AFTER the inner store
/// confirmed the write.
fn count_lance_completion(op: &str, location: &str) {
    if let Some(k) = kill_state() {
        k.on_completion(op, location);
    }
}

/// Ack-loss cut, Lance realm: call AFTER `count_lance_completion` — the
/// write landed and was counted durable; this hook may still drop the
/// caller's acknowledgement (see [`LanceFaultState::lose_ack`]).
fn lose_lance_ack(op: &str, location: &str) -> object_store::Result<()> {
    match active_state() {
        Some(state) => state.lose_ack(op, location),
        None => Ok(()),
    }
}

async fn fault(
    read: bool,
    op: &str,
    location: &str,
) -> object_store::Result<Option<crate::concurrent::SeamGuard>> {
    // The arbiter's turn comes FIRST and the returned guard is held by the
    // CALLER across delegation, so the granted turn spans the fault decision
    // AND the store effect. Unattributed threads take no turn and consume no
    // draws (see `SeamScheduler::lance_turns`).
    let turn = match seam_scheduler() {
        Some((sched, writers)) => match actor_from_thread(writers) {
            Some(actor) => {
                // Metadata rides in so the directed hold (the park-the-deleter recipe)
                // can pattern-match branch-refs traffic.
                let g = sched.enter_call(actor, op, location);
                if g.is_some() {
                    sched.note_lance_turn();
                    // Trace probe: printed AFTER the grant, so
                    // lines appear in true serialization order.
                    if location.contains("_refs") && std::env::var("DST_HOLD_TRACE").is_ok() {
                        println!("dst hold refs [actor={actor} op={op} loc={location}]");
                    }
                }
                g
            }
            None => {
                sched.note_unattributed();
                None
            }
        },
        None => None,
    };
    // Death first (a dead process performs nothing), fault rolls second,
    // the kill COUNT last — a fault-rejected call never reaches the store,
    // so it is not a crash-distinguishable durable write (mirrors the
    // adapter realm's ordering; audit improvement 2026-08-12).
    if let Some(k) = kill_state()
        && let Err(msg) = k.refuse_if_dead(op, location)
    {
        return Err(object_store::Error::Generic {
            store: "dst-kill",
            source: msg.into(),
        });
    }
    if !read {
        let counting = kill_state().map(|k| k.counting()).unwrap_or(false);
        crate::write_census::record("lance", op, location, counting);
    }
    if let Some(state) = active_state() {
        state.fault(read, op, location).await?;
    }
    if !read
        && let Some(k) = kill_state()
        && let Err(msg) = k.on_write(op, location)
    {
        return Err(object_store::Error::Generic {
            store: "dst-kill",
            source: msg.into(),
        });
    }
    Ok(turn)
}

/// A targeted rule for the two requests the seeded weather cannot aim at:
/// the put-if-absent of a numbered `__manifest` version, the graph's one
/// publication request, and the `__manifest` transaction-file put Lance
/// sends before it. Slot-based and default-None, like the bytes canary: zero
/// cost and zero draw impact for every other test.
#[derive(Debug)]
pub struct PublicationFault {
    pub target: PublicationTarget,
    pub mode: PublicationFaultMode,
    remaining: AtomicUsize,
    hits: AtomicUsize,
}

/// Which publication request a [`PublicationFault`] aims at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PublicationTarget {
    /// `__manifest/_versions/<n>.manifest`, created only if absent.
    ManifestVersion,
    /// `__manifest/_transactions/*.txn`, written before the manifest.
    TransactionFile,
}

/// The precise put the store received, runnable once after its caller disappears.
pub type HeldPut = (
    OsPath,
    futures::future::BoxFuture<'static, object_store::Result<PutResult>>,
);

/// A put the store holds back while its caller keeps waiting: its key, and the
/// release that lets it through to the store and back to the caller.
pub type PausedPut = (OsPath, tokio::sync::oneshot::Sender<()>);

/// What a [`PublicationFault`] does to a request it hits.
#[derive(Clone, Debug)]
pub enum PublicationFaultMode {
    /// Fail unapplied with an error the caller cannot tell from a request
    /// that applied: a 5xx, a timeout, a reset.
    Unanswered,
    /// Fail unapplied as a throttled request does.
    Throttled,
    /// Apply, then lose the acknowledgement.
    LostAck,
    /// Fail at once, and apply the request this long after its caller gave
    /// up on it: an abandoned request that lands late.
    LandsLate(Duration),
    /// Deliver the complete request to the test and leave the caller awaiting its reply.
    Hold(tokio::sync::mpsc::Sender<HeldPut>),
    /// Fail at once with an error the caller cannot tell from a request that applied, and
    /// deliver every request hit to the test with the bytes it carried: `LandsLate` with the
    /// landing in the test's hands. The caller may issue its request again; the test sees
    /// each issue and decides which lands.
    Abandon(tokio::sync::mpsc::Sender<(HeldPut, Vec<u8>)>),
    /// Hold the request back until the test releases it, then send it and answer the
    /// caller, which waited: other requests reach the store in between.
    Pause(tokio::sync::mpsc::Sender<PausedPut>),
}

impl PublicationFault {
    /// Hit the next `times` matching requests.
    pub fn new(target: PublicationTarget, mode: PublicationFaultMode, times: usize) -> Arc<Self> {
        Arc::new(Self {
            target,
            mode,
            remaining: AtomicUsize::new(times),
            hits: AtomicUsize::new(0),
        })
    }

    /// How many requests the rule hit.
    pub fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }

    /// Stop hitting requests: the store answers again.
    pub fn heal(&self) {
        self.remaining.store(0, Ordering::SeqCst);
    }

    fn take(&self, location: &str, opts: &PutOptions) -> bool {
        let target = if location.contains("__manifest/_transactions/") && location.ends_with(".txn")
        {
            PublicationTarget::TransactionFile
        } else if location.contains("__manifest/_versions/")
            && matches!(opts.mode, object_store::PutMode::Create)
            && location
                .rsplit('/')
                .next()
                .and_then(|name| name.strip_suffix(".manifest"))
                .is_some_and(|stem| !stem.is_empty() && stem.bytes().all(|b| b.is_ascii_digit()))
        {
            PublicationTarget::ManifestVersion
        } else {
            return false;
        };
        if target != self.target {
            return false;
        }
        let taken = self
            .remaining
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok();
        if taken {
            self.hits.fetch_add(1, Ordering::SeqCst);
        }
        taken
    }
}

static PUBLICATION_FAULT: RwLock<Option<Arc<PublicationFault>>> = RwLock::new(None);

pub fn set_publication_fault(fault: Option<Arc<PublicationFault>>) {
    *PUBLICATION_FAULT.write().unwrap() = fault;
}

/// One fault on the next conditional create of a `__manifest` version, armed until this is
/// dropped. The fault is process-wide: it is taken out again however its user ends, also when
/// a future holding this is dropped or unwinds, so it cannot hit a later test.
struct ArmedManifestCreate(Arc<PublicationFault>);

impl ArmedManifestCreate {
    fn new(mode: PublicationFaultMode, times: usize) -> Self {
        let fault = PublicationFault::new(PublicationTarget::ManifestVersion, mode, times);
        set_publication_fault(Some(Arc::clone(&fault)));
        Self(fault)
    }

    /// The request the fault delivered is of a `__manifest` version, and the fault hit `times`
    /// requests.
    fn delivered(&self, key: &OsPath, times: usize) {
        assert_eq!(
            self.0.hits(),
            times,
            "the fault hit every request it aimed at"
        );
        assert!(
            key.as_ref().contains("/__manifest/_versions/"),
            "the request is a `__manifest` version: {key}"
        );
    }
}

impl Drop for ArmedManifestCreate {
    fn drop(&mut self) {
        set_publication_fault(None);
    }
}

/// Run `call` until the store holds its conditional create of a `__manifest`
/// version, and stop waiting for it there: the held request, or the answer of
/// a call that ended without sending one. The call is dropped before its
/// reply, so the request stays in flight with no sender waiting.
///
/// # Panics
/// When the outcome and the fault's count disagree: a held request the fault
/// did not hit once, a held key that is no `__manifest` version, or a call
/// that ended although the fault held a request of it.
pub async fn hold_manifest_create<T>(call: impl Future<Output = T>) -> Result<HeldPut, T> {
    let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
    let armed = ArmedManifestCreate::new(PublicationFaultMode::Hold(sender), 1);
    let outcome = tokio::select! {
        result = call => Err(result),
        received = receiver.recv() => {
            Ok(received.expect("the fault's sender lives as long as the fault"))
        }
    };
    match &outcome {
        Ok((key, _)) => armed.delivered(key, 1),
        Err(_) => assert_eq!(
            armed.0.hits(),
            0,
            "the call ended although its manifest create was held"
        ),
    }
    outcome
}

/// Run `call` to its end with its conditional create of a `__manifest` version
/// answered by an error that says nothing about the outcome, every time the
/// caller issues it (the engine issues a manifest request again
/// `omnigraph::manifest_request_reissues()` times before it gives up). The
/// first request is handed back: the caller's answer is lost and the request
/// lands when the test sends it, or never. `None` when the call sent no such
/// request.
///
/// # Panics
/// When a request was handed back and the fault did not hit every issue of
/// it, when its key is no `__manifest` version, or when an issue differs from
/// the first in its key or its bytes: a request issued again is the same
/// conditional request, and one aimed elsewhere could land beside the first.
pub async fn abandon_manifest_create<T>(call: impl Future<Output = T>) -> (T, Option<HeldPut>) {
    let times = 1 + omnigraph::manifest_request_reissues();
    let (sender, mut receiver) = tokio::sync::mpsc::channel(times);
    let armed = ArmedManifestCreate::new(PublicationFaultMode::Abandon(sender), times);
    let answer = call.await;
    let mut issues = Vec::new();
    while let Ok(issue) = receiver.try_recv() {
        issues.push(issue);
    }
    let mut issues = issues.into_iter();
    let Some((first, body)) = issues.next() else {
        assert_eq!(armed.0.hits(), 0, "a request was hit and not handed back");
        return (answer, None);
    };
    armed.delivered(&first.0, times);
    for (n, ((key, _), again)) in issues.enumerate() {
        assert_eq!(
            key,
            first.0,
            "issue {} of the abandoned manifest create targets another key than the first",
            n + 2
        );
        assert!(
            again == body,
            "issue {} of the abandoned manifest create on {key} carries other bytes than the first",
            n + 2
        );
    }
    (answer, Some(first))
}

/// The next conditional create of a `__manifest` version is held back while
/// its caller keeps waiting, until the test releases it: another publication
/// can land first, so the paused create then loses its version. Later creates
/// pass. Dropping this takes the fault out.
pub struct PausedManifestCreate {
    armed: ArmedManifestCreate,
    receiver: tokio::sync::mpsc::Receiver<PausedPut>,
}

impl PausedManifestCreate {
    pub fn arm() -> Self {
        let (sender, receiver) = tokio::sync::mpsc::channel(1);
        Self {
            armed: ArmedManifestCreate::new(PublicationFaultMode::Pause(sender), 1),
            receiver,
        }
    }

    /// The paused request: its key and its release. Pending until a caller sends one.
    ///
    /// # Panics
    /// When the request is not the fault's one hit, or its key is no `__manifest` version.
    pub async fn paused(&mut self) -> PausedPut {
        let paused = self
            .receiver
            .recv()
            .await
            .expect("the fault's sender lives as long as the fault");
        self.armed.delivered(&paused.0, 1);
        paused
    }
}

fn publication_fault() -> Option<Arc<PublicationFault>> {
    PUBLICATION_FAULT.read().unwrap().clone()
}

fn publication_error(text: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "dst-lance-realm",
        source: format!("{FAULT_MARKER}: {text}").into(),
    }
}

static INSTALLED: OnceLock<Installed<dyn DecorateObjectStore, Global<dyn DecorateObjectStore>>> =
    OnceLock::new();

/// WRITE CENSUS bottom-count: every key the Lance realm's store currently
/// holds for `root`, flat. Constructed through the registry provider (the
/// same route the engine takes), listed with no prefix filter — the store
/// contents are ground truth regardless of the read path, so this is the
/// from-below half of the census reconciliation for the table realm.
/// SHARED-MEMORY SCHEME ONLY (its one caller is the in-suite census);
/// pointing the census at a lane B file root needs a scheme parameter.
/// EVERY failure arm PANICS — construction errors AND per-item listing
/// errors: a partial or empty listing would make the census's
/// store-keys-subset-of-recorded check vacuously green, which is the
/// silent-success failure mode of an honesty instrument.
///
/// # Panics
/// On an unparseable root, failed store construction, or any errored
/// listing item.
pub(crate) async fn list_realm_keys(root: &str) -> Vec<String> {
    let registry = omnigraph::dst_lance_store_registry();
    let provider = registry
        .get_provider("shared-memory")
        .expect("census bottom listing: shared-memory provider missing from the registry");
    let url = Url::parse(root)
        .unwrap_or_else(|e| panic!("census bottom listing: unparseable root {root}: {e}"));
    let store = provider
        .new_store(url, &lance_io::object_store::ObjectStoreParams::default())
        .await
        .unwrap_or_else(|e| panic!("census bottom listing: store construction failed: {e}"));
    let mut out = Vec::new();
    let mut stream = store.inner.list(None);
    while let Some(item) = stream.next().await {
        let meta =
            item.unwrap_or_else(|e| panic!("census bottom listing: errored listing item: {e}"));
        out.push(meta.location.to_string());
    }
    out
}

/// Install the fault-injecting decorator on the engine's Lance-realm
/// object-store seam, which covers the `shared-memory` and `file` schemes
/// (`omnigraph::object_store_seam`). Idempotent; the guard lives in a
/// process-wide `OnceLock`, so it never drops and the install is permanent.
pub fn install() {
    INSTALLED.get_or_init(|| {
        omnigraph::object_store_seam::OBJECT_STORE.install(Arc::new(LanceFaultDecorator))
    });
}

/// The seam behavior: every Lance-realm store becomes a
/// [`FaultInjectingOsStore`] over the base store the engine's hook built.
struct LanceFaultDecorator;

impl Behavior for LanceFaultDecorator {}

impl DecorateObjectStore for LanceFaultDecorator {
    fn wrap(&self, base: Arc<dyn object_store::ObjectStore>) -> Arc<dyn object_store::ObjectStore> {
        Arc::new(FaultInjectingOsStore { inner: base })
    }
}

/// The decorator over the `object_store::ObjectStore` trait: fault roll
/// first, then delegate. Defaulted trait methods (`get_ranges`,
/// `list_with_offset`, `rename_opts`, plus the `ObjectStoreExt` surface)
/// route through these required methods, so every Lance-realm call rolls.
/// Multipart uploads roll at initiation only (per-part faults are a future
/// refinement).
#[derive(Debug)]
struct FaultInjectingOsStore {
    inner: Arc<dyn object_store::ObjectStore>,
}

impl fmt::Display for FaultInjectingOsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DstFaultInjecting({})", self.inner)
    }
}

#[async_trait]
impl object_store::ObjectStore for FaultInjectingOsStore {
    async fn put_opts(
        &self,
        location: &OsPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        crate::cost::tally_at("l.put", payload.content_length() as u64, location.as_ref());
        if let Some(rule) = publication_fault()
            && rule.take(location.as_ref(), &opts)
        {
            return match &rule.mode {
                PublicationFaultMode::Unanswered => {
                    Err(publication_error("publication request unanswered"))
                }
                PublicationFaultMode::Throttled => Err(publication_error(
                    "<Code>SlowDown</Code><Message>Please reduce your request rate.</Message>",
                )),
                PublicationFaultMode::LostAck => {
                    self.inner.put_opts(location, payload, opts).await?;
                    Err(publication_error("publication acknowledgement lost"))
                }
                PublicationFaultMode::LandsLate(delay) => {
                    let delay = *delay;
                    let inner = Arc::clone(&self.inner);
                    let location = location.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(delay).await;
                        let _ = inner.put_opts(&location, payload, opts).await;
                    });
                    Err(publication_error("publication request abandoned"))
                }
                PublicationFaultMode::Hold(sender) => {
                    let inner = Arc::clone(&self.inner);
                    let path = location.clone();
                    sender
                        .try_send((
                            location.clone(),
                            Box::pin(async move { inner.put_opts(&path, payload, opts).await }),
                        ))
                        .expect("the test receives the single in-flight request");
                    std::future::pending().await
                }
                PublicationFaultMode::Abandon(sender) => {
                    let inner = Arc::clone(&self.inner);
                    let path = location.clone();
                    let body: Vec<u8> = payload
                        .iter()
                        .flat_map(|chunk| chunk.iter().copied())
                        .collect();
                    sender
                        .try_send((
                            (
                                location.clone(),
                                Box::pin(async move { inner.put_opts(&path, payload, opts).await }),
                            ),
                            body,
                        ))
                        .expect("the test receives every issue of the request");
                    Err(publication_error("publication request abandoned"))
                }
                PublicationFaultMode::Pause(sender) => {
                    let (release, released) = tokio::sync::oneshot::channel();
                    sender
                        .try_send((location.clone(), release))
                        .expect("the test receives the single paused request");
                    // A release the test dropped lets the request through as well.
                    let _ = released.await;
                    self.inner.put_opts(location, payload, opts).await
                }
            };
        }
        let _in_flight = kill_state().map(|k| k.enter_write());
        let _turn = fault(false, "put", location.as_ref()).await?;
        let out = self.inner.put_opts(location, payload, opts).await;
        if out.is_ok() {
            count_lance_completion("put", location.as_ref());
            lose_lance_ack("put", location.as_ref())?;
        }
        out
    }

    async fn put_multipart_opts(
        &self,
        location: &OsPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        crate::cost::tally_at("l.put_multipart", 0, location.as_ref());
        let _turn = fault(false, "put_multipart", location.as_ref()).await?;
        assert!(
            kill_state().is_none(),
            "multipart upload under completion-cut counting: per-part writes are \
             NOT counted or faulted; build the per-part MultipartUpload hook \
             before any lane B workload crosses the multipart threshold"
        );
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &OsPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let _turn = fault(true, "get", location.as_ref()).await?;
        let head = options.head;
        let result = self.inner.get_opts(location, options).await?;
        // The golden counts a HEAD as `l.get`; only the instrument's path
        // log tells the two apart, and carries the byte range read.
        if head {
            crate::cost::tally_at("l.get", result.meta.size, &format!("{location}#head"));
        } else {
            crate::cost::tally_at(
                "l.get",
                result.meta.size,
                &format!("{location}#{:?}", result.range),
            );
        }
        // The violation-tier canary: flip one seeded byte in
        // the targeted response. Rebuild the GetResult around the mutated
        // payload (same meta/range/attributes — a LIE, not a truncation).
        if let Some(canary) = bytes_canary()
            && location.as_ref().contains(&canary.substring)
        {
            let hit = canary.hits.fetch_add(1, Ordering::SeqCst);
            if hit == canary.nth {
                let meta = result.meta.clone();
                let range = result.range.clone();
                let attributes = result.attributes.clone();
                let extensions = result.extensions.clone();
                let mut data = result.bytes().await?.to_vec();
                if !data.is_empty() {
                    let off = (canary.offset_seed as usize) % data.len();
                    data[off] ^= 0xFF;
                    *canary.fired_at.lock().unwrap() = Some((location.to_string(), off));
                }
                let corrupted = bytes::Bytes::from(data);
                return Ok(GetResult {
                    payload: object_store::GetResultPayload::Stream(
                        futures::stream::once(async move { Ok(corrupted) }).boxed(),
                    ),
                    meta,
                    range,
                    attributes,
                    extensions,
                });
            }
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<OsPath>>,
    ) -> BoxStream<'static, object_store::Result<OsPath>> {
        // PER-ITEM rolls (audit improvement 2026-08-12): a stream delete
        // performs one durable effect PER OBJECT. Initiation-only injection
        // collapsed a whole cleanup into a single all-or-nothing state —
        // mid-stream crash states (PARTIAL cleanup) were unmanufacturable
        // and every k landing in a bulk delete judged the same world.
        // Item-by-item delegation preserves the memory store's semantics
        // (its bulk path is sequential individual deletions) while giving
        // faults and the kill counter one decision per object.
        let inner = Arc::clone(&self.inner);
        locations
            .then(move |path_res| {
                let inner = Arc::clone(&inner);
                async move {
                    let path = path_res?;
                    crate::cost::tally_at("l.delete", 0, path.as_ref());
                    let _in_flight = kill_state().map(|k| k.enter_write());
                    let _turn = fault(false, "delete", path.as_ref()).await?;
                    inner.delete(&path).await?;
                    count_lance_completion("delete", path.as_ref());
                    lose_lance_ack("delete", path.as_ref())?;
                    Ok(path)
                }
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&OsPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.cloned();
        futures::stream::once(async move {
            let label = prefix.as_ref().map(|p| p.to_string()).unwrap_or_default();
            match fault(true, "list", &label).await {
                Ok(_turn) => {
                    crate::cost::tally_at("l.list", 0, &label);
                    inner.list(prefix.as_ref())
                }
                Err(e) => futures::stream::once(futures::future::ready(Err(e))).boxed(),
            }
        })
        .flatten()
        .boxed()
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&OsPath>,
    ) -> object_store::Result<ListResult> {
        let label = prefix.map(|p| p.to_string()).unwrap_or_default();
        crate::cost::tally_at("l.list", 0, &label);
        let _turn = fault(true, "list_with_delimiter", &label).await?;
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &OsPath,
        to: &OsPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        crate::cost::tally_at("l.copy", 0, from.as_ref());
        let _in_flight = kill_state().map(|k| k.enter_write());
        let _turn = fault(false, "copy", from.as_ref()).await?;
        let out = self.inner.copy_opts(from, to, options).await;
        if out.is_ok() {
            count_lance_completion("copy", from.as_ref());
            lose_lance_ack("copy", from.as_ref())?;
        }
        out
    }
}
