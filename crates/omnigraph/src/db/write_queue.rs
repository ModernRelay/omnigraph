//! The gates that make one operation wait for another inside this process.
//!
//! Every handle on one graph root shares them. They are not what makes a write
//! safe: a write becomes visible only through the manifest CAS (ADR 0067), which
//! also decides between processes. The gates keep a second writer on one
//! `(table_key, branch)` from doing work that would be thrown away, and keep ref
//! deletion and fork creation away from live writers.
//!
//! ## Rules for callers
//!
//! - Take gates in one order: schema, branch, tables, read capture. Take several tables with
//!   `acquire_many`, which sorts them. Another order can deadlock.
//! - No gate is reentrant. Never take one twice on a call path.
//! - Take no gate while a write prepares (below).
//!
//! ## The schema gate
//!
//! A pass that only reads the accepted schema takes the shared side. A pass that
//! can change which view is accepted takes the exclusive side. Branch creation
//! and writer claims also take the exclusive side. Branch creation checks
//! overlapping names against the branch rows on `main`. The manifest CAS
//! registers the branch before the engine installs its native ref and tree.
//!
//! ## Read capture and cleanup
//!
//! Cleanup takes the exclusive side after the writer gates, before computing
//! its roots, and holds it through the last delete. A reader takes the shared
//! side before resolving a target and registers the captured image before
//! releasing it. A feed page resolves new images as it goes, so it holds the
//! shared side through that page. Neither path waits on a writer gate while
//! holding this one. This coordinates handles in this process only.
//!
//! ## Seams
//!
//! The gates are `table`, `branch`, `schema_shared`, `schema_exclusive`, `read_capture`, `sweep`,
//! `export` and `coordinator_cas` (`Omnigraph::install_coordinator`). Each
//! acquisition crosses `gate.<name>.acquire`, `.hold` and `.release`, so an observer
//! sees every wait. The decision is read and ignored. `export` refuses instead of
//! waiting, so it has no `acquire`, and a refused coordinator install crosses
//! `refused` in place of `hold`. The `forbidden_apis` guard refuses a new blocking
//! primitive elsewhere in `db/` and `exec/` unless it is marked as no gate.
//!
//! ## Preparation takes no gate
//!
//! A write that is sent back prepares again while it holds its branch's gates
//! ([`crate::db::reprepare`]). A gate taken during preparation would then wait for
//! itself forever. So an attempt runs inside [`preparing`] until
//! [`end_preparation`], and every acquisition in between returns an error. The scope
//! is a task-local: a task that preparation spawns does not inherit it.

use std::cell::Cell;
use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use tokio::sync::{
    Mutex as AsyncMutex, OwnedMutexGuard, OwnedRwLockReadGuard, OwnedRwLockWriteGuard,
    RwLock as AsyncRwLock,
};

use crate::error::{OmniError, Result};
use crate::seams::{DecideSeam, decide_seam};

tokio::task_local! {
    static PREPARING: Cell<bool>;
}

/// Run `attempt` as a preparation, until it calls [`end_preparation`].
///
/// The attempt is boxed because debug builds copy a large future by value through
/// each wrapper on the stack.
pub(crate) fn preparing<'a, F>(attempt: F) -> impl Future<Output = F::Output> + 'a
where
    F: Future + 'a,
{
    PREPARING.scope(Cell::new(true), Box::pin(attempt))
}

/// End the preparation at the attempt's commit point. Returns whether one was
/// running.
pub(crate) fn end_preparation() -> bool {
    PREPARING
        .try_with(|preparing| preparing.replace(false))
        .unwrap_or(false)
}

pub(crate) fn is_preparing() -> bool {
    PREPARING.try_with(Cell::get).unwrap_or(false)
}

fn refuse_while_preparing(gate: &'static str) -> Result<()> {
    if is_preparing() {
        return Err(OmniError::manifest_internal(format!(
            "a write took the {gate} gate while preparing an attempt; preparation \
             must take no writer gate, since a write sent back prepares again \
             holding its branch's gates"
        )));
    }
    Ok(())
}

/// A lock and the count of its releases.
///
/// Under the DST scheduler an unlock has no fixed place among the turns, so a waiter
/// could race it and two runs of one seed would differ. A waiter therefore tries
/// again only after it has seen `releases` move, which happens inside the releasing
/// turn.
pub(crate) struct QueueSlot {
    lock: Arc<AsyncMutex<()>>,
    releases: std::sync::atomic::AtomicU64,
    gate: &'static GateSeams,
}

impl QueueSlot {
    fn new(gate: &'static GateSeams) -> Arc<Self> {
        Arc::new(Self {
            lock: Arc::new(AsyncMutex::new(())),
            releases: std::sync::atomic::AtomicU64::new(0),
            gate,
        })
    }
}

pub(crate) struct GateSeams {
    acquire: &'static DecideSeam,
    hold: &'static DecideSeam,
    release: &'static DecideSeam,
}

decide_seam! {
    pub static GATE_TABLE_ACQUIRE = ("gate.table.acquire", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_TABLE_HOLD = ("gate.table.hold", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_TABLE_RELEASE = ("gate.table.release", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_BRANCH_ACQUIRE = ("gate.branch.acquire", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_BRANCH_HOLD = ("gate.branch.hold", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_BRANCH_RELEASE = ("gate.branch.release", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_SCHEMA_SHARED_ACQUIRE = ("gate.schema_shared.acquire", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_SCHEMA_SHARED_HOLD = ("gate.schema_shared.hold", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_SCHEMA_SHARED_RELEASE = ("gate.schema_shared.release", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_SCHEMA_EXCLUSIVE_ACQUIRE = ("gate.schema_exclusive.acquire", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_SCHEMA_EXCLUSIVE_HOLD = ("gate.schema_exclusive.hold", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_SCHEMA_EXCLUSIVE_RELEASE = ("gate.schema_exclusive.release", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_READ_CAPTURE_ACQUIRE = ("gate.read_capture.acquire", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_READ_CAPTURE_HOLD = ("gate.read_capture.hold", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_READ_CAPTURE_RELEASE = ("gate.read_capture.release", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_SWEEP_ACQUIRE = ("gate.sweep.acquire", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_SWEEP_HOLD = ("gate.sweep.hold", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_SWEEP_RELEASE = ("gate.sweep.release", Unreachable, [Fail]);
}
decide_seam! {
    /// An export cut or a destructive control owns its side of the export
    /// gate; the gate refuses instead of waiting, so it has no `acquire`.
    pub static GATE_EXPORT_HOLD = ("gate.export.hold", Unreachable, [Fail]);
}
decide_seam! {
    pub static GATE_EXPORT_RELEASE = ("gate.export.release", Unreachable, [Fail]);
}

static READ_CAPTURE_GATE: GateSeams = GateSeams {
    acquire: &GATE_READ_CAPTURE_ACQUIRE,
    hold: &GATE_READ_CAPTURE_HOLD,
    release: &GATE_READ_CAPTURE_RELEASE,
};

static SWEEP_GATE: GateSeams = GateSeams {
    acquire: &GATE_SWEEP_ACQUIRE,
    hold: &GATE_SWEEP_HOLD,
    release: &GATE_SWEEP_RELEASE,
};

static TABLE_GATE: GateSeams = GateSeams {
    acquire: &GATE_TABLE_ACQUIRE,
    hold: &GATE_TABLE_HOLD,
    release: &GATE_TABLE_RELEASE,
};

static BRANCH_GATE: GateSeams = GateSeams {
    acquire: &GATE_BRANCH_ACQUIRE,
    hold: &GATE_BRANCH_HOLD,
    release: &GATE_BRANCH_RELEASE,
};

static SCHEMA_SHARED_GATE: GateSeams = GateSeams {
    acquire: &GATE_SCHEMA_SHARED_ACQUIRE,
    hold: &GATE_SCHEMA_SHARED_HOLD,
    release: &GATE_SCHEMA_SHARED_RELEASE,
};

static SCHEMA_EXCLUSIVE_GATE: GateSeams = GateSeams {
    acquire: &GATE_SCHEMA_EXCLUSIVE_ACQUIRE,
    hold: &GATE_SCHEMA_EXCLUSIVE_HOLD,
    release: &GATE_SCHEMA_EXCLUSIVE_RELEASE,
};

pub(crate) struct QueueGuard {
    inner: Option<OwnedMutexGuard<()>>,
    slot: Arc<QueueSlot>,
}

impl Drop for QueueGuard {
    fn drop(&mut self) {
        observed(self.slot.gate.release);
        // The count moves last: a waiter that sees it move finds the lock free.
        let _turn = crate::dst_gate::turn();
        drop(self.inner.take());
        self.slot
            .releases
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Take the slot's lock. Under the DST scheduler the waiter stays in the turn loop,
/// where the scheduler can see it, and a turn with no release since its last attempt
/// does nothing.
async fn scheduled_lock(slot: Arc<QueueSlot>) -> QueueGuard {
    observed(slot.gate.acquire);
    let inner = scheduled_lock_wait(&slot).await;
    observed(slot.gate.hold);
    QueueGuard {
        inner: Some(inner),
        slot,
    }
}

async fn scheduled_lock_wait(slot: &QueueSlot) -> OwnedMutexGuard<()> {
    let mut wait_epoch: Option<u64> = None;
    loop {
        match crate::dst_gate::turn() {
            None => return Arc::clone(&slot.lock).lock_owned().await,
            Some(_turn) => {
                let epoch_now = slot.releases.load(std::sync::atomic::Ordering::SeqCst);
                if wait_epoch.is_none_or(|e| epoch_now != e) {
                    match Arc::clone(&slot.lock).try_lock_owned() {
                        Ok(guard) => return guard,
                        Err(_) => wait_epoch = Some(epoch_now),
                    }
                }
            }
        }
        tokio::task::yield_now().await;
    }
}

/// `(table_key, branch)`, `None` for main. Branches pin different versions of one
/// table, so writes on different branches must not wait for each other.
pub(crate) type TableQueueKey = (String, Option<String>);

/// A shared/exclusive gate.
///
/// A task that takes the shared side twice can wait forever behind a queued exclusive
/// waiter, because tokio's `RwLock` prefers writers. The same preference keeps writes
/// from starving a schema apply. Under the DST scheduler the seed decides the order
/// instead, so only the plain-mode unit test checks starvation.
#[derive(Default)]
pub(crate) struct SharedGateSlot {
    lock: Arc<AsyncRwLock<()>>,
    releases: std::sync::atomic::AtomicU64,
}

impl SharedGateSlot {
    fn release<G>(&self, guard: Option<G>, gate: &GateSeams) {
        observed(gate.release);
        let _turn = crate::dst_gate::turn();
        drop(guard);
        self.releases
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[must_use = "dropping the permit releases the gate"]
pub(crate) struct GatePermit<G> {
    inner: Option<G>,
    slot: Arc<SharedGateSlot>,
    gate: &'static GateSeams,
}

type SharedPermit = GatePermit<OwnedRwLockReadGuard<()>>;
type ExclusivePermit = GatePermit<OwnedRwLockWriteGuard<()>>;

impl<G> Drop for GatePermit<G> {
    fn drop(&mut self) {
        self.slot.release(self.inner.take(), self.gate);
    }
}

decide_seam! {
    /// An exclusive acquisition found the gate held and is about to queue. A test arms
    /// `observe` or `hold` here to see a queued writer instead of timing its absence.
    pub static SCHEMA_GATE_EXCLUSIVE_QUEUED = ("write_queue.schema_gate_exclusive_queued", Unreachable, [Fail]);
}

/// Cross an observation seam; the decision is read and passed.
pub(crate) fn observed(seam: &'static DecideSeam) {
    #[cfg(feature = "failpoints")]
    let _ = seam.crossed();
    #[cfg(not(feature = "failpoints"))]
    let _ = seam;
}

/// [`scheduled_lock`] for one side of a shared/exclusive gate. `queued` is crossed once, when
/// the first try fails.
async fn scheduled_permit<G>(
    slot: Arc<SharedGateSlot>,
    gate: &'static GateSeams,
    acquire: impl AsyncFnOnce(Arc<AsyncRwLock<()>>) -> G,
    try_acquire: impl Fn(Arc<AsyncRwLock<()>>) -> Option<G>,
    queued: Option<&'static DecideSeam>,
) -> GatePermit<G> {
    observed(gate.acquire);
    let inner = scheduled_wait(&slot, acquire, try_acquire, queued).await;
    observed(gate.hold);
    GatePermit {
        inner: Some(inner),
        slot,
        gate,
    }
}

async fn scheduled_wait<G>(
    slot: &SharedGateSlot,
    acquire: impl AsyncFnOnce(Arc<AsyncRwLock<()>>) -> G,
    try_acquire: impl Fn(Arc<AsyncRwLock<()>>) -> Option<G>,
    mut queued: Option<&'static DecideSeam>,
) -> G {
    let mut wait_epoch: Option<u64> = None;
    loop {
        match crate::dst_gate::turn() {
            None => {
                if let Some(guard) = try_acquire(Arc::clone(&slot.lock)) {
                    return guard;
                }
                if let Some(seam) = queued.take() {
                    observed(seam);
                }
                return acquire(Arc::clone(&slot.lock)).await;
            }
            Some(_turn) => {
                let epoch_now = slot.releases.load(std::sync::atomic::Ordering::SeqCst);
                if wait_epoch.is_none_or(|e| epoch_now != e) {
                    match try_acquire(Arc::clone(&slot.lock)) {
                        Some(guard) => return guard,
                        None => wait_epoch = Some(epoch_now),
                    }
                }
            }
        }
        if wait_epoch.is_some()
            && let Some(seam) = queued.take()
        {
            observed(seam);
        }
        tokio::task::yield_now().await;
    }
}

async fn scheduled_shared(slot: &Arc<SharedGateSlot>, gate: &'static GateSeams) -> SharedPermit {
    scheduled_permit(
        Arc::clone(slot),
        gate,
        async |lock| lock.read_owned().await,
        |lock| lock.try_read_owned().ok(),
        None,
    )
    .await
}

async fn scheduled_exclusive(
    slot: &Arc<SharedGateSlot>,
    gate: &'static GateSeams,
    queued: Option<&'static DecideSeam>,
) -> ExclusivePermit {
    scheduled_permit(
        Arc::clone(slot),
        gate,
        async |lock| lock.write_owned().await,
        |lock| lock.try_write_owned().ok(),
        queued,
    )
    .await
}

/// The gates of one write, held from revalidation through publication.
///
/// Fields drop in order: schema, branch, tables. Seeded DST runs depend on it.
#[must_use = "dropping the gates releases the write envelope"]
pub(crate) struct HeldWriteGates {
    _schema: SharedPermit,
    _branch: QueueGuard,
    _tables: Vec<QueueGuard>,
}

impl HeldWriteGates {
    pub(crate) fn new(schema: SharedPermit, branch: QueueGuard, tables: Vec<QueueGuard>) -> Self {
        Self {
            _schema: schema,
            _branch: branch,
            _tables: tables,
        }
    }
}

/// The schema and branch gates of a write that prepares again
/// ([`crate::db::reprepare::PreEffectReprepares`]). It holds them through its
/// publication, so no writer in this process can move the branch meanwhile.
#[must_use = "dropping the gates releases the branch"]
pub(crate) struct BranchWriteGates {
    branch_key: Option<String>,
    schema: SharedPermit,
    branch: QueueGuard,
}

impl BranchWriteGates {
    /// `None` for main.
    pub(crate) fn branch_key(&self) -> Option<&str> {
        self.branch_key.as_deref()
    }

    pub(crate) fn with_tables(self, tables: Vec<QueueGuard>) -> HeldWriteGates {
        HeldWriteGates::new(self.schema, self.branch, tables)
    }
}

/// The one export cut of a graph. It keeps the manager alive: the registry holds weak
/// references only, so a reopened handle could otherwise get a second gate while the
/// cut still runs.
#[must_use = "dropping the permit releases the export cut"]
pub(crate) struct ExportCutPermit {
    _manager: Arc<WriteQueueManager>,
    _permit: OwnedRwLockWriteGuard<()>,
}

/// Held by a control that can remove or reuse the path and version an export reads.
#[must_use = "dropping the permit releases export destructive control"]
pub(crate) struct ExportDestructivePermit {
    _manager: Arc<WriteQueueManager>,
    _permit: OwnedRwLockReadGuard<()>,
}

impl Drop for ExportCutPermit {
    fn drop(&mut self) {
        observed(&GATE_EXPORT_RELEASE);
    }
}

impl Drop for ExportDestructivePermit {
    fn drop(&mut self) {
        observed(&GATE_EXPORT_RELEASE);
    }
}

/// Holds the admission gate until the snapshot registers its physical pins.
pub(crate) struct ReadCapture {
    _permit: SharedPermit,
    manager: Arc<WriteQueueManager>,
}

/// Shared by a snapshot and its lazy readers. Keeps the manager alive
/// after the last graph handle disappears.
pub(crate) struct ReadPin(Arc<WriteQueueManager>);

impl std::fmt::Debug for ReadPin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ReadPin")
    }
}

impl ReadCapture {
    /// Later snapshots of the same poll must register with this gate,
    /// including when every other handle on this root has been dropped.
    pub(crate) fn manager(&self) -> Arc<WriteQueueManager> {
        Arc::clone(&self.manager)
    }

    pub(crate) fn pin(&self, snapshot: &Arc<omnigraph_catalog::Snapshot>) -> Arc<ReadPin> {
        let pin = Arc::new(ReadPin(Arc::clone(&self.manager)));
        // Each Arc allocation has a unique address through the end of Drop.
        // Store only its image here to avoid a cycle back to the manager.
        self.manager
            .readers
            .lock()
            .expect("reader registry poisoned")
            .insert(Arc::as_ptr(&pin).addr(), Arc::clone(snapshot));
        pin
    }
}

impl Drop for ReadPin {
    fn drop(&mut self) {
        self.0
            .readers
            .lock()
            .expect("reader registry poisoned")
            .remove(&std::ptr::from_ref(self).addr());
    }
}

/// The gates of one graph root. Every handle on the root shares one manager, because a
/// second handle can apply a schema or delete refs beside a writer of the first. The
/// registry looks at the root only, so handles with different storage adapters for one
/// URI share it too.
#[derive(Default)]
pub(crate) struct WriteQueueManager {
    /// Never locked across an await.
    queues: Mutex<HashMap<TableQueueKey, Arc<QueueSlot>>>,
    /// Separate from `queues`: a branch is not a table key.
    branch_queues: Mutex<HashMap<Option<String>, Arc<QueueSlot>>>,
    /// An export holds the write side while it runs. Destructive controls share the read
    /// side, so they exclude the export but not each other.
    export_gate: Arc<AsyncRwLock<()>>,
    schema_gate: Arc<SharedGateSlot>,
    capture_gate: Arc<SharedGateSlot>,
    // Physical roots only. They never extend a tag or change a durable release.
    readers: Mutex<HashMap<usize, Arc<omnigraph_catalog::Snapshot>>>,
}

impl WriteQueueManager {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// The manager of one canonical root. Weak references, and dropping the dead ones
    /// here, keep a long-lived process from retaining every root it opened.
    pub(crate) fn for_root(root_identity: &str) -> Arc<Self> {
        static REGISTRY: OnceLock<Mutex<HashMap<String, Weak<WriteQueueManager>>>> =
            OnceLock::new();
        let registry = REGISTRY.get_or_init(|| Mutex::new(HashMap::new()));
        let mut roots = registry.lock().expect("root write queue registry poisoned");
        if let Some(existing) = roots.get(root_identity).and_then(Weak::upgrade) {
            return existing;
        }
        roots.retain(|_, manager| manager.strong_count() > 0);
        let manager = Arc::new(Self::new());
        roots.insert(root_identity.to_string(), Arc::downgrade(&manager));
        manager
    }

    fn slot(&self, key: &TableQueueKey) -> Arc<QueueSlot> {
        let mut map = self.queues.lock().expect("write queue map poisoned");
        if let Some(existing) = map.get(key) {
            return Arc::clone(existing);
        }
        let fresh = QueueSlot::new(&TABLE_GATE);
        map.insert(key.clone(), Arc::clone(&fresh));
        fresh
    }

    fn branch_slot(&self, branch: &Option<String>) -> Arc<QueueSlot> {
        let mut map = self
            .branch_queues
            .lock()
            .expect("branch write queue map poisoned");
        if let Some(existing) = map.get(branch) {
            return Arc::clone(existing);
        }
        let fresh = QueueSlot::new(&BRANCH_GATE);
        map.insert(branch.clone(), Arc::clone(&fresh));
        fresh
    }

    pub(crate) async fn acquire_branch(&self, branch: Option<&str>) -> Result<QueueGuard> {
        refuse_while_preparing("branch")?;
        let key = branch.map(str::to_string);
        Ok(scheduled_lock(self.branch_slot(&key)).await)
    }

    pub(crate) async fn acquire_branch_write_gates(
        &self,
        branch: Option<&str>,
    ) -> Result<BranchWriteGates> {
        let schema = self.acquire_schema_shared().await?;
        let guard = self.acquire_branch(branch).await?;
        Ok(BranchWriteGates {
            branch_key: branch.map(str::to_string),
            schema,
            branch: guard,
        })
    }

    pub(crate) async fn acquire_schema_shared(&self) -> Result<SharedPermit> {
        refuse_while_preparing("schema_shared")?;
        Ok(scheduled_shared(&self.schema_gate, &SCHEMA_SHARED_GATE).await)
    }

    pub(crate) async fn acquire_schema_exclusive(&self) -> Result<ExclusivePermit> {
        refuse_while_preparing("schema_exclusive")?;
        Ok(scheduled_exclusive(
            &self.schema_gate,
            &SCHEMA_EXCLUSIVE_GATE,
            Some(&SCHEMA_GATE_EXCLUSIVE_QUEUED),
        )
        .await)
    }

    pub(crate) async fn capture_read(self: &Arc<Self>) -> Result<ReadCapture> {
        refuse_while_preparing("read_capture")?;
        Ok(ReadCapture {
            _permit: scheduled_shared(&self.capture_gate, &READ_CAPTURE_GATE).await,
            manager: Arc::clone(self),
        })
    }

    pub(crate) async fn acquire_sweep(&self) -> Result<ExclusivePermit> {
        refuse_while_preparing("sweep")?;
        Ok(scheduled_exclusive(&self.capture_gate, &SWEEP_GATE, None).await)
    }

    pub(crate) fn active_reads(&self) -> Vec<Arc<omnigraph_catalog::Snapshot>> {
        self.readers
            .lock()
            .expect("reader registry poisoned")
            .values()
            .cloned()
            .collect()
    }

    /// `None` while another export or a destructive control is active.
    pub(crate) fn try_acquire_export_cut(self: &Arc<Self>) -> Option<ExportCutPermit> {
        let permit = Arc::clone(&self.export_gate).try_write_owned().ok()?;
        observed(&GATE_EXPORT_HOLD);
        Some(ExportCutPermit {
            _manager: Arc::clone(self),
            _permit: permit,
        })
    }

    /// `None` while an export is active.
    pub(crate) fn try_acquire_export_destructive(
        self: &Arc<Self>,
    ) -> Option<ExportDestructivePermit> {
        let permit = Arc::clone(&self.export_gate).try_read_owned().ok()?;
        observed(&GATE_EXPORT_HOLD);
        Some(ExportDestructivePermit {
            _manager: Arc::clone(self),
            _permit: permit,
        })
    }

    /// Take several branch gates in sorted order. A create from another branch reads the
    /// source and changes the target, so both must hold still.
    pub(crate) async fn acquire_branches(
        &self,
        branches: &[Option<String>],
    ) -> Result<Vec<QueueGuard>> {
        refuse_while_preparing("branch")?;
        if branches.is_empty() {
            return Ok(Vec::new());
        }
        let mut sorted = branches.to_vec();
        sorted.sort();
        sorted.dedup();
        let mut guards = Vec::with_capacity(sorted.len());
        for branch in sorted {
            guards.push(scheduled_lock(self.branch_slot(&branch)).await);
        }
        Ok(guards)
    }

    pub(crate) async fn acquire(&self, key: &TableQueueKey) -> Result<QueueGuard> {
        refuse_while_preparing("table")?;
        Ok(scheduled_lock(self.slot(key)).await)
    }

    /// Take several table gates in sorted order. A repeated key would wait for itself, so
    /// duplicates are dropped.
    pub(crate) async fn acquire_many(&self, keys: &[TableQueueKey]) -> Result<Vec<QueueGuard>> {
        refuse_while_preparing("table")?;
        if keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut sorted: Vec<TableQueueKey> = keys.to_vec();
        sorted.sort();
        sorted.dedup();
        let mut guards = Vec::with_capacity(sorted.len());
        for key in &sorted {
            guards.push(self.acquire(key).await?);
        }
        Ok(guards)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::write_queue_root_identity;
    use std::path::PathBuf;
    use std::time::{Duration, Instant};
    use tokio::time::timeout;

    fn key(table: &str, branch: Option<&str>) -> TableQueueKey {
        (table.to_string(), branch.map(str::to_string))
    }

    // Seam observers are process-wide. These current-thread runtimes run
    // both the holder and the spawned contender on the test's own thread.
    #[cfg(feature = "failpoints")]
    fn gate_observer(events: Arc<Mutex<Vec<&'static str>>>, name: &'static str) -> impl Fn() {
        let test_thread = std::thread::current().id();
        move || {
            if std::thread::current().id() == test_thread {
                events.lock().unwrap().push(name);
            }
        }
    }

    /// A table gate crosses `acquire`, `hold`, `release` in that order, the
    /// uncontended holder and the contender alike; the contender's `hold`
    /// follows the holder's `release`.
    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn a_table_gate_crosses_acquire_hold_release_in_order() {
        let _scenario = crate::seams::FailScenario::setup();
        let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let note = |name| gate_observer(Arc::clone(&events), name);
        let _acquire = GATE_TABLE_ACQUIRE.observe(note("acquire"));
        let _hold = GATE_TABLE_HOLD.observe(note("hold"));
        let _release = GATE_TABLE_RELEASE.observe(note("release"));
        let crossed = || events.lock().unwrap().clone();

        let qm = Arc::new(WriteQueueManager::new());
        let k = key("t1", None);
        let holder = qm.acquire(&k).await.unwrap();
        assert_eq!(crossed(), ["acquire", "hold"]);

        let qm2 = Arc::clone(&qm);
        let k2 = k.clone();
        let contender = tokio::spawn(async move { qm2.acquire(&k2).await.unwrap() });
        timeout(Duration::from_secs(2), async {
            while crossed().len() < 3 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the contender must cross acquire while the holder holds");
        assert_eq!(crossed(), ["acquire", "hold", "acquire"]);

        drop(holder);
        let contended = timeout(Duration::from_secs(2), contender)
            .await
            .expect("the contender must hold once the holder releases")
            .unwrap();
        assert_eq!(crossed(), ["acquire", "hold", "acquire", "release", "hold"]);
        drop(contended);
        assert_eq!(
            crossed(),
            ["acquire", "hold", "acquire", "release", "hold", "release"]
        );
    }

    /// Branch, schema, read capture and sweep all cross
    /// `acquire, hold, release`; export, which refuses instead of waiting,
    /// `hold, release` for the cut and for a destructive control alike.
    #[cfg(feature = "failpoints")]
    #[tokio::test]
    async fn branch_schema_and_export_gates_cross_their_seams() {
        let _scenario = crate::seams::FailScenario::setup();
        let events: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
        let note = |name| gate_observer(Arc::clone(&events), name);
        let _observers = [
            GATE_BRANCH_ACQUIRE.observe(note("branch.acquire")),
            GATE_BRANCH_HOLD.observe(note("branch.hold")),
            GATE_BRANCH_RELEASE.observe(note("branch.release")),
            GATE_SCHEMA_SHARED_ACQUIRE.observe(note("schema_shared.acquire")),
            GATE_SCHEMA_SHARED_HOLD.observe(note("schema_shared.hold")),
            GATE_SCHEMA_SHARED_RELEASE.observe(note("schema_shared.release")),
            GATE_SCHEMA_EXCLUSIVE_ACQUIRE.observe(note("schema_exclusive.acquire")),
            GATE_SCHEMA_EXCLUSIVE_HOLD.observe(note("schema_exclusive.hold")),
            GATE_SCHEMA_EXCLUSIVE_RELEASE.observe(note("schema_exclusive.release")),
            GATE_READ_CAPTURE_ACQUIRE.observe(note("read_capture.acquire")),
            GATE_READ_CAPTURE_HOLD.observe(note("read_capture.hold")),
            GATE_READ_CAPTURE_RELEASE.observe(note("read_capture.release")),
            GATE_SWEEP_ACQUIRE.observe(note("sweep.acquire")),
            GATE_SWEEP_HOLD.observe(note("sweep.hold")),
            GATE_SWEEP_RELEASE.observe(note("sweep.release")),
            GATE_EXPORT_HOLD.observe(note("export.hold")),
            GATE_EXPORT_RELEASE.observe(note("export.release")),
        ];

        let qm = Arc::new(WriteQueueManager::new());
        drop(qm.acquire_branch(Some("feature")).await.unwrap());
        drop(qm.acquire_schema_shared().await.unwrap());
        drop(qm.acquire_schema_exclusive().await.unwrap());
        let capture = qm.capture_read().await.unwrap();
        let mut sweep = std::pin::pin!(qm.acquire_sweep());
        assert!(futures::poll!(&mut sweep).is_pending());
        drop(capture);
        let held = sweep.await.unwrap();
        let mut read = std::pin::pin!(qm.capture_read());
        assert!(futures::poll!(&mut read).is_pending());
        drop(held);
        drop(read.await.unwrap());
        drop(qm.try_acquire_export_cut().unwrap());
        drop(qm.try_acquire_export_destructive().unwrap());
        assert_eq!(
            *events.lock().unwrap(),
            [
                "branch.acquire",
                "branch.hold",
                "branch.release",
                "schema_shared.acquire",
                "schema_shared.hold",
                "schema_shared.release",
                "schema_exclusive.acquire",
                "schema_exclusive.hold",
                "schema_exclusive.release",
                "read_capture.acquire",
                "read_capture.hold",
                "sweep.acquire",
                "read_capture.release",
                "sweep.hold",
                "read_capture.acquire",
                "sweep.release",
                "read_capture.hold",
                "read_capture.release",
                "export.hold",
                "export.release",
                "export.hold",
                "export.release",
            ]
        );
    }

    #[tokio::test]
    async fn acquire_many_empty_returns_empty() {
        let qm = WriteQueueManager::new();
        let guards = qm.acquire_many(&[]).await.unwrap();
        assert!(guards.is_empty());
    }

    #[tokio::test]
    async fn acquire_many_dedupes_repeated_keys() {
        // Same key passed twice would deadlock if not deduped.
        let qm = WriteQueueManager::new();
        let k = key("t1", None);
        let guards = timeout(
            Duration::from_secs(2),
            qm.acquire_many(&[k.clone(), k.clone(), k]),
        )
        .await
        .expect("acquire_many with duplicates deadlocked")
        .unwrap();
        assert_eq!(guards.len(), 1);
    }

    #[tokio::test]
    async fn acquire_branches_dedupes_main_and_named_keys() {
        let qm = WriteQueueManager::new();
        let guards = timeout(
            Duration::from_secs(2),
            qm.acquire_branches(&[
                Some("feature".to_string()),
                None,
                Some("feature".to_string()),
                None,
            ]),
        )
        .await
        .expect("duplicate branch keys must not self-deadlock")
        .unwrap();
        assert_eq!(guards.len(), 2);
    }

    #[test]
    fn export_cut_and_destructive_controls_share_one_root_gate() {
        let root = format!("memory://export-gate/{}", ulid::Ulid::new());
        let first = WriteQueueManager::for_root(&root);
        let second = WriteQueueManager::for_root(&root);

        let destructive_a = first
            .try_acquire_export_destructive()
            .expect("first destructive control must acquire");
        let destructive_b = second
            .try_acquire_export_destructive()
            .expect("destructive controls must remain mutually concurrent");
        assert!(second.try_acquire_export_cut().is_none());
        drop(destructive_a);
        drop(destructive_b);

        let cut = first
            .try_acquire_export_cut()
            .expect("export must acquire after destructive controls release");
        assert!(second.try_acquire_export_cut().is_none());
        assert!(second.try_acquire_export_destructive().is_none());
        drop(cut);

        assert!(second.try_acquire_export_cut().is_some());
    }

    /// Shared permits are concurrent; each side excludes the other. The
    /// contending acquisitions run on their own tasks, as engine callers do.
    #[tokio::test]
    async fn schema_exclusive_excludes_shared_both_directions() {
        let qm = Arc::new(WriteQueueManager::new());

        let first = qm.acquire_schema_shared().await.unwrap();
        let qm2 = Arc::clone(&qm);
        let second = timeout(
            Duration::from_secs(2),
            tokio::spawn(async move { qm2.acquire_schema_shared().await.unwrap() }),
        )
        .await
        .expect("a second shared permit must not wait behind the first")
        .unwrap();
        drop(first);
        drop(second);

        // Held exclusive blocks a shared acquire.
        let exclusive = qm.acquire_schema_exclusive().await.unwrap();
        let qm2 = Arc::clone(&qm);
        let blocked = timeout(
            Duration::from_millis(200),
            tokio::spawn(async move { qm2.acquire_schema_shared().await.unwrap() }),
        )
        .await;
        assert!(
            blocked.is_err(),
            "a shared permit must wait behind a held exclusive permit"
        );
        drop(exclusive);
        let qm2 = Arc::clone(&qm);
        let shared = timeout(
            Duration::from_secs(2),
            tokio::spawn(async move { qm2.acquire_schema_shared().await.unwrap() }),
        )
        .await
        .expect("shared must acquire once the exclusive permit releases")
        .unwrap();

        // Held shared blocks an exclusive acquire.
        let qm2 = Arc::clone(&qm);
        let blocked = timeout(
            Duration::from_millis(200),
            tokio::spawn(async move { qm2.acquire_schema_exclusive().await.unwrap() }),
        )
        .await;
        assert!(
            blocked.is_err(),
            "an exclusive permit must wait behind a held shared permit"
        );
        drop(shared);
        let qm2 = Arc::clone(&qm);
        let _exclusive = timeout(
            Duration::from_secs(2),
            tokio::spawn(async move { qm2.acquire_schema_exclusive().await.unwrap() }),
        )
        .await
        .expect("exclusive must acquire once the shared permit releases")
        .unwrap();
    }

    /// The plain-mode no-starvation pin: a shared acquisition after a queued
    /// exclusive parks behind it (tokio's `RwLock` is write-preferring). A
    /// tokio change of policy reds this and the RFC's fairness claim.
    #[tokio::test]
    async fn queued_schema_exclusive_blocks_later_shared() {
        let qm = Arc::new(WriteQueueManager::new());
        let held_shared = qm.acquire_schema_shared().await.unwrap();

        let qm_writer = Arc::clone(&qm);
        let writer =
            tokio::spawn(async move { qm_writer.acquire_schema_exclusive().await.unwrap() });
        let qm_probe = Arc::clone(&qm);
        timeout(Duration::from_secs(2), async move {
            while let Ok(permit) = Arc::clone(&qm_probe.schema_gate.lock).try_read_owned() {
                drop(permit);
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the exclusive acquisition must enter the waiter queue");

        let qm2 = Arc::clone(&qm);
        let overtaking = timeout(
            Duration::from_millis(200),
            tokio::spawn(async move { qm2.acquire_schema_shared().await.unwrap() }),
        )
        .await;
        assert!(
            overtaking.is_err(),
            "a shared permit requested after a queued exclusive must park behind it"
        );

        drop(held_shared);
        let exclusive = timeout(Duration::from_secs(2), writer)
            .await
            .expect("queued exclusive must acquire once the shared permit releases")
            .expect("writer task must not panic");
        drop(exclusive);
        let qm2 = Arc::clone(&qm);
        let _shared = timeout(
            Duration::from_secs(2),
            tokio::spawn(async move { qm2.acquire_schema_shared().await.unwrap() }),
        )
        .await
        .expect("the parked shared permit must acquire after the exclusive releases")
        .unwrap();
    }

    #[tokio::test]
    async fn schema_gate_shared_across_for_root_handles() {
        let root = format!("memory://schema-gate/{}", ulid::Ulid::new());
        let first = WriteQueueManager::for_root(&root);
        let second = WriteQueueManager::for_root(&root);

        let exclusive = first.acquire_schema_exclusive().await.unwrap();
        let second2 = Arc::clone(&second);
        let blocked = timeout(
            Duration::from_millis(200),
            tokio::spawn(async move { second2.acquire_schema_shared().await.unwrap() }),
        )
        .await;
        assert!(
            blocked.is_err(),
            "handles for one root must exclude on one schema gate"
        );
        drop(exclusive);
        let _shared = timeout(
            Duration::from_secs(2),
            tokio::spawn(async move { second.acquire_schema_shared().await.unwrap() }),
        )
        .await
        .expect("the second handle's shared permit must acquire after release")
        .unwrap();
    }

    #[tokio::test]
    async fn acquire_many_sorts_keys_deterministically() {
        // Two callers passing keys in different orders must acquire in
        // the same internal order. We test this indirectly: caller A
        // passes [a, c] and caller B passes [c, a]; if they both
        // acquire in sorted order the second caller blocks on `a` first,
        // not `c` — same as A — so no deadlock under any interleaving.
        // Direct sort observation: call acquire_many with a reversed
        // input and verify it doesn't deadlock against a held guard on
        // the sorted-first key.
        let qm = Arc::new(WriteQueueManager::new());
        let a = key("a", None);
        let z = key("z", None);

        // Hold `a` exclusively.
        let _held = qm.acquire(&a).await.unwrap();

        // acquire_many([z, a]) — must sort to [a, z] internally and
        // block on `a`. With a 200ms timeout we should NOT see it
        // complete (it's blocked on `a`).
        let qm2 = Arc::clone(&qm);
        let z_clone = z.clone();
        let a_clone = a.clone();
        let result = timeout(Duration::from_millis(200), async move {
            qm2.acquire_many(&[z_clone, a_clone]).await.unwrap()
        })
        .await;
        assert!(
            result.is_err(),
            "acquire_many should block on `a`, the lex-first key"
        );
    }

    #[tokio::test]
    async fn same_key_acquire_serializes() {
        let qm = Arc::new(WriteQueueManager::new());
        let k = key("t1", None);

        let first = qm.acquire(&k).await.unwrap();

        // Second acquire on same key should NOT complete within 200ms.
        let qm2 = Arc::clone(&qm);
        let k2 = k.clone();
        let blocked = timeout(Duration::from_millis(200), async move {
            qm2.acquire(&k2).await.unwrap()
        })
        .await;
        assert!(blocked.is_err(), "second acquire on same key must block");

        // Drop the first guard, then second acquire should succeed.
        drop(first);
        let _second = timeout(Duration::from_secs(2), qm.acquire(&k))
            .await
            .expect("second acquire after release should not block");
    }

    #[tokio::test]
    async fn disjoint_keys_acquire_concurrently() {
        let qm = Arc::new(WriteQueueManager::new());
        let a = key("a", None);
        let b = key("b", None);

        // Hold `a` indefinitely.
        let _held_a = qm.acquire(&a).await.unwrap();

        // Acquire `b` on a different task. Should complete promptly
        // because `b` is disjoint from `a`.
        let qm2 = Arc::clone(&qm);
        let start = Instant::now();
        let _held_b = timeout(Duration::from_secs(2), qm2.acquire(&b))
            .await
            .expect("disjoint key acquire must not block on unrelated held key");
        assert!(
            start.elapsed() < Duration::from_millis(500),
            "disjoint acquire took {:?}, should be near-instant",
            start.elapsed()
        );
    }

    #[tokio::test]
    async fn disjoint_branches_on_same_table_do_not_serialize() {
        // (table, main) and (table, feature) are different keys.
        let qm = Arc::new(WriteQueueManager::new());
        let main_k = key("t1", None);
        let feature_k = key("t1", Some("feature"));

        let _held_main = qm.acquire(&main_k).await.unwrap();
        let _held_feature = timeout(Duration::from_secs(2), qm.acquire(&feature_k))
            .await
            .expect("same-table-different-branch should not serialize");
    }

    #[test]
    fn opaque_root_registry_shares_manager_across_handles() {
        let root = format!("memory://write-queue-registry/{}", ulid::Ulid::new());
        let first = WriteQueueManager::for_root(&root);
        let second = WriteQueueManager::for_root(&root);
        assert!(Arc::ptr_eq(&first, &second));

        let other = WriteQueueManager::for_root(&format!("{root}/other"));
        assert!(!Arc::ptr_eq(&first, &other));
    }

    #[test]
    fn relative_and_absolute_local_roots_share_manager() {
        let relative = PathBuf::from("target")
            .join("write-queue-identities")
            .join(ulid::Ulid::new().to_string())
            .join("graph.omni");
        let absolute = std::env::current_dir().unwrap().join(&relative);
        let relative_identity = write_queue_root_identity(relative.to_str().unwrap()).unwrap();
        let absolute_identity = write_queue_root_identity(absolute.to_str().unwrap()).unwrap();

        assert_eq!(relative_identity, absolute_identity);
        let first = WriteQueueManager::for_root(&relative_identity);
        let second = WriteQueueManager::for_root(&absolute_identity);
        assert!(Arc::ptr_eq(&first, &second));
    }

    /// Issue #1369: a write sent back prepares again holding its branch's
    /// writer gates, which are not reentrant. Inside a preparation every
    /// writer-gate acquisition answers with an internal error instead of
    /// waiting on the attempt's own gate; from the attempt's commit point on,
    /// and outside any preparation, the gates are taken as before.
    #[tokio::test]
    async fn a_writer_gate_taken_while_preparing_is_refused_issue_1369() {
        macro_rules! refused {
            ($acquisition:expr) => {{
                let error = timeout(Duration::from_secs(2), $acquisition)
                    .await
                    .expect("a writer gate taken while preparing waited on its own gate")
                    .err()
                    .expect("a writer gate taken while preparing is refused");
                assert!(
                    error.to_string().contains("while preparing an attempt"),
                    "{error}"
                );
            }};
        }

        let qm = Arc::new(WriteQueueManager::new());
        let table = key("node:Person", None);
        // The gates a gated attempt holds from its preparation through its
        // publication (`PreEffectReprepares::prepare_again`).
        let held = qm.acquire_branch_write_gates(None).await.unwrap();
        preparing(async {
            assert!(is_preparing());
            refused!(qm.acquire_branch_write_gates(None));
            refused!(qm.acquire_schema_shared());
            refused!(qm.acquire_schema_exclusive());
            refused!(qm.capture_read());
            refused!(qm.acquire_sweep());
            refused!(qm.acquire_branch(None));
            refused!(qm.acquire_branches(&[None]));
            refused!(qm.acquire(&table));
            refused!(qm.acquire_many(std::slice::from_ref(&table)));
            refused!(qm.acquire_many(&[]));
            // The commit point ends the preparation, and the attempt
            // completes its envelope with the table gates.
            assert!(end_preparation());
            assert!(!is_preparing());
            drop(qm.acquire_many(std::slice::from_ref(&table)).await.unwrap());
        })
        .await;
        drop(held);
        assert!(!is_preparing());
        assert!(!end_preparation(), "no preparation outside the scope");
        drop(qm.acquire_branch_write_gates(None).await.unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn real_and_symlinked_local_roots_share_manager_before_init() {
        use std::os::unix::fs::symlink;

        let parent = tempfile::tempdir().unwrap();
        let real_parent = parent.path().join("real");
        let alias_parent = parent.path().join("alias");
        std::fs::create_dir(&real_parent).unwrap();
        symlink(&real_parent, &alias_parent).unwrap();

        // The graph suffix deliberately does not exist: init computes its
        // queue identity before creating the graph directory.
        let real_root = real_parent.join("future").join("graph.omni");
        let alias_root = alias_parent.join("future").join("graph.omni");
        let real_identity = write_queue_root_identity(real_root.to_str().unwrap()).unwrap();
        let alias_identity = write_queue_root_identity(alias_root.to_str().unwrap()).unwrap();

        assert_eq!(real_identity, alias_identity);
        let first = WriteQueueManager::for_root(&real_identity);
        let second = WriteQueueManager::for_root(&alias_identity);
        assert!(Arc::ptr_eq(&first, &second));
    }
}
