//! Lance's CPU pool beside a universe's paused clock.
//!
//! `lance_core::utils::tokio::spawn_cpu` runs its closure on a runtime of
//! Lance's own. Tokio holds a paused clock only for the blocking pool of the
//! runtime the clock belongs to, and the pool's thread wakes its caller at a
//! wall-clock moment. Left alone, the clock moves while a job runs, by as many
//! pending timers as fit in the job's wall time, and the caller goes on at a
//! wall-clock position among the work of the same instant.
//!
//! A universe makes such a call atomic under its paused clock: no virtual time
//! passes and no other session is polled between the job's submission and its
//! caller's next poll. In one of two ways, chosen by [`UniverseProcess`]:
//!
//! - An isolated universe is alone in its process, so it holds the pool: a
//!   job of the universe's own sits on each of the pool's threads, a job
//!   Lance submits can only queue, and the queue runs only while the
//!   universe's thread is stopped, before it parks and around every poll. A
//!   job can then end in one way only, after the poll that queued it.
//! - A shared universe has other Lance users in its process (the DST suite
//!   runs its universes and its own seeded runtimes as threads of one test
//!   binary), so it holds nothing: before it parks and around every poll it
//!   waits until the pool has no job queued or running. Holding the pool
//!   here would starve the threads that have no hooks.
//!
//! In both, no virtual time passes while a job runs, and [`atomic`] polls a
//! caller the pool woke again before anything else is polled. The universe's
//! own blocking pool, where a query operator's body is polled
//! (`WorkMemory::blocking`), submits Lance jobs from a thread that is not the
//! universe's; so every hook first waits until that pool is quiet, and only
//! then settles Lance's, which is where those jobs sit by then.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::task::{Context, Wake, Waker};

use super::UniverseProcess;

/// The pool as this process's universes hold it.
struct Held {
    /// Universes alive in this process; the pool is let go when the last ends.
    live: usize,
    /// One release channel per holding job; `None` while nobody holds.
    holders: Option<Vec<mpsc::Sender<()>>>,
}

static HELD: Mutex<Held> = Mutex::new(Held {
    live: 0,
    holders: None,
});

/// `HELD.holders.is_some()`, readable without the lock on every hook.
static HOLDING: AtomicBool = AtomicBool::new(false);

/// The pool's runtime, learned from a job of ours: a blocking-pool thread
/// runs inside its own runtime's context.
static POOL: OnceLock<tokio::runtime::Handle> = OnceLock::new();

fn held() -> std::sync::MutexGuard<'static, Held> {
    HELD.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// One job that reports the pool's runtime, awaited here.
fn locate() {
    if POOL.get().is_some() {
        return;
    }
    let (tx, rx) = mpsc::channel();
    drop(lance_core::utils::tokio::spawn_cpu(move || {
        let _ = tx.send(tokio::runtime::Handle::current());
        Ok::<(), std::convert::Infallible>(())
    }));
    let handle = rx.recv().expect("a job on Lance's CPU pool ran");
    let _ = POOL.set(handle);
}

/// Queues one holding job per pool thread. Each one reports its runtime when
/// it starts and returns when its sender is dropped.
fn queue_holders() -> (
    Vec<mpsc::Sender<()>>,
    mpsc::Receiver<tokio::runtime::Handle>,
) {
    let threads = lance_core::utils::tokio::get_num_compute_intensive_cpus();
    let (started_tx, started_rx) = mpsc::channel();
    let release = (0..threads)
        .map(|_| {
            let (release_tx, release_rx) = mpsc::channel::<()>();
            let started_tx = started_tx.clone();
            drop(lance_core::utils::tokio::spawn_cpu(move || {
                let _ = started_tx.send(tokio::runtime::Handle::current());
                let _ = release_rx.recv();
                Ok::<(), std::convert::Infallible>(())
            }));
            release_tx
        })
        .collect();
    (release, started_rx)
}

/// Returns once every holding job runs. The pool's threads take their queue in
/// order, so every job queued before the holders has then ended and, before
/// its thread moved on, woken its caller.
fn await_holders(started: &mpsc::Receiver<tokio::runtime::Handle>, threads: usize) {
    for _ in 0..threads {
        let handle = started
            .recv()
            .expect("a holding job on Lance's CPU pool started");
        let _ = POOL.set(handle);
    }
}

/// A universe's claim on the pool for as long as it runs: the first isolated
/// universe alive in the process takes the pool, and the last universe to end
/// lets it go.
pub(super) struct Universe(());

impl Universe {
    pub(super) fn enter(process: UniverseProcess) -> Self {
        let mut held = held();
        held.live += 1;
        if process == UniverseProcess::Isolated && held.holders.is_none() {
            let (release, started) = queue_holders();
            await_holders(&started, release.len());
            held.holders = Some(release);
            HOLDING.store(true, Ordering::SeqCst);
        }
        if held.holders.is_none() {
            locate();
        }
        Self(())
    }
}

impl Drop for Universe {
    fn drop(&mut self) {
        let mut held = held();
        held.live -= 1;
        if held.live == 0 {
            HOLDING.store(false, Ordering::SeqCst);
            held.holders = None;
        }
    }
}

thread_local! {
    /// The universe's own runtime, whose blocking pool a query operator's body
    /// runs on (`WorkMemory::blocking`): a task there submits Lance jobs from a
    /// thread that is not the universe's.
    static OWN: std::cell::RefCell<Option<tokio::runtime::Handle>> = const { std::cell::RefCell::new(None) };
}

/// Names the universe's own runtime to the hooks of this thread.
pub(super) fn own_runtime(handle: tokio::runtime::Handle) {
    OWN.with(|own| *own.borrow_mut() = Some(handle));
}

/// Holds the calling thread while a task of the universe's own blocking pool
/// is queued or running: it polls an operator's body once and returns, and
/// what it submitted to Lance's pool meanwhile is then queued there for `cycle`.
fn own_pool_quiet() {
    let handle = OWN.with(|own| own.borrow().clone());
    let Some(handle) = handle else {
        return;
    };
    let metrics = handle.metrics();
    while metrics.blocking_queue_depth() > 0
        || metrics.num_idle_blocking_threads() < metrics.num_blocking_threads()
    {
        std::thread::yield_now();
    }
}

/// Before the universe's thread parks and around every poll: first until no
/// task of the universe's own blocking pool runs; then, with Lance's pool held,
/// runs every job queued behind the holding jobs while the calling thread
/// waits, and holds the pool again, until nothing is queued; otherwise holds
/// the calling thread until no job of Lance's pool is queued or running (a
/// pool thread counts itself idle only after its job woke the caller). At
/// return, every job either pool was asked for before this call has woken its
/// caller. Outside a universe, nothing.
pub(super) fn cycle() {
    let Some(pool) = POOL.get() else {
        return;
    };
    own_pool_quiet();
    let metrics = pool.metrics();
    if !HOLDING.load(Ordering::SeqCst) {
        while metrics.blocking_queue_depth() > 0
            || metrics.num_idle_blocking_threads() < metrics.num_blocking_threads()
        {
            std::thread::yield_now();
        }
        return;
    }
    while metrics.blocking_queue_depth() > 0 {
        let mut held = held();
        let Some(old) = held.holders.take() else {
            return;
        };
        let (release, started) = queue_holders();
        drop(old);
        await_holders(&started, release.len());
        held.holders = Some(release);
    }
}

/// Runs `future` so that each of its calls onto Lance's CPU pool is atomic
/// under the paused clock: a poll that left a job on the pool ends with the
/// job run, and when the job woke the future from the pool's thread the future
/// is polled again before its caller polls anything else. Outside a universe
/// the pool is not known and the future runs unchanged.
pub fn atomic<F: Future>(future: F) -> impl Future<Output = F::Output> {
    let mut future = Box::pin(future);
    std::future::poll_fn(move |cx| {
        loop {
            let watch = Arc::new(WakeWatch {
                caller: cx.waker().clone(),
                home: std::thread::current().id(),
                foreign: AtomicBool::new(false),
            });
            let waker = Waker::from(Arc::clone(&watch));
            let polled = future.as_mut().poll(&mut Context::from_waker(&waker));
            cycle();
            if polled.is_ready() || !watch.foreign.load(Ordering::SeqCst) {
                return polled;
            }
        }
    })
}

/// A waker that notes a wake made from another thread, then wakes its caller.
struct WakeWatch {
    caller: Waker,
    home: std::thread::ThreadId,
    foreign: AtomicBool,
}

impl Wake for WakeWatch {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if std::thread::current().id() != self.home {
            self.foreign.store(true, Ordering::SeqCst);
        }
        self.caller.wake_by_ref();
    }
}
