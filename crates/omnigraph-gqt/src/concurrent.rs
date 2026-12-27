//! `--- concurrent`: two to four labeled GQ statements run at the same time
//! on the case's one handle, under DST, in the order the block's `order:`
//! line names.
//!
//! Every session is a future joined on the worker's one seeded, paused
//! runtime, so the interleaving is a property of the seed and the script,
//! never of a thread arbiter. The script is enforced at the object-store
//! seam: the gate decorator sees every request the engine makes, attributes
//! it to the session whose future is being polled (a task-local), and holds
//! a request that matches an entry of the script until the cursor reaches
//! that entry. A `park` entry holds a session at the request's arrival
//! instead, inside whatever lock the engine holds at that point, until the
//! session's next entry is due. A request no entry names runs at once.
//!
//! Nothing drives the paused clock: while a
//! session waits on the script the runtime idles, and tokio moves the clock
//! only to the earliest pending timer (a request sleeping its modeled cost,
//! a commit backoff) and never while a task of the runtime's blocking pool
//! runs; the universe holds Lance's CPU pool and runs its queue only while
//! its own thread is stopped (`omnigraph_dst::atomic_lance_cpu`), so a
//! session's work on a foreign thread takes no virtual time and a wait is a
//! function of the model and the request sequence. A far
//! timer would fire the moment a session parks with nothing nearer pending,
//! which is why the engine's commits run without Lance's commit timeout
//! under simulation (`omnigraph_core::lance_commit`); any other far timer
//! ends the block as its own timeout. Starvation is the wall clock's
//! verdict, read off the runtime by a guard thread so the runtime can idle:
//! neither an entry nor a request for the block's budget, half the case's
//! `timeout_ms`, at most [`MAX_STARVE_BUDGET`], while a session waits on
//! the script.

use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::stream::BoxStream;
use futures::{Stream, StreamExt};
use object_store::ObjectStoreExt as _;
use object_store::path::Path as OsPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use omnigraph::object_store_seam::{DecorateObjectStore, OBJECT_STORE};
use omnigraph::seams::{Behavior, Global, Installed};
use tokio::sync::watch;

use crate::measure::SESSION;

/// The most sessions one block declares.
pub(crate) use omnigraph_gqt_core::concurrent::*;

/// Joins a block's sessions, polling every pending one in declaration order
/// on every poll whatever the block's size. `futures::future::join_all` does
/// so only up to 30 futures and polls a larger set in wake order, which for a
/// wake from another thread is wall-clock order: a 32-session block replayed
/// on the wakes' timing where a 24-session one did not.
pub(crate) fn join_in_order<F: Future>(futures: Vec<F>) -> impl Future<Output = Vec<F::Output>> {
    let mut pending: Vec<Option<Pin<Box<F>>>> =
        futures.into_iter().map(|f| Some(Box::pin(f))).collect();
    let mut outputs: Vec<Option<F::Output>> = pending.iter().map(|_| None).collect();
    std::future::poll_fn(move |cx| {
        for (slot, output) in pending.iter_mut().zip(outputs.iter_mut()) {
            if let Some(future) = slot
                && let Poll::Ready(value) = future.as_mut().poll(cx)
            {
                *output = Some(value);
                *slot = None;
            }
        }
        if pending.iter().any(Option::is_some) {
            return Poll::Pending;
        }
        Poll::Ready(
            outputs
                .iter_mut()
                .map(|o| o.take().expect("every session ended"))
                .collect(),
        )
    })
}

/// The longest a block waits, in wall time, with neither a cursor move nor a
/// request before it is starved; the budget is half the case's `timeout_ms`
/// below this, so the parent's kill never precedes the block's own verdict.
pub(crate) const MAX_STARVE_BUDGET: Duration = Duration::from_secs(10);

/// How often the guard thread reads the wall clock: the latest a starved
/// block is called, past its budget.
const GUARD_POLL: Duration = Duration::from_millis(10);

/// The cursor value that aborts every waiter.
const ABORTED: usize = usize::MAX;

/// The starvation budget for a case: half its `timeout_ms`, at most
/// [`MAX_STARVE_BUDGET`].
pub(crate) fn starve_budget(timeout_ms: u64) -> Duration {
    Duration::from_millis(timeout_ms / 2).min(MAX_STARVE_BUDGET)
}

/// One block's run: the script, the cursor every gated request waits on, and
/// what happened, for the evidence row.
pub(crate) struct Run {
    entries: Vec<Entry>,
    labels: Vec<String>,
    /// The index of the entry due next; `ABORTED` wakes every waiter.
    cursor: watch::Sender<usize>,
    /// Per session, the index of its first unclaimed entry.
    next: Mutex<Vec<usize>>,
    /// Grants, parks and completions in order, with the wall time since the
    /// block began: measurement-only.
    log: Mutex<Vec<serde_json::Value>>,
    /// Requests made while no session was being polled (a Lance pool thread
    /// or a task the engine spawned): they run at once and no entry can name
    /// them.
    unattributed: AtomicU64,
    failure: Mutex<Option<String>>,
    /// The cursor at the first failure: the entry the script stopped at.
    stuck_at: Mutex<Option<usize>>,
    /// Shared with every session's task-local: set once the block is
    /// aborted, so the measure ledger files the drain under `after_abort`.
    draining: Arc<AtomicBool>,
    began: Instant,
    /// Sessions waiting on the cursor right now; the budget counts while
    /// there is one.
    waiters: AtomicUsize,
    /// When the cursor last moved or a request last arrived, on the wall
    /// clock.
    moved: Mutex<Instant>,
    starve_budget: Duration,
    /// The guard thread and the channel whose drop ends it.
    guard: Mutex<Option<(Sender<()>, JoinHandle<()>)>>,
}

/// Ends the guard thread when dropped before [`Run::end`] joined it: the
/// sender goes, the thread's next poll sees it and returns, unjoined.
pub(crate) struct StopGuard(Arc<Run>);

impl Drop for StopGuard {
    fn drop(&mut self) {
        if let Some((stop, _thread)) = self.0.guard.lock().unwrap().take() {
            drop(stop);
        }
    }
}

/// A registered waiter on the cursor; the count drops with it, so a wait
/// the engine cancels (a dropped future) never keeps the budget counting.
struct Waiting<'a>(&'a Run);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.waiters.fetch_sub(1, Ordering::SeqCst);
    }
}

static ACTIVE: Mutex<Option<Arc<Run>>> = Mutex::new(None);

/// Whether a block is running: the gate's fast path, so a case with no block
/// pays one atomic load per request and never the mutex.
static LIVE: AtomicBool = AtomicBool::new(false);

fn active() -> Option<Arc<Run>> {
    if !LIVE.load(Ordering::Acquire) {
        return None;
    }
    ACTIVE.lock().unwrap().clone()
}

/// What a block reports once every session returned.
pub(crate) struct Outcome {
    /// The entry the cursor stopped at, `None` when the script ran through.
    pub stuck_at: Option<usize>,
    pub failure: Option<String>,
    pub unattributed: u64,
    pub log: Vec<serde_json::Value>,
    pub wall_ms: u64,
}

impl Run {
    /// Start the block: the run becomes the process's active block. One
    /// block at a time by construction (steps are sequential, a block in a
    /// loop is refused at parse); a second one is a harness defect.
    pub(crate) fn begin(step: &ConcurrentStep, starve_budget: Duration) -> Arc<Run> {
        let labels: Vec<String> = step.sessions.iter().map(|s| s.label.clone()).collect();
        let next = (0..labels.len())
            .map(|session| next_entry(&step.order, session, 0))
            .collect();
        let run = Arc::new(Run {
            entries: step.order.clone(),
            labels,
            cursor: watch::Sender::new(0),
            next: Mutex::new(next),
            log: Mutex::new(Vec::new()),
            unattributed: AtomicU64::new(0),
            failure: Mutex::new(None),
            stuck_at: Mutex::new(None),
            draining: Arc::new(AtomicBool::new(false)),
            began: Instant::now(),
            waiters: AtomicUsize::new(0),
            moved: Mutex::new(Instant::now()),
            starve_budget,
            guard: Mutex::new(None),
        });
        let previous = ACTIVE.lock().unwrap().replace(Arc::clone(&run));
        assert!(
            previous.is_none(),
            "a concurrent block began while another block was still active"
        );
        LIVE.store(true, Ordering::Release);
        let (stop, stopped) = std::sync::mpsc::channel();
        let watched = Arc::clone(&run);
        let thread = std::thread::Builder::new()
            .name("gqt-starve-guard".into())
            .spawn(move || watched.guard(stopped))
            .expect("spawn the block's starvation guard");
        *run.guard.lock().unwrap() = Some((stop, thread));
        run
    }

    /// A handle whose drop ends the guard thread, held by the step future
    /// so a block that unwinds before [`Run::end`] leaves no thread polling.
    pub(crate) fn stop_guard(self: &Arc<Run>) -> StopGuard {
        StopGuard(Arc::clone(self))
    }

    /// The flag every session's task-local shares with this run.
    pub(crate) fn draining_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.draining)
    }

    /// The guard thread's loop (module doc): every [`GUARD_POLL`] of wall
    /// time, a block with a session waiting on the script and no progress
    /// for its budget is starved; ends when `end` drops the sender.
    fn guard(&self, stopped: Receiver<()>) {
        while let Err(RecvTimeoutError::Timeout) = stopped.recv_timeout(GUARD_POLL) {
            if self.waiters.load(Ordering::SeqCst) == 0 || self.aborted() {
                continue;
            }
            if self.moved.lock().unwrap().elapsed() < self.starve_budget {
                continue;
            }
            let at = *self.cursor.borrow();
            let position = match at.checked_sub(1) {
                Some(previous) if previous < self.entries.len() => {
                    format!("after entry {at} `{}`", self.entries[previous].event)
                }
                _ => format!(
                    "before entry 1 `{}`",
                    self.entries
                        .first()
                        .map(|e| e.event.to_string())
                        .unwrap_or_default()
                ),
            };
            self.fail(format!(
                "starved: neither an entry nor a request arrived for {:.1} s of wall time {position}",
                self.starve_budget.as_secs_f64()
            ));
        }
    }

    /// The block is over: no longer the active block, the guard thread
    /// joined; the outcome for the evidence row.
    pub(crate) fn end(self: &Arc<Run>) -> Outcome {
        LIVE.store(false, Ordering::Release);
        *ACTIVE.lock().unwrap() = None;
        if let Some((stop, thread)) = self.guard.lock().unwrap().take() {
            drop(stop);
            thread
                .join()
                .expect("the block's starvation guard panicked");
        }
        Outcome {
            stuck_at: *self.stuck_at.lock().unwrap(),
            failure: self.failure.lock().unwrap().clone(),
            unattributed: self.unattributed.load(Ordering::SeqCst),
            log: std::mem::take(&mut *self.log.lock().unwrap()),
            wall_ms: self.began.elapsed().as_millis() as u64,
        }
    }

    /// The session is about to run its statement: its `start` entry, if the
    /// script names one, is taken in turn.
    pub(crate) async fn start_session(&self, session: usize) -> Result<(), String> {
        let Some(j) = self.next_of(session) else {
            return Ok(());
        };
        if self.entries[j].event != Event::Start {
            return Ok(());
        }
        self.wait_for(j).await;
        if self.aborted() {
            return Err(self.failure_text());
        }
        self.note(session, j, "started");
        assert!(self.claim(j, session));
        self.advance(j);
        Ok(())
    }

    /// The session's future returned: its `done` entry, if the script names
    /// one, is taken in turn; a call entry it never made fails the block. A
    /// session returning after the abort is the drain, not a new failure.
    pub(crate) async fn finish_session(&self, session: usize) -> Result<(), String> {
        if self.aborted() {
            return Err(self.failure_text());
        }
        let Some(j) = self.next_of(session) else {
            return Ok(());
        };
        match &self.entries[j].event {
            Event::Done => {
                self.wait_for(j).await;
                if self.aborted() {
                    return Err(self.failure_text());
                }
                self.note(session, j, "done");
                assert!(self.claim(j, session));
                self.advance(j);
                Ok(())
            }
            call => {
                let message = format!(
                    "session `{}` finished without its entry {} `{call}`",
                    self.labels[session],
                    j + 1
                );
                self.fail(message.clone());
                Err(message)
            }
        }
    }

    fn next_of(&self, session: usize) -> Option<usize> {
        let next = self.next.lock().unwrap()[session];
        (next < self.entries.len()).then_some(next)
    }

    fn aborted(&self) -> bool {
        *self.cursor.borrow() == ABORTED
    }

    fn failure_text(&self) -> String {
        self.failure
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| "the block was aborted".into())
    }

    /// The first failure wins and records where the cursor stood; every
    /// waiter wakes and every later gate is a pass-through, so the sessions
    /// drain and the block reports.
    fn fail(&self, message: String) {
        let mut failure = self.failure.lock().unwrap();
        if failure.is_none() {
            *failure = Some(message);
            let cursor = *self.cursor.borrow();
            *self.stuck_at.lock().unwrap() = (cursor < self.entries.len()).then_some(cursor);
        }
        drop(failure);
        self.draining.store(true, Ordering::SeqCst);
        self.cursor.send_replace(ABORTED);
    }

    async fn wait_for(&self, entry: usize) {
        if *self.cursor.borrow() >= entry {
            return;
        }
        self.waiters.fetch_add(1, Ordering::SeqCst);
        let _waiting = Waiting(self);
        let mut rx = self.cursor.subscribe();
        let _ = rx.wait_for(|cursor| *cursor >= entry).await;
    }

    /// Progress: the budget counts from here.
    fn touch(&self) {
        *self.moved.lock().unwrap() = Instant::now();
    }

    /// A session can have several store futures in flight. Reserve its entry
    /// at grant, but keep the global cursor there until settlement. A waiter
    /// that lost the same entry must match again against the remaining script.
    fn claim(&self, at: usize, session: usize) -> bool {
        let mut next = self.next.lock().unwrap();
        if next[session] != at {
            return false;
        }
        next[session] = next_entry(&self.entries, session, at + 1);
        true
    }

    fn advance(&self, at: usize) {
        let moved = self.cursor.send_if_modified(|cursor| {
            if *cursor == at {
                *cursor = at + 1;
                true
            } else {
                false
            }
        });
        if moved {
            self.touch();
        }
    }

    fn note(&self, session: usize, entry: usize, what: &'static str) {
        self.log.lock().unwrap().push(serde_json::json!({
            "session": self.labels[session],
            "entry": entry + 1,
            "event": self.entries[entry].event.to_string(),
            "what": what,
            "wall_ms": self.began.elapsed().as_millis() as u64,
        }));
    }
}

/// The index of `session`'s first entry at or after `from`, or the script's
/// length when it has none.
fn next_entry(entries: &[Entry], session: usize, from: usize) -> usize {
    entries[from.min(entries.len())..]
        .iter()
        .position(|e| e.session == session)
        .map_or(entries.len(), |offset| from + offset)
}

/// What a gated request holds while it runs: the entry it fulfils, or nothing;
/// completion moves the cursor, and so does a drop (a store future the engine
/// cancelled), noted as `dropped`, so the script never stalls on it.
struct Permit(Option<Held>);

struct Held {
    run: Arc<Run>,
    session: usize,
    entry: usize,
}

impl Permit {
    fn complete(mut self) {
        self.settle("completed");
    }

    fn settle(&mut self, what: &'static str) {
        if let Some(held) = self.0.take() {
            held.run.note(held.session, held.entry, what);
            held.run.advance(held.entry);
        }
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.settle("dropped");
    }
}

/// A request outside the gate (the control realm's, through the engine's
/// `StorageAdapter`, which a measured run wraps) is progress for a live
/// block's budget like a gated one.
pub(crate) fn touch() {
    if let Some(run) = active() {
        run.touch();
    }
}

/// Hold the request until its turn, if the script names it. Every request
/// of a live block, named or not, is progress for the budget.
async fn gate(verb: Verb, key: &str) -> Permit {
    let Some(run) = active() else {
        return Permit(None);
    };
    run.touch();
    let Ok(session) = SESSION.try_with(|s| s.index) else {
        run.unattributed.fetch_add(1, Ordering::SeqCst);
        return Permit(None);
    };
    let (j, park) = loop {
        let Some(j) = run.next_of(session) else {
            return Permit(None);
        };
        let Event::Call {
            park,
            verb: named,
            suffix,
        } = &run.entries[j].event
        else {
            return Permit(None);
        };
        if *named != verb || !key.contains(suffix.as_str()) {
            return Permit(None);
        }
        let park = *park;
        run.wait_for(j).await;
        if run.aborted() {
            return Permit(None);
        }
        if run.claim(j, session) {
            break (j, park);
        }
    };
    if !park {
        run.note(session, j, "granted");
        return Permit(Some(Held {
            run: Arc::clone(&run),
            session,
            entry: j,
        }));
    }
    run.note(session, j, "parked");
    run.advance(j);
    let Some(release) = run.next_of(session) else {
        return Permit(None);
    };
    // A call release belongs to this parked request, even while another
    // session runs. A done release belongs to finish_session.
    if matches!(run.entries[release].event, Event::Call { .. }) {
        assert!(run.claim(release, session));
    }
    run.wait_for(release).await;
    if run.aborted() {
        return Permit(None);
    }
    match &run.entries[release].event {
        Event::Call { park: false, .. } => {
            run.note(session, release, "granted");
            Permit(Some(Held {
                run: Arc::clone(&run),
                session,
                entry: release,
            }))
        }
        Event::Done => {
            run.note(session, j, "released");
            Permit(None)
        }
        other => {
            run.fail(format!(
                "session `{}` was parked at `{}` and released into entry {} `{other}`, a shape the parser refuses; harness defect",
                run.labels[session],
                run.entries[j].event,
                release + 1
            ));
            Permit(None)
        }
    }
}

static INSTALLED: OnceLock<Installed<dyn DecorateObjectStore, Global<dyn DecorateObjectStore>>> =
    OnceLock::new();

/// Install the gate on the object-store seam for the rest of the process,
/// outside `inner` (the measure decorator when the run measures), so a
/// request's arrival is gated before its cost is charged. Idempotent.
pub(crate) fn install(inner: Option<Arc<dyn DecorateObjectStore>>) {
    INSTALLED.get_or_init(|| OBJECT_STORE.install(Arc::new(GateDecorator { inner })));
}

struct GateDecorator {
    inner: Option<Arc<dyn DecorateObjectStore>>,
}

impl Behavior for GateDecorator {}

impl DecorateObjectStore for GateDecorator {
    fn wrap(&self, base: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        let inner = match &self.inner {
            Some(decorator) => decorator.wrap(base),
            None => base,
        };
        gated(inner)
    }
}

/// `inner` behind the gate: the store a session's requests arrive at.
pub(crate) fn gated(inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(GateStore { inner })
}

#[derive(Debug)]
struct GateStore {
    inner: Arc<dyn ObjectStore>,
}

impl fmt::Display for GateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GqtGated({})", self.inner)
    }
}

impl GateStore {
    /// A listing of `prefix`, whole or of the keys after `offset`: gated as one
    /// `list` of the prefix either way, and passed to the inner store as asked.
    fn listing(
        &self,
        prefix: Option<&OsPath>,
        offset: Option<&OsPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let inner = Arc::clone(&self.inner);
        let prefix = prefix.cloned();
        let offset = offset.cloned();
        futures::stream::once(async move {
            let path = prefix
                .as_ref()
                .map(|p| p.as_ref())
                .unwrap_or_default()
                .to_string();
            let permit = gate(Verb::List, &path).await;
            CompleteOnFirst {
                inner: match &offset {
                    Some(offset) => inner.list_with_offset(prefix.as_ref(), offset),
                    None => inner.list(prefix.as_ref()),
                },
                permit: Some(permit),
            }
        })
        .flatten()
        .boxed()
    }
}

/// A multipart write's permit completes when the upload completes or aborts,
/// not when its handle is created: the entry names the whole write.
struct GatedUpload {
    inner: Box<dyn MultipartUpload>,
    permit: Option<Permit>,
}

impl fmt::Debug for GatedUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GatedUpload({:?})", self.inner)
    }
}

#[async_trait]
impl MultipartUpload for GatedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let result = self.inner.complete().await;
        if let Some(permit) = self.permit.take() {
            permit.complete();
        }
        result
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        let result = self.inner.abort().await;
        if let Some(permit) = self.permit.take() {
            permit.complete();
        }
        result
    }
}

/// A listing's permit completes on the stream's first item or end, when the
/// listing has run, not when the lazy stream is created.
struct CompleteOnFirst<S> {
    inner: S,
    permit: Option<Permit>,
}

impl<S: Stream + Unpin> Stream for CompleteOnFirst<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = Pin::new(&mut self.inner).poll_next(cx);
        if polled.is_ready()
            && let Some(permit) = self.permit.take()
        {
            permit.complete();
        }
        polled
    }
}

#[async_trait]
impl ObjectStore for GateStore {
    async fn put_opts(
        &self,
        location: &OsPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let permit = gate(Verb::Put, location.as_ref()).await;
        let result = self.inner.put_opts(location, payload, opts).await;
        permit.complete();
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &OsPath,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let permit = gate(Verb::Put, location.as_ref()).await;
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        Ok(Box::new(GatedUpload {
            inner,
            permit: Some(permit),
        }))
    }

    async fn get_opts(
        &self,
        location: &OsPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let verb = if options.head { Verb::Head } else { Verb::Get };
        let permit = gate(verb, location.as_ref()).await;
        let result = self.inner.get_opts(location, options).await;
        permit.complete();
        result
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<OsPath>>,
    ) -> BoxStream<'static, object_store::Result<OsPath>> {
        let inner = Arc::clone(&self.inner);
        locations
            .then(move |path| {
                let inner = Arc::clone(&inner);
                async move {
                    let path = path?;
                    let permit = gate(Verb::Delete, path.as_ref()).await;
                    let result = inner.delete(&path).await;
                    permit.complete();
                    result?;
                    Ok(path)
                }
            })
            .boxed()
    }

    fn list(
        &self,
        prefix: Option<&OsPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.listing(prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&OsPath>,
        offset: &OsPath,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.listing(prefix, Some(offset))
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&OsPath>,
    ) -> object_store::Result<ListResult> {
        let path = prefix.map(|p| p.as_ref()).unwrap_or_default();
        let permit = gate(Verb::List, path).await;
        let result = self.inner.list_with_delimiter(prefix).await;
        permit.complete();
        result
    }

    async fn copy_opts(
        &self,
        from: &OsPath,
        to: &OsPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        let permit = gate(Verb::Copy, to.as_ref()).await;
        let result = self.inner.copy_opts(from, to, options).await;
        permit.complete();
        result
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{
        Event, SessionExpect, Verb, parse_block, parse_expect_body, parse_order, starve_budget,
    };

    fn body(text: &str) -> Vec<(usize, &str)> {
        text.lines().enumerate().collect()
    }

    #[tokio::test]
    async fn overlapping_requests_each_take_one_turn() {
        use super::{ConcurrentStep, Run, gate};
        use crate::measure::{SESSION, SessionCtx, session_label};

        let (sessions, order) = parse_block(
            &body("w1: query a() { insert Person { age: 1 } }\nw2: query b() { insert Person { age: 2 } }\norder: w1 head x, w1 head x, w1 park head x, w2, w1 head x, w1\n"),
            true,
        ).unwrap();
        let step = ConcurrentStep {
            ordinal: 0,
            sessions: super::build_sessions(sessions, &mut false).unwrap(),
            order,
            measured: false,
        };
        let run = Run::begin(&step, Duration::from_secs(5));
        let _stop = run.stop_guard();
        let ctx = SessionCtx::new(
            0,
            session_label("w1", 0, None, "query"),
            run.draining_flag(),
        );
        SESSION
            .scope(ctx, async {
                let first = gate(Verb::Head, "x").await;
                let mut second = Box::pin(gate(Verb::Head, "x"));
                assert!(futures::poll!(&mut second).is_pending());
                gate(Verb::Head, "unrelated").await.complete();
                drop(first);
                let second = second.await;
                let mut third = Box::pin(gate(Verb::Head, "x"));
                assert!(futures::poll!(&mut third).is_pending());
                second.complete();
                assert!(futures::poll!(&mut third).is_pending());
                assert_eq!(*run.cursor.borrow(), 3);
                run.finish_session(1).await.unwrap();
                third.await.complete();
                run.finish_session(0).await.unwrap();
            })
            .await;
        assert_eq!(*run.cursor.borrow(), step.order.len());
        assert!(run.end().failure.is_none());
    }

    #[test]
    fn a_block_splits_sessions_and_the_script() {
        let (sessions, order) = parse_block(
            &body(
                "w1: query add() {\n    insert Person { name: \"bob\" }\n}\nr1 on feature: query all() { match { $p: Person } return { $p.name } }\norder: w1 park put _versions/, r1, w1 put _versions/\n",
            ),
            true,
        )
        .unwrap();
        assert_eq!(sessions.len(), 2);
        assert_eq!(sessions[0].label, "w1");
        assert_eq!(sessions[0].branch, "main");
        assert!(sessions[0].text.contains("insert Person"));
        assert_eq!(sessions[1].branch, "feature");
        assert_eq!(sessions[1].line, 4);
        assert_eq!(order.len(), 3);
        assert_eq!(
            order[0].event,
            Event::Call {
                park: true,
                verb: Verb::Put,
                suffix: "_versions/".into()
            }
        );
        assert_eq!(order[1].event, Event::Done);
        assert_eq!(order[1].session, 1);
    }

    #[test]
    fn a_block_without_a_script_or_with_worker_counts_parses_free_running() {
        let (sessions, order) =
            parse_block(&body("w1: query a() {}\nw2: query b() {}\n"), false).unwrap();
        assert_eq!(sessions.len(), 2);
        assert!(order.is_empty());
        assert_eq!(sessions[0].workers, 1);
        let (sessions, order) =
            parse_block(&body("writer x8 on w${worker}: query a() {}\n"), false).unwrap();
        assert!(order.is_empty());
        assert_eq!(sessions.len(), 1);
        assert_eq!(sessions[0].workers, 8);
        assert_eq!(sessions[0].branch, "w${worker}");
        use omnigraph_gqt_core::concurrent::resolve_worker;
        assert_eq!(resolve_worker("w${worker}", 3).unwrap(), "w3");
        assert_eq!(resolve_worker("main", 3).unwrap(), "main");
        assert!(
            resolve_worker("w${i}", 3)
                .unwrap_err()
                .contains("only `${worker}`")
        );
    }

    #[test]
    fn a_block_refuses_the_shapes_it_cannot_run() {
        let refused = |text: &str| {
            let scripted = text.contains("order:") || text.contains("Order:");
            parse_block(&body(text), scripted).unwrap_err()
        };
        assert!(refused("w1: query a() {}\norder: w1\n").contains("at least two sessions"));
        assert!(refused("w1 x1: query a() {}\n").contains("at least two sessions"));
        assert!(refused("w1 x0: query a() {}\nw2: query b() {}\n").contains("not a worker count"));
        assert!(parse_block(&body("w1 x9: query a() {}\n"), false).is_ok());
        assert!(
            refused("w1 x2: query a() {}\nw2: query b() {}\norder: w2, w1\n")
                .contains("belongs to a free-running `--- concurrent` block")
        );
        assert!(
            parse_block(
                &body("w1: query a() {}\nw2: query b() {}\norder: w1\n"),
                false
            )
            .unwrap_err()
            .contains("takes no `order:` line")
        );
        assert!(
            parse_block(&body("w1: query a() {}\nw2: query b() {}\n"), true)
                .unwrap_err()
                .contains("ends with its `order:` line")
        );
        assert!(
            refused("w1: query a() {}\nw1: query b() {}\norder: w1\n").contains("declared twice")
        );
        assert!(refused("W1: query a() {}\nw2: query b() {}\norder: w2\n").contains("opens with"));
        assert!(
            refused("step: query a() {}\nw2: query b() {}\norder: w2\n").contains("is reserved")
        );
        assert!(
            refused("w1: query a() {}\nw2: query b() {}\nOrder: w1\n")
                .contains("the script line is `order:`")
        );
        assert!(
            refused("w1: query a() {}\nw2: query b() {}\norder: w3\n").contains("not a session")
        );
        assert!(
            refused("w1: query a() {}\nw2: query b() {}\norder: w1 park put x\n")
                .contains("no later entry")
        );
        assert!(
            refused("w1: query a() {}\nw2: query b() {}\norder: w1 park put x, w2, w1 get y\n")
                .contains("must be that request without `park`")
        );
        assert!(
            refused("w1: query a() {}\nw2: query b() {}\norder: w1, w1 put x\n")
                .contains("completes before a later entry")
        );
        assert!(
            refused("w1: query a() {}\nw2: query b() {}\norder: w1 fetch x\n").contains("verb")
        );
        assert!(
            refused("w1: query a() {}\nw2: query b() {}\norder: w1\n    stray\n")
                .contains("cannot continue after it")
        );
        assert!(refused("    indented\nw1: query a() {}\norder: w1\n").contains("opens with"));
        assert!(parse_order("", &["a"]).is_err());
        assert_eq!(parse_order("a", &["a", "b"]).unwrap()[0].event, Event::Done);
        assert_eq!(
            parse_order("b start, a", &["a", "b"]).unwrap()[0].event,
            Event::Start
        );
        assert!(
            parse_order("b put x, b start", &["a", "b"])
                .unwrap_err()
                .contains("must be the first entry")
        );
        assert!(parse_order("a park put x, b, a put x", &["a", "b"]).is_ok());
        assert!(parse_order("a park put x, b, a", &["a", "b"]).is_ok());
    }

    #[test]
    fn the_expect_body_names_every_session_once() {
        let labels = ["w1", "r1"];
        let expects = parse_expect_body(&body("w1: ok\nr1: error: conflict\n"), &labels).unwrap();
        assert_eq!(expects[0], SessionExpect::Ok);
        assert_eq!(
            expects[1],
            SessionExpect::Error {
                needle: "conflict".into()
            }
        );
        assert!(
            parse_expect_body(&body("w1: ok\n"), &labels)
                .unwrap_err()
                .contains("no expect line")
        );
        assert!(
            parse_expect_body(&body("w1: ok\nw1: ok\nr1: ok\n"), &labels)
                .unwrap_err()
                .contains("two expect lines")
        );
        assert!(
            parse_expect_body(&body("w1: ok\nr1: error:\n"), &labels)
                .unwrap_err()
                .contains("needs a substring")
        );
        assert!(
            parse_expect_body(&body("w1: ok\nr1: rows\n"), &labels)
                .unwrap_err()
                .contains("`ok` or `error:")
        );
    }

    #[test]
    fn the_plain_host_runs_every_session_order_once() {
        use omnigraph_gqt_core::concurrent::{PLAIN_PASSES, Pass, passes, permutation};
        assert_eq!(passes(2), 2);
        assert_eq!(passes(3), 6);
        assert_eq!(passes(4), PLAIN_PASSES);
        assert_eq!(permutation(3, Pass(0)), [0, 1, 2]);
        let mut all: Vec<Vec<usize>> = (0..passes(3)).map(|i| permutation(3, Pass(i))).collect();
        all.sort();
        all.dedup();
        assert_eq!(all.len(), 6);
        assert_eq!(permutation(5, Pass(0)), [0, 1, 2, 3, 4]);
        for i in 1..passes(5) {
            let mut shuffled = permutation(5, Pass(i));
            assert_eq!(
                shuffled,
                permutation(5, Pass(i)),
                "pass {i} is not deterministic"
            );
            assert_ne!(
                shuffled,
                [0, 1, 2, 3, 4],
                "pass {i} repeats the declaration order"
            );
            shuffled.sort();
            assert_eq!(shuffled, [0, 1, 2, 3, 4]);
        }
    }

    #[test]
    fn the_starvation_budget_is_half_the_case_budget_capped() {
        assert_eq!(starve_budget(10_000), Duration::from_secs(5));
        assert_eq!(starve_budget(600_000), Duration::from_secs(10));
        assert_eq!(starve_budget(1), Duration::from_millis(0));
    }
}
