//! The cluster lock's lease: heartbeats, self-fencing and takeover.
//!
//! A held version-3 lock (`state_lock`) carries `lease_seconds`; only a
//! server's lock on S3 is leased. Its owner renews it by creating
//! `__cluster/lease/<lock_id>/beat-<seq>.json`, put-if-absent, every third
//! of a lease. A successor that finds the lock held watches those beats: a
//! new beat means the owner is alive, and the successor refuses. When no
//! beat appears for a lease and a half of the successor's own monotonic
//! time, counted up to the send of a listing that still finds none, the
//! successor creates `__cluster/lease/<lock_id>/superseded.json` if absent,
//! then replaces `lock.json` with its own record by if-match on the version
//! it first read. The if-match, never the claim, decides the next owner: of
//! two successors, or of a successor and the old owner's release, exactly
//! one applies. A claim left by a successor that stopped before its if-match
//! decides nothing, so the next start takes the lock over the same way.
//!
//! The owner fences itself first. It measures from the start of its last
//! acknowledged beat, and when two thirds of a lease pass without a newer
//! one it stops: the holder closes admission and storage mutation and exits,
//! and never resumes, because a successor may already act. The gap between
//! the owner's two thirds of a lease and the successor's lease and a half
//! covers clock-rate drift and scheduling delay; the protocol needs no
//! synchronized clocks.
//!
//! An owner whose clock stopped, as in a suspended VM, resumes with that
//! deadline still ahead, after a successor may have taken over. So before
//! each beat the owner reads the claim and `lock.json`, and stops when a
//! claim names its lock or the record no longer holds it: the claim stops
//! it before the successor's if-match, and the record, which never names
//! that lock id again once replaced, after. A takeover leaves the old lease
//! directory in place, so an owner that reads only the claim stops too. An
//! owner that cannot read either sends no beat, so reads that keep failing
//! end at its deadline.
//!
//! The first beat races the same deadline, counted from the send of the
//! lock's own write, because a successor may count silence from the moment
//! the record is visible: a holder whose first beat is not acknowledged in
//! time gets no lease and must not serve. When the lease fences, it fences
//! the holder's storage scope before it reports the fence: every later
//! request is refused and every admitted one is cancelled, so the holder
//! sends nothing after a successor may claim, however long its process
//! lives. The scope also holds the deadline itself, moved forward with each
//! acknowledged beat, and fences at it whichever task runs first after a
//! pause of the whole process; no beat starts at or after it either.
//!
//! Heartbeats and the reads before them, the watch and the claim go through
//! the root outside the owner's storage scope, on a client with the
//! backend's own retries. A beat is a key only its owner creates, under a
//! lock id no other process uses, so a request that lands late only keeps a
//! successor waiting. A beat that is already present when its owner sends it
//! is that owner's own earlier request, which landed after the beat's first
//! attempt started: the owner counts it as acknowledged from that start. A
//! beat that gets no answer is sent again soon, under the same key, until
//! the owner's deadline.
//!
//! Only operations S3 provides are used: create-if-absent, list, read,
//! delete of this owner's own keys, and the if-match replacement of
//! `lock.json`. Local roots have no conditional update, so a successor could
//! not replace a record without racing its owner's release; their locks
//! carry no lease, and a dead owner's lock waits for an operator's exact-ID
//! unlock as before.
//!
//! The lease coordinates liveness. It is not a fence for the requests a dead
//! owner sent before it fenced: those are fresh keys, which stay unreachable,
//! conditional publications, which apply at most once against the version
//! the successor also writes, or the audited mutable keys whose late landing
//! is harmless.

use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use omnigraph_storage::{StorageAdapter, StorageIoScope};
use tokio::sync::{Notify, watch};
use tokio::time::Instant;

use crate::state_lock::{LOCK_RECORD_MAX_BYTES, StateLockFile};

/// The lease a new lock records unless `OMNIGRAPH_CLUSTER_LEASE_SECONDS`
/// sets another.
pub(crate) const DEFAULT_LEASE_SECONDS: u32 = 30;
pub(crate) const LEASE_SECONDS_ENV: &str = "OMNIGRAPH_CLUSTER_LEASE_SECONDS";
const MIN_LEASE_SECONDS: u32 = 2;
const MAX_LEASE_SECONDS: u32 = 600;

/// Whether a recorded lease is one this protocol accepts, so a corrupt record
/// cannot hold a successor off indefinitely.
pub(crate) fn valid_lease_seconds(seconds: u32) -> bool {
    (MIN_LEASE_SECONDS..=MAX_LEASE_SECONDS).contains(&seconds)
}

/// The lease a new lock records: the environment's value within
/// `2..=600` seconds, else [`DEFAULT_LEASE_SECONDS`].
pub(crate) fn configured_lease_seconds() -> u32 {
    std::env::var(LEASE_SECONDS_ENV)
        .ok()
        .and_then(|value| value.trim().parse::<u32>().ok())
        .filter(|seconds| valid_lease_seconds(*seconds))
        .unwrap_or(DEFAULT_LEASE_SECONDS)
}

fn lease(seconds: u32) -> Duration {
    Duration::from_secs(u64::from(seconds))
}

/// How often the owner beats: a third of the lease.
fn beat_interval(seconds: u32) -> Duration {
    lease(seconds) / 3
}

/// The owner fences when this long has passed since the start of its last
/// acknowledged beat: two beat intervals.
fn owner_deadline(seconds: u32) -> Duration {
    lease(seconds) * 2 / 3
}

/// How soon a beat that got no answer is sent again: a quarter of a beat
/// interval, so several attempts fit before the owner's deadline.
fn reissue_pause(seconds: u32) -> Duration {
    beat_interval(seconds) / 4
}

/// A successor takes over after this much beat silence: a lease and a half.
fn successor_silence(seconds: u32) -> Duration {
    lease(seconds) * 3 / 2
}

pub fn lease_dir(root: &str, lock_id: &str) -> String {
    format!("{}/__cluster/lease/{lock_id}", root.trim_end_matches('/'))
}

fn beat_uri(dir: &str, seq: u64) -> String {
    format!("{dir}/beat-{seq:020}.json")
}

fn claim_uri(dir: &str) -> String {
    format!("{dir}/superseded.json")
}

/// The newest beat a listing of `dir` holds.
async fn newest_beat(
    adapter: &dyn StorageAdapter,
    dir: &str,
) -> omnigraph_storage::Result<Option<u64>> {
    Ok(adapter
        .list_dir(dir)
        .await?
        .iter()
        .filter_map(|uri| {
            uri.rsplit('/')
                .next()?
                .strip_prefix("beat-")?
                .strip_suffix(".json")?
                .parse::<u64>()
                .ok()
        })
        .max())
}

/// Why an owner fenced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseFenced {
    /// Two beats in a row went unacknowledged: a successor may take over.
    Lapsed,
    /// The lock is no longer this owner's: a successor claimed it, or
    /// `lock.json` no longer holds it.
    Superseded,
}

/// A holder's watch on its lease, detached from the admission it came from.
#[derive(Debug, Clone)]
pub struct LeaseFence(pub(crate) Option<watch::Receiver<Option<LeaseFenced>>>);

impl LeaseFence {
    /// Resolves once the lease fenced: a successor may take over, so the
    /// holder must stop writing and must not release. Never resolves for an
    /// unleased lock.
    pub async fn fenced(mut self) -> LeaseFenced {
        if let Some(fenced) = self.0.as_mut() {
            loop {
                if let Some(fence) = *fenced.borrow_and_update() {
                    return fence;
                }
                if fenced.changed().await.is_err() {
                    break;
                }
            }
        }
        std::future::pending().await
    }
}

/// The owner side: a task that beats until stopped or fenced.
#[derive(Debug)]
pub struct LeaseKeeper {
    fenced: watch::Receiver<Option<LeaseFenced>>,
    stop: Arc<Notify>,
    task: Option<tokio::task::JoinHandle<()>>,
    dir: String,
}

impl LeaseKeeper {
    /// Start beating for `lock_id`, whose lock record at `lock_uri` was
    /// written by a request sent at `lock_sent`.
    ///
    /// A successor may start counting silence as soon as the record is
    /// visible, which is no earlier than `lock_sent`, so the first beat races
    /// the owner's deadline counted from there, like every later one. When
    /// it is not acknowledged in time, or the lock is already no longer this
    /// owner's, this returns the fence and no keeper: the caller must not
    /// serve.
    ///
    /// When the lease fences, `scope` closes before the fence is published,
    /// so the holder sends no storage mutation after a successor may act.
    /// `scope` holds the owner's deadline too, and fences itself at it
    /// before any task sends a request past it.
    pub async fn start(
        adapter: Arc<dyn StorageAdapter>,
        root: &str,
        lock_uri: &str,
        lock_id: &str,
        seconds: u32,
        lock_sent: Instant,
        scope: Option<StorageIoScope>,
    ) -> Result<Self, LeaseFenced> {
        let dir = lease_dir(root, lock_id);
        let (sender, fenced) = watch::channel(None);
        let stop = Arc::new(Notify::new());
        let mut beat = Beat {
            adapter,
            dir: dir.clone(),
            lock_uri: lock_uri.to_owned(),
            lock_id: lock_id.to_owned(),
            seq: 0,
            first_attempt: None,
            acknowledged: lock_sent,
            request: HeartbeatRequest::default(),
        };
        let initial_deadline = lock_sent + owner_deadline(seconds);
        if let Some(scope) = &scope {
            scope.fence_at(initial_deadline);
        }
        let first = async {
            let seq = beat.first(seconds, initial_deadline).await?;
            beat.arm_scope(scope.as_ref(), seconds)?;
            Ok(seq)
        };
        let first = before_deadline(initial_deadline, first).await;
        let mut last_beat = Some(first.inspect_err(|&fence| {
            beat.fence_holder(scope.as_ref(), fence);
        })?);
        let task = tokio::spawn({
            let stop = Arc::clone(&stop);
            async move {
                let fence = loop {
                    let deadline = beat.expires_at(seconds);
                    let next = async {
                        beat.wait(last_beat, seconds, deadline).await;
                        let acknowledged = beat.once(deadline).await?;
                        if acknowledged.is_some() {
                            beat.arm_scope(scope.as_ref(), seconds)?;
                        }
                        Ok(acknowledged)
                    };
                    tokio::select! {
                        biased;
                        () = stop.notified() => return,
                        result = before_deadline(deadline, next) => match result {
                            Ok(acknowledged) => last_beat = acknowledged,
                            Err(fence) => break fence,
                        },
                    }
                };
                beat.fence_holder(scope.as_ref(), fence);
                let _ = sender.send(Some(fence));
            }
        });
        Ok(Self {
            fenced,
            stop,
            task: Some(task),
            dir,
        })
    }

    /// Resolves once the lease fenced; never resolves while it holds.
    pub fn fenced(&self) -> watch::Receiver<Option<LeaseFenced>> {
        self.fenced.clone()
    }

    pub(crate) fn dir(&self) -> &str {
        &self.dir
    }

    /// Stop beating, for a clean release. A successor still sees the lock
    /// until the release writes it.
    pub(crate) async fn stop(mut self) {
        self.stop.notify_one();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for LeaseKeeper {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

/// Count a ready answer at the deadline. If the runtime resumes strictly
/// later, fence before polling a pending request or starting its next step.
async fn before_deadline<T>(
    deadline: Instant,
    attempt: impl Future<Output = Result<T, LeaseFenced>>,
) -> Result<T, LeaseFenced> {
    let mut attempt = std::pin::pin!(attempt);
    let checked = poll_fn(|cx| {
        if Instant::now() > deadline {
            Poll::Ready(Err(LeaseFenced::Lapsed))
        } else {
            attempt.as_mut().poll(cx)
        }
    });
    tokio::select! {
        biased;
        result = checked => result,
        () = tokio::time::sleep_until(deadline) => Err(LeaseFenced::Lapsed),
    }
}

struct Beat {
    adapter: Arc<dyn StorageAdapter>,
    dir: String,
    lock_uri: String,
    lock_id: String,
    seq: u64,
    /// When the first attempt at beat `seq` started, before its reads.
    first_attempt: Option<Instant>,
    /// When the last acknowledged beat's first attempt started.
    acknowledged: Instant,
    request: HeartbeatRequest,
}

/// A dropped request has no storage result. Keep its identity across the
/// select so the keeper can report which request its timer interrupted.
#[derive(Default)]
struct HeartbeatRequest {
    pending: Option<(u64, &'static str, Instant)>,
}

impl HeartbeatRequest {
    async fn run<T>(
        &mut self,
        beat: u64,
        step: &'static str,
        request: impl Future<Output = omnigraph_storage::Result<T>>,
    ) -> omnigraph_storage::Result<T> {
        self.pending = Some((beat, step, Instant::now()));
        let result = request.await;
        match &result {
            Ok(_) => self.pending = None,
            Err(error) => self.warn(format_args!("{:?}", error.failure_kind())),
        }
        result
    }

    fn warn(&mut self, kind: impl std::fmt::Display) {
        if let Some((beat, step, started)) = self.pending.take() {
            tracing::warn!(
                beat,
                step,
                elapsed_ms = started.elapsed().as_millis() as u64,
                kind = %kind,
                "lease heartbeat storage request failed or was unanswered"
            );
        }
    }
}

impl Beat {
    fn expires_at(&self, seconds: u32) -> Instant {
        self.acknowledged + owner_deadline(seconds)
    }

    fn arm_scope(&self, scope: Option<&StorageIoScope>, seconds: u32) -> Result<(), LeaseFenced> {
        if let Some(scope) = scope
            && !scope.fence_at(self.expires_at(seconds))
        {
            return Err(LeaseFenced::Lapsed);
        }
        Ok(())
    }

    /// Close storage before reporting the fence. Even a blocked log writer
    /// must not let the holder send another mutation after its lease expires.
    fn fence_holder(&mut self, scope: Option<&StorageIoScope>, fence: LeaseFenced) {
        if let Some(scope) = scope {
            scope.fence();
        }
        self.request.warn("unanswered");
        tracing::error!(
            ?fence,
            "cluster admission lease fenced; storage mutation closed, this process must stop"
        );
    }

    /// Read the claim and the record again after the first acknowledged beat.
    /// All admission attempts share the original lock write's deadline.
    async fn first(&mut self, seconds: u32, deadline: Instant) -> Result<u64, LeaseFenced> {
        loop {
            let acknowledged = self.once(deadline).await?;
            if let Some(beat) = acknowledged {
                match self.holds(beat).await {
                    Ok(true) => return Ok(beat),
                    Ok(false) => return Err(LeaseFenced::Superseded),
                    Err(_) => {}
                }
            }
            tokio::time::sleep(reissue_pause(seconds)).await;
        }
    }

    /// Give a stale beat one delete attempt during the wait for renewal.
    /// The next beat starts on schedule even if the delete is still in flight.
    async fn wait(&mut self, acknowledged: Option<u64>, seconds: u32, deadline: Instant) {
        let Some(beat) = acknowledged else {
            tokio::time::sleep(reissue_pause(seconds)).await;
            return;
        };
        let now = Instant::now();
        if now >= deadline {
            return;
        }
        let next = now + beat_interval(seconds);
        if let Some(stale) = beat.checked_sub(2) {
            let uri = beat_uri(&self.dir, stale);
            let delete = self.adapter.delete(&uri);
            tokio::select! {
                biased;
                () = tokio::time::sleep_until(next) => {
                    if Instant::now() < deadline {
                        self.request.warn("unanswered");
                    }
                    return;
                }
                _ = self.request.run(beat, "prune_beat", delete) => {}
            }
        }
        tokio::time::sleep_until(next).await;
    }

    /// Whether the claim and held record still identify this owner.
    async fn holds(&mut self, beat: u64) -> omnigraph_storage::Result<bool> {
        let claim = self
            .request
            .run(
                beat,
                "read_supersession",
                self.adapter.read_text_if_exists(&claim_uri(&self.dir)),
            )
            .await?;
        if claim.is_some() {
            return Ok(false);
        }
        let record = self
            .request
            .run(
                beat,
                "read_lock",
                self.adapter
                    .read_text_if_exists_bounded(&self.lock_uri, LOCK_RECORD_MAX_BYTES),
            )
            .await?;
        Ok(record
            .and_then(|text| StateLockFile::parse(&text).ok())
            .is_some_and(|lock| !lock.is_released() && lock.lock_id() == self.lock_id))
    }

    /// Report the acknowledged sequence, or None to retry the same beat.
    /// A retry always counts from the first attempt, including its reads.
    async fn once(&mut self, deadline: Instant) -> Result<Option<u64>, LeaseFenced> {
        if Instant::now() >= deadline {
            return Err(LeaseFenced::Lapsed);
        }
        let beat = self.seq;
        let started = *self.first_attempt.get_or_insert_with(Instant::now);
        match self.holds(beat).await {
            Ok(true) => {}
            Ok(false) => return Err(LeaseFenced::Superseded),
            Err(_) => return Ok(None),
        }
        let payload = format!("{{\"seq\":{beat}}}");
        if self
            .request
            .run(
                beat,
                "write_beat",
                self.adapter
                    .write_text_if_absent(&beat_uri(&self.dir, beat), &payload),
            )
            .await
            .is_err()
        {
            return Ok(None);
        }
        // An already-present key proves the same owner's earlier attempt
        // landed. Use that attempt's start for either kind of acknowledgement.
        self.acknowledged = started;
        self.seq += 1;
        self.first_attempt = None;
        Ok(Some(beat))
    }
}

/// What a successor found when it watched a held version-3 lock.
#[derive(Debug, PartialEq, Eq)]
pub enum Watch {
    /// A beat appeared, or the beats it saw were removed by a release or a
    /// takeover: the lock is not this successor's to take now.
    Alive,
    /// No beat for a lease and a half, and the claim is in place: the owner
    /// has fenced. The successor may replace `lock.json` by if-match on the
    /// version it read, which alone decides the next owner.
    Silent,
}

/// Watch `lock_id`'s beats for a lease and a half of silence, then make sure
/// the claim exists. A claim already there, from this successor or another,
/// changes nothing: it only fences an owner that is somehow still running,
/// and the silence is this successor's own observation.
///
/// Storage reads a listing at some moment after its send, so its answer
/// proves silence only up to that send. An answer that stalled, or that
/// this successor reads late after a pause, proves nothing about the time
/// since: the silence ends at the send of a listing that found no newer
/// beat, and the last listing is sent when the silence would end.
pub async fn watch_and_claim(
    adapter: &dyn StorageAdapter,
    root: &str,
    lock_id: &str,
    seconds: u32,
    successor_lock_id: &str,
) -> omnigraph_storage::Result<Watch> {
    let dir = lease_dir(root, lock_id);
    let claim = claim_uri(&dir);
    let poll = (lease(seconds) / 6).max(Duration::from_millis(100));
    let silence = successor_silence(seconds);
    let mut newest = newest_beat(adapter, &dir).await?;
    // The newest beat was visible by the time this answer arrived.
    let mut since = Instant::now();
    loop {
        tokio::time::sleep_until((Instant::now() + poll).min(since + silence)).await;
        let sent = Instant::now();
        let current = newest_beat(adapter, &dir).await?;
        if current != newest {
            if newest.is_some() {
                return Ok(Watch::Alive);
            }
            // The first beat seen restarts the silence: the owner may have
            // been between its lock and its first beat.
            newest = current;
            since = Instant::now();
        } else if sent.duration_since(since) >= silence {
            break;
        }
    }
    let payload = serde_json::json!({
        "successor_lock_id": successor_lock_id,
        "newest_beat": newest,
    })
    .to_string();
    // Created or already present, the claim is in place either way.
    adapter.write_text_if_absent(&claim, &payload).await?;
    Ok(Watch::Silent)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state_lock::leased_lock_record;
    use async_trait::async_trait;
    use omnigraph_storage::{
        ListDirBounds, ObjectStorageAdapter, StorageError, StorageFailure, StorageFailureKind,
    };
    use std::sync::OnceLock;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    // Keep the process-wide callsite cache dynamic while these tests run in
    // parallel. See docs/dev/test-ownership.md#log-capture.
    #[ctor::ctor(unsafe)]
    fn keep_callsite_interest_dynamic() {
        use tracing::subscriber::{Interest, NoSubscriber};
        use tracing_subscriber::filter::dynamic_filter_fn;
        use tracing_subscriber::layer::SubscriberExt as _;

        let keeper = NoSubscriber::new()
            .with(dynamic_filter_fn(|_, _| false).with_callsite_filter(|_| Interest::sometimes()));
        let _ = tracing::subscriber::set_global_default(keeper);
    }

    const ROOT: &str = "cluster";
    const SECONDS: u32 = 30;
    const BACKEND_DETAIL: &str = "request failed at private.invalid/cluster/test-object";

    /// An in-memory store that can stop acknowledging beats, the way a
    /// partitioned owner's requests stop coming back; fail some beats
    /// without applying them; lose the answer to beats it applied; leave
    /// beats unanswered for good; let a successor claim while a beat is in
    /// flight; fail reads of the claim and the lock record; and answer one
    /// listing two leases after it read the beats, as a stalled request or
    /// a successor paused after sending it would see it.
    #[derive(Debug)]
    struct Beats {
        inner: Arc<dyn StorageAdapter>,
        refuse: AtomicBool,
        failures: AtomicUsize,
        lost_answers: AtomicUsize,
        hang: AtomicBool,
        hang_prune: OnceLock<Notify>,
        late_lock_read: OnceLock<Notify>,
        lock_unreadable: AtomicBool,
        claim_with_next_beat: AtomicBool,
        unreadable: AtomicBool,
        read_failures: AtomicUsize,
        listings: AtomicUsize,
        late_listing: AtomicUsize,
    }

    impl Beats {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                inner: Arc::new(ObjectStorageAdapter::in_memory()),
                refuse: AtomicBool::new(false),
                failures: AtomicUsize::new(0),
                lost_answers: AtomicUsize::new(0),
                hang: AtomicBool::new(false),
                hang_prune: Default::default(),
                late_lock_read: Default::default(),
                lock_unreadable: AtomicBool::new(false),
                claim_with_next_beat: AtomicBool::new(false),
                unreadable: AtomicBool::new(false),
                read_failures: AtomicUsize::new(0),
                listings: AtomicUsize::new(0),
                late_listing: AtomicUsize::new(0),
            })
        }

        async fn has_beat(&self, keeper: &LeaseKeeper, seq: u64) -> bool {
            self.inner
                .exists(&beat_uri(keeper.dir(), seq))
                .await
                .unwrap()
        }

        /// A read of the claim or the lock record that fails, without an
        /// answer.
        fn read_fails(&self, uri: &str) -> omnigraph_storage::Result<()> {
            let checked = uri.ends_with("/superseded.json") || uri.ends_with("/lock.json");
            if uri.ends_with("/lock.json") && self.lock_unreadable.load(Ordering::SeqCst) {
                return Err(StorageError::Backend(StorageFailure::new(
                    StorageFailureKind::Configuration,
                    BACKEND_DETAIL,
                )));
            }
            if checked && (self.unreadable.load(Ordering::SeqCst) || take_one(&self.read_failures))
            {
                return Err(StorageError::Backend(StorageFailure::new(
                    StorageFailureKind::Transient,
                    BACKEND_DETAIL,
                )));
            }
            Ok(())
        }
    }

    fn lock_uri() -> String {
        format!("{ROOT}/{}", crate::CLUSTER_LOCK_FILE)
    }

    fn take_one(counter: &AtomicUsize) -> bool {
        counter
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
    }

    /// Write `lock_id`'s held record, as its acquisition does, and start
    /// its lease.
    async fn start(store: &Arc<Beats>, lock_id: &str) -> LeaseKeeper {
        start_scoped(store, lock_id, None).await
    }

    async fn start_scoped(
        store: &Arc<Beats>,
        lock_id: &str,
        scope: Option<StorageIoScope>,
    ) -> LeaseKeeper {
        store
            .write_text(&lock_uri(), &leased_lock_record(lock_id, SECONDS))
            .await
            .unwrap();
        LeaseKeeper::start(
            store.clone(),
            ROOT,
            &lock_uri(),
            lock_id,
            SECONDS,
            Instant::now(),
            scope,
        )
        .await
        .unwrap()
    }

    #[async_trait]
    impl StorageAdapter for Beats {
        async fn read_text(&self, uri: &str) -> omnigraph_storage::Result<String> {
            self.inner.read_text(uri).await
        }
        async fn read_text_if_exists(
            &self,
            uri: &str,
        ) -> omnigraph_storage::Result<Option<String>> {
            self.read_fails(uri)?;
            self.inner.read_text_if_exists(uri).await
        }
        async fn read_text_if_exists_bounded(
            &self,
            uri: &str,
            max_bytes: u64,
        ) -> omnigraph_storage::Result<Option<String>> {
            self.read_fails(uri)?;
            if let Some(started) = self.late_lock_read.get()
                && uri.ends_with("/lock.json")
            {
                started.notify_one();
                tokio::time::sleep(lease(SECONDS)).await;
            }
            self.inner.read_text_if_exists_bounded(uri, max_bytes).await
        }
        async fn read_bytes_if_exists_bounded(
            &self,
            uri: &str,
            max_bytes: u64,
        ) -> omnigraph_storage::Result<Option<Vec<u8>>> {
            self.inner
                .read_bytes_if_exists_bounded(uri, max_bytes)
                .await
        }
        async fn write_text(&self, uri: &str, contents: &str) -> omnigraph_storage::Result<()> {
            self.inner.write_text(uri, contents).await
        }
        async fn write_bytes(&self, uri: &str, contents: &[u8]) -> omnigraph_storage::Result<()> {
            self.inner.write_bytes(uri, contents).await
        }
        async fn write_text_if_absent(
            &self,
            uri: &str,
            contents: &str,
        ) -> omnigraph_storage::Result<bool> {
            let unanswered = || {
                StorageError::Backend(StorageFailure::new(
                    StorageFailureKind::Transient,
                    BACKEND_DETAIL,
                ))
            };
            let beat = uri.contains("/beat-");
            if beat && self.hang.load(Ordering::SeqCst) {
                return std::future::pending().await;
            }
            if beat && (self.refuse.load(Ordering::SeqCst) || take_one(&self.failures)) {
                return Err(unanswered());
            }
            let created = self.inner.write_text_if_absent(uri, contents).await?;
            if beat && self.claim_with_next_beat.swap(false, Ordering::SeqCst) {
                // A successor claims while this beat is in flight.
                let dir = uri.rsplit_once('/').unwrap().0;
                self.inner
                    .write_text_if_absent(&claim_uri(dir), "{}")
                    .await?;
            }
            if created && beat && take_one(&self.lost_answers) {
                return Err(unanswered());
            }
            Ok(created)
        }
        async fn exists(&self, uri: &str) -> omnigraph_storage::Result<bool> {
            self.inner.exists(uri).await
        }
        async fn rename_text(&self, from: &str, to: &str) -> omnigraph_storage::Result<()> {
            self.inner.rename_text(from, to).await
        }
        async fn delete(&self, uri: &str) -> omnigraph_storage::Result<()> {
            if let Some(started) = self.hang_prune.get() {
                started.notify_one();
                return std::future::pending().await;
            }
            self.inner.delete(uri).await
        }
        async fn list_dir(&self, dir_uri: &str) -> omnigraph_storage::Result<Vec<String>> {
            let listed = self.inner.list_dir(dir_uri).await;
            let ordinal = self.listings.fetch_add(1, Ordering::SeqCst) + 1;
            if ordinal == self.late_listing.load(Ordering::SeqCst) {
                // Storage listed the beats now; the successor reads the
                // answer two leases later.
                tokio::time::sleep(lease(SECONDS) * 2).await;
            }
            listed
        }
        async fn list_dir_bounded(
            &self,
            dir_uri: &str,
            matching_suffix: &str,
            bounds: ListDirBounds,
        ) -> omnigraph_storage::Result<Vec<String>> {
            self.inner
                .list_dir_bounded(dir_uri, matching_suffix, bounds)
                .await
        }
        async fn read_text_versioned(
            &self,
            uri: &str,
        ) -> omnigraph_storage::Result<(String, String)> {
            self.inner.read_text_versioned(uri).await
        }
        async fn read_text_versioned_if_exists_bounded(
            &self,
            uri: &str,
            max_bytes: u64,
        ) -> omnigraph_storage::Result<Option<(String, String)>> {
            self.inner
                .read_text_versioned_if_exists_bounded(uri, max_bytes)
                .await
        }
        async fn write_text_if_match(
            &self,
            uri: &str,
            contents: &str,
            expected_version: &str,
        ) -> omnigraph_storage::Result<Option<String>> {
            self.inner
                .write_text_if_match(uri, contents, expected_version)
                .await
        }
        async fn delete_prefix(&self, prefix_uri: &str) -> omnigraph_storage::Result<()> {
            self.inner.delete_prefix(prefix_uri).await
        }
    }

    async fn fenced_within(keeper: &LeaseKeeper, limit: Duration) -> Option<LeaseFenced> {
        tokio::time::timeout(limit, LeaseFence(Some(keeper.fenced())).fenced())
            .await
            .ok()
    }

    /// A live owner keeps a successor out: its beats keep appearing, and the
    /// successor refuses without claiming the lock.
    #[tokio::test(start_paused = true)]
    async fn a_successor_refuses_while_the_owner_beats_issue_1067() {
        let store = Beats::new();
        let keeper = start(&store, "owner").await;
        let watched = watch_and_claim(store.as_ref(), ROOT, "owner", SECONDS, "successor")
            .await
            .unwrap();
        assert_eq!(watched, Watch::Alive);
        assert!(
            store
                .read_text_if_exists(&claim_uri(&lease_dir(ROOT, "owner")))
                .await
                .unwrap()
                .is_none(),
            "a refusing successor claims nothing"
        );
        assert_eq!(fenced_within(&keeper, Duration::from_secs(60)).await, None);
        assert_eq!(
            store.inner.list_dir(keeper.dir()).await.unwrap().len(),
            2,
            "healthy renewal prunes all but the newest two beats"
        );
    }

    /// A dead owner's beats stop. Each successor finds it silent after a
    /// lease and a half of its own observation, never sooner, and the claim
    /// is in place. The claim elects nobody: two successors both find the
    /// owner silent, and their if-match on `lock.json` picks one
    /// (`state_lock`).
    #[tokio::test(start_paused = true)]
    async fn a_successor_finds_a_silent_owner_after_a_lease_and_a_half_issue_1067() {
        let store = Beats::new();
        let keeper = start(&store, "owner").await;
        drop(keeper);
        let started = Instant::now();
        let (first, second) = tokio::join!(
            watch_and_claim(store.as_ref(), ROOT, "owner", SECONDS, "first"),
            watch_and_claim(store.as_ref(), ROOT, "owner", SECONDS, "second"),
        );
        assert!(started.elapsed() >= successor_silence(SECONDS));
        assert_eq!(
            [first.unwrap(), second.unwrap()],
            [Watch::Silent, Watch::Silent]
        );
        assert!(
            store
                .read_text_if_exists(&claim_uri(&lease_dir(ROOT, "owner")))
                .await
                .unwrap()
                .is_some()
        );
    }

    /// An owner whose beats go unacknowledged fences itself after two missed
    /// beats, well before any successor may take over. So does an owner that
    /// cannot read whether its lock is still its own: it sends no beat it
    /// cannot vouch for, so a claim it cannot see still stops it.
    #[tokio::test(start_paused = true)]
    async fn an_owner_fences_itself_when_its_beats_lapse_issue_1067() {
        for unreadable in [false, true] {
            let store = Beats::new();
            let started = Instant::now();
            let keeper = start(&store, "owner").await;
            if unreadable {
                store
                    .write_text_if_absent(&claim_uri(&lease_dir(ROOT, "owner")), "{}")
                    .await
                    .unwrap();
                store.unreadable.store(true, Ordering::SeqCst);
            } else {
                store.refuse.store(true, Ordering::SeqCst);
            }
            assert_eq!(
                fenced_within(&keeper, lease(SECONDS)).await,
                Some(LeaseFenced::Lapsed),
                "unreadable: {unreadable}"
            );
            assert!(started.elapsed() <= owner_deadline(SECONDS) + beat_interval(SECONDS));
            assert!(started.elapsed() < successor_silence(SECONDS));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_lock_read_returning_after_the_deadline_sends_no_beat_issue_1164() {
        let store = Beats::new();
        let scope = StorageIoScope::new();
        let keeper = start_scoped(&store, "owner", Some(scope.clone())).await;
        let reading = store.late_lock_read.get_or_init(Notify::new);
        tokio::time::timeout(lease(SECONDS), reading.notified())
            .await
            .expect("the owner started checking its lock for beat 1");
        // Resume with both the read and fence timers ready. The holder hasn't
        // attempted any writes that would discover the expired storage scope.
        tokio::time::advance(lease(SECONDS) + Duration::from_secs(1)).await;
        assert_eq!(
            fenced_within(&keeper, Duration::from_millis(1)).await,
            Some(LeaseFenced::Lapsed)
        );
        assert!(scope.is_fenced());
        assert!(
            !store.has_beat(&keeper, 1).await,
            "a late positive ownership read must not publish a beat"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_stalled_prune_allows_the_next_beat_and_holder_write_issue_1164() {
        let store = Beats::new();
        let pruning = store.hang_prune.get_or_init(Notify::new);
        let scope = StorageIoScope::new();
        let keeper = start_scoped(&store, "owner", Some(scope.clone())).await;
        tokio::time::timeout(lease(SECONDS), pruning.notified())
            .await
            .expect("pruning starts after beat 2");
        assert!(store.has_beat(&keeper, 2).await);

        // Beat 1's deadline passes with the DELETE of beat 0 unanswered.
        // Beat 3 lands but loses its answer. Only beat 2 can authorize the write.
        store.lost_answers.store(1, Ordering::SeqCst);
        tokio::time::sleep(beat_interval(SECONDS) + Duration::from_millis(1)).await;
        assert!(store.has_beat(&keeper, 0).await);
        assert!(
            store.has_beat(&keeper, 3).await,
            "an unanswered prune must yield to the next renewal"
        );
        assert_eq!(store.lost_answers.load(Ordering::SeqCst), 0);
        assert!(
            !scope.is_fenced(),
            "beat 2 renewed the holder before pruning"
        );
        let dir = tempfile::tempdir().unwrap();
        ObjectStorageAdapter::local_scoped(scope)
            .write_text(&format!("{}/live", dir.path().display()), "x")
            .await
            .expect("the acknowledged beat keeps the holder writable");
        keeper.stop().await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_renews_the_holder_only_from_its_first_attempt_issue_1164() {
        let store = Beats::new();
        let scope = StorageIoScope::new();
        let started = Instant::now();
        let keeper = start_scoped(&store, "owner", Some(scope.clone())).await;
        store.lost_answers.store(1, Ordering::SeqCst);
        tokio::time::sleep(
            beat_interval(SECONDS) + reissue_pause(SECONDS) + Duration::from_millis(1),
        )
        .await;
        assert!(store.has_beat(&keeper, 1).await);
        store.hang.store(true, Ordering::SeqCst);
        // The acknowledged retry found the original beat. A subsequent hung
        // PUT must fence at the first send plus the owner deadline.
        let deadline = started + beat_interval(SECONDS) + owner_deadline(SECONDS);
        tokio::time::sleep_until(deadline - Duration::from_millis(1)).await;
        assert!(!scope.is_fenced());
        assert_eq!(
            fenced_within(&keeper, Duration::from_millis(2)).await,
            Some(LeaseFenced::Lapsed)
        );
        assert!(scope.is_fenced());
    }

    #[tokio::test(start_paused = true)]
    async fn lease_warnings_identify_failed_and_pending_operations_issue_1164() {
        for (step, kind) in [
            ("read_supersession", "Transient"),
            ("read_lock", "Configuration"),
            ("write_beat", "Transient"),
            ("write_beat", "unanswered"),
        ] {
            let log = tempfile::NamedTempFile::new().unwrap();
            let subscriber = tracing_subscriber::fmt()
                .without_time()
                .with_ansi(false)
                .with_target(false)
                .with_writer(log.reopen().unwrap())
                .finish();
            let _guard = tracing::subscriber::set_default(subscriber);
            let store = Beats::new();
            let keeper = start(&store, "owner").await;
            match (step, kind) {
                ("read_supersession", _) => store.unreadable.store(true, Ordering::SeqCst),
                ("read_lock", _) => store.lock_unreadable.store(true, Ordering::SeqCst),
                (_, "Transient") => store.refuse.store(true, Ordering::SeqCst),
                _ => store.hang.store(true, Ordering::SeqCst),
            }
            assert_eq!(
                fenced_within(&keeper, lease(SECONDS)).await,
                Some(LeaseFenced::Lapsed)
            );
            let records = std::fs::read_to_string(log.path())
                .unwrap()
                .replace('"', "");
            let warning = records
                .lines()
                .find(|line| {
                    line.contains("WARN")
                        && line.contains(&format!("step={step}"))
                        && line.contains(&format!("kind={kind}"))
                        && line.contains("beat=1")
                })
                .unwrap_or_else(|| {
                    panic!("missing {step}/{kind} warning before lease fence:\n{records}")
                });
            let elapsed_ms = warning
                .split_whitespace()
                .find_map(|field| field.strip_prefix("elapsed_ms="))
                .expect("elapsed_ms on lease warning")
                .parse::<u128>()
                .unwrap();
            if kind == "unanswered" {
                assert_eq!(
                    elapsed_ms,
                    (owner_deadline(SECONDS) - beat_interval(SECONDS)).as_millis()
                );
            } else {
                assert!(
                    !records.contains("kind=unanswered"),
                    "a returned error left no outstanding request at expiry:\n{records}"
                );
            }
            assert!(
                records
                    .split_once(warning)
                    .unwrap()
                    .1
                    .contains("fence=Lapsed"),
                "{records}"
            );
            assert!(
                !records.contains(BACKEND_DETAIL)
                    && !records.contains(&lock_uri())
                    && !records.contains(keeper.dir()),
                "{records}"
            );
        }
    }

    /// A beat the store refused is sent again soon, under the same key, until
    /// the deadline. A failed heartbeat, or several in a row within the
    /// deadline, never fences a live owner.
    #[tokio::test(start_paused = true)]
    async fn one_failed_heartbeat_does_not_fence_a_live_owner_issue_1067() {
        let store = Beats::new();
        let keeper = start(&store, "owner").await;
        store.failures.store(1, Ordering::SeqCst);
        assert_eq!(fenced_within(&keeper, lease(SECONDS) * 2).await, None);
        assert_eq!(store.failures.load(Ordering::SeqCst), 0);
        // Three failures in a row still leave a re-issue inside the deadline.
        store.failures.store(3, Ordering::SeqCst);
        assert_eq!(fenced_within(&keeper, lease(SECONDS) * 2).await, None);
        assert_eq!(store.failures.load(Ordering::SeqCst), 0);
        // So do three unanswered reads of the claim or the lock record: the
        // beat waits for an answer, it does not fence.
        store.read_failures.store(3, Ordering::SeqCst);
        assert_eq!(fenced_within(&keeper, lease(SECONDS) * 2).await, None);
        assert_eq!(store.read_failures.load(Ordering::SeqCst), 0);
    }

    /// A beat the store applied but whose answer was lost is the owner's own:
    /// the owner sends it again soon, finds it present, and counts it from
    /// its first send. Lost answers never fence a live owner, and a
    /// successor keeps seeing its beats.
    #[tokio::test(start_paused = true)]
    async fn a_landed_beat_whose_ack_was_lost_refreshes_the_owner_issue_1067() {
        let store = Beats::new();
        let keeper = start(&store, "owner").await;
        store.lost_answers.store(6, Ordering::SeqCst);
        assert_eq!(
            fenced_within(&keeper, lease(SECONDS) * 4).await,
            None,
            "an applied beat renews the lease even when its answer is lost"
        );
        assert_eq!(store.lost_answers.load(Ordering::SeqCst), 0);
        assert_eq!(
            watch_and_claim(store.as_ref(), ROOT, "owner", SECONDS, "successor")
                .await
                .unwrap(),
            Watch::Alive
        );
    }

    /// A successor that claimed and then stopped before its if-match leaves
    /// the claim behind and `lock.json` unchanged. The claim must not stop
    /// the next start: that successor, or another, waits out its own lease
    /// and a half of silence and finds the owner silent.
    #[tokio::test(start_paused = true)]
    async fn a_claim_left_by_a_stopped_successor_does_not_block_takeover_issue_1067() {
        let store = Beats::new();
        drop(start(&store, "owner").await);
        assert_eq!(
            watch_and_claim(store.as_ref(), ROOT, "owner", SECONDS, "stopped")
                .await
                .unwrap(),
            Watch::Silent
        );
        // That successor stops here, before its if-match.
        for successor in ["stopped", "later"] {
            let started = Instant::now();
            assert_eq!(
                watch_and_claim(store.as_ref(), ROOT, "owner", SECONDS, successor)
                    .await
                    .unwrap(),
                Watch::Silent,
                "{successor}"
            );
            assert!(
                started.elapsed() >= successor_silence(SECONDS),
                "{successor} waits out its own silence"
            );
        }
    }

    /// The lock is visible before the first beat lands, and a successor may
    /// count silence from then. A first beat that never answers fences the
    /// owner at its deadline, counted from the lock's write: `start` returns
    /// the fence and no keeper, before a successor can claim, and the
    /// holder's storage scope is closed.
    #[tokio::test(start_paused = true)]
    async fn a_hung_first_beat_fences_before_a_successor_can_claim_issue_1067() {
        let store = Beats::new();
        store
            .write_text(&lock_uri(), &leased_lock_record("owner", SECONDS))
            .await
            .unwrap();
        store.hang.store(true, Ordering::SeqCst);
        let scope = StorageIoScope::new();
        let lock_sent = Instant::now();
        let (owner, successor) = tokio::join!(
            async {
                let result = LeaseKeeper::start(
                    store.clone(),
                    ROOT,
                    &lock_uri(),
                    "owner",
                    SECONDS,
                    lock_sent,
                    Some(scope.clone()),
                )
                .await;
                (result.map(|_| ()), lock_sent.elapsed())
            },
            async {
                let watched =
                    watch_and_claim(store.as_ref(), ROOT, "owner", SECONDS, "successor").await;
                (watched.unwrap(), lock_sent.elapsed())
            },
        );
        assert_eq!(owner.0, Err(LeaseFenced::Lapsed));
        assert!(owner.1 <= owner_deadline(SECONDS), "{:?}", owner.1);
        assert_eq!(successor.0, Watch::Silent);
        assert!(successor.1 >= successor_silence(SECONDS));
        assert!(scope.is_fenced());
        let dir = tempfile::tempdir().unwrap();
        let fenced = ObjectStorageAdapter::local_scoped(scope);
        assert!(
            fenced
                .write_text(&format!("{}/after-fence", dir.path().display()), "x")
                .await
                .is_err(),
            "a fenced holder's storage scope refuses mutations"
        );
    }

    /// A pause of the whole process past the owner's deadline ends the
    /// lease whichever task resumes first. A holder's write that runs first
    /// is refused before it is sent; the lease, running first, starts no
    /// beat that would renew it. Either way the owner fences. While the
    /// owner beats, its deadline moves with each beat and the holder writes.
    #[tokio::test(start_paused = true)]
    async fn a_paused_owner_sends_nothing_after_its_deadline_issue_1067() {
        let dir = tempfile::tempdir().unwrap();
        for writer_first in [true, false] {
            let store = Beats::new();
            store
                .write_text(&lock_uri(), &leased_lock_record("owner", SECONDS))
                .await
                .unwrap();
            let scope = StorageIoScope::new();
            let keeper = LeaseKeeper::start(
                store.clone(),
                ROOT,
                &lock_uri(),
                "owner",
                SECONDS,
                Instant::now(),
                Some(scope.clone()),
            )
            .await
            .unwrap();
            let holder = ObjectStorageAdapter::local_scoped(scope.clone());
            let file = |name: &str| format!("{}/{writer_first}-{name}", dir.path().display());
            tokio::time::sleep(lease(SECONDS) * 3).await;
            holder
                .write_text(&file("live"), "x")
                .await
                .expect("a beating owner's deadline moves with each beat");

            // The clock jumps a lease, and the next line runs before any
            // other task.
            let mut pause = std::pin::pin!(tokio::time::advance(lease(SECONDS)));
            std::future::poll_fn(|cx| {
                let _ = pause.as_mut().poll(cx);
                std::task::Poll::Ready(())
            })
            .await;
            if writer_first {
                let refused = holder.write_text(&file("late"), "x").await.unwrap_err();
                assert!(
                    refused.to_string().contains("nothing more is sent"),
                    "{refused}"
                );
            }
            let fence =
                tokio::time::timeout(lease(SECONDS), LeaseFence(Some(keeper.fenced())).fenced())
                    .await;
            assert_eq!(
                fence.ok(),
                Some(LeaseFenced::Lapsed),
                "writer first: {writer_first}"
            );
            assert!(scope.is_fenced());
            assert!(holder.write_text(&file("after"), "x").await.is_err());
            assert!(!std::path::Path::new(&file("late")).exists());
        }
    }

    /// A claim that appears while beat 0 is in flight keeps the holder from
    /// serving: the claim is read again after the beat, before admission.
    #[tokio::test(start_paused = true)]
    async fn a_claim_during_the_first_beat_keeps_the_holder_from_serving_issue_1067() {
        let store = Beats::new();
        store
            .write_text(&lock_uri(), &leased_lock_record("owner", SECONDS))
            .await
            .unwrap();
        store.claim_with_next_beat.store(true, Ordering::SeqCst);
        let started = LeaseKeeper::start(
            store.clone(),
            ROOT,
            &lock_uri(),
            "owner",
            SECONDS,
            Instant::now(),
            None,
        )
        .await;
        assert_eq!(started.err(), Some(LeaseFenced::Superseded));
    }

    /// The owner fences at its next beat once its lock is no longer its
    /// own: a claim names it, or `lock.json`, the record whose if-match
    /// decides the owner, names another owner, was released, or was removed
    /// by an exact-ID unlock. The record never names a lock id again once it
    /// stops, so the owner fences whatever became of its lease directory.
    #[tokio::test(start_paused = true)]
    async fn a_claim_or_a_lost_record_fences_the_owner_issue_1067() {
        for change in ["claim", "replaced", "released", "removed"] {
            let store = Beats::new();
            let keeper = start(&store, "owner").await;
            match change {
                "claim" => assert!(
                    store
                        .write_text_if_absent(&claim_uri(&lease_dir(ROOT, "owner")), "{}")
                        .await
                        .unwrap()
                ),
                "replaced" => store
                    .write_text(&lock_uri(), &leased_lock_record("successor", SECONDS))
                    .await
                    .unwrap(),
                "released" => {
                    let held = leased_lock_record("owner", SECONDS);
                    let released = StateLockFile::parse(&held).unwrap().mark_released();
                    store
                        .write_text(&lock_uri(), &serde_json::to_string(&released).unwrap())
                        .await
                        .unwrap();
                }
                _ => store.delete(&lock_uri()).await.unwrap(),
            }
            assert_eq!(
                fenced_within(&keeper, beat_interval(SECONDS) * 2).await,
                Some(LeaseFenced::Superseded),
                "{change}"
            );
        }
    }

    /// A listing shows the beats as storage read them, which can be long
    /// before the successor reads the answer: the request stalled, or the
    /// successor paused after sending it. Silence counts only up to the send
    /// of a listing, so a late answer never makes a beating owner look
    /// silent, wherever it falls in the watch: the successor's next listing
    /// finds a newer beat and refuses, claims nothing, and the owner keeps
    /// its lease.
    #[tokio::test(start_paused = true)]
    async fn a_late_listing_cannot_unseat_a_beating_owner_issue_1067() {
        for late in 1..=4 {
            let store = Beats::new();
            let keeper = start(&store, "owner").await;
            store.late_listing.store(late, Ordering::SeqCst);
            let watched = watch_and_claim(store.as_ref(), ROOT, "owner", SECONDS, "successor")
                .await
                .unwrap();
            assert_eq!(watched, Watch::Alive, "listing {late} answered late");
            assert!(
                store
                    .read_text_if_exists(&claim_uri(&lease_dir(ROOT, "owner")))
                    .await
                    .unwrap()
                    .is_none(),
                "listing {late} answered late: a refusing successor claims nothing"
            );
            assert_eq!(
                fenced_within(&keeper, lease(SECONDS) * 2).await,
                None,
                "listing {late} answered late"
            );
        }
    }

    #[test]
    fn the_owner_fences_before_any_successor_may_take_over() {
        for seconds in [MIN_LEASE_SECONDS, DEFAULT_LEASE_SECONDS, MAX_LEASE_SECONDS] {
            // The owner's last chance to notice is its deadline plus one
            // beat interval; a successor waits a lease and a half after the
            // beat it saw, which was sent no later than it was seen.
            assert!(
                owner_deadline(seconds) + beat_interval(seconds) < successor_silence(seconds),
                "{seconds}"
            );
        }
    }
}
