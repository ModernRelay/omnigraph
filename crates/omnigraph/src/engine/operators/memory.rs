//! Query-owned admission for graph work and shared Arrow allocations.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, Weak};

use arrow_array::{Array, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_schema::{DataType, SchemaRef};
use datafusion::arrow::array::ArrayData;
use datafusion::arrow::buffer::Buffer;
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use futures::StreamExt;

use super::load_budget::{LoadBudget, ShareClass};
use crate::engine::context::{QueryWorkLease, QueryWorkScope};
use crate::error::OmniError;
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricValue,
};

pub(in crate::engine) fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug)]
pub(in crate::engine) struct QueryResources {
    pool: Arc<dyn MemoryPool>,
    limit: u64,
    probes: Option<crate::instrumentation::QueryMemoryProbes>,
    read_seams: crate::instrumentation::ExternalReadSeams,
    buffers: Mutex<BufferRegistry>,
    registry_memory: MemoryReservation,
    /// The edge rows and hops of a statement with alternatives or a
    /// wildcard, against `traversal_work_limit`.
    traversal: WorkBudget,
    /// The read's row work, against `read_work_limit`.
    read: WorkBudget,
    work: QueryWorkScope,
    /// A csv load's shares of this pool, carved per run by `ValidateExec`.
    load_budget: Mutex<Option<Arc<LoadBudget>>>,
}

/// Monotonic statement-wide work admission. Child operators and repeated
/// search passes share this counter; releasing memory never refunds work.
#[derive(Debug)]
struct WorkBudget {
    /// The setting the limit came from, which a refusal names.
    resource: &'static str,
    limit: Option<NonZeroU64>,
    used: AtomicU64,
}

impl WorkBudget {
    fn new(limit: Option<NonZeroU64>) -> Self {
        Self::named("traversal_work_limit", limit)
    }

    fn named(resource: &'static str, limit: Option<NonZeroU64>) -> Self {
        Self {
            resource,
            limit,
            used: AtomicU64::new(0),
        }
    }

    fn charge(&self, additional: u64) -> DfResult<()> {
        let Some(limit) = self.limit else {
            return Ok(());
        };
        self.used
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(additional)
                    .filter(|next| *next <= limit.get())
            })
            .map(|_| ())
            .map_err(|used| {
                super::external(OmniError::resource_limit(
                    self.resource,
                    limit.get(),
                    used.saturating_add(additional),
                ))
            })
    }
}

/// Live charges by allocation start. Dead entries are swept when the map
/// reaches `sweep_at`, which is then set to twice the surviving count.
#[derive(Debug, Default)]
struct BufferRegistry {
    charges: HashMap<usize, Weak<BufferCharge>>,
    sweep_at: usize,
}

impl BufferRegistry {
    const FIRST_SWEEP: usize = 64;

    fn sweep(&mut self) {
        if self.charges.len() >= self.sweep_at.max(Self::FIRST_SWEEP) {
            self.charges.retain(|_, charge| charge.strong_count() != 0);
            self.sweep_at = self.charges.len().saturating_mul(2);
        }
    }
}

#[derive(Debug)]
struct BufferCharge {
    _buffer: Buffer,
    reservation: MemoryReservation,
    share: Option<LoadShare>,
}

impl BufferCharge {
    /// The same allocation charged wider, under the share it was registered in.
    fn grow(&self, more: usize) -> DfResult<()> {
        match &self.share {
            Some(share) => {
                share.charge("graph Arrow allocation", more)?;
                self.reservation.grow(more);
                Ok(())
            }
            None => self.reservation.try_grow(more),
        }
    }
}

impl Drop for BufferCharge {
    fn drop(&mut self) {
        if let Some(share) = &self.share {
            share.release(self.reservation.size());
        }
    }
}

/// One memory's share of the run's load budget: the class it charges and
/// the budget it charged, which its releases return to.
#[derive(Clone, Debug)]
struct LoadShare {
    budget: Arc<LoadBudget>,
    class: ShareClass,
}

impl LoadShare {
    fn charge(&self, consumer: &str, bytes: usize) -> DfResult<()> {
        self.budget.charge(self.class, bytes).map_err(|actual| {
            tracing::debug!(
                consumer,
                class = ?self.class,
                bytes,
                actual,
                "load memory share refused"
            );
            super::external(OmniError::resource_limit(
                "query_memory_bytes",
                self.budget.limit(),
                actual,
            ))
        })
    }

    fn release(&self, bytes: usize) {
        self.budget.release(self.class, bytes);
    }
}

fn charged_size(buffer: &Buffer) -> usize {
    buffer
        .capacity()
        .max(buffer.len())
        .saturating_add(std::mem::size_of::<BufferCharge>() + 32)
}

/// The buffers, null bitmaps and child buffers of `batch`, each counted.
fn buffer_count(batch: &RecordBatch) -> usize {
    fn buffers(data: &ArrayData) -> usize {
        data.buffers().len()
            + usize::from(data.nulls().is_some())
            + data.child_data().iter().map(buffers).sum::<usize>()
    }
    batch
        .columns()
        .iter()
        .map(|column| buffers(&column.to_data()))
        .sum()
}

/// The handle metadata a lease of `buffers` buffers holds.
fn handle_bytes(buffers: usize) -> usize {
    buffers.saturating_add(1).saturating_mul(64)
}

/// What holding `batch` charges, at most: its Arrow bytes (`batch_bytes`,
/// which counts a buffer the holder already holds again) and its lease's
/// handle metadata. A holder that gathers batches up to a byte target
/// measures them by this, since for a batch of few rows the metadata and
/// the per-buffer charges outweigh the values.
pub(in crate::engine) fn held_bytes(batch: &RecordBatch) -> usize {
    batch_bytes(batch).saturating_add(handle_bytes(buffer_count(batch)))
}

/// Target bytes per producer batch under a pool of `limit` bytes: what
/// [`WorkMemory::batch_bytes`] returns, and what planning sizes a scan's Lance
/// batches by before any pool exists.
pub(in crate::engine) fn batch_bytes_for_limit(limit: u64) -> usize {
    (limit / 32).clamp(1, 1024 * 1024) as usize
}

/// The Arrow bytes `hold` registers for `batch`: every buffer, null bitmap
/// and child buffer at its charged size, shared buffers counted once each
/// time they appear; what a copy of the batch costs its holder.
pub(in crate::engine) fn batch_bytes(batch: &RecordBatch) -> usize {
    fn bytes(data: &ArrayData) -> usize {
        data.buffers()
            .iter()
            .chain(data.nulls().map(|nulls| nulls.buffer()))
            .map(charged_size)
            .fold(0usize, usize::saturating_add)
            .saturating_add(
                data.child_data()
                    .iter()
                    .map(bytes)
                    .fold(0usize, usize::saturating_add),
            )
    }
    batch
        .columns()
        .iter()
        .map(|column| bytes(&column.to_data()))
        .fold(0usize, usize::saturating_add)
}

#[derive(Debug, Default)]
pub(in crate::engine) struct BatchLease {
    _charges: Vec<Arc<BufferCharge>>,
    _metadata: Option<MemoryReservation>,
}

impl QueryResources {
    #[cfg(test)]
    pub(in crate::engine) fn new(pool: Arc<dyn MemoryPool>, limit: u64) -> Self {
        Self::with_traversal_limit(pool, limit, None, QueryWorkScope::default())
    }

    #[cfg(test)]
    pub(in crate::engine) fn with_traversal_limit(
        pool: Arc<dyn MemoryPool>,
        limit: u64,
        traversal_limit: Option<NonZeroU64>,
        work: QueryWorkScope,
    ) -> Self {
        Self::with_work_limits(pool, limit, traversal_limit, None, work)
    }

    pub(in crate::engine) fn with_work_limits(
        pool: Arc<dyn MemoryPool>,
        limit: u64,
        traversal_limit: Option<NonZeroU64>,
        read_limit: Option<NonZeroU64>,
        work: QueryWorkScope,
    ) -> Self {
        crate::instrumentation::record_query_memory_pool(&pool);
        let registry_memory = MemoryConsumer::new("graph allocation registry").register(&pool);
        Self {
            registry_memory,
            pool,
            limit,
            probes: crate::instrumentation::current_query_memory_probes(),
            read_seams: crate::instrumentation::capture_external_read_seams(),
            buffers: Mutex::new(BufferRegistry::default()),
            traversal: WorkBudget::new(traversal_limit),
            read: WorkBudget::named("read_work_limit", read_limit),
            work,
            load_budget: Mutex::new(None),
        }
    }

    fn load_budget(&self) -> Option<Arc<LoadBudget>> {
        locked(&self.load_budget).clone()
    }

    fn set_load_budget(&self, budget: Arc<LoadBudget>) {
        *locked(&self.load_budget) = Some(budget);
    }

    fn refused(&self, owner: &str) {
        if let Some(probes) = &self.probes {
            probes.record_refusal(owner);
        }
    }

    fn reservation(&self, name: &str, bytes: usize) -> DfResult<MemoryReservation> {
        self.unrecorded(name, bytes)
            .inspect_err(|_| self.refused(name))
    }

    /// A reservation whose refusal the caller records under its own name.
    fn unrecorded(&self, name: &str, bytes: usize) -> DfResult<MemoryReservation> {
        let reservation = MemoryConsumer::new(name).register(&self.pool);
        reservation.try_grow(bytes)?;
        Ok(reservation)
    }

    /// A lease's handle metadata: tried on the pool for a query; under a load
    /// share counted past it, within the budget's uncharged sixty-fourths.
    fn handles(&self, bytes: usize, shared: bool) -> DfResult<MemoryReservation> {
        if !shared {
            return self.unrecorded("graph batch handles", bytes);
        }
        let reservation = MemoryConsumer::new("graph batch handles").register(&self.pool);
        reservation.grow(bytes);
        Ok(reservation)
    }

    fn batch(&self, batch: &RecordBatch, share: Option<&LoadShare>) -> DfResult<BatchLease> {
        let count = buffer_count(batch);
        let metadata = self.handles(handle_bytes(count), share.is_some())?;
        let mut leases = Vec::with_capacity(count);
        let mut registry = locked(&self.buffers);
        registry.sweep();
        for column in batch.columns() {
            self.array(&column.to_data(), &mut registry, &mut leases, share)?;
        }
        Ok(BatchLease {
            _charges: leases,
            _metadata: Some(metadata),
        })
    }

    fn array(
        &self,
        data: &ArrayData,
        registry: &mut BufferRegistry,
        leases: &mut Vec<Arc<BufferCharge>>,
        share: Option<&LoadShare>,
    ) -> DfResult<()> {
        for buffer in data
            .buffers()
            .iter()
            .chain(data.nulls().map(|nulls| nulls.buffer()))
        {
            let key = buffer.data_ptr().as_ptr() as usize;
            let size = charged_size(buffer);
            if let Some(charge) = registry.charges.get(&key).and_then(Weak::upgrade) {
                let recorded = charge.reservation.size();
                if size > recorded {
                    charge.grow(size - recorded)?;
                }
                leases.push(charge);
            } else {
                let slots = registry
                    .charges
                    .len()
                    .saturating_add(1)
                    .checked_next_power_of_two()
                    .unwrap_or(usize::MAX);
                let target = slots
                    .saturating_mul(2)
                    .saturating_mul(std::mem::size_of::<(usize, Weak<BufferCharge>)>() + 1);
                if target > self.registry_memory.size() {
                    let growth = target - self.registry_memory.size();
                    match share {
                        Some(_) => self.registry_memory.grow(growth),
                        None => self.registry_memory.try_grow(growth)?,
                    }
                }
                let reservation = match share {
                    Some(share) => {
                        share.charge("graph Arrow allocation", size)?;
                        let reservation =
                            MemoryConsumer::new("graph Arrow allocation").register(&self.pool);
                        reservation.grow(size);
                        reservation
                    }
                    None => self.unrecorded("graph Arrow allocation", size)?,
                };
                let charge = Arc::new(BufferCharge {
                    _buffer: buffer.clone(),
                    reservation,
                    share: share.cloned(),
                });
                registry.charges.insert(key, Arc::downgrade(&charge));
                leases.push(charge);
            }
        }
        for child in data.child_data() {
            self.array(child, registry, leases, share)?;
        }
        Ok(())
    }
}

type WorkCheckpoint = Arc<Mutex<HashMap<std::thread::ThreadId, Box<dyn FnOnce() + Send>>>>;

struct WorkerCheckpoint {
    callbacks: WorkCheckpoint,
    worker: std::thread::ThreadId,
}

impl Drop for WorkerCheckpoint {
    fn drop(&mut self) {
        locked(&self.callbacks).remove(&self.worker);
    }
}

pub(in crate::engine) struct WorkMemory {
    pub(in crate::engine) ctx: Arc<TaskContext>,
    resources: Arc<QueryResources>,
    scratch: MemoryReservation,
    name: String,
    metrics: ExecutionPlanMetricsSet,
    metric_counts: Arc<Mutex<HashMap<&'static str, Count>>>,
    checkpoint: WorkCheckpoint,
    batches: Mutex<Vec<BatchLease>>,
    cancelled: Arc<QueryCancellation>,
    /// The load share class this memory charges, inherited by its children;
    /// `share` is the run's budget resolved at the first charge.
    class: Option<ShareClass>,
    share: OnceLock<Option<LoadShare>>,
}

impl Drop for WorkMemory {
    fn drop(&mut self) {
        let held = self.scratch.size();
        if held > 0 {
            self.release_share(held);
        }
    }
}

impl WorkMemory {
    pub(in crate::engine) fn new(ctx: Arc<TaskContext>, name: &str) -> DfResult<Self> {
        let resources = ctx
            .session_config()
            .get_extension::<QueryResources>()
            .ok_or_else(|| {
                DataFusionError::Internal("graph operator has no query resource context".into())
            })?;
        let scratch = resources.reservation(name, 0)?;
        Ok(Self {
            ctx,
            resources,
            scratch,
            name: name.to_owned(),
            metrics: ExecutionPlanMetricsSet::new(),
            metric_counts: Arc::new(Mutex::new(HashMap::new())),
            checkpoint: Arc::new(Mutex::new(HashMap::new())),
            batches: Mutex::new(Vec::new()),
            cancelled: Arc::new(QueryCancellation::default()),
            class: None,
            share: OnceLock::new(),
        })
    }

    /// Charge this memory's work on `class`'s share of the run's load budget,
    /// children included; the budget is the one set when the memory first
    /// charges, so a run's releases reach its own shares.
    pub(in crate::engine) fn in_share(mut self, class: ShareClass) -> Self {
        self.class = Some(class);
        self
    }

    fn share(&self) -> Option<&LoadShare> {
        let class = self.class?;
        self.share
            .get_or_init(|| {
                self.resources
                    .load_budget()
                    .map(|budget| LoadShare { budget, class })
            })
            .as_ref()
    }

    fn release_share(&self, bytes: usize) {
        if let Some(share) = self.share.get().and_then(Option::as_ref) {
            share.release(bytes);
        }
    }

    /// Carve the run's load budget from the pool's room now, `partitions`
    /// ways (`holders` when the plan sizes unique holders); `Err` is the
    /// refusal when a partition's share is under `floor`, the source bytes
    /// it needs before it can cut a slice.
    pub(in crate::engine) fn carve_load_budget(
        &self,
        partitions: usize,
        holders: bool,
        floor: usize,
    ) -> DfResult<()> {
        let reserved = u64::try_from(self.resources.pool.reserved()).unwrap_or(u64::MAX);
        let budget = LoadBudget::carve(self.resources.limit, reserved, partitions, holders);
        budget.admit(floor).map_err(|actual| {
            self.resources.refused(&self.name);
            super::external(OmniError::resource_limit(
                "query_memory_bytes",
                self.resources.limit,
                actual,
            ))
        })?;
        self.resources.set_load_budget(Arc::new(budget));
        Ok(())
    }

    /// Run each CPU poll on a blocking worker, releasing that thread on Pending.
    /// Retain wakes that race a poll. Dropping aborts queued jobs and signals
    /// running CPU chunks to stop cooperatively.
    pub(in crate::engine) async fn blocking<T, F>(
        self: &Arc<Self>,
        body: impl FnOnce(Arc<Self>) -> F + Send + 'static,
    ) -> DfResult<T>
    where
        T: Send + 'static,
        F: std::future::Future<Output = DfResult<T>> + Send + 'static,
    {
        let owner = self.register_owned_work()?;
        self.blocking_owned(owner, body).await
    }

    pub(in crate::engine) fn register_owned_work(&self) -> DfResult<QueryWorkLease> {
        self.resources.work.register()
    }

    /// The producer already registered before spawning. Its registration can
    /// still hand work to a blocking child after the query closes admission.
    pub(in crate::engine) async fn blocking_owned<T, F>(
        self: &Arc<Self>,
        owner: QueryWorkLease,
        body: impl FnOnce(Arc<Self>) -> F + Send + 'static,
    ) -> DfResult<T>
    where
        T: Send + 'static,
        F: std::future::Future<Output = DfResult<T>> + Send + 'static,
    {
        let child = owner.child();
        owner.own(Box::pin(self.blocking_body(child, body))).await
    }

    async fn blocking_body<T, F>(
        self: &Arc<Self>,
        owner: QueryWorkLease,
        body: impl FnOnce(Arc<Self>) -> F + Send + 'static,
    ) -> DfResult<T>
    where
        T: Send + 'static,
        F: std::future::Future<Output = DfResult<T>> + Send + 'static,
    {
        let cancellation = self.cancel_on_drop();
        let memory = Arc::clone(self);
        let io_probes = crate::instrumentation::capture_query_io_probes();
        let read_seams = self.resources.read_seams.clone();
        let memory_probes = self.resources.probes.clone();
        let mut work = Box::pin(async move {
            let body = crate::instrumentation::with_external_read_seams(
                read_seams,
                Box::pin(body(memory)),
            );
            let observed = async move {
                match io_probes {
                    Some(probes) => {
                        crate::instrumentation::with_query_io_probes(probes, body).await
                    }
                    None => body.await,
                }
            };
            match memory_probes {
                Some(probes) => {
                    crate::instrumentation::with_query_memory_probes(probes, observed).await
                }
                None => observed.await,
            }
        });
        let wake = Arc::new(BlockingWake::default());
        let elapsed = MetricBuilder::new(&self.metrics).elapsed_compute(0);
        loop {
            self.check()?;
            let memory = Arc::clone(self);
            let worker_wake = Arc::clone(&wake);
            let elapsed = elapsed.clone();
            let mut guard = crate::instrumentation::query_blocking_work_guard();
            let owned = owner.child().own((work, memory));
            let span = tracing::Span::current();
            let job = tokio::task::spawn_blocking(move || {
                let mut owned = owned;
                let _span = span.enter();
                let (work, memory) = &mut owned.value;
                guard.started();
                let guard = Arc::new(guard);
                let checkpoint_guard = Arc::clone(&guard);
                let _checkpoint = memory.install_checkpoint(move || checkpoint_guard.checkpoint());
                let waker = futures::task::waker_ref(&worker_wake);
                let mut context = std::task::Context::from_waker(&waker);
                let _timer = elapsed.timer();
                let state = match memory.check() {
                    Ok(()) => work.as_mut().poll(&mut context),
                    Err(error) => std::task::Poll::Ready(Err(error)),
                };
                owned.with_output(state)
            });
            let abort = AbortBlockingOnDrop(job.abort_handle());
            let returned = job.await.map_err(|error| {
                DataFusionError::Execution(format!("graph worker failed: {error}"))
            })?;
            drop(abort);
            let ((returned_work, _), state) = returned.into_inner();
            work = returned_work;
            match state {
                std::task::Poll::Ready(result) => {
                    cancellation.disarm();
                    return result;
                }
                std::task::Poll::Pending => wake.notify.notified().await,
            }
        }
    }

    pub(in crate::engine) fn set_metrics(&mut self, metrics: ExecutionPlanMetricsSet) {
        self.metrics = metrics;
    }

    pub(in crate::engine) fn metric(&self, name: &'static str, value: usize) {
        locked(&self.metric_counts)
            .entry(name)
            .or_insert_with(|| MetricBuilder::new(&self.metrics).counter(name, 0))
            .add(value);
    }

    pub(in crate::engine) fn error(&self, error: DataFusionError) -> OmniError {
        crate::engine::context::classify_failure(
            error,
            self.resources.pool.as_ref(),
            self.resources.limit,
            self.ctx
                .runtime_env()
                .disk_manager
                .max_temp_directory_size(),
        )
    }

    fn install_checkpoint(&self, callback: impl FnOnce() + Send + 'static) -> WorkerCheckpoint {
        let worker = std::thread::current().id();
        locked(&self.checkpoint).insert(worker, Box::new(callback));
        WorkerCheckpoint {
            callbacks: Arc::clone(&self.checkpoint),
            worker,
        }
    }

    pub(in crate::engine) fn checkpoint(&self) -> DfResult<()> {
        let callback = locked(&self.checkpoint).remove(&std::thread::current().id());
        if let Some(callback) = callback {
            callback();
        }
        self.check()
    }

    pub(in crate::engine) fn filter(
        &self,
        batch: &RecordBatch,
        mask: &arrow_array::BooleanArray,
    ) -> DfResult<RecordBatch> {
        self.entries::<u32>(mask.len())?;
        let indices = UInt32Array::from_iter_values(
            mask.iter()
                .enumerate()
                .filter_map(|(i, selected)| (selected == Some(true)).then_some(i as u32)),
        );
        self.take(batch, &indices)
    }

    pub(in crate::engine) fn child(&self, name: &str) -> DfResult<Self> {
        Ok(Self {
            ctx: Arc::clone(&self.ctx),
            resources: Arc::clone(&self.resources),
            scratch: self.resources.reservation(name, 0)?,
            name: name.to_owned(),
            metrics: self.metrics.clone(),
            metric_counts: Arc::clone(&self.metric_counts),
            checkpoint: Arc::clone(&self.checkpoint),
            batches: Mutex::new(Vec::new()),
            cancelled: Arc::clone(&self.cancelled),
            class: self.class,
            share: OnceLock::new(),
        })
    }

    /// The query pool's size, which the plan's assumed memory limit set.
    pub(in crate::engine) fn pool_bytes(&self) -> u64 {
        self.resources.limit
    }

    pub(in crate::engine) fn admit_read_reuse(
        &self,
    ) -> Option<crate::engine::LoadReuseReservation> {
        crate::engine::LoadReuseReservation::admit(
            Arc::clone(&self.resources.pool),
            self.resources.limit,
        )
    }

    /// The bytes the query's pool has free now: its limit less every charge
    /// it holds.
    pub(in crate::engine) fn free_bytes(&self) -> u64 {
        let reserved = u64::try_from(self.resources.pool.reserved()).unwrap_or(u64::MAX);
        self.resources.limit.saturating_sub(reserved)
    }

    /// Target bytes per producer batch, leaving room for queued batches and consumers.
    pub(in crate::engine) fn batch_bytes(&self) -> usize {
        batch_bytes_for_limit(self.resources.limit)
    }

    /// Rows per produced batch: the session's `batch_size`, never zero.
    pub(in crate::engine) fn batch_rows(&self) -> usize {
        self.ctx.session_config().batch_size().max(1)
    }

    pub(in crate::engine) fn check(&self) -> DfResult<()> {
        if self.cancelled.stopped.load(Ordering::Relaxed) {
            return Err(DataFusionError::Execution("query cancelled".into()));
        }
        Ok(())
    }

    pub(in crate::engine) fn traversal_limited(&self) -> bool {
        self.resources.traversal.limit.is_some()
    }

    pub(in crate::engine) fn charge_traversal(&self, additional: u64) -> DfResult<()> {
        self.check()?;
        self.resources.traversal.charge(additional)
    }

    /// Charge `rows` of work against the read's budget, `read_work_limit`:
    /// every row an expansion or a join produces (a keyed lookup's
    /// included), every pair a cross join forms, every neighbor a
    /// hop-range walk examines, and the terms and term comparisons of the
    /// exact lexical scan.
    pub(in crate::engine) fn charge_produced(&self, rows: u64) -> DfResult<()> {
        self.resources.read.charge(rows)
    }

    pub(in crate::engine) fn cancel_on_drop(&self) -> CancelOnDrop {
        CancelOnDrop(Some(Arc::clone(&self.cancelled)))
    }

    pub(in crate::engine) fn grow(&self, bytes: usize) -> DfResult<()> {
        self.check()?;
        match self.share() {
            Some(share) => {
                share
                    .charge(&self.name, bytes)
                    .inspect_err(|_| self.resources.refused(&self.name))?;
                self.scratch.grow(bytes);
                Ok(())
            }
            None => self
                .scratch
                .try_grow(bytes)
                .inspect_err(|_| self.resources.refused(&self.name)),
        }
    }

    /// Raise this work's charge to `bytes` where it is lower; a charge already
    /// at or above `bytes` grows nothing.
    pub(in crate::engine) fn ensure(&self, bytes: usize) -> DfResult<()> {
        let held = self.scratch.size();
        if bytes > held {
            self.grow(bytes - held)
        } else {
            self.check()
        }
    }

    /// `grow` for a charge the caller does without when the pool refuses it:
    /// `false` then, with no refusal recorded, since the query goes on.
    pub(in crate::engine) fn grow_if_free(&self, bytes: usize) -> DfResult<bool> {
        self.check()?;
        Ok(match self.share() {
            Some(share) => {
                let admitted = share.charge(&self.name, bytes).is_ok();
                if admitted {
                    self.scratch.grow(bytes);
                }
                admitted
            }
            None => self.scratch.try_grow(bytes).is_ok(),
        })
    }

    /// Lower this work's charge to `bytes` once its peak has passed; a charge
    /// already at or under `bytes`, or freed meanwhile, stays as it is.
    /// This work's current scratch charge, the number `shrink_to` lowers.
    pub(in crate::engine) fn charged(&self) -> usize {
        self.scratch.size()
    }

    pub(in crate::engine) fn shrink_to(&self, bytes: usize) {
        let excess = self.scratch.size().saturating_sub(bytes);
        if self.scratch.try_shrink(excess).is_ok() {
            self.release_share(excess);
        }
    }

    /// Reserve conservative capacity for collection entries, including element
    /// storage, growth and hash-table overhead.
    pub(in crate::engine) fn entries<T>(&self, count: usize) -> DfResult<()> {
        self.grow(count.saturating_mul(Self::entry_bytes::<T>()))
    }

    /// What [`Self::entries`] charges per entry of `T`.
    pub(in crate::engine) fn entry_bytes<T>() -> usize {
        std::mem::size_of::<T>().saturating_add(1).saturating_mul(4)
    }

    pub(in crate::engine) fn string(&self, bytes: usize) -> DfResult<()> {
        self.grow(Self::string_bytes(bytes))
    }

    /// What [`Self::string`] charges for a string of `bytes`.
    pub(in crate::engine) fn string_bytes(bytes: usize) -> usize {
        bytes.saturating_mul(2).saturating_add(32)
    }

    pub(in crate::engine) fn hold(&self, batch: &RecordBatch) -> DfResult<()> {
        self.check()?;
        let lease = self
            .resources
            .batch(batch, self.share())
            .inspect_err(|_| self.resources.refused(&self.name))?;
        locked(&self.batches).push(lease);
        Ok(())
    }

    pub(in crate::engine) fn release_work(&self) {
        locked(&self.batches).clear();
        let freed = self.scratch.free();
        self.release_share(freed);
    }

    pub(in crate::engine) fn output(&self, batch: &RecordBatch) -> DfResult<()> {
        let lease = self
            .resources
            .batch(batch, self.share())
            .inspect_err(|_| self.resources.refused(&self.name))?;
        *locked(&self.batches) = vec![lease];
        let freed = self.scratch.free();
        self.release_share(freed);
        Ok(())
    }

    /// A Lance read's batches, held. The rows are the operator's own read, not
    /// its child's, so `input_rows` is not counted (`operators::drain` does).
    pub(in crate::engine) async fn collect(
        &self,
        mut stream: SendableRecordBatchStream,
    ) -> DfResult<Vec<RecordBatch>> {
        let mut batches = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            self.hold(&batch)?;
            self.entries::<RecordBatch>(1)?;
            batches.push(batch);
        }
        Ok(batches)
    }

    pub(in crate::engine) fn concat(
        &self,
        schema: &SchemaRef,
        batches: &[RecordBatch],
    ) -> DfResult<RecordBatch> {
        if batches.len() == 1 {
            return Ok(batches[0].clone());
        }
        let bytes = batches
            .iter()
            .try_fold(0usize, |sum, batch| -> DfResult<usize> {
                batch.columns().iter().try_fold(sum, |sum, column| {
                    Ok(sum
                        .saturating_add(slice_memory_size(&column.to_data(), 0, column.len())?)
                        .saturating_add(128))
                })
            })?;
        let admitted = self
            .resources
            .reservation("graph concat output", bytes.saturating_mul(2))?;
        let batch = arrow_select::concat::concat_batches(schema, batches)?;
        drop(admitted);
        self.hold(&batch)?;
        Ok(batch)
    }

    pub(in crate::engine) fn stream(
        &self,
        plan: Arc<dyn ExecutionPlan>,
    ) -> DfResult<(Arc<dyn ExecutionPlan>, SendableRecordBatchStream)> {
        let input_limit = crate::table_store::sort_input_batch_bytes(self.resources.limit);
        let plan = crate::table_store::cap_sort_inputs_and_merge_partitions(plan, input_limit)?;
        let stream = plan.execute(0, Arc::clone(&self.ctx))?;
        self.share_spills(&plan);
        Ok((plan, stream))
    }

    /// Registers the spill counters of `plan`, a DataFusion plan this
    /// memory's operator runs itself, on the operator's own metrics. Such a
    /// plan is not a child in the tree, so the report reaches its spills only
    /// through the operator's row. The counters are DataFusion's own, shared,
    /// not copied: whenever the report reads the row, after the run finished,
    /// failed, or was cut short by a `Limit` while the operator's worker was
    /// still being cancelled, it reads what the plan has spilled so far.
    /// DataFusion's spilling operators (sort, aggregate) create their
    /// counters in `execute`, which has run here. A plan with no spilling
    /// operator registers nothing; a spilling operator registers its counters
    /// even when it writes no file, and the report keeps only counters that
    /// spilled. A spilling operator below a child that executes its input
    /// lazily, such as a multi-partition `CoalescePartitionsExec`, whose
    /// spawned tasks call `execute` later, has no counters yet and is not
    /// seen.
    fn share_spills(&self, plan: &Arc<dyn ExecutionPlan>) {
        if let Some(metrics) = plan.metrics() {
            for metric in metrics.iter() {
                if matches!(
                    metric.value(),
                    MetricValue::SpillCount(_)
                        | MetricValue::SpilledBytes(_)
                        | MetricValue::SpilledRows(_)
                ) {
                    self.metrics.register(Arc::clone(metric));
                }
            }
        }
        for child in plan.children() {
            self.share_spills(child);
        }
    }

    pub(in crate::engine) fn slice_bytes(
        &self,
        batch: &RecordBatch,
        offset: usize,
        len: usize,
    ) -> DfResult<usize> {
        batch.columns().iter().try_fold(0usize, |bytes, column| {
            Ok(bytes.saturating_add(slice_memory_size(&column.to_data(), offset, len)?))
        })
    }

    /// `slice_bytes(batch, row, 1)` for every row of `batch` in one pass per
    /// column: the same numbers, read off each column's layout (a constant per
    /// row for fixed-width columns, the offset deltas for variable-width ones,
    /// children summed for structs) instead of one `ArrayData` slice per row
    /// per column.
    pub(in crate::engine) fn row_bytes(&self, batch: &RecordBatch) -> DfResult<Vec<usize>> {
        let mut rows = vec![0usize; batch.num_rows()];
        for column in batch.columns() {
            add_row_bytes(&column.to_data(), &mut rows)?;
        }
        Ok(rows)
    }

    pub(in crate::engine) fn take(
        &self,
        batch: &RecordBatch,
        indices: &UInt32Array,
    ) -> DfResult<RecordBatch> {
        self.take_named(batch, indices, "graph take output")
    }

    /// The rows of `batch` at `indices` (a reordering, or its first rows under
    /// a fetch): the copy is admitted at the input's size while it is built,
    /// then only the result is held.
    pub(in crate::engine) fn permute(
        &self,
        batch: &RecordBatch,
        indices: &UInt32Array,
    ) -> DfResult<RecordBatch> {
        let admitted = self.resources.reservation(
            "sort permute",
            batch.get_array_memory_size().saturating_add(128),
        )?;
        let columns = batch
            .columns()
            .iter()
            .map(|column| arrow_select::take::take(column.as_ref(), indices, None))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let result = RecordBatch::try_new(batch.schema(), columns)?;
        drop(admitted);
        self.hold(&result)?;
        Ok(result)
    }

    /// `take` with the admission reservation named `name`, the refusal an
    /// operator reports for its own output.
    pub(in crate::engine) fn take_named(
        &self,
        batch: &RecordBatch,
        indices: &UInt32Array,
        name: &str,
    ) -> DfResult<RecordBatch> {
        self.take_admitted(batch, indices, name, 2)
    }

    /// `take_named` admitting the picked bytes once, for a join's output rows:
    /// the admission covers the copy while it is built; the holds the output
    /// then carries (the join's, the queue's, the consumer's) follow it.
    pub(in crate::engine) fn take_once(
        &self,
        batch: &RecordBatch,
        indices: &UInt32Array,
        name: &str,
    ) -> DfResult<RecordBatch> {
        self.take_admitted(batch, indices, name, 1)
    }

    /// The picked bytes of a take and its scratch bytes. A null index copies
    /// no row: it costs what a null row of the column costs.
    fn take_estimate(
        &self,
        batch: &RecordBatch,
        indices: &UInt32Array,
    ) -> DfResult<(usize, usize)> {
        let mut bytes = 0usize;
        let mut scratch_bytes = 0usize;
        for column in batch.columns() {
            let data = column.to_data();
            scratch_bytes = scratch_bytes.saturating_add(take_scratch_size(&data, indices.len()));
            self.check()?;
            let picked = match flat_take_size(&data, indices) {
                Some(flat) => flat,
                None => {
                    let mut null_row = None;
                    let mut picked = 0usize;
                    for row in indices.iter() {
                        self.check()?;
                        let row_bytes = match row {
                            Some(row) => slice_memory_size(&data, row as usize, 1)?,
                            None => match null_row {
                                Some(bytes) => bytes,
                                None => {
                                    let null = ArrayData::new_null(data.data_type(), 1);
                                    *null_row.insert(slice_memory_size(&null, 0, 1)?)
                                }
                            },
                        };
                        picked = picked.saturating_add(row_bytes).saturating_add(16);
                    }
                    picked
                }
            };
            bytes = bytes.saturating_add(picked).saturating_add(128);
        }
        Ok((bytes, scratch_bytes))
    }

    fn take_admitted(
        &self,
        batch: &RecordBatch,
        indices: &UInt32Array,
        name: &str,
        factor: usize,
    ) -> DfResult<RecordBatch> {
        let (bytes, scratch_bytes) = self.take_estimate(batch, indices)?;
        let admitted = self.resources.reservation(
            name,
            bytes.saturating_mul(factor).saturating_add(scratch_bytes),
        )?;
        let columns = batch
            .columns()
            .iter()
            .map(|column| arrow_select::take::take(column.as_ref(), indices, None))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let result = RecordBatch::try_new(batch.schema(), columns)?;
        drop(admitted);
        self.hold(&result)?;
        Ok(result)
    }

    /// The bytes `interleave_once` admits for the rows of `batches` at
    /// `picks` (`(batch, row)`) before Arrow builds them: each pick copies its
    /// row once, a row picked twice is copied twice, plus Arrow's scratch. A
    /// caller sizes a window by it before it interleaves. `row_bytes[batch]`
    /// holds [`Self::row_bytes`] of each batch, computed once by the caller
    /// when it holds the rows, since a window is sized again on every halving.
    pub(in crate::engine) fn interleave_bytes(
        &self,
        batches: &[RecordBatch],
        row_bytes: &[Vec<usize>],
        picks: &[(usize, usize)],
    ) -> DfResult<usize> {
        let (picked, scratch) = self.interleave_estimate(batches, row_bytes, picks)?;
        Ok(picked.saturating_add(scratch))
    }

    /// The picked bytes of an interleave and its scratch bytes, as
    /// `take_estimate` counts a take: per column, a pick's one-row slice plus
    /// 16, and 128. A row's slices summed over its columns are its
    /// `row_bytes`, so the picks sum those once instead of slicing every
    /// column of every pick.
    fn interleave_estimate(
        &self,
        batches: &[RecordBatch],
        row_bytes: &[Vec<usize>],
        picks: &[(usize, usize)],
    ) -> DfResult<(usize, usize)> {
        let Some(first) = batches.first() else {
            return Ok((0, 0));
        };
        self.check()?;
        let columns = first.num_columns();
        let mut picked = 0usize;
        for &(batch, row) in picks {
            let bytes = row_bytes
                .get(batch)
                .and_then(|rows| rows.get(row))
                .ok_or_else(|| {
                    DataFusionError::Internal(format!(
                        "interleave pick ({batch}, {row}) has no row bytes"
                    ))
                })?;
            picked = picked
                .saturating_add(*bytes)
                .saturating_add(columns.saturating_mul(16));
        }
        let mut scratch_bytes = 0usize;
        for column in first.columns() {
            scratch_bytes =
                scratch_bytes.saturating_add(take_scratch_size(&column.to_data(), picks.len()));
        }
        Ok((
            picked.saturating_add(columns.saturating_mul(128)),
            scratch_bytes,
        ))
    }

    /// The rows of `batches` at `picks`, in pick order, under `schema`: the
    /// copy is admitted once at `interleave_bytes` while Arrow builds it, then
    /// only the result is held.
    pub(in crate::engine) fn interleave_once(
        &self,
        schema: &SchemaRef,
        batches: &[RecordBatch],
        row_bytes: &[Vec<usize>],
        picks: &[(usize, usize)],
        name: &str,
    ) -> DfResult<RecordBatch> {
        let (bytes, scratch_bytes) = self.interleave_estimate(batches, row_bytes, picks)?;
        let admitted = self
            .resources
            .reservation(name, bytes.saturating_add(scratch_bytes))?;
        let columns = (0..schema.fields().len())
            .map(|column| {
                let arrays: Vec<&dyn Array> = batches
                    .iter()
                    .map(|batch| batch.column(column).as_ref())
                    .collect();
                arrow_select::interleave::interleave(&arrays, picks)
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let result = RecordBatch::try_new_with_options(
            Arc::clone(schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(picks.len())),
        )?;
        drop(admitted);
        self.hold(&result)?;
        Ok(result)
    }
}

/// An upper bound on the picked bytes of a flat or fixed-size-list column
/// without a slice per row: 16 per row, 2 more when nullable, the row's own
/// bytes and offset. A null index copies no bytes of a variable-width value
/// (Arrow's byte take skips it); fixed-width values are allocated for every
/// index. `None` for the variable nested and dictionary kinds.
fn flat_take_size(data: &ArrayData, indices: &UInt32Array) -> Option<usize> {
    let rows = indices.len();
    let per_row = if data.nulls().is_some() { 18 } else { 16 };
    let base = data.offset();
    let values = match data.data_type() {
        DataType::FixedSizeList(field, width) if data.child_data()[0].nulls().is_none() => rows
            .saturating_mul(*width as usize)
            .saturating_mul(field.data_type().primitive_width()?),
        DataType::Utf8 | DataType::Binary => {
            let offsets = data.buffers()[0].typed_data::<i32>();
            indices.iter().fold(0usize, |sum, row| {
                let value = row.map_or(0, |row| {
                    let row = base + row as usize;
                    (offsets[row + 1] - offsets[row]) as usize
                });
                sum.saturating_add(value).saturating_add(4)
            })
        }
        DataType::LargeUtf8 | DataType::LargeBinary => {
            let offsets = data.buffers()[0].typed_data::<i64>();
            indices.iter().fold(0usize, |sum, row| {
                let value = row.map_or(0, |row| {
                    let row = base + row as usize;
                    (offsets[row + 1] - offsets[row]) as usize
                });
                sum.saturating_add(value).saturating_add(8)
            })
        }
        DataType::Boolean => rows,
        DataType::Null => 0,
        other => rows.saturating_mul(other.primitive_width()?),
    };
    Some(values.saturating_add(rows.saturating_mul(per_row)))
}

/// Arrow 58.3 take builds fixed-list child indices and preallocates list
/// children using their average cardinality, even for short selected rows.
fn take_scratch_size(data: &ArrayData, rows: usize) -> usize {
    fn initial_size(data_type: &DataType, capacity: usize) -> usize {
        let buffers = match data_type {
            DataType::Null => 0,
            DataType::Boolean => capacity.div_ceil(8),
            DataType::Utf8 | DataType::Binary => capacity
                .saturating_add(1)
                .saturating_mul(4)
                .saturating_add(capacity),
            DataType::LargeUtf8 | DataType::LargeBinary => capacity
                .saturating_add(1)
                .saturating_mul(8)
                .saturating_add(capacity),
            DataType::List(field) | DataType::Map(field, _) => capacity
                .saturating_add(1)
                .saturating_mul(4)
                .saturating_add(initial_size(field.data_type(), capacity)),
            DataType::LargeList(field) => capacity
                .saturating_add(1)
                .saturating_mul(8)
                .saturating_add(initial_size(field.data_type(), capacity)),
            DataType::FixedSizeList(field, width) => {
                initial_size(field.data_type(), capacity.saturating_mul(*width as usize))
            }
            DataType::Struct(fields) => fields.iter().fold(0usize, |size, field| {
                size.saturating_add(initial_size(field.data_type(), capacity))
            }),
            DataType::Dictionary(key, _) => {
                capacity.saturating_mul(key.primitive_width().unwrap_or(16))
            }
            DataType::FixedSizeBinary(width) => capacity.saturating_mul(*width as usize),
            _ => capacity.saturating_mul(data_type.primitive_width().unwrap_or(16)),
        };
        buffers
            .saturating_add(capacity.div_ceil(8))
            .saturating_add(128)
    }
    match data.data_type() {
        DataType::FixedSizeList(_, width) => {
            let children = rows.saturating_mul(*width as usize);
            children
                .saturating_mul(4)
                .saturating_add(take_scratch_size(&data.child_data()[0], children))
        }
        DataType::List(_) | DataType::LargeList(_) | DataType::Map(_, _) => {
            let child = &data.child_data()[0];
            let capacity = child
                .len()
                .checked_div(data.len())
                .unwrap_or(0)
                .saturating_mul(rows);
            initial_size(child.data_type(), capacity)
        }
        DataType::Struct(_) => data.child_data().iter().fold(0usize, |size, child| {
            size.saturating_add(take_scratch_size(child, rows))
        }),
        _ => 0,
    }
}

/// Bytes copied from an Arrow range, including nested child ranges. Arrow's
/// ArrayData slice keeps list child buffers whole, so recursing through its
/// get_slice_memory_size would count the entire vector column per picked row.
/// Add each row's `slice_memory_size(data, row, 1)` to `rows`, one pass over
/// the column; a layout with no shortcut falls back to the per-row slice.
fn add_row_bytes(data: &ArrayData, rows: &mut [usize]) -> DfResult<()> {
    if rows.is_empty() {
        return Ok(());
    }
    let validity = usize::from(data.nulls().is_some());
    // A one-row variable-width slice holds both its start and end offset.
    match data.data_type() {
        DataType::Utf8 | DataType::Binary => {
            let offsets = &data.buffers()[0].typed_data::<i32>()[data.offset()..];
            for (row, bytes) in rows.iter_mut().enumerate() {
                let value = (offsets[row + 1] - offsets[row]) as usize;
                *bytes = bytes.saturating_add(2 * size_of::<i32>() + value + validity);
            }
        }
        DataType::LargeUtf8 | DataType::LargeBinary => {
            let offsets = &data.buffers()[0].typed_data::<i64>()[data.offset()..];
            for (row, bytes) in rows.iter_mut().enumerate() {
                let value = (offsets[row + 1] - offsets[row]) as usize;
                *bytes = bytes.saturating_add(2 * size_of::<i64>() + value + validity);
            }
        }
        DataType::Struct(_) => {
            for child in data.child_data() {
                add_row_bytes(&child.slice(data.offset(), rows.len()), rows)?;
            }
            for bytes in rows.iter_mut() {
                *bytes = bytes.saturating_add(validity);
            }
        }
        DataType::List(_)
        | DataType::LargeList(_)
        | DataType::Map(_, _)
        | DataType::FixedSizeList(_, _) => {
            for (row, bytes) in rows.iter_mut().enumerate() {
                *bytes = bytes.saturating_add(slice_memory_size(data, row, 1)?);
            }
        }
        _ => {
            if data.data_type().is_primitive()
                || matches!(
                    data.data_type(),
                    DataType::Boolean | DataType::FixedSizeBinary(_) | DataType::Null
                )
            {
                // Fixed-width layouts cost the same for every row.
                let each = slice_memory_size(data, 0, 1)?;
                for bytes in rows.iter_mut() {
                    *bytes = bytes.saturating_add(each);
                }
            } else {
                for (row, bytes) in rows.iter_mut().enumerate() {
                    *bytes = bytes.saturating_add(slice_memory_size(data, row, 1)?);
                }
            }
        }
    }
    Ok(())
}

fn slice_memory_size(data: &ArrayData, offset: usize, len: usize) -> DfResult<usize> {
    let data = data.slice(offset, len);
    let validity = if data.nulls().is_some() {
        len.div_ceil(8)
    } else {
        0
    };
    let bytes = match data.data_type() {
        DataType::List(_) | DataType::Map(_, _) => {
            let offsets = data.buffers()[0].typed_data::<i32>();
            let start = offsets[data.offset()] as usize;
            let end = offsets[data.offset() + len] as usize;
            (len + 1)
                .saturating_mul(4)
                .saturating_add(slice_memory_size(
                    &data.child_data()[0],
                    start,
                    end - start,
                )?)
        }
        DataType::LargeList(_) => {
            let offsets = data.buffers()[0].typed_data::<i64>();
            let start = offsets[data.offset()] as usize;
            let end = offsets[data.offset() + len] as usize;
            (len + 1)
                .saturating_mul(8)
                .saturating_add(slice_memory_size(
                    &data.child_data()[0],
                    start,
                    end - start,
                )?)
        }
        DataType::FixedSizeList(_, width) => {
            let width = *width as usize;
            slice_memory_size(&data.child_data()[0], data.offset() * width, len * width)?
        }
        DataType::Struct(_) => data.child_data().iter().try_fold(0usize, |size, child| {
            Ok::<_, DataFusionError>(size.saturating_add(slice_memory_size(child, 0, len)?))
        })?,
        _ => return Ok(data.get_slice_memory_size()?),
    };
    Ok(bytes.saturating_add(validity))
}

#[derive(Default)]
struct BlockingWake {
    notify: tokio::sync::Notify,
}
impl futures::task::ArcWake for BlockingWake {
    fn wake_by_ref(wake: &Arc<Self>) {
        wake.notify.notify_one();
    }
}

struct AbortBlockingOnDrop(tokio::task::AbortHandle);
impl Drop for AbortBlockingOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[derive(Default)]
struct QueryCancellation {
    stopped: AtomicBool,
}

pub(in crate::engine) struct CancelOnDrop(Option<Arc<QueryCancellation>>);
impl CancelOnDrop {
    pub(in crate::engine) fn disarm(mut self) {
        self.0.take();
    }
}
impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(cancelled) = &self.0 {
            cancelled.stopped.store(true, Ordering::Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::context::QueryContext;
    use arrow_array::{BooleanArray, Int64Array};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::execution::context::SessionConfig;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use futures::FutureExt;

    #[test]
    fn traversal_work_is_shared_by_children_and_repeated_workers_issue_659() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(65_536));
        let resources = Arc::new(QueryResources::with_traversal_limit(
            pool,
            65_536,
            NonZeroU64::new(5),
            QueryWorkScope::default(),
        ));
        let ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_extension(resources)),
        );
        let first = WorkMemory::new(Arc::clone(&ctx), "first pass").unwrap();
        first.child("scan").unwrap().charge_traversal(2).unwrap();
        let second = WorkMemory::new(Arc::clone(&ctx), "second pass").unwrap();
        second.charge_traversal(3).unwrap();
        drop(first);
        drop(second);
        let retry = WorkMemory::new(ctx, "retry").unwrap();
        let error = retry.error(retry.charge_traversal(1).unwrap_err());
        assert!(matches!(error, OmniError::ResourceLimitExceeded {
            resource, limit: 5, actual: 6,
        } if resource == "traversal_work_limit"));
    }

    #[test]
    fn traversal_work_concurrent_admission_never_exceeds_cap_issue_659() {
        let work = WorkBudget::new(NonZeroU64::new(1_000));
        let accepted = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..8)
                .map(|_| scope.spawn(|| (0..1_000).filter(|_| work.charge(1).is_ok()).count()))
                .collect();
            handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .sum::<usize>()
        });
        assert_eq!(accepted, 1_000);
        assert_eq!(work.used.load(Ordering::Relaxed), 1_000);
    }

    #[test]
    fn traversal_work_refuses_overflow_without_wrapping_issue_659() {
        let work = WorkBudget::new(NonZeroU64::new(u64::MAX));
        work.charge(u64::MAX).unwrap();
        assert!(work.charge(1).is_err());
        assert_eq!(work.used.load(Ordering::Relaxed), u64::MAX);
    }

    #[test]
    fn traversal_work_refusal_does_not_admit_partial_request_issue_659() {
        let work = WorkBudget::new(NonZeroU64::new(7));
        work.charge(3).unwrap();
        assert!(work.charge(5).is_err());
        assert_eq!(work.used.load(Ordering::Relaxed), 3);
        work.charge(4).unwrap();
        assert!(work.charge(1).is_err());
    }

    /// `held_bytes` bounds what holding a batch charges, the buffers'
    /// bookkeeping included, so a holder gathering many small batches up to
    /// a byte target holds no more than the target: 64 one-row batches of
    /// their own allocations reserve at most their `held_bytes` beside the
    /// buffer registry's own memory, and the bookkeeping outweighs the
    /// values.
    #[test]
    fn held_bytes_bounds_what_holding_small_batches_charges() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("s", DataType::Utf8, true),
        ]));
        let batches: Vec<RecordBatch> = (0..64)
            .map(|row| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![
                        Arc::new(Int64Array::from(vec![row as i64])),
                        Arc::new(arrow_array::StringArray::from(vec![Some(format!(
                            "k{row:05}"
                        ))])),
                    ],
                )
                .unwrap()
            })
            .collect();
        let limit = 64 * 1024 * 1024;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let resources = Arc::new(QueryResources::new(Arc::clone(&pool), limit as u64));
        let ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_extension(Arc::clone(&resources))),
        );
        let holder = WorkMemory::new(Arc::clone(&ctx), "test holder").unwrap();
        for batch in &batches {
            holder.hold(batch).unwrap();
        }
        let held: usize = batches.iter().map(held_bytes).sum();
        let values: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
        let registry = resources.registry_memory.size();
        assert!(
            pool.reserved() <= held + registry,
            "reserved {} over held {held} and registry {registry}",
            pool.reserved()
        );
        assert!(held > values, "bookkeeping {held} over values {values}");
        drop(holder);
        drop(ctx);
    }

    /// Reads the pool's reserved bytes between two holds; a case sees rows and errors only.
    #[test]
    fn shared_arrow_slices_reserve_the_backing_allocation_once() {
        for rows in [8_192, 8_193, 524_288] {
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)])),
                vec![Arc::new(Int64Array::from_iter_values(0..rows as i64))],
            )
            .unwrap();
            let backing_bytes = batch.column(0).to_data().buffers()[0].capacity();
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(backing_bytes + 65_536));
            let resources = Arc::new(QueryResources::new(
                Arc::clone(&pool),
                (backing_bytes + 65_536) as u64,
            ));
            let ctx =
                Arc::new(TaskContext::default().with_session_config(
                    SessionConfig::new().with_extension(Arc::clone(&resources)),
                ));
            let producer = WorkMemory::new(Arc::clone(&ctx), "test producer").unwrap();
            let collector = WorkMemory::new(Arc::clone(&ctx), "test collector").unwrap();
            producer.output(&batch).unwrap();
            let slices: Vec<_> = (0..rows)
                .step_by(8_192)
                .map(|offset| batch.slice(offset, (rows - offset).min(8_192)))
                .collect();
            for slice in &slices {
                collector.hold(slice).unwrap();
            }
            assert!(pool.reserved() < backing_bytes + 65_536);
            drop(producer);
            assert!(pool.reserved() >= backing_bytes);
            drop(collector);
            drop(slices);
            drop(batch);
            drop(ctx);
            drop(resources);
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// Reads the pool's reserved bytes after a refusal; the 1 KiB flag column
    /// is charged before the 64 KiB column is refused under the 4 KiB pool.
    #[test]
    fn failed_admission_releases_partial_buffer_leases() {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(4_096));
        let resources = Arc::new(QueryResources::new(Arc::clone(&pool), 4_096));
        let ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_extension(Arc::clone(&resources))),
        );
        let work = WorkMemory::new(Arc::clone(&ctx), "test refusal").unwrap();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("flag", DataType::Boolean, false),
                Field::new("n", DataType::Int64, false),
            ])),
            vec![
                Arc::new(BooleanArray::from(vec![true; 8_193])),
                Arc::new(Int64Array::from_iter_values(0..8_193)),
            ],
        )
        .unwrap();
        work.hold(&batch.project(&[0]).unwrap())
            .expect("the flag column alone fits the pool");
        work.release_work();
        assert!(matches!(
            work.hold(&batch).unwrap_err().find_root(),
            DataFusionError::ResourcesExhausted(_)
        ));
        drop(work);
        drop(ctx);
        drop(resources);
        assert_eq!(pool.reserved(), 0);
    }
    fn test_memory(limit: usize) -> (Arc<dyn MemoryPool>, Arc<WorkMemory>) {
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let resources = Arc::new(QueryResources::new(Arc::clone(&pool), limit as u64));
        let ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_extension(resources)),
        );
        let memory = Arc::new(WorkMemory::new(ctx, "test CPU chunks").unwrap());
        (pool, memory)
    }

    /// Concurrent worker checkpoints are instrumentation state invisible to GQT.
    #[test]
    fn concurrent_workers_keep_their_own_checkpoints_through_children() {
        let (_, memory) = test_memory(1_048_576);
        let barrier = std::sync::Barrier::new(2);
        let first = std::sync::atomic::AtomicUsize::new(0);
        let second = std::sync::atomic::AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for counter in [&first, &second] {
                let memory = Arc::clone(&memory);
                let barrier = &barrier;
                scope.spawn(move || {
                    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                    let callback_calls = Arc::clone(&calls);
                    let _checkpoint = memory.install_checkpoint(move || {
                        callback_calls.fetch_add(1, Ordering::Relaxed);
                    });
                    barrier.wait();
                    let child = memory.child("worker child").unwrap();
                    child.checkpoint().unwrap();
                    child.checkpoint().unwrap();
                    counter.store(calls.load(Ordering::Relaxed), Ordering::Relaxed);
                });
            }
        });
        assert_eq!(first.load(Ordering::Relaxed), 1);
        assert_eq!(second.load(Ordering::Relaxed), 1);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let callback_calls = Arc::clone(&calls);
        let checkpoint = memory.install_checkpoint(move || {
            callback_calls.fetch_add(1, Ordering::Relaxed);
        });
        drop(checkpoint);
        memory.checkpoint().unwrap();
        assert_eq!(
            calls.load(Ordering::Relaxed),
            0,
            "a finished poll clears its unused callback"
        );
    }

    /// A struct-wrapped vector column under a 1 MiB pool: no schema type nests a vector in a struct.
    #[test]
    fn nested_array_take_and_concat_admit_only_selected_child_ranges() {
        use arrow_array::{FixedSizeListArray, Float32Array, ListArray, StructArray};
        use datafusion::arrow::buffer::OffsetBuffer;
        let rows = 8_193;
        let field = Arc::new(Field::new("item", DataType::Float32, false));
        let values: Arc<dyn Array> = Arc::new(Float32Array::from_iter_values(
            (0..rows * 4).map(|n| n as f32),
        ));
        let fixed: Arc<dyn Array> = Arc::new(FixedSizeListArray::new(
            Arc::clone(&field),
            4,
            Arc::clone(&values),
            None,
        ));
        let variable: Arc<dyn Array> = Arc::new(ListArray::new(
            field,
            OffsetBuffer::new((0..=rows).map(|n| n * 4).collect::<Vec<_>>().into()),
            values,
            None,
        ));
        for list in [fixed, variable] {
            let field = Arc::new(Field::new("vector", list.data_type().clone(), false));
            let nested: Arc<dyn Array> = Arc::new(StructArray::from(vec![(field, list)]));
            let schema = Arc::new(Schema::new(vec![Field::new(
                "p",
                nested.data_type().clone(),
                false,
            )]));
            let batch = RecordBatch::try_new(schema, vec![nested]).unwrap();
            let (pool, memory) = test_memory(1_048_576);
            memory.hold(&batch).unwrap();
            let indices = UInt32Array::from_iter_values(0..rows as u32);
            let taken = memory.take(&batch, &indices).unwrap();
            assert_eq!(taken, batch);
            let pieces = [taken.slice(0, 8_192), taken.slice(8_192, 1)];
            let combined = memory.concat(&batch.schema(), &pieces).unwrap();
            assert_eq!(combined, batch);
            drop(memory);
            assert_eq!(pool.reserved(), 0);
        }
    }

    /// A take admits one copy per index and a null row per null index, in the
    /// flat path (a text column) and the per-row path (a struct over it): 64
    /// null slots whose raw value names a 512 KiB row admit a few KiB, and
    /// four repetitions of that row admit four copies per column, which a
    /// 4 MiB pool holding the batch refuses before Arrow builds them; an
    /// interleave over one-row batches admits each pick the same way. A case
    /// cannot write null indices.
    #[test]
    fn a_take_admits_a_copy_per_index_and_a_null_row_per_null_index() {
        use arrow_array::{StringArray, StructArray};
        use datafusion::arrow::buffer::NullBuffer;
        let wide = "x".repeat(512 * 1024);
        let text: Arc<dyn Array> =
            Arc::new(StringArray::from(vec![Some(wide.as_str()), Some("y")]));
        let field = Arc::new(Field::new("text", DataType::Utf8, true));
        let nested: Arc<dyn Array> = Arc::new(StructArray::from(vec![(
            Arc::clone(&field),
            Arc::clone(&text),
        )]));
        let schema = Arc::new(Schema::new(vec![
            field.as_ref().clone(),
            Field::new("nested", nested.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(schema, vec![text, nested]).unwrap();
        let (pool, memory) = test_memory(4 * 1_048_576);
        memory.hold(&batch).unwrap();
        let nulls = UInt32Array::new(vec![0u32; 64].into(), Some(NullBuffer::new_null(64)));
        let (picked, scratch) = memory.take_estimate(&batch, &nulls).unwrap();
        let admitted = picked + scratch;
        assert!(
            admitted < 16 * 1024,
            "null indices admitted {admitted} bytes"
        );
        let taken = memory.take_once(&batch, &nulls, "test take").unwrap();
        assert_eq!(taken.num_rows(), 64);
        assert!(
            taken
                .columns()
                .iter()
                .all(|column| column.null_count() == 64)
        );
        let repeated = UInt32Array::from(vec![0u32; 4]);
        assert!(memory.take_estimate(&batch, &repeated).unwrap().0 >= 8 * 512 * 1024);
        assert!(
            memory.take_once(&batch, &repeated, "test take").is_err(),
            "four copies of the row in two columns exceed the pool"
        );
        // An interleave over one-row batches counts each pick the same way.
        let rows = [batch.slice(0, 1), batch.slice(1, 1)];
        let sizes: Vec<Vec<usize>> = rows
            .iter()
            .map(|row| memory.row_bytes(row).unwrap())
            .collect();
        let picks = [(0, 0), (1, 0), (0, 0), (0, 0), (0, 0)];
        assert!(memory.interleave_bytes(&rows, &sizes, &picks[..2]).unwrap() < 2 * 1_048_576);
        assert!(memory.interleave_bytes(&rows, &sizes, &picks).unwrap() >= 8 * 512 * 1024);
        let two = memory
            .interleave_once(
                &batch.schema(),
                &rows,
                &sizes,
                &picks[..2],
                "test interleave",
            )
            .unwrap();
        assert_eq!(two, batch);
        assert!(
            memory
                .interleave_once(&batch.schema(), &rows, &sizes, &picks, "test interleave")
                .is_err(),
            "four copies of the wide row in two columns exceed the pool"
        );
        drop(two);
        drop(taken);
        drop(memory);
        assert_eq!(pool.reserved(), 0);
    }

    /// Pins the runtime to one blocking thread; a case cannot size the runtime.
    #[test]
    fn one_blocking_thread_can_poll_nested_work_and_async_io() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (_, memory) = test_memory(1_048_576);
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(3),
                memory.blocking(move |memory| async move {
                    memory
                        .blocking(move |_| async move {
                            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                            tokio::task::spawn_blocking(|| 42usize)
                                .await
                                .map_err(|error| DataFusionError::Execution(error.to_string()))
                        })
                        .await
                }),
            )
            .await
            .expect("one blocking worker must make forward progress")
            .unwrap();
            assert_eq!(result, 42);
        });
    }

    /// Aborts a query task mid-flight and reads the pool; a case cannot cancel a query.
    #[test]
    fn cancelling_pending_work_drops_its_future_and_reservations() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (pool, memory) = test_memory(1_048_576);
            let (started, ready) = tokio::sync::oneshot::channel();
            let query_memory = Arc::clone(&memory);
            let query = tokio::spawn(async move {
                query_memory
                    .blocking(move |memory| async move {
                        memory.grow(4_096)?;
                        let _ = started.send(());
                        std::future::pending::<()>().await;
                        Ok(())
                    })
                    .await
            });
            ready.await.unwrap();
            drop(memory);
            query.abort();
            let _ = query.await;
            tokio::time::timeout(std::time::Duration::from_secs(3), async {
                while pool.reserved() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("cancelled pending chunk retained its future");
        });
    }

    /// Cancels a submitted worker behind a busy blocking thread; GQT cannot
    /// control the runtime queue or distinguish submission from execution.
    #[test]
    fn cancelling_queued_work_keeps_ownership_until_the_job_is_dropped() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let (release, held) = std::sync::mpsc::channel();
            let (started, ready) = tokio::sync::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                held.recv_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
            });
            ready.await.unwrap();
            let context = QueryContext::new(1_048_576).unwrap();
            let settlement = context.owned_workers();
            let memory = Arc::new(WorkMemory::new(context.task_ctx(), "queued worker").unwrap());
            let pool = Arc::clone(&memory.resources.pool);
            memory.grow(4_096).unwrap();
            let ran = Arc::new(AtomicBool::new(false));
            let observed = Arc::clone(&ran);
            let (submitted, ready) = tokio::sync::oneshot::channel();
            let query = tokio::spawn(async move {
                submitted.send(()).unwrap();
                memory
                    .blocking(move |_| async move {
                        observed.store(true, Ordering::SeqCst);
                        Ok(())
                    })
                    .await
            });
            ready.await.unwrap();
            query.abort();
            assert!(query.await.unwrap_err().is_cancelled());
            drop(context);
            assert!(settlement.wait().now_or_never().is_none());
            assert!(pool.reserved() >= 4_096);
            release.send(()).unwrap();
            blocker.await.unwrap();
            tokio::time::timeout(std::time::Duration::from_secs(3), settlement.wait())
                .await
                .expect("aborted queued closure must release its registration");
            assert!(!ran.load(Ordering::SeqCst));
            assert_eq!(pool.reserved(), 0);
        });
    }

    /// A cancelled blocking job can finish with a value that itself owns
    /// resources; settlement must follow destruction of that abandoned output.
    /// Its destructor tolerates a closed channel so a failed assertion cannot panic twice.
    #[tokio::test(flavor = "current_thread")]
    async fn cancelled_worker_retains_ownership_through_output_destruction() {
        struct HeldOutput {
            _memory: Arc<WorkMemory>,
            dropping: Option<tokio::sync::oneshot::Sender<()>>,
            release: std::sync::mpsc::Receiver<()>,
        }
        impl Drop for HeldOutput {
            fn drop(&mut self) {
                let _ = self.dropping.take().unwrap().send(());
                let _ = self.release.recv_timeout(std::time::Duration::from_secs(5));
            }
        }
        let context = QueryContext::new(1_048_576).unwrap();
        let settlement = context.owned_workers();
        let memory = Arc::new(WorkMemory::new(context.task_ctx(), "abandoned output").unwrap());
        let pool = Arc::clone(&memory.resources.pool);
        let (started, ready) = tokio::sync::oneshot::channel();
        let (release_worker, worker_held) = std::sync::mpsc::channel();
        let (dropping, drop_started) = tokio::sync::oneshot::channel();
        let (release_output, release) = std::sync::mpsc::channel();
        let query = tokio::spawn(async move {
            memory
                .blocking(move |memory| async move {
                    memory.grow(4_096)?;
                    started.send(()).unwrap();
                    worker_held
                        .recv_timeout(std::time::Duration::from_secs(5))
                        .unwrap();
                    Ok(HeldOutput {
                        _memory: memory,
                        dropping: Some(dropping),
                        release,
                    })
                })
                .await
        });
        ready.await.unwrap();
        query.abort();
        assert!(matches!(query.await, Err(error) if error.is_cancelled()));
        drop(context);
        release_worker.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), drop_started)
            .await
            .unwrap()
            .unwrap();
        assert!(
            settlement.wait().now_or_never().is_none(),
            "a completed poll's output remains owned until its destructor finishes"
        );
        assert!(pool.reserved() >= 4_096);
        release_output.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), settlement.wait())
            .await
            .unwrap();
        assert_eq!(pool.reserved(), 0);
    }
}

#[cfg(test)]
mod row_bytes_tests {
    use super::*;
    use arrow_array::builder::{FixedSizeListBuilder, Float32Builder, ListBuilder, StringBuilder};
    use arrow_array::{
        ArrayRef, BooleanArray, Int64Array, LargeStringArray, StringArray, StructArray,
    };
    use arrow_schema::{Field, Fields};
    use datafusion::execution::context::SessionConfig;
    use datafusion::execution::memory_pool::GreedyMemoryPool;

    /// One pass per column gives every row the bytes a one-row slice gives.
    #[test]
    fn row_bytes_equals_the_per_row_slice_for_every_layout() {
        let limit = 1 << 20;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let resources = Arc::new(QueryResources::new(pool, limit as u64));
        let ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_extension(resources)),
        );
        let memory = WorkMemory::new(ctx, "row bytes").unwrap();
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)]));
        let flags: ArrayRef = Arc::new(BooleanArray::from(vec![true, false, true, true]));
        let names: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a"),
            Some("longer value"),
            None,
            Some(""),
        ]));
        let mut vectors = FixedSizeListBuilder::new(Float32Builder::new(), 3);
        for row in 0..4 {
            vectors.values().append_slice(&[row as f32; 3]);
            vectors.append(row != 1);
        }
        let vectors: ArrayRef = Arc::new(vectors.finish());
        let mut lists = ListBuilder::new(StringBuilder::new());
        lists.values().append_value("x");
        lists.values().append_value("yy");
        lists.append(true);
        lists.append(false);
        lists.append(true);
        lists.values().append_value("zzz");
        lists.append(true);
        let lists: ArrayRef = Arc::new(lists.finish());
        let nested: ArrayRef = Arc::new(StructArray::new(
            Fields::from(vec![
                Field::new("n", DataType::Int64, true),
                Field::new("s", DataType::Utf8, true),
            ]),
            vec![Arc::clone(&ints), Arc::clone(&names)],
            None,
        ));
        let batch = RecordBatch::try_from_iter([
            ("ints", ints),
            ("flags", flags),
            ("names", names),
            (
                "large",
                Arc::new(LargeStringArray::from(vec![
                    Some(""),
                    None,
                    Some("ab"),
                    Some("xyz"),
                ])) as ArrayRef,
            ),
            ("vectors", vectors),
            ("lists", lists),
            ("nested", nested),
        ])
        .unwrap();
        let sliced = batch.slice(1, 3);
        for batch in [batch, sliced] {
            let expected: Vec<usize> = (0..batch.num_rows())
                .map(|row| memory.slice_bytes(&batch, row, 1).unwrap())
                .collect();
            assert_eq!(memory.row_bytes(&batch).unwrap(), expected);
            assert!(expected.iter().all(|bytes| *bytes > 0));
        }
    }

    /// An interleave's estimate from row bytes taken once equals the one that
    /// slices every column of every pick (per column: a slice plus 16 per
    /// pick, and 128), with Arrow's scratch from the first batch: one-row
    /// batches as hydration fetches them, a multi-row batch, a repeated pick
    /// and a sliced batch.
    #[test]
    fn interleave_estimate_from_row_bytes_equals_the_per_slice_sum_issue_1340() {
        let limit = 1 << 20;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let resources = Arc::new(QueryResources::new(pool, limit as u64));
        let ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_extension(resources)),
        );
        let memory = WorkMemory::new(ctx, "interleave estimate").unwrap();
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)]));
        let names: ArrayRef = Arc::new(StringArray::from(vec![
            Some("a"),
            Some("a much longer value"),
            None,
            Some(""),
        ]));
        let mut vectors = FixedSizeListBuilder::new(Float32Builder::new(), 3);
        for row in 0..4 {
            vectors.values().append_slice(&[row as f32; 3]);
            vectors.append(row != 2);
        }
        let vectors: ArrayRef = Arc::new(vectors.finish());
        let batch =
            RecordBatch::try_from_iter([("ints", ints), ("names", names), ("vectors", vectors)])
                .unwrap();
        let batches = vec![
            batch.slice(1, 1),
            batch.clone(),
            batch.slice(2, 2),
            batch.slice(0, 1),
        ];
        let picks = [(0, 0), (1, 3), (1, 1), (2, 1), (3, 0), (0, 0), (2, 0)];
        let sliced = picks.iter().try_fold(0usize, |bytes, &(batch, row)| {
            memory
                .slice_bytes(&batches[batch], row, 1)
                .map(|row_bytes| bytes + row_bytes + 16 * batches[0].num_columns())
        });
        let scratch: usize = batches[0]
            .columns()
            .iter()
            .map(|column| take_scratch_size(&column.to_data(), picks.len()))
            .sum();
        let expected = sliced.unwrap() + 128 * batches[0].num_columns() + scratch;
        let sizes: Vec<Vec<usize>> = batches
            .iter()
            .map(|batch| memory.row_bytes(batch).unwrap())
            .collect();
        assert_eq!(
            memory.interleave_bytes(&batches, &sizes, &picks).unwrap(),
            expected
        );
        assert_eq!(memory.interleave_bytes(&batches, &sizes, &[]).unwrap(), {
            let scratch: usize = batches[0]
                .columns()
                .iter()
                .map(|column| take_scratch_size(&column.to_data(), 0))
                .sum();
            128 * batches[0].num_columns() + scratch
        });
        assert!(
            memory
                .interleave_bytes(&batches, &sizes, &[(4, 0)])
                .is_err()
        );
        assert!(
            memory
                .interleave_bytes(&batches, &sizes, &[(0, 1)])
                .is_err()
        );
    }

    /// The estimate the row bytes replaced, kept here only as the
    /// instrument's baseline: per column, every batch's `to_data()` and a
    /// one-row slice of every pick.
    fn per_slice_estimate(batches: &[RecordBatch], picks: &[(usize, usize)]) -> usize {
        let mut bytes = 0usize;
        let mut scratch_bytes = 0usize;
        for column in 0..batches[0].num_columns() {
            let data: Vec<ArrayData> = batches
                .iter()
                .map(|batch| batch.column(column).to_data())
                .collect();
            scratch_bytes += take_scratch_size(&data[0], picks.len());
            let picked: usize = picks
                .iter()
                .map(|&(batch, row)| slice_memory_size(&data[batch], row, 1).unwrap() + 16)
                .sum();
            bytes += picked + 128;
        }
        bytes + scratch_bytes
    }

    fn best_of(runs: usize, mut run: impl FnMut()) -> std::time::Duration {
        (0..runs)
            .map(|_| {
                let start = std::time::Instant::now();
                run();
                start.elapsed()
            })
            .min()
            .unwrap()
    }

    /// Decision instrument for the hydration estimate's CPU: the per-slice
    /// estimate against one `row_bytes` pass per fetched row plus the
    /// estimate from those sizes, over 1,024 one-row batches (id, integer,
    /// float, 200-byte text, 128-dimension vector) and 2,048 picks, best of
    /// 30. A window is estimated once and again on every halving, so the
    /// per-estimate figure is the one each halving repeats. Run in a
    /// release build:
    /// `cargo test --release -p omnigraph-engine --lib interleave_estimate_from_row_bytes_cost -- --ignored --nocapture`.
    #[test]
    #[ignore = "instrument: CPU of the hydration estimate from row bytes against the per-slice estimate (run with --release)"]
    fn interleave_estimate_from_row_bytes_cost() {
        let limit = 1 << 30;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(limit));
        let resources = Arc::new(QueryResources::new(pool, limit as u64));
        let ctx = Arc::new(
            TaskContext::default()
                .with_session_config(SessionConfig::new().with_extension(resources)),
        );
        let memory = WorkMemory::new(ctx, "interleave estimate cost").unwrap();
        let batches: Vec<RecordBatch> = (0..1024)
            .map(|row| {
                let mut vectors = FixedSizeListBuilder::new(Float32Builder::new(), 128);
                vectors.values().append_slice(&[row as f32; 128]);
                vectors.append(true);
                let columns: [(&str, ArrayRef); 5] = [
                    (
                        "id",
                        Arc::new(StringArray::from(vec![format!("id-{row:06}")])),
                    ),
                    ("int", Arc::new(Int64Array::from(vec![row as i64]))),
                    (
                        "float",
                        Arc::new(arrow_array::Float64Array::from(vec![row as f64])),
                    ),
                    (
                        "text",
                        Arc::new(StringArray::from(vec![format!("{row:0>200}")])),
                    ),
                    ("vector", Arc::new(vectors.finish())),
                ];
                RecordBatch::try_from_iter(columns).unwrap()
            })
            .collect();
        let picks: Vec<(usize, usize)> = (0..2048).map(|pick| ((pick * 7) % 1024, 0)).collect();
        let sizes: Vec<Vec<usize>> = batches
            .iter()
            .map(|batch| memory.row_bytes(batch).unwrap())
            .collect();
        let expected = per_slice_estimate(&batches, &picks);
        assert_eq!(
            memory.interleave_bytes(&batches, &sizes, &picks).unwrap(),
            expected
        );
        let per_slice = best_of(30, || {
            assert_eq!(per_slice_estimate(&batches, &picks), expected);
        });
        let sizing = best_of(30, || {
            for batch in &batches {
                assert_eq!(memory.row_bytes(batch).unwrap().len(), 1);
            }
        });
        let summed = best_of(30, || {
            assert_eq!(
                memory.interleave_bytes(&batches, &sizes, &picks).unwrap(),
                expected
            );
        });
        println!(
            "hydration estimate, 1,024 rows, 2,048 picks: per-slice {} µs per estimate; \
             row bytes {} µs once per window, then {} µs per estimate",
            per_slice.as_micros(),
            sizing.as_micros(),
            summed.as_micros(),
        );
    }
}
