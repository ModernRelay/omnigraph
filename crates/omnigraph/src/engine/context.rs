//! The DataFusion session and shared memory pool for one v2 read. Every
//! lowered operator and nested scan executes through its `TaskContext`.
//! Graph breakers refuse reservations beyond the pool's budget; DataFusion
//! sorts and aggregates may spill, zstd-compressed, within the scratch quota.

use std::fmt;
use std::future::Future;
use std::num::{NonZero, NonZeroU64};
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::execution::context::{SessionConfig, SessionContext};
use datafusion::execution::disk_manager::DiskManagerBuilder;
use datafusion::execution::memory_pool::{
    FairSpillPool, MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation, TrackConsumersPool,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use futures::FutureExt;
use tokio::sync::Notify;

use super::operators::memory::{QueryResources, locked};
use crate::error::{OmniError, Result};
use crate::table_store::{
    ORDERED_SCAN_EXECUTION_BATCH_ROWS, ORDERED_SCAN_SCRATCH_BYTES, SPILL_COMPRESSION,
    sort_spill_reservation_bytes,
};

/// The pool size for tests that build a context without a plan: the ordered
/// scan's constant unless a test installed
/// `instrumentation::with_query_memory_limit` on the task. A real query's
/// pool is the plan's `memory_limit`, captured by `QuerySource::gather` from
/// the session's `query_memory_bytes`.
#[cfg(test)]
pub(super) fn query_memory_limit() -> u64 {
    crate::instrumentation::query_memory_limit()
        .unwrap_or(crate::table_store::ORDERED_SCAN_MEMORY_BYTES)
}

pub(super) struct QueryContext {
    session: SessionContext,
    pool: Arc<SpillHeadroomPool>,
    memory_limit: u64,
    scratch_limit: u64,
    work: QueryWorkScope,
}

/// Owns one query's graph-operator producers and blocking workers, not opaque
/// DataFusion tasks or native storage I/O, so it cannot authorize engine reuse.
/// Closing refuses `register`; a live lease still adds workers through `child`.
#[derive(Clone, Debug, Default)]
pub(in crate::engine) struct QueryWorkScope(Arc<QueryWorkState>);

#[derive(Debug, Default)]
struct QueryWorkState {
    state: Mutex<QueryWorkCounts>,
    changed: Notify,
}

#[derive(Debug, Default)]
struct QueryWorkCounts {
    closed: bool,
    active: usize,
}

/// A live child is the only authority to create descendants after closure.
pub(in crate::engine) struct QueryWorkLease(Arc<QueryWorkState>);

/// Observing settlement keeps no child alive and grants no work admission.
#[derive(Clone)]
pub(in crate::engine) struct QueryWorkSettlement(Arc<QueryWorkState>);

impl QueryWorkScope {
    pub(in crate::engine) fn register(&self) -> DfResult<QueryWorkLease> {
        let mut state = locked(&self.0.state);
        if state.closed {
            return Err(DataFusionError::Internal(
                "query work admission is closed".into(),
            ));
        }
        state.active = state
            .active
            .checked_add(1)
            .expect("query child count overflow");
        Ok(QueryWorkLease(Arc::clone(&self.0)))
    }

    fn close(&self) {
        locked(&self.0.state).closed = true;
        self.0.changed.notify_waiters();
    }

    /// Admit work again once a run settled: `run_owned` closes the scope
    /// at its end, and a load's rerun runs under the same pool.
    fn reopen(&self) {
        let mut state = locked(&self.0.state);
        debug_assert_eq!(state.active, 0, "query work reopened before it settled");
        state.closed = false;
    }

    fn settlement(&self) -> QueryWorkSettlement {
        QueryWorkSettlement(Arc::clone(&self.0))
    }
}

impl QueryWorkLease {
    pub(in crate::engine) fn child(&self) -> Self {
        let mut state = locked(&self.0.state);
        state.active = state
            .active
            .checked_add(1)
            .expect("query child count overflow");
        Self(Arc::clone(&self.0))
    }

    /// Fields drop in declaration order: actual work and captured resources
    /// disappear before the registration can announce settlement.
    pub(in crate::engine) fn own<T>(self, value: T) -> OwnedQueryWork<T> {
        OwnedQueryWork {
            value,
            _lease: self,
        }
    }
}

impl Drop for QueryWorkLease {
    fn drop(&mut self) {
        let mut state = locked(&self.0.state);
        state.active -= 1;
        let settled = state.closed && state.active == 0;
        drop(state);
        if settled {
            self.0.changed.notify_waiters();
        }
    }
}

pub(in crate::engine) struct OwnedQueryWork<T> {
    pub(in crate::engine) value: T,
    _lease: QueryWorkLease,
}

impl<T> OwnedQueryWork<T> {
    /// A completed poll's output can own resources too, and a cancelled
    /// JoinHandle abandons it: the output joins `value` under the same lease.
    pub(in crate::engine) fn with_output<U>(self, output: U) -> OwnedQueryWork<(T, U)> {
        OwnedQueryWork {
            value: (self.value, output),
            _lease: self._lease,
        }
    }

    pub(in crate::engine) fn into_inner(self) -> T {
        self.value
    }
}

impl<F: Future> Future for OwnedQueryWork<Pin<Box<F>>> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().value.as_mut().poll(cx)
    }
}

impl QueryWorkSettlement {
    pub(in crate::engine) async fn wait(&self) {
        loop {
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let state = locked(&self.0.state);
                if state.closed && state.active == 0 {
                    return;
                }
            }
            changed.await;
        }
    }
}

impl QueryContext {
    #[cfg(test)]
    pub(super) fn new(memory_limit: u64) -> Result<Self> {
        Self::with_traversal_limit(memory_limit, None)
    }

    /// One session shares captured memory/work limits and the scratch quota.
    /// Named consumer tracking preserves refusal causes; one partition preserves
    /// operator order with the ordered scan's batch size and sort reservation.
    pub(super) fn with_traversal_limit(
        memory_limit: u64,
        traversal_limit: Option<NonZeroU64>,
    ) -> Result<Self> {
        Self::with_limits(
            memory_limit,
            traversal_limit,
            None,
            ORDERED_SCAN_SCRATCH_BYTES,
        )
    }

    /// The context a read plan runs in: its captured memory, traversal and
    /// read-work limits.
    pub(super) fn for_read(
        memory_limit: u64,
        traversal_limit: Option<NonZeroU64>,
        read_limit: Option<NonZeroU64>,
    ) -> Result<Self> {
        Self::with_limits(
            memory_limit,
            traversal_limit,
            read_limit,
            ORDERED_SCAN_SCRATCH_BYTES,
        )
    }

    #[cfg(test)]
    pub(super) fn with_scratch_limit(
        memory_limit: u64,
        traversal_limit: Option<NonZeroU64>,
        scratch_limit: u64,
    ) -> Result<Self> {
        Self::with_limits(memory_limit, traversal_limit, None, scratch_limit)
    }

    fn with_limits(
        memory_limit: u64,
        traversal_limit: Option<NonZeroU64>,
        read_limit: Option<NonZeroU64>,
        scratch_limit: u64,
    ) -> Result<Self> {
        let config = SessionConfig::new()
            .with_target_partitions(1)
            .with_batch_size(ORDERED_SCAN_EXECUTION_BATCH_ROWS)
            .with_sort_spill_reservation_bytes(sort_spill_reservation_bytes(memory_limit))
            .with_spill_compression(SPILL_COMPRESSION);
        let pool = Arc::new(SpillHeadroomPool::new(memory_limit as usize));
        let work = QueryWorkScope::default();
        let runtime = RuntimeEnvBuilder::new()
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_max_temp_directory_size(scratch_limit),
            )
            .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
            .build_arc()
            .map_err(OmniError::datafusion_internal)?;
        Ok(Self {
            session: SessionContext::new_with_config_rt(
                config.with_extension(Arc::new(QueryResources::with_work_limits(
                    Arc::clone(&runtime.memory_pool),
                    memory_limit,
                    traversal_limit,
                    read_limit,
                    work.clone(),
                ))),
                runtime,
            ),
            pool,
            memory_limit,
            scratch_limit,
            work,
        })
    }

    pub(super) fn task_ctx(&self) -> Arc<TaskContext> {
        self.session.task_ctx()
    }

    /// Call once, after the complete query has dropped its execution streams
    /// and plans: a search's successive passes share this context, so a pass
    /// boundary must not close it.
    async fn wait_owned_workers(&self) {
        self.work.close();
        self.work.settlement().wait().await;
    }

    /// Finish the complete execution future, then close registration and wait,
    /// on success, error and panic: an early LIMIT or unwinding execution can
    /// leave a cancelled producer's blocking poll running. Resume the original
    /// panic only after those workers settle. An abandoned caller closes via Drop.
    pub(super) async fn run_owned<F: Future>(&self, future: F) -> F::Output {
        // Await inside the unwind boundary so dropping a completed execution
        // future is caught too, before worker registration closes.
        #[allow(clippy::redundant_async_block)] // The wrapper catches future Drop panics.
        let result = AssertUnwindSafe(async move { future.await })
            .catch_unwind()
            .await;
        self.wait_owned_workers().await;
        match result {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    #[cfg(test)]
    pub(super) fn owned_workers(&self) -> QueryWorkSettlement {
        self.work.settlement()
    }

    #[cfg(test)]
    pub(super) fn memory_limit(&self) -> u64 {
        self.memory_limit
    }

    /// A plan failure as the engine's error: a pool or scratch refusal is
    /// the typed resource error, an operator body's `OmniError` comes back
    /// as itself, anything else keeps its DataFusion text.
    pub(super) fn classify(&self, error: DataFusionError) -> OmniError {
        classify_failure(
            error,
            self.pool.as_ref(),
            self.memory_limit,
            self.scratch_limit,
        )
    }
}

impl Drop for QueryContext {
    fn drop(&mut self) {
        self.work.close();
    }
}

/// Both the query boundary and graph operators preserve the pool's refused demand.
pub(super) fn classify_failure(
    error: DataFusionError,
    pool: &dyn MemoryPool,
    memory_limit: u64,
    scratch_limit: u64,
) -> OmniError {
    if crate::table_store::is_scratch_exhaustion(&error) {
        return OmniError::resource_limit(
            "query_scratch_bytes",
            scratch_limit,
            scratch_limit.saturating_add(1),
        );
    }
    if matches!(error.find_root(), DataFusionError::ResourcesExhausted(_)) {
        let over = memory_limit.saturating_add(1);
        let actual = (pool as &dyn std::any::Any)
            .downcast_ref::<SpillHeadroomPool>()
            .and_then(SpillHeadroomPool::last_refusal)
            .map_or(over, |refused| refused.demanded().max(over));
        return OmniError::resource_limit("query_memory_bytes", memory_limit, actual);
    }
    OmniError::datafusion(error)
}

/// One load statement's admitted read-reuse allowance: a named reservation on
/// the statement's pool, held until the statement's reuse caches drop (RFC
/// 2026-10-15 bulk load as a query plan).
pub(crate) struct LoadReuseReservation {
    reservation: MemoryReservation,
}

impl LoadReuseReservation {
    pub(in crate::engine) fn admit(pool: Arc<dyn MemoryPool>, limit: u64) -> Option<Self> {
        let available = limit.saturating_sub(pool.reserved() as u64);
        let want = (available / 4).min(64 * 1024 * 1024);
        if want < 1024 * 1024 {
            return None;
        }
        let reservation = MemoryConsumer::new("load read reuse").register(&pool);
        reservation.try_grow(usize::try_from(want).ok()?).ok()?;
        Some(Self { reservation })
    }

    pub(crate) fn bytes(&self) -> usize {
        self.reservation.size()
    }
}

/// One load statement's tracked memory: the engine's pool sized by
/// `query_memory_bytes`, shared by the read-reuse caches, the retained
/// source, every decoded batch, validation state and the staging working
/// set, so several individually small parts still exhaust one allowance.
pub(crate) struct LoadMemory {
    context: QueryContext,
}

impl LoadMemory {
    pub(crate) fn new(query_memory_bytes: u64) -> Result<Self> {
        Ok(Self {
            context: QueryContext::with_traversal_limit(query_memory_bytes, None)?,
        })
    }

    pub(crate) fn limit(&self) -> u64 {
        self.context.memory_limit
    }

    /// The context a load plan runs under: this statement's pool.
    pub(super) fn context(&self) -> &QueryContext {
        &self.context
    }

    /// Admit the plan's workers again for a rerun: `execute_load` closes
    /// admission when its run settles; the pool and its charges stay.
    pub(crate) fn reopen(&self) {
        self.context.work.reopen();
    }

    /// Admit optional caches from the pool's currently unreserved bytes.
    pub(crate) fn admit_read_reuse(&self) -> Option<LoadReuseReservation> {
        LoadReuseReservation::admit(
            Arc::clone(&self.context.pool) as Arc<dyn MemoryPool>,
            self.limit(),
        )
    }

    /// A named charge on the statement's pool, freed when dropped.
    pub(crate) fn charge(&self, name: &str) -> Result<PoolCharge> {
        PoolCharge::on(&self.context, name)
    }
}

/// What a write keeps of one group's selection read: its rows, held on the
/// read's own pool, and that pool and read-work budget, which charge
/// everything the write derives from the rows (its entity and value maps),
/// so the write's selection state is bounded by `query_memory_bytes` and
/// `read_work_limit` as the read that produced it is.
pub(crate) struct SelectionRead {
    result: omnigraph_compiler::result::QueryResult,
    _rows: PoolCharge,
    context: QueryContext,
}

impl SelectionRead {
    /// `result` with its batches held on `context`'s pool, which the run
    /// itself released when its operators dropped.
    pub(super) fn hold(
        result: omnigraph_compiler::result::QueryResult,
        context: QueryContext,
    ) -> Result<Self> {
        let rows = PoolCharge::on(&context, "write selection rows")?;
        for batch in result.batches() {
            rows.hold(batch)?;
        }
        Ok(Self {
            result,
            _rows: rows,
            context,
        })
    }

    pub(crate) fn result(&self) -> &omnigraph_compiler::result::QueryResult {
        &self.result
    }

    /// A named charge on the read's pool and read-work budget, freed when
    /// dropped.
    pub(crate) fn charge(&self, name: &str) -> Result<PoolCharge> {
        PoolCharge::on(&self.context, name)
    }
}

/// One named charge on a statement's query pool: grows by bytes, entries or
/// held batches, each refusal the typed `query_memory_bytes` resource error,
/// and charges row work to the statement's `read_work_limit`.
pub(crate) struct PoolCharge(super::operators::memory::WorkMemory);

impl fmt::Debug for PoolCharge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolCharge").finish_non_exhaustive()
    }
}

impl PoolCharge {
    fn on(context: &QueryContext, name: &str) -> Result<Self> {
        super::operators::memory::WorkMemory::new(context.task_ctx(), name)
            .map(Self)
            .map_err(|error| context.classify(error))
    }

    /// Charge `rows` of work to the statement's `read_work_limit`.
    pub(crate) fn work(&self, rows: u64) -> Result<()> {
        self.0
            .charge_produced(rows)
            .map_err(|error| self.0.error(error))
    }

    /// Release temporary capture headroom after only the final bytes remain.
    pub(crate) fn shrink_to(&self, bytes: u64) {
        self.0
            .shrink_to(usize::try_from(bytes).unwrap_or(usize::MAX));
    }
    pub(crate) fn grow(&self, bytes: u64) -> Result<()> {
        self.0
            .grow(usize::try_from(bytes).unwrap_or(usize::MAX))
            .map_err(|error| self.0.error(error))
    }

    /// Charge `count` entries of a collection of `T`, hash overhead included.
    pub(crate) fn entries<T>(&self, count: usize) -> Result<()> {
        self.0
            .entries::<T>(count)
            .map_err(|error| self.0.error(error))
    }

    /// Hold `batch`'s buffers for this charge's lifetime, each shared buffer
    /// charged once across every holder.
    pub(crate) fn hold(&self, batch: &arrow_array::RecordBatch) -> Result<()> {
        self.0.hold(batch).map_err(|error| self.0.error(error))
    }
}

/// The sizes of one refused reservation: what the pool held and what was asked.
#[derive(Clone, Copy, Debug)]
struct Refusal {
    reserved: usize,
    additional: usize,
}

impl Refusal {
    fn demanded(self) -> u64 {
        (self.reserved as u64).saturating_add(self.additional as u64)
    }
}

/// The name DataFusion's `ExternalSorter` gives the consumer of its merge of
/// sorted runs (`sorts/sort.rs`). Above the two spill files a merge must read
/// together, the merge grows its reservation one spill-file read buffer at a
/// time for as long as the pool admits the growth
/// (`MultiLevelMergeBuilder::get_sorted_spill_files_to_merge`), but
/// DataFusion registers the consumer as unable to spill.
///
/// Remove this match once DataFusion leaves headroom for the sort's merge
/// itself (apache/datafusion#19216, apache/datafusion#20715, finding 9 of
/// apache/datafusion#25804).
const SORT_MERGE_CONSUMER: &str = "ExternalSorterMerge[";

/// Whether a reservation is capped like a spilling one: a consumer that can
/// spill, or a sort's merge. A refused merge growth narrows the next pass only
/// above the two-file minimum; refused below it, or while the merge builds an
/// in-memory batch, it fails the query.
fn capped_like_spilling(consumer: &MemoryConsumer) -> bool {
    consumer.can_spill() || consumer.name().starts_with(SORT_MERGE_CONSUMER)
}

/// Cap each spilling reservation, and a sort's merge reservation, at half the
/// query budget and total admission at the full budget. Admission locks before
/// the inner pool's ledger locks.
#[derive(Debug)]
struct SpillHeadroomPool {
    inner: TrackConsumersPool<FairSpillPool>,
    limit: usize,
    admission: Mutex<()>,
    last_refusal: Mutex<Option<Refusal>>,
}

impl SpillHeadroomPool {
    fn new(limit: usize) -> Self {
        Self {
            inner: TrackConsumersPool::new(
                FairSpillPool::new(limit),
                NonZero::new(16).expect("16 is non-zero"),
            ),
            limit,
            admission: Mutex::new(()),
            last_refusal: Mutex::new(None),
        }
    }

    fn last_refusal(&self) -> Option<Refusal> {
        *self
            .last_refusal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn refused<T>(&self, refusal: Refusal, error: DataFusionError) -> DfResult<T> {
        *self
            .last_refusal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(refusal);
        Err(error)
    }
}

impl fmt::Display for SpillHeadroomPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "SpillHeadroomPool(spill_limit={}, {})",
            self.limit / 2,
            self.inner
        )
    }
}

impl MemoryPool for SpillHeadroomPool {
    fn name(&self) -> &str {
        "spill_headroom"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.inner.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.inner.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        let _admission = self
            .admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.grow(reservation, additional);
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        let _admission = self
            .admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.inner.shrink(reservation, shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> DfResult<()> {
        let _admission = self
            .admission
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let reserved = self.inner.reserved();
        let refusal = Refusal {
            reserved,
            additional,
        };
        if additional > self.limit.saturating_sub(reserved) {
            return self.refused(
                refusal,
                DataFusionError::ResourcesExhausted(format!(
                    "{} cannot reserve {additional} bytes: {reserved} bytes are reserved, \
                     query limit is {} bytes",
                    reservation.consumer().name(),
                    self.limit,
                )),
            );
        }
        let spill_limit = self.limit / 2;
        let size = reservation.size();
        if capped_like_spilling(reservation.consumer())
            && additional > spill_limit.saturating_sub(size)
        {
            return self.refused(
                refusal,
                DataFusionError::ResourcesExhausted(format!(
                    "{} cannot reserve {additional} bytes: this reservation holds {size} bytes, \
                     spilling threshold is {spill_limit} bytes",
                    reservation.consumer().name(),
                )),
            );
        }
        match self.inner.try_grow(reservation, additional) {
            Ok(()) => Ok(()),
            Err(error) => self.refused(refusal, error),
        }
    }

    fn reserved(&self) -> usize {
        self.inner.reserved()
    }

    fn memory_limit(&self) -> MemoryLimit {
        self.inner.memory_limit()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    #[test]
    fn load_reuse_uses_only_headroom_after_mandatory_admission() {
        use datafusion::execution::memory_pool::GreedyMemoryPool;

        const MIB: usize = 1024 * 1024;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(16 * MIB));
        let mandatory = MemoryConsumer::new("validation facts").register(&pool);
        mandatory.try_grow(12 * MIB).unwrap();
        let reuse = LoadReuseReservation::admit(Arc::clone(&pool), (16 * MIB) as u64).unwrap();
        assert_eq!(reuse.bytes(), MIB);
        assert_eq!(pool.reserved(), 13 * MIB);
        drop(reuse);
        assert_eq!(pool.reserved(), 12 * MIB);
        mandatory.try_grow(3 * MIB).unwrap();
        assert!(LoadReuseReservation::admit(Arc::clone(&pool), (16 * MIB) as u64).is_none());
        assert_eq!(pool.reserved(), 15 * MIB);
        drop(mandatory);
        assert_eq!(pool.reserved(), 0);
    }

    /// Child registration and closure race inside the executor, not in GQ.
    #[tokio::test]
    async fn settlement_requires_closed_admission_and_all_descendants() {
        let scope = QueryWorkScope::default();
        let settlement = scope.settlement();
        assert!(settlement.wait().now_or_never().is_none());
        let parent = scope.register().unwrap();
        scope.close();
        assert!(scope.register().is_err());
        let child = parent.child();
        drop(parent);
        assert!(settlement.wait().now_or_never().is_none());
        drop(child);
        assert!(settlement.wait().now_or_never().is_some());
    }

    /// Compares both error boundaries under one injected pool and disk manager.
    #[test]
    fn graph_and_query_errors_preserve_the_same_limits_and_demand() {
        let pool = Arc::new(SpillHeadroomPool::new(1_024));
        let runtime = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::clone(&pool) as Arc<dyn MemoryPool>)
            .with_disk_manager_builder(
                DiskManagerBuilder::default().with_max_temp_directory_size(1),
            )
            .build_arc()
            .unwrap();
        let scope = QueryWorkScope::default();
        let config =
            SessionConfig::new().with_extension(Arc::new(QueryResources::with_traversal_limit(
                Arc::clone(&runtime.memory_pool),
                1_024,
                None,
                scope.clone(),
            )));
        let query = QueryContext {
            session: SessionContext::new_with_config_rt(config, runtime),
            pool,
            memory_limit: 1_024,
            scratch_limit: 1,
            work: scope,
        };
        let work =
            crate::engine::operators::memory::WorkMemory::new(query.task_ctx(), "boundary test")
                .unwrap();
        work.grow(128).unwrap();
        for error in [
            work.error(work.grow(4_096).unwrap_err()),
            query.classify(work.grow(4_096).unwrap_err()),
        ] {
            assert!(
                matches!(error, OmniError::ResourceLimitExceeded { resource, limit: 1_024, actual: 4_224 } if resource == "query_memory_bytes")
            );
        }
        let file = query
            .session
            .runtime_env()
            .disk_manager
            .create_tmp_file("boundary scratch")
            .unwrap();
        let mut writer = file.open_writer().unwrap();
        let mut refuse_write = || {
            std::io::Write::write_all(&mut writer, &[1, 2])
                .unwrap_err()
                .into()
        };
        for error in [work.error(refuse_write()), query.classify(refuse_write())] {
            assert!(
                matches!(error, OmniError::ResourceLimitExceeded { resource, limit: 1, actual: 2 } if resource == "query_scratch_bytes")
            );
        }
    }

    #[test]
    fn issue_723_spilling_leaves_usable_producer_headroom_under_the_same_cap() {
        let pool: Arc<dyn MemoryPool> = Arc::new(SpillHeadroomPool::new(1_024));
        let merge = MemoryConsumer::new("sort merge").register(&pool);
        let sort = MemoryConsumer::new("sort")
            .with_can_spill(true)
            .register(&pool);
        let producer = MemoryConsumer::new("graph take output").register(&pool);
        merge.try_grow(128).unwrap();
        sort.try_grow(512).unwrap();
        assert!(matches!(
            sort.try_grow(1),
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        assert_eq!(sort.size(), 512);
        assert_eq!(pool.reserved(), 640);

        producer.try_grow(144).unwrap();
        assert_eq!(pool.reserved(), 784);
        let aggregate = MemoryConsumer::new("aggregate")
            .with_can_spill(true)
            .register(&pool);
        aggregate.try_grow(16).unwrap();
        assert_eq!(pool.reserved(), 800);
        producer.try_grow(224).unwrap();
        assert_eq!(pool.reserved(), 1_024);
        for reservation in [&producer, &aggregate] {
            assert!(matches!(
                reservation.try_grow(1),
                Err(DataFusionError::ResourcesExhausted(_))
            ));
        }
        assert_eq!(producer.size(), 368);
        assert_eq!(aggregate.size(), 16);
        assert_eq!(pool.reserved(), 1_024);
        assert!(matches!(pool.memory_limit(), MemoryLimit::Finite(1_024)));

        drop(aggregate);
        assert_eq!(sort.free(), 512);
        producer.try_grow(528).unwrap();
        assert_eq!(pool.reserved(), 1_024);
        drop(producer);
        drop(merge);
        assert_eq!(pool.reserved(), 0);
        sort.try_grow(512).unwrap();
        drop(sort);
        assert_eq!(pool.reserved(), 0);
    }

    /// A sort's merge reservation cannot spill, but it stops at half the
    /// budget like a spilling one and leaves the rest to graph work.
    #[test]
    fn issue_1361_a_sort_merge_stops_at_half_the_budget() {
        let pool: Arc<dyn MemoryPool> = Arc::new(SpillHeadroomPool::new(1_024));
        let merge = MemoryConsumer::new("ExternalSorterMerge[0]").register(&pool);
        assert!(!merge.consumer().can_spill());
        merge.try_grow(384).unwrap();
        assert!(matches!(
            merge.try_grow(129),
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        merge.try_grow(128).unwrap();
        assert_eq!(merge.size(), 512);
        let producer = MemoryConsumer::new("graph take output").register(&pool);
        producer.try_grow(512).unwrap();
        assert_eq!(pool.reserved(), 1_024);
        drop(producer);
        drop(merge);
        assert_eq!(pool.reserved(), 0);
    }

    /// A real DataFusion scratch refusal; GQT cannot configure its disk manager.
    #[test]
    fn scratch_exhaustion_uses_the_datafusion_resource_boundary() {
        let disk = Arc::new(
            DiskManagerBuilder::default()
                .with_max_temp_directory_size(1)
                .build()
                .unwrap(),
        );
        let file = disk.create_tmp_file("scratch classification").unwrap();
        let mut writer = file.open_writer().unwrap();
        let error = std::io::Write::write_all(&mut writer, &[1, 2])
            .unwrap_err()
            .into();
        assert!(crate::table_store::is_scratch_exhaustion(&error));
        assert!(!crate::table_store::is_scratch_exhaustion(
            &DataFusionError::ResourcesExhausted("memory pool".into()),
        ));
    }

    #[test]
    fn issue_723_split_spilling_reservations_share_the_query_cap() {
        let pool: Arc<dyn MemoryPool> = Arc::new(SpillHeadroomPool::new(1_024));
        let sort = MemoryConsumer::new("sort")
            .with_can_spill(true)
            .register(&pool);
        sort.try_grow(512).unwrap();
        let first = sort.split(256);
        let second = sort.split(256);
        first.try_grow(256).unwrap();
        second.try_grow(256).unwrap();
        assert_eq!(pool.reserved(), 1_024);
        assert!(matches!(
            sort.try_grow(1),
            Err(DataFusionError::ResourcesExhausted(_))
        ));
        assert_eq!(sort.size(), 0);
        assert_eq!(pool.reserved(), 1_024);
        drop(first);
        sort.try_grow(512).unwrap();
        assert_eq!(pool.reserved(), 1_024);
        drop(second);
        drop(sort);
        assert_eq!(pool.reserved(), 0);
    }
}
