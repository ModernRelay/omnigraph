//! `HashJoinExec`: a traversal's destination table read once (the build, a
//! table `ScanExec`) and hashed on its id, probed by the traversal's rows in
//! their order. The first probe batch is read before the build, so an empty
//! traversal (a source the gate proved empty) never reads the destination.
//! The switch the `HashJoin` node declares is a branch here: a memory refusal
//! while the build is drained releases the build and reaches the destination
//! rows through the per-slice id lookup over the whole probe instead, when
//! the node declares that fallback. An empty build stops the probe after its
//! first batch.

use std::fmt;
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::SchemaRef;
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::future::BoxFuture;
use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::ir::ParamMap;
use omnigraph_planner::AccessPath;

use super::key_groups::KeyGroups;
use super::memory::WorkMemory;
use super::scan::Lookup;
use super::shape::{BatchSender, CollectedSide, Flow, Streamed, Streaming, work};
use super::{Choices, RunChoice, ScanExec, Switch, SwitchSite, external};
use crate::db::Snapshot;
use crate::engine::scan::hconcat_batches;
use crate::engine::search::{NeededColumns, ScanFilters};
use crate::error::{OmniError, Result};

/// The refusal name the pool reports when an output batch does not fit.
const OUTPUT: &str = "hash join output";

/// What reaching the destination rows takes on either side of the switch:
/// the destination type, the binding whose ids the probe carries, the pushed
/// filters and the projection.
#[derive(Clone)]
pub(crate) struct LookupSpec {
    pub(crate) type_name: String,
    pub(crate) binding: String,
    pub(crate) filters: Arc<ScanFilters>,
    pub(crate) projection: Option<NeededColumns>,
    pub(crate) params: Arc<ParamMap>,
    pub(crate) snapshot: Snapshot,
    pub(crate) catalog: Arc<Catalog>,
}

impl LookupSpec {
    /// `<binding>.<id>`, the column both sides carry.
    pub(crate) fn id_column(&self) -> String {
        format!("{}.{}", self.binding, self.catalog.system_columns.id)
    }
}

pub(crate) struct HashJoinExec {
    probe: Arc<dyn ExecutionPlan>,
    build: Arc<dyn ExecutionPlan>,
    fallback: Option<AccessPath>,
    stream_build: bool,
    lookup: Arc<LookupSpec>,
    choices: Choices,
    shape: Streaming,
    metrics: ExecutionPlanMetricsSet,
}

impl HashJoinExec {
    pub(crate) fn try_new(
        probe: Arc<dyn ExecutionPlan>,
        build: Arc<dyn ExecutionPlan>,
        fallback: Option<AccessPath>,
        stream_build: bool,
        lookup: LookupSpec,
        choices: Choices,
    ) -> Result<Self> {
        if fallback == Some(AccessPath::HashJoin) {
            return Err(OmniError::manifest_internal(
                "a hash join declares id_lookup or no fallback",
            ));
        }
        let schema = ScanExec::input_schema(
            &probe.schema(),
            &lookup.type_name,
            &lookup.binding,
            lookup.projection.as_ref(),
            &lookup.catalog,
        )?;
        let id_column = lookup.id_column();
        if build.schema().column_with_name(&id_column).is_none() {
            return Err(OmniError::manifest_internal(format!(
                "destination scan projects no '{id_column}'"
            )));
        }
        Ok(Self {
            probe,
            build,
            fallback,
            stream_build,
            lookup: Arc::new(lookup),
            choices,
            shape: Streaming::new(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl fmt::Debug for HashJoinExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HashJoinExec")
            .field("on", &self.lookup.id_column())
            .field("fallback", &self.fallback)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for HashJoinExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HashJoinExec: on={}", self.lookup.id_column())?;
        if self.stream_build {
            write!(f, ", stream_build=true")?;
        }
        match self.fallback {
            Some(AccessPath::IdLookup) => write!(f, ", fallback=id_lookup"),
            Some(AccessPath::HashJoin) | None => write!(f, ", fallback=none"),
        }
    }
}

/// The drained build side: its rows and, per distinct non-null id, the first
/// row holding it, as the [`KeyGroups`] of its id column (one vectorized
/// `create_hashes` pass, no id copied out of the Arrow column), held under
/// `memory` for as long as the probe runs.
struct Built {
    batch: RecordBatch,
    ids: KeyGroups,
    _memory: WorkMemory,
}

async fn build_side(
    build: &Arc<dyn ExecutionPlan>,
    id_column: &str,
    memory: &WorkMemory,
) -> DfResult<Built> {
    let side = CollectedSide::collect(build, memory, "hash join build").await?;
    let work = side.held;
    let batch = side.batch;
    let ids = batch
        .column_by_name(id_column)
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| {
            external(OmniError::manifest_internal(format!(
                "destination scan must return Utf8 '{id_column}'"
            )))
        })?;
    u32::try_from(ids.len()).map_err(|_| {
        external(OmniError::manifest_internal(
            "destination scan exceeds row index range",
        ))
    })?;
    // The groups plus the hash buffer, one `u64` per row; the buffer's share
    // is released once the groups are built.
    let before = work.charged();
    let held = KeyGroups::group_bytes(ids.len());
    work.grow(held)?;
    work.entries::<u64>(ids.len())?;
    let ids = KeyGroups::build(ids)?;
    work.shrink_to(before.saturating_add(held));
    Ok(Built {
        batch,
        ids,
        _memory: work,
    })
}

/// `output`'s columns in the declared order, by name: the build scan also
/// carries the columns its pushed filters read, which the schema omits.
fn declared_columns(output: &RecordBatch, declared: &SchemaRef) -> Result<RecordBatch> {
    let columns = declared
        .fields()
        .iter()
        .map(|field| {
            output.column_by_name(field.name()).cloned().ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "hash join output has no column '{}' the dependent scan declares",
                    field.name()
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::clone(declared), columns).map_err(OmniError::arrow_internal)
}

impl ExecutionPlan for HashJoinExec {
    no_physical_expressions!();

    fn name(&self) -> &str {
        "HashJoinExec"
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.shape.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.probe, &self.build]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        assert_eq!(children.len(), 2, "HashJoinExec has a probe and a build");
        let build = children.pop().expect("build child");
        let probe = children.pop().expect("probe child");
        Ok(Arc::new(
            Self::try_new(
                probe,
                build,
                self.fallback,
                self.stream_build,
                LookupSpec::clone(&self.lookup),
                self.choices.clone(),
            )
            .map_err(external)?,
        ))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        assert_eq!(partition, 0, "HashJoinExec has one partition");
        let memory = work(Arc::clone(&ctx), "HashJoinExec", &self.metrics)?;
        memory.metric("input_rows", 0);
        let probe = Arc::clone(&self.probe);
        if self.stream_build {
            let build = Arc::clone(&self.build);
            let id_column = self.lookup.id_column();
            let declared = self.schema();
            let site = self.choices.on(&self.metrics);
            return Ok(self
                .shape
                .drive(memory, &self.metrics, move |memory, sender| async move {
                    site.took(Switch::HashJoin);
                    drive_stream_build(probe, build, id_column, declared, ctx, memory, sender).await
                }));
        }
        let body = Probe {
            build: Arc::clone(&self.build),
            lookup: Arc::clone(&self.lookup),
            declared: self.schema(),
            fallback: self.fallback,
            site: self.choices.on(&self.metrics),
            fallbacks: MetricBuilder::new(&self.metrics).counter("hash_build_fallbacks", 0),
            side: Side::Pending,
        };
        Ok(self
            .shape
            .produce(memory, &self.metrics, move || probe.execute(0, ctx), body))
    }
}

/// The per-batch body of the join over the probe: the build is drained at
/// the first non-empty probe batch, into the hash or, on a memory refusal
/// the node's fallback covers, into the per-slice id lookup.
struct Probe {
    build: Arc<dyn ExecutionPlan>,
    lookup: Arc<LookupSpec>,
    declared: SchemaRef,
    fallback: Option<AccessPath>,
    site: SwitchSite,
    fallbacks: Count,
    side: Side,
}

/// How the probe reaches the destination rows, once the build was tried.
enum Side {
    Pending,
    Hashed(Box<Built>),
    Lookup(Lookup),
    /// The build held no row: nothing joins, the probe stops.
    Empty,
}

impl Probe {
    /// The build tried at the first non-empty probe batch, which `head`
    /// holds meanwhile.
    async fn drain_build(&mut self, first: &RecordBatch, memory: &Arc<WorkMemory>) -> DfResult<()> {
        let head = memory.child("hash join probe head")?;
        head.hold(first)?;
        let id_column = self.lookup.id_column();
        self.side = match build_side(&self.build, &id_column, memory).await {
            Ok(built) => {
                self.site.took(Switch::HashJoin);
                if built.batch.num_rows() == 0 {
                    Side::Empty
                } else {
                    Side::Hashed(Box::new(built))
                }
            }
            Err(error) if self.fallback.is_some() && OmniError::is_query_memory_failure(&error) => {
                self.fallbacks.add(1);
                self.site.took(Switch::IdLookup);
                if let OmniError::ResourceLimitExceeded { limit, actual, .. } = memory.error(error)
                {
                    self.site.chose(RunChoice::BuildRefused {
                        refused_bytes: actual,
                        limit_bytes: limit,
                    });
                }
                Side::Lookup(Lookup {
                    spec: Arc::clone(&self.lookup),
                    declared: Arc::clone(&self.declared),
                })
            }
            Err(error) => return Err(error),
        };
        drop(head);
        Ok(())
    }

    async fn hashed(
        &self,
        built: &Built,
        batch: RecordBatch,
        memory: &Arc<WorkMemory>,
        sender: &BatchSender,
    ) -> DfResult<()> {
        let id_column = self.lookup.id_column();
        let id_index = batch
            .schema()
            .index_of(&id_column)
            .map_err(|error| external(OmniError::manifest_internal(error.to_string())))?;
        let ids = batch
            .column(id_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                external(OmniError::manifest_internal(
                    "traversal output IDs must be Utf8",
                ))
            })?;
        let work = Arc::new(memory.child(OUTPUT)?);
        work.entries::<u32>(ids.len().saturating_mul(2))?;
        work.entries::<u64>(ids.len())?;
        u32::try_from(ids.len()).map_err(|_| {
            external(OmniError::manifest_internal(
                "traversal batch exceeds row index range",
            ))
        })?;
        let mut hashes = Vec::new();
        built.ids.hash(ids, &mut hashes)?;
        let mut probe_rows = Vec::with_capacity(ids.len());
        let mut build_rows = Vec::with_capacity(ids.len());
        for (row, &hash) in hashes.iter().enumerate() {
            if ids.is_null(row) {
                continue;
            }
            if let Some(group) = built.ids.group_of(hash, ids.value(row)) {
                probe_rows.push(row as u32);
                build_rows.push(built.ids.first_row(group));
            }
        }
        if probe_rows.is_empty() {
            return Ok(());
        }
        let probe_columns: Vec<usize> = (0..batch.num_columns())
            .filter(|index| *index != id_index)
            .collect();
        let probe_side = batch.project(&probe_columns)?;
        let probe_side = work.take_once(&probe_side, &UInt32Array::from(probe_rows), OUTPUT)?;
        let build_side = work.take_once(&built.batch, &UInt32Array::from(build_rows), OUTPUT)?;
        let output = hconcat_batches(&probe_side, &build_side).map_err(external)?;
        let output = declared_columns(&output, &self.declared).map_err(external)?;
        work.hold(&output)?;
        sender.send_bounded(output, work).await
    }
}

impl Streamed for Probe {
    fn batch<'a>(
        &'a mut self,
        batch: RecordBatch,
        memory: &'a Arc<WorkMemory>,
        sender: &'a BatchSender,
    ) -> BoxFuture<'a, DfResult<Flow>> {
        Box::pin(async move {
            memory.metric("input_rows", batch.num_rows());
            if batch.num_rows() == 0 {
                return Ok(Flow::Continue);
            }
            if let Side::Pending = self.side {
                self.drain_build(&batch, memory).await?;
            }
            match &self.side {
                Side::Hashed(built) => {
                    self.hashed(built, batch, memory, sender).await?;
                    Ok(Flow::Continue)
                }
                Side::Lookup(lookup) => {
                    lookup.resolve(batch, memory, sender).await?;
                    Ok(Flow::Continue)
                }
                Side::Empty => Ok(Flow::Stop),
                Side::Pending => Err(DataFusionError::Internal(
                    "hash join probed before its build was tried".into(),
                )),
            }
        })
    }
}

/// Sentinel index marking the end of a probe group's intrusive row chain.
const NO_ROW: u32 = u32::MAX;

/// One memory-bounded chunk of traversal (`probe`) rows indexed by join key.
struct ProbeChunk {
    batch: RecordBatch,
    probe_columns: Vec<usize>,
    ids: KeyGroups,
    head_of_group: Vec<u32>,
    next_in_group: Vec<u32>,
    _memory: WorkMemory,
}

impl ProbeChunk {
    fn from_batches(
        batches: Vec<RecordBatch>,
        id_column: &str,
        chunk_mem: WorkMemory,
    ) -> DfResult<Self> {
        let batch = if batches.len() == 1 {
            batches.into_iter().next().expect("one batch")
        } else {
            let schema = batches[0].schema();
            datafusion::arrow::compute::concat_batches(&schema, &batches)
                .map_err(DataFusionError::from)?
        };
        let rows = batch.num_rows();
        u32::try_from(rows).map_err(|_| {
            external(OmniError::manifest_internal(
                "traversal chunk exceeds row index range",
            ))
        })?;
        let id_index = batch
            .schema()
            .index_of(id_column)
            .map_err(|error| external(OmniError::manifest_internal(error.to_string())))?;
        let probe_columns: Vec<usize> = (0..batch.num_columns())
            .filter(|index| *index != id_index)
            .collect();
        let ids = batch
            .column(id_index)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                external(OmniError::manifest_internal(
                    "traversal output IDs must be Utf8",
                ))
            })?;
        KeyGroups::charge(&chunk_mem, rows)?;
        chunk_mem.entries::<u32>(rows.saturating_mul(2))?;
        let (ids, row_groups) = KeyGroups::build_numbered(ids)?;
        let mut head_of_group = vec![NO_ROW; rows];
        let mut next_in_group = vec![NO_ROW; rows];
        for (row, group) in row_groups.into_iter().enumerate() {
            let Some(group) = group else {
                continue;
            };
            let g = group as usize;
            next_in_group[row] = head_of_group[g];
            head_of_group[g] = row as u32;
        }
        Ok(Self {
            batch,
            probe_columns,
            ids,
            head_of_group,
            next_in_group,
            _memory: chunk_mem,
        })
    }
}

/// Streams `build` (`ScanExec`) batch-by-batch against memory-bounded chunks of
/// `probe` keys so a destination table larger than the query pool is read once
/// (or once per probe chunk) with bounded memory instead of falling back to
/// per-slice `id_lookup`.
#[allow(clippy::too_many_arguments)]
async fn drive_stream_build(
    probe: Arc<dyn ExecutionPlan>,
    build: Arc<dyn ExecutionPlan>,
    id_column: String,
    declared: SchemaRef,
    ctx: Arc<TaskContext>,
    memory: Arc<WorkMemory>,
    sender: BatchSender,
) -> DfResult<()> {
    use futures::StreamExt;

    let mut probe_stream = probe.execute(0, Arc::clone(&ctx))?;
    let chunk_budget =
        usize::try_from((memory.pool_bytes() / omnigraph_planner::HASH_JOIN_POOL_DIVISOR).max(1))
            .unwrap_or(usize::MAX);
    let mut pending: Option<RecordBatch> = None;

    loop {
        let chunk_mem = memory.child("hash join probe chunk")?;
        let mut batches = Vec::new();
        let mut total_rows = 0usize;

        if let Some(batch) = pending.take() {
            chunk_mem.hold(&batch)?;
            total_rows += batch.num_rows();
            batches.push(batch);
        }

        while let Some(next) = probe_stream.next().await {
            let batch = next?;
            if batch.num_rows() == 0 {
                continue;
            }
            memory.metric("input_rows", batch.num_rows());
            let next_rows = total_rows.saturating_add(batch.num_rows());
            let index_overhead = KeyGroups::group_bytes(next_rows)
                .saturating_add(next_rows.saturating_mul(std::mem::size_of::<u32>() * 2));
            let batch_bytes = batch.get_array_memory_size();
            if !batches.is_empty()
                && chunk_mem
                    .charged()
                    .saturating_add(batch_bytes)
                    .saturating_add(index_overhead)
                    > chunk_budget
            {
                pending = Some(batch);
                break;
            }
            chunk_mem.hold(&batch)?;
            total_rows = next_rows;
            batches.push(batch);
        }

        if batches.is_empty() {
            break;
        }

        let chunk = ProbeChunk::from_batches(batches, &id_column, chunk_mem)?;
        stream_build_against_chunk(
            &build, &id_column, &declared, &chunk, &ctx, &memory, &sender,
        )
        .await?;
        drop(chunk);

        if pending.is_none() {
            break;
        }
    }
    Ok(())
}

async fn stream_build_against_chunk(
    build: &Arc<dyn ExecutionPlan>,
    id_column: &str,
    declared: &SchemaRef,
    chunk: &ProbeChunk,
    ctx: &Arc<TaskContext>,
    memory: &Arc<WorkMemory>,
    sender: &BatchSender,
) -> DfResult<()> {
    use futures::StreamExt;

    let mut build_stream = build.execute(0, Arc::clone(ctx))?;
    let output_rows = memory.batch_rows().max(1024);
    let mut hashes = Vec::new();
    let mut probe_rows = Vec::new();
    let mut build_rows = Vec::new();

    while let Some(next) = build_stream.next().await {
        let batch = next?;
        if batch.num_rows() == 0 {
            continue;
        }
        let ids = batch
            .column_by_name(id_column)
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| {
                external(OmniError::manifest_internal(format!(
                    "destination scan must return Utf8 '{id_column}'"
                )))
            })?;
        u32::try_from(ids.len()).map_err(|_| {
            external(OmniError::manifest_internal(
                "destination batch exceeds row index range",
            ))
        })?;
        chunk.ids.hash(ids, &mut hashes)?;
        probe_rows.clear();
        build_rows.clear();
        for (b_row, &hash) in hashes.iter().enumerate() {
            if ids.is_null(b_row) {
                continue;
            }
            if let Some(group) = chunk.ids.group_of(hash, ids.value(b_row)) {
                let mut p_row = chunk.head_of_group[group as usize];
                while p_row != NO_ROW {
                    probe_rows.push(p_row);
                    build_rows.push(b_row as u32);
                    p_row = chunk.next_in_group[p_row as usize];
                }
            }
        }
        if probe_rows.is_empty() {
            continue;
        }
        let probe_projected = chunk.batch.project(&chunk.probe_columns)?;
        for start in (0..probe_rows.len()).step_by(output_rows) {
            let end = (start + output_rows).min(probe_rows.len());
            let work = Arc::new(memory.child(OUTPUT)?);
            let p_idx = UInt32Array::from(probe_rows[start..end].to_vec());
            let b_idx = UInt32Array::from(build_rows[start..end].to_vec());
            let p_side = work.take_once(&probe_projected, &p_idx, OUTPUT)?;
            let b_side = work.take_once(&batch, &b_idx, OUTPUT)?;
            let output = hconcat_batches(&p_side, &b_side).map_err(external)?;
            let output = declared_columns(&output, declared).map_err(external)?;
            work.hold(&output)?;
            sender.send_bounded(output, work).await?;
        }
    }
    Ok(())
}
