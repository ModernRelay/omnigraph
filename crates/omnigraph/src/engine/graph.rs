//! The graph operators: the expand family with its mode choice and ID
//! emission, the anti-join arms, the RRF fusion, and the handles
//! (`GraphIndexHandle`, `EmbeddingResolver`) the doors build.

use datafusion::physical_plan::SendableRecordBatchStream;
use futures::{StreamExt, TryStreamExt};
use omnigraph_compiler::traversal::{EDGE_TYPE_COLUMN, EdgeMember, common_edge_properties};
use omnigraph_planner::{ExpandCostInputs, ExpandMode, choose_expand_mode, should_switch_to_csr};

use crate::error::missing_graph_type_at_snapshot;

use super::operators::memory::WorkMemory;
use super::operators::{
    ExpandExecution, ExpandStep, GraphEnv, NamedExpand, RowCountPredicate, RunChoice, Switch,
    SwitchSite,
};
use super::*;

/// Bundles the per-handle embedding client cell with the optional injected
/// config (RFC-012) so the lazy init uses the injected config when
/// present, else `EmbeddingClient::from_env()`. Threaded through the query path
/// in place of the bare cell, preserving laziness (a graph that never embeds
/// builds no client and needs no key).
pub(crate) enum EmbeddingResolver<'a> {
    Client {
        cell: &'a tokio::sync::OnceCell<EmbeddingClient>,
        config: Option<&'a crate::embedding::EmbeddingConfig>,
    },
    Explain {
        requested: std::sync::atomic::AtomicBool,
    },
}

impl<'a> EmbeddingResolver<'a> {
    pub(crate) fn new(
        cell: &'a tokio::sync::OnceCell<EmbeddingClient>,
        config: Option<&'a crate::embedding::EmbeddingConfig>,
    ) -> Self {
        Self::Client { cell, config }
    }

    pub(crate) fn explain() -> Self {
        Self::Explain {
            requested: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub(super) fn was_requested(&self) -> bool {
        match self {
            Self::Client { .. } => false,
            Self::Explain { requested } => requested.load(std::sync::atomic::Ordering::Relaxed),
        }
    }

    pub(super) async fn resolve(&self) -> Result<&EmbeddingClient> {
        let (cell, config) = match self {
            Self::Client { cell, config } => (cell, config.cloned()),
            Self::Explain { requested } => {
                requested.store(true, std::sync::atomic::Ordering::Relaxed);
                return Err(OmniError::manifest_internal(
                    "explain cannot resolve an embedding client",
                ));
            }
        };
        cell.get_or_try_init(|| async move {
            match config {
                Some(cfg) => EmbeddingClient::new(cfg),
                None => EmbeddingClient::from_env(),
            }
        })
        .await
    }
}

/// The fusion's output schema: the arm's columns, then the fused score.
pub(super) fn fused_schema(
    arm: &arrow_schema::SchemaRef,
    fused_score: &str,
) -> arrow_schema::SchemaRef {
    let mut fields: Vec<arrow_schema::FieldRef> = arm.fields().iter().cloned().collect();
    fields.push(Arc::new(arrow_schema::Field::new(
        fused_score,
        arrow_schema::DataType::Float64,
        false,
    )));
    Arc::new(arrow_schema::Schema::new(fields))
}

/// Fuse arms sorted by search score and identity; BM25 arms must be uncapped.
/// Rank each entity once, sum `1 / (k + rank)` over the arms that hold it,
/// and emit every one of its rows with that sum in `fused_score`; the
/// `Sort` above orders by the sum and the query's `limit` cuts rows there
/// (ADR 0047 §Total order).
pub(super) fn fuse_arms(
    primary_batch: &RecordBatch,
    secondary_batch: &RecordBatch,
    rrf: &RrfMode,
    id_col_name: &str,
    fused_score: &str,
    memory: &WorkMemory,
) -> Result<RecordBatch> {
    let work = memory
        .child("fuse_arms")
        .map_err(|error| memory.error(error))?;
    let memory = &work;
    memory.check().map_err(|error| memory.error(error))?;
    let rows = primary_batch
        .num_rows()
        .saturating_add(secondary_batch.num_rows());
    memory
        .entries::<(String, usize)>(rows.saturating_mul(5))
        .map_err(|error| memory.error(error))?;
    let id_bytes = [primary_batch, secondary_batch]
        .into_iter()
        .filter_map(|batch| batch.column_by_name(id_col_name))
        .map(|column| column.get_array_memory_size())
        .sum::<usize>();
    memory
        .string(id_bytes.saturating_mul(6))
        .map_err(|error| memory.error(error))?;
    let primary_ids = extract_id_column_by_name(primary_batch, id_col_name)?;
    let secondary_ids = extract_id_column_by_name(secondary_batch, id_col_name)?;

    let mut primary_rank: HashMap<String, usize> = HashMap::new();
    let mut primary_unique: Vec<String> = Vec::new();
    for id in &primary_ids {
        memory.check().map_err(|error| memory.error(error))?;
        if !primary_rank.contains_key(id) {
            primary_rank.insert(id.clone(), primary_unique.len());
            primary_unique.push(id.clone());
        }
    }
    let mut secondary_rank: HashMap<String, usize> = HashMap::new();
    let mut secondary_unique: Vec<String> = Vec::new();
    for id in &secondary_ids {
        memory.check().map_err(|error| memory.error(error))?;
        if !secondary_rank.contains_key(id) {
            secondary_rank.insert(id.clone(), secondary_unique.len());
            secondary_unique.push(id.clone());
        }
    }

    let mut all_ids: Vec<String> = primary_unique;
    for id in &secondary_unique {
        if !primary_rank.contains_key(id) {
            all_ids.push(id.clone());
        }
    }

    let k = rrf.k as f64;
    let scored: Vec<(String, f64)> = all_ids
        .iter()
        .map(|id| {
            let p = primary_rank
                .get(id)
                .map(|&r| 1.0 / (k + r as f64 + 1.0))
                .unwrap_or(0.0);
            let s = secondary_rank
                .get(id)
                .map(|&r| 1.0 / (k + r as f64 + 1.0))
                .unwrap_or(0.0);
            (id.clone(), p + s)
        })
        .collect();

    let mut primary_rows: HashMap<String, Vec<u32>> = HashMap::new();
    for (i, id) in primary_ids.iter().enumerate() {
        primary_rows.entry(id.clone()).or_default().push(i as u32);
    }
    let mut secondary_rows: HashMap<String, Vec<u32>> = HashMap::new();
    for (i, id) in secondary_ids.iter().enumerate() {
        secondary_rows.entry(id.clone()).or_default().push(i as u32);
    }

    build_fused_batch(
        &scored,
        primary_batch,
        &primary_rows,
        secondary_batch,
        &secondary_rows,
        fused_score,
        memory,
    )
}

pub(super) fn extract_id_column_by_name(
    batch: &RecordBatch,
    col_name: &str,
) -> Result<Vec<String>> {
    let col = batch.column_by_name(col_name).ok_or_else(|| {
        OmniError::manifest(format!("batch missing '{}' column for RRF", col_name))
    })?;
    let ids = col
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| OmniError::manifest(format!("'{}' column is not Utf8", col_name)))?;
    Ok((0..ids.len()).map(|i| ids.value(i).to_string()).collect())
}

/// Gather primary rows, then secondary-only rows, in scored entity order
/// within each arm, preserving each entity's row order and fused score.
fn build_fused_batch(
    scored: &[(String, f64)],
    primary_batch: &RecordBatch,
    primary_rows: &HashMap<String, Vec<u32>>,
    secondary_batch: &RecordBatch,
    secondary_rows: &HashMap<String, Vec<u32>>,
    fused_score: &str,
    memory: &WorkMemory,
) -> Result<RecordBatch> {
    let work = memory
        .child("build_fused_batch")
        .map_err(|error| memory.error(error))?;
    let memory = &work;
    memory.check().map_err(|error| memory.error(error))?;
    let empty = || RecordBatch::new_empty(fused_schema(&primary_batch.schema(), fused_score));
    if scored.is_empty() {
        return Ok(empty());
    }

    let selected_rows = |id| match (primary_rows.get(id), secondary_rows.get(id)) {
        (Some(rows), _) => Some((0, rows)),
        (None, Some(rows)) => Some((1, rows)),
        (None, None) => None,
    };
    let mut counts = [0usize; 2];
    for (id, _) in scored {
        memory.check().map_err(|error| memory.error(error))?;
        if let Some((arm, rows)) = selected_rows(id) {
            counts[arm] = counts[arm].saturating_add(rows.len());
        }
    }
    let rows = counts[0].saturating_add(counts[1]);
    memory
        .entries::<RecordBatch>(2)
        .map_err(|error| memory.error(error))?;
    memory
        .entries::<u32>(rows)
        .map_err(|error| memory.error(error))?;
    memory
        .entries::<f64>(rows)
        .map_err(|error| memory.error(error))?;
    let mut arms = counts.map(|count| {
        (
            Vec::<u32>::with_capacity(count),
            Vec::<f64>::with_capacity(count),
        )
    });
    for (id, score) in scored {
        memory.check().map_err(|error| memory.error(error))?;
        let Some((arm, rows)) = selected_rows(id) else {
            continue;
        };
        let (indices, scores) = &mut arms[arm];
        indices.extend_from_slice(rows);
        scores.extend(std::iter::repeat_n(*score, rows.len()));
    }

    let schema = fused_schema(&primary_batch.schema(), fused_score);
    let mut row_slices = Vec::with_capacity(2);
    for (batch, (indices, scores)) in [primary_batch, secondary_batch].into_iter().zip(arms) {
        if indices.is_empty() {
            continue;
        }
        let gathered = memory
            .take(batch, &UInt32Array::from(indices))
            .map_err(|error| memory.error(error))?;
        let mut columns = gathered.columns().to_vec();
        columns.push(Arc::new(arrow_array::Float64Array::from(scores)));
        row_slices.push(
            RecordBatch::try_new(Arc::clone(&schema), columns)
                .map_err(OmniError::arrow_internal)?,
        );
    }

    if row_slices.is_empty() {
        return Ok(empty());
    }

    memory
        .concat(&schema, &row_slices)
        .map_err(|error| memory.error(error))
}

/// Lazily provides the in-memory CSR graph index, building it on first use and
/// memoizing for the rest of the query. Indexed-mode Expand never asks for it,
/// so a query that is entirely index-served and has no AntiJoin never pays the
/// O(|E|) CSR build (the whole point of the indexed path). A traversing query
/// takes the index from its handle's cross-query `RuntimeCache`, for a live
/// target and for a historical snapshot alike, so concurrent queries over the
/// same edge tables share one index; a query with no traversal has no source.
pub struct GraphIndexHandle {
    cell: tokio::sync::OnceCell<Option<Arc<GraphIndex>>>,
    source: Option<GraphIndexSource>,
}

/// Owned by the handle: the lowered plan's graph operators hold the handle
/// for the query, so nothing in it borrows from the doors.
struct GraphIndexSource {
    db: Arc<Omnigraph>,
    snapshot: Snapshot,
    edge_types: HashMap<String, (String, String)>,
    system_columns: SystemColumns,
}

impl GraphIndexHandle {
    pub(crate) fn none() -> Self {
        Self {
            cell: tokio::sync::OnceCell::new(),
            source: None,
        }
    }

    pub(crate) fn cached(
        db: Arc<Omnigraph>,
        snapshot: Snapshot,
        edge_types: HashMap<String, (String, String)>,
        system_columns: SystemColumns,
    ) -> Self {
        Self {
            cell: tokio::sync::OnceCell::new(),
            source: Some(GraphIndexSource {
                db,
                snapshot,
                edge_types,
                system_columns,
            }),
        }
    }

    /// The CSR index, built on first call. `None` only when the query needs no
    /// traversal (a handle from [`Self::none`]).
    pub(super) async fn get(&self) -> Result<Option<&GraphIndex>> {
        let built = self
            .cell
            .get_or_try_init(|| async {
                let Some(source) = &self.source else {
                    return Ok::<Option<Arc<GraphIndex>>, OmniError>(None);
                };
                Ok(Some(
                    source
                        .db
                        .graph_index_for_snapshot(
                            &source.snapshot,
                            &source.edge_types,
                            source.system_columns,
                        )
                        .await?,
                ))
            })
            .await?;
        Ok(built.as_deref())
    }

    /// Whether the in-memory CSR is already materialized for this query (a prior
    /// Expand or bulk AntiJoin realized it), so reusing it is ~free. Lets the
    /// cost chooser prefer the warm CSR over per-hop indexed scans.
    pub(super) fn is_built(&self) -> bool {
        matches!(self.cell.get(), Some(Some(_)))
    }
}

/// The planner's coverage value for the runtime correction. A failed coverage
/// probe is `Degraded` (conservative: the indexed path is not favored when
/// the BTREE cannot be confirmed to serve the scan).
pub(super) fn coverage_for_decision(
    coverage: &Result<crate::table_store::IndexCoverage>,
) -> omnigraph_planner::IndexCoverage {
    match coverage {
        Ok(crate::table_store::IndexCoverage::Indexed) => omnigraph_planner::IndexCoverage::Indexed,
        Ok(crate::table_store::IndexCoverage::Degraded { .. }) | Err(_) => {
            omnigraph_planner::IndexCoverage::Degraded
        }
    }
}

/// Surface the C6 silent scalar-index fallback (commit `5a7ab6d`): warn when the
/// per-hop `key_col IN (...)` won't route through the BTREE. Detection-only;
/// never fails the query. Behavior-identical to the inline check it replaced.
pub(super) fn warn_on_degraded_coverage(
    coverage: &Result<crate::table_store::IndexCoverage>,
    key_col: &str,
    edge_type: &str,
) {
    match coverage {
        Ok(crate::table_store::IndexCoverage::Degraded { reason }) => tracing::warn!(
            target: "omnigraph::traverse",
            edge = %edge_type,
            key_col = key_col,
            reason = %reason,
            "indexed traversal falls back to a full edge scan (results correct, perf degraded)"
        ),
        Ok(crate::table_store::IndexCoverage::Indexed) => {}
        Err(e) => tracing::debug!(
            target: "omnigraph::traverse",
            error = %e,
            "index-coverage check failed; proceeding with traversal"
        ),
    }
}

/// Endpoint roles for one oriented edge scan.
#[derive(Clone, Copy)]
pub(super) struct EndpointColumns {
    pub(super) key: &'static str,
    pub(super) opposite: &'static str,
}

/// Both starts with the outgoing orientation; `endpoint_probes` adds incoming.
pub(super) fn endpoint_columns(
    direction: Direction,
    system_columns: SystemColumns,
) -> EndpointColumns {
    match direction {
        Direction::Out | Direction::Both => EndpointColumns {
            key: system_columns.src,
            opposite: system_columns.dst,
        },
        Direction::In => EndpointColumns {
            key: system_columns.dst,
            opposite: system_columns.src,
        },
    }
}

/// The pessimistic combination of two coverage probes: Degraded dominates
/// (an undirected traversal pays whichever of its two columns is worse).
pub(super) fn worse_coverage(
    a: crate::table_store::IndexCoverage,
    b: crate::table_store::IndexCoverage,
) -> crate::table_store::IndexCoverage {
    use crate::table_store::IndexCoverage;
    match (a, b) {
        (IndexCoverage::Indexed, IndexCoverage::Indexed) => IndexCoverage::Indexed,
        (IndexCoverage::Degraded { reason }, _) | (_, IndexCoverage::Degraded { reason }) => {
            IndexCoverage::Degraded { reason }
        }
    }
}

/// One orientation for Out/In, both for an undirected traversal.
pub(super) fn endpoint_probes(
    direction: Direction,
    system_columns: SystemColumns,
) -> Vec<EndpointColumns> {
    let mut probes = vec![endpoint_columns(direction, system_columns)];
    if direction == Direction::Both {
        probes.push(endpoint_columns(Direction::In, system_columns));
    }
    probes
}

/// At most `batch_size` emitted pairs, charged to `_memory`: the source row
/// ordinals and the destination ids as one `Utf8` column built from the
/// walk's dictionary.
pub(super) struct ExpandedPairs {
    pub(super) source_rows: Vec<u32>,
    pub(super) destination: ArrayRef,
    _memory: WorkMemory,
}

/// A per-source set member as one key: the source row in the high half, the
/// dense node in the low half, so every source's visited and emitted sets
/// share one table instead of one allocation per source row.
fn source_node_key(source: usize, node: u32) -> u64 {
    ((source as u64) << 32) | u64::from(node)
}

/// The destination column of one chunk: `dense` resolved through `ids`, the
/// dictionary of the walk's destination space, charged to `memory` first.
fn destination_column(dense: &[u32], ids: &[String], memory: &WorkMemory) -> Result<ArrayRef> {
    // One pass checks every id against the dictionary and sums the bytes;
    // the column is then built straight from the dictionary.
    let mut bytes = 0usize;
    for &d in dense {
        let id = ids.get(d as usize).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "dense destination id {d} is outside its dictionary of {} ids",
                ids.len()
            ))
        })?;
        bytes = bytes.saturating_add(id.len());
    }
    memory.string(bytes).map_err(|error| memory.error(error))?;
    memory
        .grow((dense.len() + 1).saturating_mul(std::mem::size_of::<i32>()))
        .map_err(|error| memory.error(error))?;
    Ok(Arc::new(StringArray::from_iter_values(
        dense.iter().map(|&d| ids[d as usize].as_str()),
    )))
}

/// The pending chunk as pairs ready to emit: its destinations resolved
/// through `ids`, the dictionary of the source that found them, the buffers
/// and the emission charge swapped for fresh ones.
fn take_pending_pairs(
    emitted_src: &mut Vec<u32>,
    emitted_dst: &mut Vec<u32>,
    emission_memory: &mut WorkMemory,
    ids: &[String],
    memory: &WorkMemory,
    chunk_rows: usize,
) -> Result<ExpandedPairs> {
    let next_emission = memory
        .child("expand emissions")
        .map_err(|error| memory.error(error))?;
    next_emission
        .entries::<(u32, u32)>(chunk_rows)
        .map_err(|error| memory.error(error))?;
    memory.metric("expand_pairs", emitted_src.len());
    let destination = destination_column(emitted_dst, ids, emission_memory)?;
    emitted_dst.clear();
    Ok(ExpandedPairs {
        source_rows: std::mem::replace(emitted_src, Vec::with_capacity(chunk_rows)),
        destination,
        _memory: std::mem::replace(emission_memory, next_emission),
    })
}

pub(super) struct PreparedEdge {
    pub(super) dataset: Dataset,
    pub(super) probes: Vec<EndpointColumns>,
}

pub(super) async fn prepare_selected_edges(
    env: &GraphEnv,
    step: &ExpandStep,
    memory: &WorkMemory,
) -> Result<Vec<PreparedEdge>> {
    memory
        .entries::<PreparedEdge>(step.members().len())
        .map_err(|error| memory.error(error))?;
    let system_columns = env.catalog.system_columns;
    let futs: Vec<_> = step
        .members()
        .iter()
        .map(|member| async move {
            let table = format!("edge:{}", member.edge_type);
            let dataset = env.snapshot.open_lance_dataset(&table).await?;
            super::typed_value::check_stored_schema(
                &dataset,
                &env.catalog.edge_types[&member.edge_type].arrow_schema,
                &table,
                env.snapshot.contract_covers(&table),
                [system_columns.src, system_columns.dst],
            )?;
            Ok(PreparedEdge {
                dataset,
                probes: endpoint_probes(member.direction, system_columns),
            })
        })
        .collect();
    futures::stream::iter(futs)
        .buffered(8)
        .try_collect::<Vec<_>>()
        .await
}

/// Emit topology pairs for one Budgeted source window or a drained legacy input.
/// Budgeted execution uses prepared indexed members; legacy execution chooses
/// its recorded start through `decide_expand_start`.
pub(super) async fn execute_expand<F>(
    wide: &RecordBatch,
    env: &GraphEnv,
    step: &ExpandStep,
    prepared: Option<&[PreparedEdge]>,
    site: &SwitchSite,
    memory: &WorkMemory,
    emit: impl FnMut(ExpandedPairs) -> F + Send,
) -> Result<()>
where
    F: std::future::Future<Output = Result<()>> + Send,
{
    let work = memory
        .child("execute_expand")
        .map_err(|error| memory.error(error))?;
    let memory = &work;
    memory.check().map_err(|error| memory.error(error))?;
    if step.members().is_empty() {
        return Ok(());
    }
    let (start_indexed, hop_policy) = match &step.execution {
        ExpandExecution::Budgeted(_) => {
            memory
                .entries::<(Dataset, Vec<EndpointColumns>)>(step.members().len())
                .map_err(|error| memory.error(error))?;
            let prepared = prepared.ok_or_else(|| {
                OmniError::manifest_internal("budgeted expansion requires prepared datasets")
            })?;
            let datasets = prepared
                .iter()
                .map(|edge| (edge.dataset.clone(), edge.probes.clone()))
                .collect();
            (Some((datasets, None)), HopPolicy::Off)
        }
        ExpandExecution::Named(named) => {
            let start = decide_expand_start(
                wide.num_rows(),
                &env.graph_index,
                &env.snapshot,
                &env.catalog,
                step,
                named,
                site,
                memory,
            )
            .await?;
            match start {
                ExpandStart::Csr => {
                    site.took(Switch::Csr);
                    (None, HopPolicy::Off)
                }
                ExpandStart::Indexed {
                    edge_ds,
                    hop_policy,
                    pushdown,
                } => {
                    site.took(Switch::IndexedScan);
                    (
                        Some((
                            vec![(
                                *edge_ds,
                                endpoint_probes(named.member.direction, env.catalog.system_columns),
                            )],
                            Some(pushdown),
                        )),
                        hop_policy,
                    )
                }
            }
        }
    };
    execute_expand_bfs(
        wide,
        &env.graph_index,
        &env.catalog,
        step,
        start_indexed,
        hop_policy,
        site,
        memory,
        emit,
    )
    .await
}

pub(super) enum ExpandStart {
    Csr,
    Indexed {
        edge_ds: Box<Dataset>,
        hop_policy: HopPolicy,
        /// Whether the key column's BTREE coverage, as the plan's pinned
        /// index facts or the runtime probe judged it, makes a pushed
        /// `key IN (keys)` list index lookups (`scan_edges_stream`).
        pushdown: bool,
    },
}

#[derive(Debug, Clone)]
pub(crate) enum ModeOrigin {
    Pinned,
    Costed(ExpandCostInputs),
    Uncosted,
}

impl ModeOrigin {
    async fn runtime_coverage(
        &self,
        probe: impl Future<Output = Result<crate::table_store::IndexCoverage>>,
    ) -> Option<Result<crate::table_store::IndexCoverage>> {
        if matches!(self, Self::Costed(_)) {
            None
        } else {
            Some(probe.await)
        }
    }
}

/// Correct the recorded mode for the observed frontier and warm CSR, probing
/// coverage only when no cost inputs are available. The indexed start retains its per-hop policy.
/// A start that asked the cost rule records the ask on `site`.
pub(super) async fn decide_expand_start(
    frontier_rows: usize,
    graph_index: &GraphIndexHandle,
    snapshot: &Snapshot,
    catalog: &Catalog,
    step: &ExpandStep,
    named: &NamedExpand,
    site: &SwitchSite,
    memory: &WorkMemory,
) -> Result<ExpandStart> {
    let member = &named.member;
    let edge_type = &member.edge_type;
    let direction = member.direction;
    let effective_max_hops = step.max_hops;
    let key_col = endpoint_columns(direction, catalog.system_columns).key;
    let edge_table_key = format!("edge:{edge_type}");
    if snapshot.dataset(&edge_table_key).is_none() {
        return Err(OmniError::manifest(missing_graph_type_at_snapshot(
            &edge_table_key,
        )));
    }

    let observed_frontier = frontier_rows as u64;
    let mut csr_ready_at_last_ask: Option<bool> = None;
    let started = |mode: ExpandMode, csr_ready_at_last_ask: Option<bool>| {
        if let Some(csr_ready) = csr_ready_at_last_ask {
            site.chose(RunChoice::ExpandStart {
                planned: named.mode,
                started: mode,
                observed_frontier,
                csr_ready,
            });
        }
    };
    let observed_indexed = match (&named.origin, named.mode) {
        (ModeOrigin::Costed(inputs), ExpandMode::Csr)
            if observed_frontier < inputs.frontier_rows =>
        {
            let csr_ready = graph_index.is_built();
            csr_ready_at_last_ask = Some(csr_ready);
            choose_expand_mode(&inputs.at_start(observed_frontier, csr_ready))
                == ExpandMode::IndexedScan
        }
        _ => false,
    };

    if named.mode == ExpandMode::Csr && !observed_indexed {
        tracing::debug!(
            target: "omnigraph::traverse",
            edge = %edge_type,
            frontier = ?frontier_rows,
            estimate = ?step.frontier_estimate,
            hops = effective_max_hops,
            mode = "csr",
            "expand mode recorded on the plan",
        );
        crate::instrumentation::record_expand_path(false);
        memory.metric("expand_csr", 1);
        started(ExpandMode::Csr, csr_ready_at_last_ask);
        return Ok(ExpandStart::Csr);
    }

    let edge_ds = snapshot.open_lance_dataset(&edge_table_key).await?;
    super::typed_value::check_stored_schema(
        &edge_ds,
        &catalog.edge_types[edge_type].arrow_schema,
        &edge_table_key,
        snapshot.contract_covers(&edge_table_key),
        [catalog.system_columns.src, catalog.system_columns.dst],
    )?;
    let coverage = named
        .origin
        .runtime_coverage(async {
            let mut coverage =
                crate::dataset_index::key_column_index_coverage(&edge_ds, key_col).await;
            for orientation in endpoint_probes(direction, catalog.system_columns)
                .iter()
                .skip(1)
            {
                let extra =
                    crate::dataset_index::key_column_index_coverage(&edge_ds, orientation.key)
                        .await;
                coverage = match (coverage, extra) {
                    (Ok(a), Ok(b)) => Ok(worse_coverage(a, b)),
                    (Err(e), _) | (_, Err(e)) => Err(e),
                };
            }
            coverage
        })
        .await;

    let corrected = match &named.origin {
        ModeOrigin::Costed(inputs) => {
            let csr_ready = graph_index.is_built();
            csr_ready_at_last_ask = Some(csr_ready);
            let mut inputs = inputs.at_start(observed_frontier, csr_ready);
            if let Some(coverage) = &coverage {
                inputs.coverage = coverage_for_decision(coverage);
            }
            Some(inputs)
        }
        ModeOrigin::Pinned | ModeOrigin::Uncosted => None,
    };
    if corrected
        .as_ref()
        .is_some_and(|inputs| choose_expand_mode(inputs) == ExpandMode::Csr)
    {
        tracing::debug!(
            target: "omnigraph::traverse",
            edge = %edge_type,
            frontier = ?frontier_rows,
            estimate = ?step.frontier_estimate,
            hops = effective_max_hops,
            mode = "csr",
            reason = "index coverage degraded or csr warm",
            "expand mode corrected at run time",
        );
        crate::instrumentation::record_expand_path(false);
        memory.metric("expand_csr", 1);
        started(ExpandMode::Csr, csr_ready_at_last_ask);
        return Ok(ExpandStart::Csr);
    }

    tracing::debug!(
        target: "omnigraph::traverse",
        edge = %edge_type,
        frontier = ?frontier_rows,
        estimate = ?step.frontier_estimate,
        hops = effective_max_hops,
        mode = "indexed",
        "expand mode recorded on the plan",
    );
    crate::instrumentation::record_expand_path(true);
    memory.metric("expand_indexed", 1);
    if let Some(coverage) = &coverage {
        warn_on_degraded_coverage(coverage, key_col, edge_type);
    }
    let pushdown = match &coverage {
        Some(Ok(crate::table_store::IndexCoverage::Indexed)) => true,
        Some(_) => false,
        None => corrected
            .as_ref()
            .is_none_or(|inputs| inputs.coverage == omnigraph_planner::IndexCoverage::Indexed),
    };
    let hop_policy = match corrected {
        Some(inputs) => HopPolicy::Full(inputs),
        None if matches!(named.origin, ModeOrigin::Pinned) => HopPolicy::Off,
        None => {
            return Err(OmniError::manifest_internal(
                "indexed expand requires a pinned mode or cost inputs",
            ));
        }
    };
    started(ExpandMode::IndexedScan, csr_ready_at_last_ask);
    Ok(ExpandStart::Indexed {
        edge_ds: Box::new(edge_ds),
        hop_policy,
        pushdown,
    })
}

/// A common attachment schema, shared by every member and the final output.
/// The concrete type is synthesized after reading persisted columns.
pub(super) fn bound_edge_pair_schema(
    catalog: &Catalog,
    members: &[EdgeMember],
    include_type: bool,
) -> Result<arrow_schema::SchemaRef> {
    let mut names = Vec::with_capacity(members.len());
    for member in members {
        if !catalog.edge_types.contains_key(&member.edge_type) {
            return Err(OmniError::manifest(format!(
                "unknown edge type '{}'",
                member.edge_type
            )));
        }
        names.push(member.edge_type.clone());
    }
    let mut fields = vec![
        Field::new("~expand_source_row", DataType::UInt32, false),
        Field::new("~expand_destination_id", DataType::Utf8, false),
    ];
    for name in [
        catalog.system_columns.id,
        catalog.system_columns.src,
        catalog.system_columns.dst,
    ] {
        fields.push(Field::new(name, DataType::Utf8, false));
    }
    if include_type {
        fields.push(Field::new(EDGE_TYPE_COLUMN, DataType::Utf8, false));
    }
    for (name, prop) in common_edge_properties(catalog, &names) {
        // Blob properties are never projected, as in node scans: typecheck
        // refuses a Blob as a `.gq` read value, so this scan leaves its
        // descriptors unread, and Blob values are read through `read_blob_at`.
        if members.iter().any(|member| {
            catalog.edge_types[&member.edge_type]
                .blob_properties
                .contains(&name)
        }) {
            continue;
        }
        if fields.iter().any(|field| field.name() == &name) {
            return Err(OmniError::manifest_internal(format!(
                "duplicate bound-edge pair column '{name}'"
            )));
        }
        fields.push(Field::new(name, prop.to_arrow(), prop.nullable));
    }
    Ok(Arc::new(Schema::new(fields)))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn produce_bound_edge_pairs<F>(
    wide: &RecordBatch,
    snapshot: &Snapshot,
    catalog: &Catalog,
    src_var: &str,
    member: &EdgeMember,
    prepared: Option<&Dataset>,
    schema: &arrow_schema::SchemaRef,
    memory: &Arc<WorkMemory>,
    mut emit: impl FnMut(RecordBatch, Arc<WorkMemory>) -> F + Send,
) -> Result<()>
where
    F: std::future::Future<Output = Result<()>> + Send,
{
    let edge_type = &member.edge_type;
    let direction = member.direction;
    if wide.num_rows() == 0 {
        return Ok(());
    }
    let source_memory = memory
        .child("bound expand frontier")
        .map_err(|error| memory.error(error))?;
    source_memory
        .hold(wide)
        .map_err(|error| memory.error(error))?;
    let src_name = format!("{src_var}.{}", catalog.system_columns.id);
    let src_ids = wide
        .column_by_name(&src_name)
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| {
            OmniError::manifest(format!("wide batch has no Utf8 '{src_name}' column"))
        })?;
    u32::try_from(src_ids.len())
        .map_err(|_| OmniError::manifest_internal("expand source ordinal exceeds UInt32"))?;
    // A bound source is a node the frontier holds, and a node's id is never
    // null: a null here is an integrity fault, refused rather than dropped.
    if src_ids.null_count() > 0 {
        return Err(OmniError::manifest_internal(format!(
            "bound expand frontier has a null '{src_name}'"
        )));
    }
    // The source groups, each group's wide rows (`group_starts` into
    // `group_rows`, in row order) and one owned key per group.
    super::operators::KeyGroups::charge(&source_memory, src_ids.len())
        .map_err(|error| memory.error(error))?;
    source_memory
        .entries::<(u32, u32, String)>(src_ids.len())
        .map_err(|error| memory.error(error))?;
    source_memory
        .string(src_ids.value_data().len())
        .map_err(|error| memory.error(error))?;
    source_memory
        .charge_traversal(src_ids.len() as u64)
        .map_err(|error| memory.error(error))?;
    source_memory.check().map_err(|error| memory.error(error))?;
    let (src_groups, row_groups) = super::operators::KeyGroups::build_numbered(src_ids)
        .map_err(|error| memory.error(error))?;
    let mut group_starts = vec![0u32; src_groups.len() + 1];
    for group in row_groups.iter().flatten() {
        group_starts[*group as usize + 1] += 1;
    }
    for group in 0..src_groups.len() {
        group_starts[group + 1] += group_starts[group];
    }
    let mut group_rows = vec![0u32; group_starts[src_groups.len()] as usize];
    let mut next = group_starts.clone();
    for (row, group) in row_groups.iter().enumerate() {
        if let Some(group) = group {
            let slot = &mut next[*group as usize];
            group_rows[*slot as usize] = row as u32;
            *slot += 1;
        }
    }
    drop((row_groups, next));
    let keys: Vec<String> = (0..src_groups.len() as u32)
        .map(|group| src_groups.key(group).to_owned())
        .collect();
    let (mut probe_hashes, mut probe_groups) = (Vec::new(), Vec::new());
    let attach_columns: Vec<&str> = schema.fields()[2..]
        .iter()
        .map(|field| field.name().as_str())
        .filter(|name| *name != EDGE_TYPE_COLUMN)
        .collect();
    source_memory
        .checkpoint()
        .map_err(|error| memory.error(error))?;
    let edge_table_key = format!("edge:{edge_type}");
    let dataset = match prepared {
        Some(dataset) => dataset.clone(),
        None => snapshot.open_lance_dataset(&edge_table_key).await?,
    };
    super::typed_value::check_stored_schema(
        &dataset,
        &catalog.edge_types[edge_type].arrow_schema,
        &edge_table_key,
        snapshot.contract_covers(&edge_table_key),
        [catalog.system_columns.src, catalog.system_columns.dst]
            .into_iter()
            .chain(attach_columns.iter().copied()),
    )?;
    let row_limit = memory.batch_rows();
    let byte_limit = memory.batch_bytes();
    for (probe, orientation) in endpoint_probes(direction, catalog.system_columns)
        .into_iter()
        .enumerate()
    {
        let EndpointColumns {
            key: key_col,
            opposite: opposite_col,
        } = orientation;
        let scan_memory = memory
            .child("bound edge scan")
            .map_err(|error| memory.error(error))?;
        let mut stream = scan_edges_stream(
            &dataset,
            orientation,
            &attach_columns,
            &keys,
            None,
            &scan_memory,
        )
        .await?;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|error| memory.error(error))?;
            let input_memory = scan_memory
                .child("bound edge batch")
                .map_err(|error| memory.error(error))?;
            input_memory
                .hold(&batch)
                .map_err(|error| memory.error(error))?;
            let keys = batch
                .column_by_name(key_col)
                .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| {
                    OmniError::manifest(format!("edge batch has no Utf8 '{key_col}'"))
                })?;
            let opposites = batch
                .column_by_name(opposite_col)
                .and_then(|column| column.as_any().downcast_ref::<StringArray>())
                .ok_or_else(|| {
                    OmniError::manifest(format!("edge batch has no Utf8 '{opposite_col}'"))
                })?;
            let indices = attach_columns
                .iter()
                .map(|name| batch.schema().index_of(name))
                .collect::<std::result::Result<Vec<_>, _>>()
                .map_err(OmniError::arrow_internal)?;
            let persisted = batch.project(&indices).map_err(OmniError::arrow_internal)?;
            let type_values: Option<ArrayRef> = if schema.index_of(EDGE_TYPE_COLUMN).is_ok() {
                input_memory
                    .string(edge_type.len().saturating_mul(batch.num_rows()))
                    .map_err(|error| memory.error(error))?;
                input_memory
                    .entries::<i32>(batch.num_rows().saturating_add(1))
                    .map_err(|error| memory.error(error))?;
                Some(Arc::new(StringArray::from_iter_values(
                    std::iter::repeat_n(edge_type.as_str(), batch.num_rows()),
                )))
            } else {
                None
            };
            let columns = schema.fields()[2..]
                .iter()
                .map(|field| {
                    if field.name() == EDGE_TYPE_COLUMN {
                        Ok(Arc::clone(
                            type_values
                                .as_ref()
                                .expect("type field requests synthesized values"),
                        ))
                    } else {
                        persisted
                            .column_by_name(field.name())
                            .cloned()
                            .ok_or_else(|| {
                                OmniError::manifest_internal(format!(
                                    "bound edge scan has no '{}'",
                                    field.name()
                                ))
                            })
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            let attach = RecordBatch::try_new(
                Arc::new(Schema::new(schema.fields()[2..].to_vec())),
                columns,
            )
            .map_err(OmniError::arrow_internal)?;
            let attach_bytes = memory
                .row_bytes(&attach)
                .map_err(|error| memory.error(error))?;
            let mut source_rows = Vec::new();
            let mut edge_rows = Vec::new();
            let mut chunk_bytes = 0usize;
            let mut chunk_memory = Arc::new(
                memory
                    .child("bound edge pairs")
                    .map_err(|error| memory.error(error))?,
            );
            src_groups
                .probe(keys, &mut probe_hashes, &mut probe_groups)
                .map_err(|error| memory.error(error))?;
            for (row, attached_bytes) in attach_bytes.into_iter().enumerate() {
                memory
                    .charge_traversal(1)
                    .map_err(|error| memory.error(error))?;
                if probe == 1 && keys.value(row) == opposites.value(row) {
                    continue;
                }
                let Some(group) = probe_groups[row] else {
                    continue;
                };
                let group = group as usize;
                let wide_rows =
                    &group_rows[group_starts[group] as usize..group_starts[group + 1] as usize];
                let edge_row = u32::try_from(row).map_err(|_| {
                    OmniError::manifest_internal("edge batch ordinal exceeds UInt32")
                })?;
                let row_bytes = attached_bytes.saturating_add(4);
                for &source_row in wide_rows {
                    memory
                        .charge_traversal(1)
                        .map_err(|error| memory.error(error))?;
                    memory.check().map_err(|error| memory.error(error))?;
                    if !source_rows.is_empty()
                        && (source_rows.len() == row_limit
                            || chunk_bytes.saturating_add(row_bytes) > byte_limit)
                    {
                        let output = bound_edge_pair_batch(
                            &attach,
                            schema,
                            opposite_col,
                            std::mem::take(&mut source_rows),
                            std::mem::take(&mut edge_rows),
                            &chunk_memory,
                        )?;
                        emit(output, chunk_memory).await?;
                        chunk_memory = Arc::new(
                            memory
                                .child("bound edge pairs")
                                .map_err(|error| memory.error(error))?,
                        );
                        chunk_bytes = 0;
                    }
                    chunk_memory
                        .entries::<(u32, u32)>(1)
                        .map_err(|error| memory.error(error))?;
                    source_rows.push(source_row);
                    edge_rows.push(edge_row);
                    chunk_bytes = chunk_bytes.saturating_add(row_bytes);
                }
            }
            if !source_rows.is_empty() {
                let output = bound_edge_pair_batch(
                    &attach,
                    schema,
                    opposite_col,
                    source_rows,
                    edge_rows,
                    &chunk_memory,
                )?;
                emit(output, chunk_memory).await?;
            }
        }
    }
    Ok(())
}

fn bound_edge_pair_batch(
    attach: &RecordBatch,
    schema: &arrow_schema::SchemaRef,
    opposite_col: &str,
    source_rows: Vec<u32>,
    edge_rows: Vec<u32>,
    memory: &WorkMemory,
) -> Result<RecordBatch> {
    let attached = memory
        .take(attach, &UInt32Array::from(edge_rows))
        .map_err(|error| memory.error(error))?;
    let destination = attached.column_by_name(opposite_col).ok_or_else(|| {
        OmniError::manifest_internal(format!("edge attachment has no '{opposite_col}' column"))
    })?;
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(UInt32Array::from(source_rows)),
        Arc::clone(destination),
    ];
    columns.extend(attached.columns().iter().cloned());
    let output =
        RecordBatch::try_new(Arc::clone(schema), columns).map_err(OmniError::arrow_internal)?;
    memory
        .output(&output)
        .map_err(|error| memory.error(error))?;
    Ok(output)
}

/// The CSR-side borrows of one edge type + direction: the adjacency the
/// direction reads (`adj_rev` is the CSC an undirected step adds), the
/// source and destination type dictionaries.
pub(super) struct CsrSource<'g> {
    pub(super) adj: &'g crate::graph_index::CsrIndex,
    pub(super) adj_rev: Option<&'g crate::graph_index::CsrIndex>,
    pub(super) src_idx: &'g crate::graph_index::TypeIndex,
    pub(super) dst_idx: &'g crate::graph_index::TypeIndex,
}

/// Resolve the adjacency and type dictionaries for a built graph index.
pub(super) fn resolve_csr<'g>(
    gi: &'g GraphIndex,
    edge_def: &omnigraph_compiler::catalog::EdgeType,
    edge_type: &str,
    direction: Direction,
) -> Result<CsrSource<'g>> {
    let (src_type_name, dst_type_name) = match direction {
        Direction::Out => (&edge_def.from_type, &edge_def.to_type),
        Direction::In => (&edge_def.to_type, &edge_def.from_type),
        Direction::Both => (&edge_def.from_type, &edge_def.from_type),
    };
    let src_idx = gi
        .type_index(src_type_name)
        .ok_or_else(|| OmniError::manifest(format!("no type index for '{}'", src_type_name)))?;
    let dst_idx = gi
        .type_index(dst_type_name)
        .ok_or_else(|| OmniError::manifest(format!("no type index for '{}'", dst_type_name)))?;
    let adj = match direction {
        Direction::Out | Direction::Both => gi.csr(edge_type),
        Direction::In => gi.csc(edge_type),
    }
    .ok_or_else(|| OmniError::manifest(format!("no adjacency index for edge '{}'", edge_type)))?;
    let adj_rev = match direction {
        Direction::Both => Some(gi.csc(edge_type).ok_or_else(|| {
            OmniError::manifest(format!("no adjacency index for edge '{}'", edge_type))
        })?),
        _ => None,
    };
    Ok(CsrSource {
        adj,
        adj_rev,
        src_idx,
        dst_idx,
    })
}

/// Shared BFS keeps one visited set across member orientations and source kinds.
/// Budgeted indexed hops admit full physical-table rows before endpoint scans.
/// Only legacy Named can switch to CSR.
#[allow(clippy::too_many_arguments)]
pub(super) async fn execute_expand_bfs<F>(
    wide: &RecordBatch,
    graph_index: &GraphIndexHandle,
    catalog: &Catalog,
    step: &ExpandStep,
    start_indexed: Option<IndexedStart>,
    hop_policy: HopPolicy,
    site: &SwitchSite,
    memory: &WorkMemory,
    mut emit: impl FnMut(ExpandedPairs) -> F + Send,
) -> Result<()>
where
    F: std::future::Future<Output = Result<()>> + Send,
{
    let src_var = &step.src;
    let min_hops = step.min_hops;
    let work = memory
        .child("execute_expand_bfs")
        .map_err(|error| memory.error(error))?;
    let memory = &work;
    memory.check().map_err(|error| memory.error(error))?;
    let src_id_col_name = format!("{}.{}", src_var, catalog.system_columns.id);
    let src_ids = wide
        .column_by_name(&src_id_col_name)
        .ok_or_else(|| {
            OmniError::manifest(format!("wide batch missing '{}' column", src_id_col_name))
        })?
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| OmniError::manifest(format!("'{}' column is not Utf8", src_id_col_name)))?
        .clone();

    let same_type = step.src_type == step.dst_type;
    let csr_details = match &step.execution {
        ExpandExecution::Named(named) => {
            let edge = catalog
                .edge_types
                .get(&named.member.edge_type)
                .ok_or_else(|| {
                    OmniError::manifest(format!("unknown edge type '{}'", named.member.edge_type))
                })?;
            Some((edge, &named.member))
        }
        ExpandExecution::Budgeted(_) => None,
    };
    let budgeted = step.budgeted();
    let max = step.max_hops;

    let mut active = match start_indexed {
        Some((datasets, pushdown)) => ActiveExpandSource::Indexed(Box::new(IndexedExpandSource {
            datasets,
            pushdown,
            interner: crate::graph_index::TypeIndex::new(),
            neighbor_map: HashMap::new(),
        })),
        None => {
            let (edge_def, member) = csr_details.ok_or_else(|| {
                OmniError::manifest_internal("budgeted expansion cannot build CSR")
            })?;
            let gi = graph_index.get().await?.ok_or_else(|| {
                OmniError::manifest("graph index required for CSR traversal".to_string())
            })?;
            ActiveExpandSource::Csr(resolve_csr(
                gi,
                edge_def,
                &member.edge_type,
                member.direction,
            )?)
        }
    };

    let n = src_ids.len();
    memory
        .entries::<(Vec<u32>, u64, u32)>(n)
        .map_err(|error| memory.error(error))?;
    let mut frontiers: Vec<Vec<u32>> = Vec::with_capacity(n);
    // One table per set over every source row (`source_node_key`): the nodes
    // a source reached and the destinations it emitted.
    let mut visited: HashSet<u64, ahash::RandomState> = HashSet::default();
    let mut seen_dst: HashSet<u64, ahash::RandomState> = HashSet::default();
    for i in 0..n {
        let seed = match &mut active {
            ActiveExpandSource::Indexed(src) => {
                Some(intern(&mut src.interner, src_ids.value(i), memory)?)
            }
            ActiveExpandSource::Csr(CsrSource { src_idx, .. }) => {
                src_idx.to_dense(src_ids.value(i))
            }
        };
        if same_type {
            if let Some(s) = seed {
                visited.insert(source_node_key(i, s));
            }
        }
        frontiers.push(seed.map(|s| vec![s]).unwrap_or_default());
    }

    memory.checkpoint().map_err(|error| memory.error(error))?;
    let chunk_rows = memory.batch_rows();
    let mut emission_memory = memory
        .child("expand emissions")
        .map_err(|error| memory.error(error))?;
    let mut frontier_memory = memory
        .child("expand frontier")
        .map_err(|error| memory.error(error))?;
    emission_memory
        .entries::<(u32, u32)>(chunk_rows)
        .map_err(|error| memory.error(error))?;
    let mut emitted_src: Vec<u32> = Vec::with_capacity(chunk_rows);
    let mut emitted_dst: Vec<u32> = Vec::with_capacity(chunk_rows);
    let mut prev_union_len: usize = 0;
    // What one examined neighbour may add: a visited entry, a frontier
    // entry, an emitted-set entry and a pair. A node admits that bound for
    // all its neighbours before its slice is walked and settles to what the
    // walk added once it is done: two pool calls per node, none per edge,
    // and the held charge is the live state.
    let per_neighbour_bytes = WorkMemory::entry_bytes::<u64>()
        .saturating_mul(2)
        .saturating_add(WorkMemory::entry_bytes::<u32>())
        .saturating_add(WorkMemory::entry_bytes::<(u32, u32)>());

    for hop in 1..=max {
        memory.check().map_err(|error| memory.error(error))?;
        let hop_memory = memory
            .child("expand hop")
            .map_err(|error| memory.error(error))?;
        let next_memory = memory
            .child("expand frontier")
            .map_err(|error| memory.error(error))?;
        let frontier_count: usize = frontiers.iter().map(Vec::len).sum();
        hop_memory
            .entries::<u32>(frontier_count * 2)
            .map_err(|error| memory.error(error))?;
        let mut union_dense: Vec<u32> = Vec::new();
        {
            let mut seen: HashSet<u32> = HashSet::new();
            for f in &frontiers {
                for &node in f {
                    if seen.insert(node) {
                        union_dense.push(node);
                    }
                }
            }
        }
        if union_dense.is_empty() {
            break;
        }

        if hop > 1 && matches!(active, ActiveExpandSource::Indexed(_)) {
            let switch = match &hop_policy {
                HopPolicy::Off => false,
                HopPolicy::Full(inputs) => {
                    let (observed_frontier, prev_frontier) =
                        (union_dense.len() as u64, prev_union_len as u64);
                    let remaining_hops = max - hop + 1;
                    let csr_ready = graph_index.is_built();
                    let switched = should_switch_to_csr(
                        observed_frontier,
                        prev_frontier,
                        remaining_hops,
                        csr_ready,
                        inputs,
                    );
                    site.chose(RunChoice::ExpandHop {
                        hop,
                        observed_frontier,
                        prev_frontier,
                        remaining_hops,
                        csr_ready,
                        switched,
                    });
                    switched
                }
            };
            if switch {
                let (edge_def, member) = csr_details.ok_or_else(|| {
                    OmniError::manifest_internal("budgeted expansion cannot switch to CSR")
                })?;
                crate::instrumentation::record_traversal_mid_switch();
                crate::instrumentation::record_expand_path(false);
                memory.metric("expand_csr", 1);
                site.took(Switch::Csr);
                let gi = graph_index.get().await?.ok_or_else(|| {
                    OmniError::manifest("graph index required for CSR traversal".to_string())
                })?;
                // The pending chunk's destinations are dense ids of the
                // interner: they leave now, as strings, before the
                // dictionaries change. A `Utf8` column has no id space.
                if !emitted_src.is_empty() {
                    let ActiveExpandSource::Indexed(src) = &active else {
                        unreachable!("switch only fires while the Indexed source is active");
                    };
                    let pairs = take_pending_pairs(
                        &mut emitted_src,
                        &mut emitted_dst,
                        &mut emission_memory,
                        src.interner.ids(),
                        memory,
                        chunk_rows,
                    )?;
                    emit(pairs).await?;
                }
                let csr_source = ActiveExpandSource::Csr(resolve_csr(
                    gi,
                    edge_def,
                    &member.edge_type,
                    member.direction,
                )?);
                let old = std::mem::replace(&mut active, csr_source);
                let ActiveExpandSource::Indexed(old_src) = old else {
                    unreachable!("switch only fires while the Indexed source is active");
                };
                let interner = old_src.interner;
                let ActiveExpandSource::Csr(CsrSource {
                    src_idx, dst_idx, ..
                }) = &active
                else {
                    unreachable!("active source was just replaced with Csr");
                };
                hop_memory
                    .entries::<u64>(
                        frontiers.iter().map(Vec::len).sum::<usize>()
                            + visited.len()
                            + seen_dst.len(),
                    )
                    .map_err(|error| memory.error(error))?;
                let translate_set = |set: &HashSet<u64, ahash::RandomState>,
                                     idx: &crate::graph_index::TypeIndex|
                 -> HashSet<u64, ahash::RandomState> {
                    set.iter()
                        .filter_map(|&key| {
                            let (source, dense) = ((key >> 32) as usize, key as u32);
                            interner
                                .to_id(dense)
                                .and_then(|id| idx.to_dense(id))
                                .map(|dense| source_node_key(source, dense))
                        })
                        .collect()
                };
                for frontier in frontiers.iter_mut() {
                    *frontier = frontier
                        .iter()
                        .filter_map(|&d| interner.to_id(d).and_then(|id| src_idx.to_dense(id)))
                        .collect();
                }
                visited = translate_set(&visited, src_idx);
                seen_dst = translate_set(&seen_dst, dst_idx);
                tracing::debug!(
                    target: "omnigraph::traverse",
                    edge = %member.edge_type,
                    hop,
                    frontier = union_dense.len(),
                    mode = "csr",
                    reason = "frontier outgrew the indexed path",
                    "expand mode switched mid-traversal",
                );
            }
        }
        prev_union_len = union_dense.len();

        if let ActiveExpandSource::Indexed(src) = &mut active {
            src.neighbor_map = HashMap::new();
            hop_memory
                .entries::<String>(union_dense.len())
                .map_err(|error| memory.error(error))?;
            for &u in &union_dense {
                hop_memory
                    .string(src.interner.to_id(u).map_or(0, str::len))
                    .map_err(|error| memory.error(error))?;
            }
            let union_keys: Vec<String> = union_dense
                .iter()
                .map(|&u| {
                    src.interner
                        .to_id(u)
                        .expect("interned frontier id must resolve")
                        .to_string()
                })
                .collect();
            let probes: Vec<_> = src
                .datasets
                .iter()
                .flat_map(|(dataset, probes)| {
                    probes
                        .iter()
                        .map(move |&orientation| (dataset, orientation))
                })
                .collect();
            scan_neighbor_probes(
                probes,
                &union_keys,
                src.pushdown,
                &mut src.interner,
                &mut src.neighbor_map,
                &hop_memory,
                memory,
            )
            .await?;
        }

        for (i, frontier) in frontiers.iter_mut().enumerate() {
            let cur = std::mem::take(frontier);
            let mut next: Vec<u32> = Vec::new();
            for &node in &cur {
                let (fwd, rev): (&[u32], &[u32]) = match &active {
                    ActiveExpandSource::Indexed(src) => (
                        src.neighbor_map
                            .get(&node)
                            .map(Vec::as_slice)
                            .unwrap_or(&[]),
                        &[],
                    ),
                    ActiveExpandSource::Csr(CsrSource { adj, adj_rev, .. }) => (
                        adj.neighbors(node),
                        adj_rev.map(|a| a.neighbors(node)).unwrap_or(&[]),
                    ),
                };
                let ids: &[String] = match &active {
                    ActiveExpandSource::Indexed(src) => src.interner.ids(),
                    ActiveExpandSource::Csr(CsrSource { dst_idx, .. }) => dst_idx.ids(),
                };
                // Admit what this node's neighbours can add before the walk.
                let before = memory.charged();
                memory
                    .grow((fwd.len() + rev.len()).saturating_mul(per_neighbour_bytes))
                    .map_err(|error| memory.error(error))?;
                let mut added = 0usize;
                for &neighbor in fwd.iter().chain(rev) {
                    if budgeted {
                        memory
                            .charge_traversal(1)
                            .map_err(|error| memory.error(error))?;
                    }
                    let is_self = same_type && hop == 1 && neighbor == node;
                    if !is_self && same_type {
                        if !visited.insert(source_node_key(i, neighbor)) {
                            continue;
                        }
                        added = added.saturating_add(WorkMemory::entry_bytes::<u64>());
                    }
                    if !is_self {
                        next.push(neighbor);
                        added = added.saturating_add(WorkMemory::entry_bytes::<u32>());
                    }
                    if hop >= min_hops
                        && (neighbor as usize) < ids.len()
                        && seen_dst.insert(source_node_key(i, neighbor))
                    {
                        added = added.saturating_add(
                            WorkMemory::entry_bytes::<u64>()
                                .saturating_add(WorkMemory::entry_bytes::<(u32, u32)>()),
                        );
                        emitted_src.push(i as u32);
                        emitted_dst.push(neighbor);
                        if emitted_src.len() >= chunk_rows {
                            let pairs = take_pending_pairs(
                                &mut emitted_src,
                                &mut emitted_dst,
                                &mut emission_memory,
                                ids,
                                memory,
                                chunk_rows,
                            )?;
                            emit(pairs).await?;
                        }
                    }
                }
                memory.shrink_to(before.saturating_add(added));
                memory.check().map_err(|error| memory.error(error))?;
            }
            *frontier = next;
        }
        drop(std::mem::replace(&mut frontier_memory, next_memory));
        if let ActiveExpandSource::Indexed(src) = &mut active {
            src.neighbor_map = HashMap::new();
        }
    }
    let destination = if emitted_src.is_empty() {
        None
    } else {
        let ids: &[String] = match &active {
            ActiveExpandSource::Indexed(src) => src.interner.ids(),
            ActiveExpandSource::Csr(CsrSource { dst_idx, .. }) => dst_idx.ids(),
        };
        Some(destination_column(&emitted_dst, ids, &emission_memory)?)
    };
    drop(active);
    drop(frontiers);
    drop(visited);
    drop(seen_dst);
    drop(frontier_memory);
    memory.release_work();

    let Some(destination) = destination else {
        return Ok(());
    };
    memory.metric("expand_pairs", emitted_src.len());
    emit(ExpandedPairs {
        source_rows: emitted_src,
        destination,
        _memory: emission_memory,
    })
    .await
}

/// The bulk mask of a row-count block over one edge (`Lowering::bulk_row_count`
/// picks the shape): the CSR degree per outer row, or only its existence when
/// the predicate asks no more.
pub(super) fn bulk_anti_join_mask(
    wide: &RecordBatch,
    edge_type: &str,
    direction: Direction,
    graph_index: Option<&GraphIndex>,
    catalog: &Catalog,
    outer_var: &str,
    row_count: &RowCountPredicate,
    memory: &WorkMemory,
) -> Result<Option<BooleanArray>> {
    let existence_only = row_count.existence_only();
    let prepared = (|| {
        let gi = graph_index?;
        let edge_def = catalog.edge_types.get(edge_type)?;

        let src_type_name = match direction {
            Direction::Out | Direction::Both => &edge_def.from_type,
            Direction::In => &edge_def.to_type,
        };
        let adj = match direction {
            Direction::Out | Direction::Both => gi.csr(edge_type),
            Direction::In => gi.csc(edge_type),
        }?;
        let adj_rev = match direction {
            Direction::Both => Some(gi.csc(edge_type)?),
            _ => None,
        };
        let type_idx = gi.type_index(src_type_name)?;

        let id_col_name = format!("{}.{}", outer_var, catalog.system_columns.id);
        let outer_ids = wide
            .column_by_name(&id_col_name)?
            .as_any()
            .downcast_ref::<StringArray>()?;

        Some((adj, adj_rev, type_idx, outer_ids))
    })();
    let Some((adj, adj_rev, type_idx, outer_ids)) = prepared else {
        return Ok(None);
    };
    memory
        .entries::<u64>(outer_ids.len())
        .map_err(|error| memory.error(error))?;
    let mut counts = Vec::with_capacity(outer_ids.len());
    let mut targets = Vec::new();
    for i in 0..outer_ids.len() {
        memory.check().map_err(|error| memory.error(error))?;
        let matches = match type_idx.to_dense(outer_ids.value(i)) {
            Some(dense) if existence_only => u64::from(
                adj.has_neighbors(dense)
                    || adj_rev.map(|a| a.has_neighbors(dense)).unwrap_or(false),
            ),
            Some(dense) => {
                targets.clear();
                targets.extend_from_slice(adj.neighbors(dense));
                targets.sort_unstable();
                targets.dedup();
                targets.len() as u64
            }
            None => 0,
        };
        counts.push(matches);
    }
    memory
        .entries::<(i64, bool)>(counts.len())
        .map_err(|error| memory.error(error))?;
    Ok(Some(row_count.holds_all(&counts)?))
}

/// Where the shared BFS core reads each hop's neighbors from. The two sources
/// are the same two execution strategies the dispatcher chooses between; the
/// core can swap Indexed → Csr BETWEEN hops (issue #533), carrying its BFS
/// state across the swap instead of restarting.
///
/// Id spaces differ per source: Indexed owns a per-traversal interner (both
/// endpoint types in ONE dense space, which is sound because
/// `validate_expand_structure` refuses a cross-type expand a second hop), Csr
/// borrows the graph index's per-type dictionaries.
/// A swap therefore translates all live state through the id strings once.
pub(super) enum ActiveExpandSource<'g> {
    Indexed(Box<IndexedExpandSource>),
    Csr(CsrSource<'g>),
}

/// An indexed walk's edge datasets with their probes, and the pushdown
/// verdict the start decision reached (`None`: each scan probes).
pub(super) type IndexedStart = (Vec<(Dataset, Vec<EndpointColumns>)>, Option<bool>);

pub(super) struct IndexedExpandSource {
    pub(super) datasets: Vec<(Dataset, Vec<EndpointColumns>)>,
    /// The known coverage verdict for the pushed key list, when the start
    /// decision judged it; `None` lets each scan probe.
    pub(super) pushdown: Option<bool>,
    pub(super) interner: crate::graph_index::TypeIndex,
    /// This hop's dense key -> dense neighbors (scan order; duplicates
    /// preserved, like CSR multi-edges). Rebuilt per hop.
    pub(super) neighbor_map: HashMap<u32, Vec<u32>>,
}

/// Per-hop re-decision policy for a traversal that started on the indexed
/// path. `Off` preserves a pinned mode; `Full` re-runs the recorded cost
/// comparison with observed growth. Uncosted plans start on CSR.
pub(super) enum HopPolicy {
    Off,
    Full(ExpandCostInputs),
}

/// One `key IN (keys)` scan per probe, every row's endpoints interned into
/// `interner` and the opposite appended to `neighbor_map[key]` in scan order
/// (probe 0's rows, then probe 1's; parallel edges kept, like the CSR).
///
/// Each batch is consumed as it streams and held, under its own charge, only
/// while its rows are interned (issue #1459). A BTREE-answered probe yields
/// one batch per contiguous row range, each slicing a Lance decode buffer the
/// pool charges by capacity, so holding the probe whole cost its batch count
/// times that capacity rather than its rows.
#[allow(clippy::too_many_arguments)]
pub(super) async fn scan_neighbor_map(
    edge_ds: &Dataset,
    probes: &[EndpointColumns],
    keys: &[String],
    pushdown: Option<bool>,
    interner: &mut crate::graph_index::TypeIndex,
    neighbor_map: &mut HashMap<u32, Vec<u32>>,
    hop_memory: &WorkMemory,
    memory: &WorkMemory,
) -> Result<()> {
    let probes: Vec<_> = probes
        .iter()
        .map(|&orientation| (edge_ds, orientation))
        .collect();
    scan_neighbor_probes(
        probes,
        keys,
        pushdown,
        interner,
        neighbor_map,
        hop_memory,
        memory,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn scan_neighbor_probes(
    probes: Vec<(&Dataset, EndpointColumns)>,
    keys: &[String],
    pushdown: Option<bool>,
    interner: &mut crate::graph_index::TypeIndex,
    neighbor_map: &mut HashMap<u32, Vec<u32>>,
    hop_memory: &WorkMemory,
    memory: &WorkMemory,
) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let futs: Vec<_> = probes
        .into_iter()
        .map(|(edge_ds, orientation)| async move {
            let EndpointColumns {
                key: key_col,
                opposite: opp_col,
            } = orientation;
            let probe_memory = hop_memory
                .child("expand probe")
                .map_err(|error| memory.error(error))?;
            let mut local_interner = crate::graph_index::TypeIndex::new();
            let mut local_edges: Vec<(u32, u32)> = Vec::new();
            let mut stream =
                scan_edges_stream(edge_ds, orientation, &[], keys, pushdown, hop_memory).await?;
            while let Some(batch) = stream.next().await {
                let batch = batch.map_err(|error| memory.error(error))?;
                let batch_memory = probe_memory
                    .child("expand probe batch")
                    .map_err(|error| memory.error(error))?;
                batch_memory
                    .hold(&batch)
                    .map_err(|error| memory.error(error))?;
                let keys = utf8_column(&batch, key_col)?;
                let opposites = utf8_column(&batch, opp_col)?;
                probe_memory
                    .entries::<(u32, u32)>(batch.num_rows())
                    .map_err(|error| memory.error(error))?;
                for r in 0..batch.num_rows() {
                    let k = intern(&mut local_interner, keys.value(r), &probe_memory)?;
                    let o = intern(&mut local_interner, opposites.value(r), &probe_memory)?;
                    local_edges.push((k, o));
                }
            }
            Ok::<_, OmniError>((local_interner, local_edges, probe_memory))
        })
        .collect();
    let results = futures::stream::iter(futs)
        .buffered(8)
        .try_collect::<Vec<_>>()
        .await?;

    for (local_interner, local_edges, probe_memory) in results {
        let mut id_map = Vec::with_capacity(local_interner.len());
        for id in local_interner.ids() {
            id_map.push(intern(interner, id, memory)?);
        }
        hop_memory
            .entries::<(u32, Vec<u32>, u32)>(local_edges.len())
            .map_err(|error| memory.error(error))?;
        for (lk, lo) in local_edges {
            let k = id_map[lk as usize];
            let o = id_map[lo as usize];
            neighbor_map.entry(k).or_default().push(o);
        }
        drop(probe_memory);
    }
    Ok(())
}

fn utf8_column<'b>(batch: &'b RecordBatch, name: &str) -> Result<&'b StringArray> {
    batch
        .column_by_name(name)
        .ok_or_else(|| OmniError::manifest(format!("edge batch missing '{}'", name)))?
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| OmniError::manifest(format!("edge '{}' is not Utf8", name)))
}

pub(super) fn intern(
    index: &mut crate::graph_index::TypeIndex,
    value: &str,
    memory: &WorkMemory,
) -> Result<u32> {
    if let Some(id) = index.to_dense(value) {
        return Ok(id);
    }
    memory
        .entries::<(String, u32)>(2)
        .map_err(|error| memory.error(error))?;
    memory
        .string(value.len().saturating_mul(2))
        .map_err(|error| memory.error(error))?;
    Ok(index.get_or_insert(value))
}

/// The backend has no selective pre-page admission hook. Reserve the
/// captured dataset's trusted physical rows before each indexed probe.
fn physical_scan_rows<E: std::fmt::Display>(
    rows: impl IntoIterator<Item = std::result::Result<usize, E>>,
) -> Result<u64> {
    rows.into_iter().try_fold(0u64, |total, rows| {
        let rows = rows.map_err(|error| {
            OmniError::manifest(format!(
                "cannot bound traversal scan: physical fragment metadata unavailable: {error}"
            ))
        })?;
        let rows = u64::try_from(rows).map_err(|_| {
            OmniError::manifest("cannot bound traversal scan: physical row count exceeds UInt64")
        })?;
        total.checked_add(rows).ok_or_else(|| {
            OmniError::manifest("cannot bound traversal scan: physical row count sum overflow")
        })
    })
}

/// The longest key list an unindexed edge scan still pushes into Lance; see
/// the pushdown rule in `scan_edges_stream`. The indexed expand path's
/// frontier ceiling (`OMNIGRAPH_EXPAND_INDEXED_MAX_FRONTIER`, 1,024 by
/// default) is this size: a frontier the plan sends to per-hop scans stays
/// pushed, a bound edge over a larger source set is sieved.
const PUSHDOWN_KEYS_MAX: usize = 1024;

async fn scan_edges_stream(
    ds: &Dataset,
    orientation: EndpointColumns,
    extras: &[&str],
    keys: &[String],
    pushdown: Option<bool>,
    memory: &WorkMemory,
) -> Result<SendableRecordBatchStream> {
    if memory.traversal_limited() {
        let rows = physical_scan_rows(
            ds.get_fragments()
                .iter()
                .map(|fragment| fragment.fast_physical_rows()),
        )?;
        memory
            .charge_traversal(rows)
            .map_err(|error| memory.error(error))?;
    }
    memory
        .entries::<datafusion::prelude::Expr>(keys.len())
        .map_err(|error| memory.error(error))?;
    memory
        .string(keys.iter().map(String::len).sum())
        .map_err(|error| memory.error(error))?;
    let EndpointColumns {
        key: key_col,
        opposite: opposite_col,
    } = orientation;
    let mut projection = vec![key_col, opposite_col];
    projection.extend(
        extras
            .iter()
            .copied()
            .filter(|column| *column != key_col && *column != opposite_col),
    );
    // A `key IN (keys)` filter reaches Lance where a BTREE on the key column
    // turns it into index lookups, and where the list is small: Lance 13
    // clones a pushed list for every fragment it reads (`filtered_read.rs`
    // clones `full_filter` per fragment; the physical expression is built
    // once per distinct expression), but a pushed filter also lets it read
    // a fragment's other columns only for the rows the key column admits,
    // one read fewer per fragment no key is in. Up to `PUSHDOWN_KEYS_MAX`
    // keys the per-fragment clone is cheaper than that read; past it the
    // engine sieves the batches itself through one set of the keys.
    let pushdown = match pushdown {
        Some(true) => true,
        _ if keys.len() <= PUSHDOWN_KEYS_MAX => true,
        Some(false) => false,
        None => matches!(
            omnigraph_core::dataset_index::key_column_index_coverage(ds, key_col).await,
            Ok(omnigraph_core::dataset_index::IndexCoverage::Indexed)
        ),
    };
    let filter = pushdown.then(|| id_in_list_expr(keys, key_col));
    let plan = crate::table_store::TableStore::scan_plan_with(
        ds,
        Some(&projection),
        None,
        false,
        |scanner| {
            if let Some(filter) = filter {
                scanner.filter_expr(filter);
            }
            scanner.batch_size(memory.batch_rows());
            scanner.batch_size_bytes(memory.batch_bytes() as u64);
            Ok(())
        },
    )
    .await?;
    let (_, stream) = memory.stream(plan).map_err(|error| memory.error(error))?;
    if pushdown {
        return Ok(stream);
    }
    let wanted: hashbrown::HashSet<String> = keys.iter().cloned().collect();
    let schema = stream.schema();
    let key_col = key_col.to_string();
    let sieved = stream.map(move |batch| {
        let batch = batch?;
        let keys = batch
            .column_by_name(&key_col)
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .ok_or_else(|| {
                datafusion::common::DataFusionError::Internal(format!(
                    "edge batch has no Utf8 '{key_col}'"
                ))
            })?;
        let mask = arrow_array::BooleanArray::from_iter(
            keys.iter()
                .map(|key| Some(key.is_some_and(|key| wanted.contains(key)))),
        );
        Ok(arrow_select::filter::filter_record_batch(&batch, &mask)?)
    });
    Ok(Box::pin(
        datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, sieved),
    ))
}

#[cfg(test)]
mod traversal_scan_admission_tests {
    use super::physical_scan_rows;

    #[test]
    fn trusted_physical_rows_are_summed_without_a_scan_issue_659() {
        assert_eq!(physical_scan_rows([Ok::<_, &str>(3), Ok(7)]).unwrap(), 10);
        assert_eq!(
            physical_scan_rows(std::iter::empty::<Result<usize, &str>>()).unwrap(),
            0
        );
    }

    #[test]
    fn missing_fragment_metadata_keeps_the_backend_cause_issue_659() {
        let error = physical_scan_rows([Ok(3), Err("writer version is absent")]).unwrap_err();
        assert!(
            matches!(&error, crate::error::OmniError::Manifest(error) if error.kind == crate::error::ManifestErrorKind::BadRequest)
        );
        let text = error.to_string();
        assert!(
            text.contains("physical fragment metadata unavailable"),
            "{text}"
        );
        assert!(text.contains("writer version is absent"), "{text}");
        assert!(!text.contains("sum overflow"), "{text}");
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn physical_row_sum_overflow_has_a_distinct_refusal_issue_659() {
        let error = physical_scan_rows([Ok::<_, &str>(usize::MAX), Ok(1)]).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("physical row count sum overflow")
        );
    }
}

#[cfg(test)]
mod coverage_tests {
    use super::*;
    use omnigraph_planner::{CoverageProvenance, IndexCoverage};

    /// GQT cannot detect a cached metadata probe; an unpolled future proves its absence.
    #[tokio::test]
    async fn pinned_facts_never_poll_the_runtime_probe() {
        for coverage in [IndexCoverage::Indexed, IndexCoverage::Degraded] {
            let inputs = ExpandCostInputs {
                frontier_rows: 1,
                edge_count: 10,
                src_node_count: 10,
                effective_max_hops: 2,
                max_hops_cap: 10,
                max_frontier_cap: 100,
                coverage,
                coverage_provenance: CoverageProvenance::PinnedIndexFacts,
                csr_cached: false,
                probe_factor: 1.0,
            };
            assert!(
                ModeOrigin::Costed(inputs)
                    .runtime_coverage(async {
                        panic!("pinned index facts must not trigger a runtime metadata probe")
                    })
                    .await
                    .is_none()
            );
            for origin in [ModeOrigin::Pinned, ModeOrigin::Uncosted] {
                let probe = origin
                    .runtime_coverage(async { Ok(crate::table_store::IndexCoverage::Indexed) })
                    .await;
                assert!(matches!(
                    probe,
                    Some(Ok(crate::table_store::IndexCoverage::Indexed))
                ));
            }
        }
    }
}
