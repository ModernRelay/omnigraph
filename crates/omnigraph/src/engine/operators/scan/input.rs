//! Destination scans constrained by batches of graph identities: the per-slice
//! id lookup of a dependent `ScanExec`, and the fallback branch of
//! `HashJoinExec`.

use std::collections::{HashMap, HashSet};

use super::*;
use crate::engine::operators::LookupSpec;
use crate::engine::operators::memory::WorkMemory;
use crate::engine::operators::shape::{BatchSender, Flow, Streamed};
use crate::engine::scan::{
    ScanColumns, SearchColumns, add_null_blob_columns, conjoin_fts_queries, hconcat_batches,
    id_in_list_expr, ir_expr_to_df_expr,
};
use crate::engine::search::{ScanFilters, SearchFilter, is_search_filter};
use crate::error::OmniError;
use arrow_array::{Array, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{Schema, SchemaRef};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::SendableRecordBatchStream;
use futures::future::BoxFuture;

impl ScanExec {
    /// The schema a dependent scan declares: the input's fields without the
    /// destination id, then the prefixed destination fields. Both access
    /// paths produce exactly this.
    pub(in crate::engine) fn input_schema(
        input: &Schema,
        type_name: &str,
        binding: &str,
        projection: Option<&NeededColumns>,
        catalog: &Catalog,
    ) -> Result<SchemaRef> {
        let node_type = catalog.node_types.get(type_name).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "destination scan names unknown type '{type_name}'"
            ))
        })?;
        let columns = ScanColumns::new(node_type, SearchColumns::default(), projection);
        let mut destination = columns.empty_batch(node_type);
        if columns.has_blobs {
            destination = add_null_blob_columns(&destination, node_type)?;
        }
        let id = format!("{binding}.{}", catalog.system_columns.id);
        input
            .index_of(&id)
            .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
        let destination = prefix_batch(&destination, binding)?;
        let fields = input
            .fields()
            .iter()
            .filter(|field| field.name() != &id)
            .cloned()
            .chain(destination.schema().fields().iter().cloned())
            .collect::<Vec<_>>();
        Ok(Arc::new(Schema::new(fields)))
    }

    pub(super) fn execute_input(
        &self,
        input: &Arc<dyn ExecutionPlan>,
        ctx: Arc<TaskContext>,
        shape: &Streaming,
    ) -> DfResult<SendableRecordBatchStream> {
        let memory = work(Arc::clone(&ctx), "ScanExec", &self.metrics)?;
        let lookup = Lookup::new(
            Arc::new(LookupSpec {
                type_name: self.type_name.clone(),
                binding: self.binding.clone(),
                filters: Arc::clone(&self.filters),
                projection: self.projection.clone(),
                params: Arc::clone(&self.params),
                snapshot: self.snapshot.clone(),
                catalog: Arc::clone(&self.catalog),
            }),
            self.schema(),
        );
        let input = Arc::clone(input);
        Ok(shape.produce(memory, &self.metrics, move || input.execute(0, ctx), lookup))
    }
}

/// The per-batch body of a dependent scan, and of a hash join after its
/// build fell back: each input batch resolved to destination rows one slice
/// of at most 256 rows at a time, each slice one Lance read
/// `id IN (slice ids)` with the pushed filters, sent in `declared`'s shape.
pub(in crate::engine::operators) struct Lookup {
    pub(in crate::engine::operators) spec: Arc<LookupSpec>,
    pub(in crate::engine::operators) declared: SchemaRef,
    dataset: tokio::sync::OnceCell<lance::Dataset>,
}

impl Lookup {
    pub(in crate::engine::operators) fn new(spec: Arc<LookupSpec>, declared: SchemaRef) -> Self {
        Self {
            spec,
            declared,
            dataset: tokio::sync::OnceCell::new(),
        }
    }

    pub(in crate::engine::operators) async fn resolve(
        &self,
        batch: RecordBatch,
        memory: &Arc<WorkMemory>,
        sender: &BatchSender,
    ) -> DfResult<()> {
        let held = memory.child("scan candidate input")?;
        held.hold(&batch)?;
        let rows = memory.ctx.session_config().batch_size().clamp(1, 256);
        for offset in (0..batch.num_rows()).step_by(rows) {
            let work = Arc::new(memory.child("destination scan batch")?);
            let candidates = batch.slice(offset, rows.min(batch.num_rows() - offset));
            let output = read_candidates(
                &candidates,
                &self.spec.type_name,
                &self.spec.binding,
                &self.spec.filters,
                self.spec.projection.as_ref(),
                &self.spec.params,
                &self.spec.snapshot,
                &self.spec.catalog,
                Some(&self.dataset),
                &work,
            )
            .await
            .map_err(external)?;
            let output = conform(output, &self.declared).map_err(external)?;
            sender.send_bounded(output, work).await?;
        }
        Ok(())
    }
}

impl Streamed for Lookup {
    fn batch<'a>(
        &'a mut self,
        batch: RecordBatch,
        memory: &'a Arc<WorkMemory>,
        sender: &'a BatchSender,
    ) -> BoxFuture<'a, DfResult<Flow>> {
        Box::pin(async move {
            memory.metric("input_rows", batch.num_rows());
            self.resolve(batch, memory, sender).await?;
            Ok(Flow::Continue)
        })
    }
}

/// The rows of `spec`'s type whose ids are `ids` (distinct), in `declared`'s
/// shape: one id read under `spec`'s pushed filters and projection, the kept
/// side of an `AntiJoin` that took its `id_lookup` fallback.
pub(in crate::engine::operators) async fn lookup_rows(
    spec: &LookupSpec,
    ids: &[String],
    declared: &SchemaRef,
    memory: &WorkMemory,
) -> Result<RecordBatch> {
    let rows = hydrate_nodes(
        &spec.snapshot,
        &spec.catalog,
        &spec.type_name,
        ids,
        &spec.filters,
        spec.projection.as_ref(),
        &spec.params,
        None,
        memory,
    )
    .await?;
    memory.hold(&rows).map_err(|error| memory.error(error))?;
    conform(prefix_batch(&rows, &spec.binding)?, declared)
}

#[allow(clippy::too_many_arguments)]
async fn read_candidates(
    candidates: &RecordBatch,
    type_name: &str,
    binding: &str,
    filters: &ScanFilters,
    projection: Option<&NeededColumns>,
    params: &ParamMap,
    snapshot: &Snapshot,
    catalog: &Catalog,
    cached_ds: Option<&tokio::sync::OnceCell<lance::Dataset>>,
    memory: &WorkMemory,
) -> Result<RecordBatch> {
    let id_name = format!("{binding}.{}", catalog.system_columns.id);
    let id_index = candidates
        .schema()
        .index_of(&id_name)
        .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
    let ids = candidates
        .column(id_index)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            OmniError::manifest_internal("scan candidate IDs must be Utf8".to_string())
        })?;
    memory
        .entries::<(&str, String)>(ids.len())
        .map_err(|error| memory.error(error))?;
    memory
        .string(ids.iter().flatten().map(str::len).sum())
        .map_err(|error| memory.error(error))?;
    let mut seen = HashSet::with_capacity(ids.len());
    let unique = ids
        .iter()
        .flatten()
        .filter(|id| seen.insert(*id))
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let destination = hydrate_nodes(
        snapshot, catalog, type_name, &unique, filters, projection, params, cached_ds, memory,
    )
    .await?;
    memory
        .hold(&destination)
        .map_err(|error| memory.error(error))?;
    let destination_ids = destination
        .column_by_name(catalog.system_columns.id)
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| {
            OmniError::manifest_internal("destination scan must return Utf8 IDs".to_string())
        })?;
    memory
        .entries::<(&str, u32)>(destination_ids.len())
        .map_err(|error| memory.error(error))?;
    let mut row_by_id = HashMap::with_capacity(destination_ids.len());
    for (row, id) in destination_ids.iter().enumerate() {
        if let Some(id) = id {
            let row = u32::try_from(row).map_err(|_| {
                OmniError::manifest_internal("destination scan exceeds row index range".to_string())
            })?;
            row_by_id.insert(id, row);
        }
    }
    memory
        .entries::<u32>(ids.len().saturating_mul(2))
        .map_err(|error| memory.error(error))?;
    let mut input_rows = Vec::with_capacity(ids.len());
    let mut output_rows = Vec::with_capacity(ids.len());
    for (row, id) in ids.iter().enumerate() {
        if let Some(destination_row) = id.and_then(|id| row_by_id.get(id)) {
            input_rows.push(u32::try_from(row).map_err(|_| {
                OmniError::manifest_internal("candidate batch exceeds row index range".to_string())
            })?);
            output_rows.push(*destination_row);
        }
    }
    let input_columns = (0..candidates.num_columns())
        .filter(|index| *index != id_index)
        .collect::<Vec<_>>();
    let input = candidates
        .project(&input_columns)
        .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
    let input = memory
        .take(&input, &UInt32Array::from(input_rows))
        .map_err(|error| memory.error(error))?;
    let destination = memory
        .take(&destination, &UInt32Array::from(output_rows))
        .map_err(|error| memory.error(error))?;
    hconcat_batches(&input, &prefix_batch(&destination, binding)?)
}

async fn open_and_check_node_dataset(
    snapshot: &Snapshot,
    catalog: &Catalog,
    node_type: &omnigraph_compiler::catalog::NodeType,
    table_key: &str,
    columns: &ScanColumns<'_>,
    dst_filters: &[IRExpr],
) -> Result<lance::Dataset> {
    let ds = snapshot.open_lance_dataset(table_key).await?;
    let contract_covers = snapshot.contract_covers(table_key);
    crate::engine::typed_value::check_stored_schema(
        &ds,
        &node_type.arrow_schema,
        table_key,
        contract_covers,
        columns
            .stored_columns()
            .into_iter()
            .chain([catalog.system_columns.id]),
    )?;
    crate::engine::typed_value::check_scan_leaves(
        &ds,
        &node_type.arrow_schema,
        table_key,
        contract_covers,
        dst_filters,
    )?;
    Ok(ds)
}

#[allow(clippy::too_many_arguments)]
async fn hydrate_nodes(
    snapshot: &Snapshot,
    catalog: &Catalog,
    type_name: &str,
    ids: &[String],
    filters: &ScanFilters,
    projection: Option<&NeededColumns>,
    params: &ParamMap,
    cached_ds: Option<&tokio::sync::OnceCell<lance::Dataset>>,
    memory: &WorkMemory,
) -> Result<RecordBatch> {
    let work = memory
        .child("hydrate_nodes")
        .map_err(|error| memory.error(error))?;
    let memory = &work;
    memory.check().map_err(|error| memory.error(error))?;
    let node_type = catalog
        .node_types
        .get(type_name)
        .ok_or_else(|| OmniError::manifest(format!("unknown node type '{}'", type_name)))?;

    let columns = ScanColumns::new(node_type, SearchColumns::default(), projection);
    if ids.is_empty() {
        let empty = columns.empty_batch(node_type);
        return if columns.has_blobs {
            add_null_blob_columns(&empty, node_type)
        } else {
            Ok(empty)
        };
    }

    let dst_filters = filters.expressions();
    let table_key = format!("node:{}", type_name);
    let owned_ds;
    let ds = match cached_ds {
        Some(cell) => {
            cell.get_or_try_init(|| {
                open_and_check_node_dataset(
                    snapshot,
                    catalog,
                    node_type,
                    &table_key,
                    &columns,
                    dst_filters,
                )
            })
            .await?
        }
        None => {
            owned_ds = open_and_check_node_dataset(
                snapshot,
                catalog,
                node_type,
                &table_key,
                &columns,
                dst_filters,
            )
            .await?;
            &owned_ds
        }
    };

    memory
        .entries::<datafusion::prelude::Expr>(ids.len())
        .map_err(|error| memory.error(error))?;
    memory
        .string(ids.iter().map(String::len).sum())
        .map_err(|error| memory.error(error))?;
    let mut filter_expr = id_in_list_expr(ids, catalog.system_columns.id);
    for filter in dst_filters
        .iter()
        .filter(|filter| !is_search_filter(filter))
    {
        if let Some(expr) = ir_expr_to_df_expr(filter, params, Some(&node_type.arrow_schema)) {
            crate::instrumentation::record_pushed_filter_exprs(1);
            filter_expr = filter_expr.and(expr);
        } else {
            return Err(OmniError::manifest_internal(format!(
                "destination scan received unsupported predicate: {filter}"
            )));
        }
    }
    let mut queries = Vec::new();
    for (_, answer) in filters.searches() {
        match answer {
            SearchFilter::Index(query) => queries.push(query.clone()),
            SearchFilter::Row(predicate) => filter_expr = filter_expr.and(predicate.clone()),
        }
    }
    let fts = conjoin_fts_queries(queries);
    let projection = columns.read_projection();
    let plan = crate::table_store::TableStore::scan_plan_with(
        ds,
        projection.as_deref(),
        None,
        false,
        |scanner| {
            scanner.filter_expr(filter_expr);
            scanner.prefilter(true);
            if let Some(query) = fts {
                scanner.full_text_search(query).map_err(|error| {
                    OmniError::storage_context("destination full-text search", error)
                })?;
            }
            Ok(())
        },
    )
    .await?;
    let (_, stream) = memory.stream(plan).map_err(|error| memory.error(error))?;
    let batches = memory
        .collect(stream)
        .await
        .map_err(|error| memory.error(error))?;

    let scan_result = if batches.is_empty() {
        columns.empty_batch(node_type)
    } else if batches.len() == 1 {
        batches.into_iter().next().unwrap()
    } else {
        let schema = batches[0].schema();
        memory
            .concat(&schema, &batches)
            .map_err(|error| memory.error(error))?
    };

    let expected = columns.empty_batch(node_type).schema();
    let selected = expected
        .fields()
        .iter()
        .map(|field| scan_result.schema().index_of(field.name()))
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
    let scan_result = scan_result
        .project(&selected)
        .map_err(|error| OmniError::manifest_internal(error.to_string()))?;

    if columns.has_blobs {
        memory
            .grow(
                node_type
                    .blob_properties
                    .len()
                    .saturating_mul(scan_result.num_rows().saturating_mul(8).saturating_add(128)),
            )
            .map_err(|error| memory.error(error))?;
        let result = add_null_blob_columns(&scan_result, node_type)?;
        memory.hold(&result).map_err(|error| memory.error(error))?;
        return Ok(result);
    }
    Ok(scan_result)
}
