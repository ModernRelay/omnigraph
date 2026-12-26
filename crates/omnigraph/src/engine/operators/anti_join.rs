//! `AntiJoinMaskExec`: a correlated block (`not { … }`, `count { … } > 2`,
//! `sum($m.size) { … } > 100`) as a pipeline breaker over the outer wide
//! batch. Under the `Correlated` strategy the inner tree runs once as a
//! lowered plan whose leaf, `OuterReferenceExec`, reads the tagged outer batch
//! from a slot this operator fills before executing it; `SubqueryAggregate`
//! then decides per outer row. The shapes `Lowering::bulk_row_count` selects
//! are answered by the bulk CSR degree check instead (`bulk_anti_join_mask`).
//! Under `KeySet` the inner tree reads no outer rows and ends on the
//! correlation binding: its rows fold into one aggregate per outer key as
//! they stream, and each outer row takes its key's verdict (`key_set_mask`).
//! The switch an `exists` block declares (`fallback: id_lookup`, its outer
//! side the unranked table scan of the binding) is a branch here: the inner
//! tree runs first, and when its distinct keys are few against the table the
//! kept rows are fetched by id and the table is never read (`ran
//! id_lookup`); otherwise the scan runs and its rows are kept by the key set
//! (`ran sequential`).

use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use std::collections::HashSet;
use std::fmt;
use std::sync::{Arc, Mutex};

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StringArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::StreamExt;
use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::ir::{ParamMap, SubqueryPredicate};
use omnigraph_compiler::types::Direction;
use omnigraph_planner::{
    AccessPath, AggregateSpec, AntiJoinStrategy, OuterReadMargin, outer_read_margin,
};

use super::key_groups::KeyGroups;
use super::memory::WorkMemory;
use super::scan::lookup_rows;
use super::shape::{Breaker, work};
use super::subquery_aggregate::{RowCountPredicate, SubqueryAggregate};
use super::{Choices, LookupSpec, RunChoice, ScanExec, Switch, SwitchSite, drain_one, external};
use crate::engine::graph::{GraphIndexHandle, bulk_anti_join_mask};
use crate::error::{OmniError, Result};

/// The `id_lookup` side of an `exists` block's declared switch: what fetching
/// the kept rows by id takes (the outer scan's type, binding, pushed filters
/// and projection) and the rows of that table at the snapshot, the count the
/// inner tree's distinct keys are weighed against.
#[derive(Clone)]
pub(crate) struct KeptByKeys {
    pub(crate) spec: LookupSpec,
    pub(crate) table_rows: u64,
}

impl KeptByKeys {
    /// The lookup for a block whose plan declares `fallback` over `outer`,
    /// the lowered outer scan; `None` when it declares none. A declared
    /// `id_lookup` needs an `exists` predicate under `KeySet` and an outer
    /// whose columns one id read yields, else the plan is refused.
    pub(crate) fn declared(
        fallback: Option<AccessPath>,
        strategy: AntiJoinStrategy,
        predicate: &SubqueryPredicate,
        outer: &Arc<dyn ExecutionPlan>,
        outer_var: &str,
        spec: Option<LookupSpec>,
        table_rows: Option<u64>,
    ) -> Result<Option<Self>> {
        match fallback {
            None => return Ok(None),
            Some(AccessPath::IdLookup) => {}
            Some(AccessPath::HashJoin) => {
                return Err(OmniError::manifest_internal(
                    "a block declares id_lookup or no fallback",
                ));
            }
        }
        let (Some(spec), Some(table_rows)) = (spec, table_rows) else {
            return Err(OmniError::manifest_internal(format!(
                "the block over `${outer_var}` declares id_lookup over an outer that is not the table scan of `${outer_var}`"
            )));
        };
        if strategy != AntiJoinStrategy::KeySet || predicate.existence() != Some(true) {
            return Err(OmniError::manifest_internal(format!(
                "the block over `${outer_var}` declares id_lookup, which only an exists block under key_set may take"
            )));
        }
        let key_column = format!("{outer_var}.{}", spec.catalog.system_columns.id);
        let keys = Schema::new(vec![Field::new(&key_column, DataType::Utf8, false)]);
        let looked_up = ScanExec::input_schema(
            &keys,
            &spec.type_name,
            &spec.binding,
            spec.projection.as_ref(),
            &spec.catalog,
        )?;
        let declared = outer.schema();
        let same_columns = looked_up.fields().len() == declared.fields().len()
            && declared
                .fields()
                .iter()
                .all(|field| looked_up.column_with_name(field.name()).is_some());
        if !same_columns {
            return Err(OmniError::manifest_internal(format!(
                "the block over `${outer_var}` declares id_lookup, whose rows would not have its outer scan's columns"
            )));
        }
        Ok(Some(Self { spec, table_rows }))
    }

    /// The comparison of `keys` distinct keys against the table that decides
    /// whether they are fetched by id.
    fn weighs(&self, keys: usize) -> OuterReadMargin {
        outer_read_margin(keys as u64, self.table_rows)
    }
}

/// The outer batch handed from `AntiJoinMaskExec` to the `OuterReferenceExec`
/// leaf of its inner plan, tagged with the outer row index.
#[derive(Debug, Default)]
pub(crate) struct OuterSlot(Mutex<Option<RecordBatch>>);

impl OuterSlot {
    pub(super) fn fill(&self, batch: RecordBatch) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(batch);
    }

    fn take(&self) -> Option<RecordBatch> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    /// The filled batch, left in place for every leaf that reads it: a
    /// correlated union's arms each start from the same outer rows.
    fn read(&self) -> Option<RecordBatch> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

pub(super) struct FilledSlot<'a>(pub(super) &'a OuterSlot);

impl Drop for FilledSlot<'_> {
    fn drop(&mut self) {
        self.0.take();
    }
}

/// The leaf of an anti-join's inner plan: the tagged outer rows.
#[derive(Debug)]
pub(crate) struct OuterReferenceExec {
    outer_var: String,
    slot: Arc<OuterSlot>,
    shape: Breaker,
    metrics: ExecutionPlanMetricsSet,
}

impl OuterReferenceExec {
    pub(crate) fn new(outer_var: String, slot: Arc<OuterSlot>, schema: SchemaRef) -> Self {
        Self {
            outer_var,
            slot,
            shape: Breaker::new(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for OuterReferenceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OuterReferenceExec: ${}", self.outer_var)
    }
}

impl ExecutionPlan for OuterReferenceExec {
    no_physical_expressions!();

    fn name(&self) -> &str {
        "OuterReferenceExec"
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.shape.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        assert!(children.is_empty(), "OuterReferenceExec has no children");
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        assert_eq!(partition, 0, "OuterReferenceExec has one partition");
        let slot = Arc::clone(&self.slot);
        let memory = work(ctx, "OuterReferenceExec", &self.metrics)?;
        Ok(self
            .shape
            .stream(memory, &self.metrics, move |_reservation| async move {
                slot.read().ok_or_else(|| {
                    external(OmniError::manifest_internal(
                        "OuterReference executed without its outer batch",
                    ))
                })
            }))
    }
}

pub(crate) struct AntiJoinMaskExec {
    outer: Arc<dyn ExecutionPlan>,
    inner: Arc<dyn ExecutionPlan>,
    outer_var: String,
    predicate: SubqueryPredicate,
    aggregate: Option<AggregateSpec>,
    params: Arc<ParamMap>,
    tag_column: String,
    slot: Arc<OuterSlot>,
    strategy: AntiJoinStrategy,
    /// The edge the bulk CSR check answers (`Lowering::bulk_row_count`).
    bulk: Option<(String, Direction)>,
    /// The declared `id_lookup` fallback, the switch this block may take.
    kept_by_keys: Option<KeptByKeys>,
    catalog: Arc<Catalog>,
    graph_index: Arc<GraphIndexHandle>,
    choices: Choices,
    shape: Breaker,
    metrics: ExecutionPlanMetricsSet,
}

impl AntiJoinMaskExec {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        outer: Arc<dyn ExecutionPlan>,
        inner: Arc<dyn ExecutionPlan>,
        outer_var: String,
        predicate: SubqueryPredicate,
        aggregate: Option<AggregateSpec>,
        params: Arc<ParamMap>,
        tag_column: String,
        slot: Arc<OuterSlot>,
        strategy: AntiJoinStrategy,
        bulk: Option<(String, Direction)>,
        kept_by_keys: Option<KeptByKeys>,
        catalog: Arc<Catalog>,
        graph_index: Arc<GraphIndexHandle>,
        choices: Choices,
    ) -> Self {
        let schema = outer.schema();
        Self {
            outer,
            inner,
            outer_var,
            predicate,
            aggregate,
            params,
            tag_column,
            slot,
            strategy,
            bulk,
            kept_by_keys,
            catalog,
            graph_index,
            choices,
            shape: Breaker::new(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

/// The distinct non-null keys the block's inner tree yields in `key_column`,
/// in the order they are first seen, each charged once.
async fn distinct_keys(
    mut inner: SendableRecordBatchStream,
    key_column: &str,
    reservation: &WorkMemory,
) -> DfResult<Vec<String>> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut keys: Vec<String> = Vec::new();
    while let Some(batch) = inner.next().await {
        let batch = batch?;
        reservation.metric("input_rows", batch.num_rows());
        let column = key_array(&batch, key_column).map_err(external)?;
        for key in column.iter().flatten() {
            if seen.contains(key) {
                continue;
            }
            reservation.entries::<(String, String)>(1)?;
            reservation.string(key.len().saturating_mul(2))?;
            seen.insert(key.to_string());
            keys.push(key.to_string());
        }
    }
    Ok(keys)
}

/// The kept rows of an `exists` block whose switch is declared: the inner
/// tree's distinct keys fetched by id when they are few against the table
/// (`id_lookup`), else the outer scan drained and kept by them (`sequential`).
async fn kept_rows(
    kept: &KeptByKeys,
    outer: Arc<dyn ExecutionPlan>,
    inner: Arc<dyn ExecutionPlan>,
    ctx: Arc<TaskContext>,
    key_column: &str,
    declared: &SchemaRef,
    site: &SwitchSite,
    reservation: &Arc<WorkMemory>,
) -> DfResult<RecordBatch> {
    let keys = distinct_keys(inner.execute(0, Arc::clone(&ctx))?, key_column, reservation).await?;
    let weighed = kept.weighs(keys.len());
    let fetches = weighed.fetches_by_id();
    site.chose(RunChoice::OuterRead {
        keys: weighed.keys,
        table_rows: weighed.table_rows,
        hash_join_ratio: weighed.hash_join_ratio,
        chosen: if fetches {
            Switch::IdLookup
        } else {
            Switch::Sequential
        },
    });
    if fetches {
        site.took(Switch::IdLookup);
        if keys.is_empty() {
            return Ok(RecordBatch::new_empty(Arc::clone(declared)));
        }
        return lookup_rows(&kept.spec, &keys, declared, reservation)
            .await
            .map_err(external);
    }
    site.took(Switch::Sequential);
    let wide = drain_one(outer.execute(0, ctx)?, declared, reservation).await?;
    let held: HashSet<&str> = keys.iter().map(String::as_str).collect();
    let outer_keys = key_array(&wide, key_column).map_err(external)?;
    let keep: BooleanArray = outer_keys
        .iter()
        .map(|key| Some(key.is_some_and(|key| held.contains(key))))
        .collect();
    reservation.filter(&wide, &keep)
}

/// The synthetic index each outer row carries through an inner tree, under
/// a name the batch does not already hold: a nested negation tags a second
/// time, and `column_by_name` answers the first match.
pub(crate) fn fresh_tag_column(schema: &Schema) -> String {
    let mut n = 0usize;
    loop {
        let candidate = format!("__antijoin_outer_row_{n}");
        if schema.column_with_name(&candidate).is_none() {
            break candidate;
        }
        n += 1;
    }
}

/// The outer schema with the tag column, what `OuterReferenceExec` declares.
pub(crate) fn tagged_schema(outer: &Schema, tag_column: &str) -> SchemaRef {
    let mut fields: Vec<Field> = outer.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(tag_column, DataType::UInt32, false));
    Arc::new(Schema::new(fields))
}

pub(super) fn tag_batch(wide: &RecordBatch, schema: SchemaRef) -> Result<RecordBatch> {
    let num_rows = wide.num_rows();
    let mut columns: Vec<ArrayRef> = wide.columns().to_vec();
    columns.push(Arc::new(UInt32Array::from_iter_values(0..num_rows as u32)));
    RecordBatch::try_new(schema, columns).map_err(OmniError::arrow_internal)
}

impl fmt::Debug for AntiJoinMaskExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AntiJoinMaskExec")
            .field("outer_var", &self.outer_var)
            .field("predicate", &self.predicate.to_string())
            .field("strategy", &self.strategy)
            .field("bulk", &self.bulk)
            .field(
                "fallback",
                &self.kept_by_keys.as_ref().map(|_| AccessPath::IdLookup),
            )
            .finish_non_exhaustive()
    }
}

impl DisplayAs for AntiJoinMaskExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "AntiJoinMaskExec: ${} {}",
            self.outer_var, self.predicate
        )?;
        if self.strategy == AntiJoinStrategy::KeySet {
            write!(f, ", key_set")?;
        }
        if let Some((edge_type, direction)) = &self.bulk {
            write!(f, ", bulk={edge_type} {direction:?}")?;
        }
        if self.kept_by_keys.is_some() {
            write!(f, ", fallback=id_lookup")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for AntiJoinMaskExec {
    no_physical_expressions!();

    fn name(&self) -> &str {
        "AntiJoinMaskExec"
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.shape.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.outer, &self.inner]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        assert_eq!(
            children.len(),
            2,
            "AntiJoinMaskExec has an outer and an inner child"
        );
        let inner = children.pop().expect("inner child");
        let outer = children.pop().expect("outer child");
        Ok(Arc::new(Self::new(
            outer,
            inner,
            self.outer_var.clone(),
            self.predicate.clone(),
            self.aggregate,
            Arc::clone(&self.params),
            self.tag_column.clone(),
            Arc::clone(&self.slot),
            self.strategy,
            self.bulk.clone(),
            self.kept_by_keys.clone(),
            Arc::clone(&self.catalog),
            Arc::clone(&self.graph_index),
            self.choices.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        assert_eq!(partition, 0, "AntiJoinMaskExec has one partition");
        let schema: SchemaRef = self.schema();
        let outer_plan = Arc::clone(&self.outer);
        let inner = Arc::clone(&self.inner);
        let inner_ctx = Arc::clone(&ctx);
        let outer_var = self.outer_var.clone();
        let predicate = self.predicate.clone();
        let aggregate_spec = self.aggregate;
        let params = Arc::clone(&self.params);
        let tag_column = self.tag_column.clone();
        let tagged = tagged_schema(&schema, &tag_column);
        let slot = Arc::clone(&self.slot);
        let strategy = self.strategy;
        let bulk = self.bulk.clone();
        let kept_by_keys = self.kept_by_keys.clone();
        let site = self.choices.on(&self.metrics);
        let catalog = Arc::clone(&self.catalog);
        let graph_index = Arc::clone(&self.graph_index);
        let declared = Arc::clone(&schema);
        let memory = work(Arc::clone(&ctx), "AntiJoinMaskExec", &self.metrics)?;
        Ok(self
            .shape
            .stream(memory, &self.metrics, move |reservation| async move {
                if let Some(kept) = kept_by_keys {
                    let key_column = format!("{outer_var}.{}", catalog.system_columns.id);
                    return reservation
                        .blocking(move |reservation| async move {
                            kept_rows(
                                &kept,
                                outer_plan,
                                inner,
                                inner_ctx,
                                &key_column,
                                &declared,
                                &site,
                                &reservation,
                            )
                            .await
                        })
                        .await;
                }
                let outer = outer_plan.execute(0, ctx)?;
                let wide = drain_one(outer, &declared, &reservation).await?;
                reservation
                    .blocking(move |reservation| async move {
                        reservation.entries::<u32>(wide.num_rows())?;
                        let num_rows = wide.num_rows();
                        if num_rows == 0 {
                            return Ok(wide);
                        }
                        if strategy == AntiJoinStrategy::KeySet {
                            let key_column = format!("{outer_var}.{}", catalog.system_columns.id);
                            let keep = key_set_mask(
                                &wide,
                                inner.execute(0, inner_ctx)?,
                                &key_column,
                                &predicate,
                                aggregate_spec,
                                &params,
                                &reservation,
                            )
                            .await?;
                            return reservation.filter(&wide, &keep);
                        }
                        if let Some((edge_type, direction)) = &bulk
                            && let Some(row_count) =
                                RowCountPredicate::resolve(&predicate, &params).map_err(external)?
                        {
                            let gi = graph_index.get().await.map_err(external)?;
                            if let Some(mask) = bulk_anti_join_mask(
                                &wide,
                                edge_type,
                                *direction,
                                gi,
                                &catalog,
                                &outer_var,
                                &row_count,
                                &reservation,
                            )
                            .map_err(external)?
                            {
                                return reservation.filter(&wide, &mask);
                            }
                        }
                        let tagged_batch = tag_batch(&wide, tagged).map_err(external)?;
                        reservation.hold(&tagged_batch)?;
                        let mut aggregate = SubqueryAggregate::new(
                            &predicate,
                            aggregate_spec,
                            &params,
                            num_rows,
                            &*reservation,
                        )
                        .map_err(external)?;
                        // The leaf reads the tagged batch when its stream is first
                        // polled, so the guard lives until the stream ends.
                        slot.fill(tagged_batch);
                        let filled = FilledSlot(&slot);
                        let result: DfResult<()> = async {
                            let mut inner = inner.execute(0, inner_ctx)?;
                            fold_inner(
                                &mut inner,
                                &mut aggregate,
                                &predicate,
                                &params,
                                &reservation,
                                |batch| tag_array(batch, &tag_column),
                            )
                            .await
                        }
                        .await;
                        drop(filled);
                        result?;
                        let keep = if aggregate.reads_outer_row() {
                            let right = crate::engine::expr::evaluate_expr(
                                &wide,
                                &predicate.right,
                                &params,
                            )
                            .map_err(external)?;
                            aggregate.keep_mask_against(&right)
                        } else {
                            aggregate.keep_mask()
                        }
                        .map_err(external)?;
                        reservation.filter(&wide, &keep)
                    })
                    .await
            }))
    }
}

/// The keep mask of a `KeySet` block over the outer `wide` batch: each outer
/// key gets one aggregate, the inner rows fold into their key's as they
/// stream (an inner key no outer row holds goes to a discarded group), and
/// every outer row takes its key's verdict. A null outer key takes the
/// verdict of no matches, as its correlated expansion matches nothing.
async fn key_set_mask(
    wide: &RecordBatch,
    mut inner: SendableRecordBatchStream,
    key_column: &str,
    predicate: &SubqueryPredicate,
    aggregate_spec: Option<AggregateSpec>,
    params: &ParamMap,
    reservation: &WorkMemory,
) -> DfResult<BooleanArray> {
    let outer_keys = key_array(wide, key_column).map_err(external)?;
    let num_rows = wide.num_rows();
    KeyGroups::charge(reservation, num_rows)?;
    let (groups, row_groups) = KeyGroups::build_numbered(outer_keys)?;
    let unmatched = groups.len() as u32;
    let discarded = unmatched + 1;
    let group_count = groups.len() + 2;
    let mut aggregate =
        SubqueryAggregate::new(predicate, aggregate_spec, params, group_count, reservation)
            .map_err(external)?;
    let (mut hashes, mut inner_groups) = (Vec::new(), Vec::new());
    fold_inner(
        &mut inner,
        &mut aggregate,
        predicate,
        params,
        reservation,
        |batch| {
            let inner_keys = key_array(batch, key_column).map_err(external)?;
            groups.probe(inner_keys, &mut hashes, &mut inner_groups)?;
            Ok(UInt32Array::from_iter_values(
                inner_groups.iter().map(|group| group.unwrap_or(discarded)),
            ))
        },
    )
    .await?;
    if aggregate.reads_outer_row() {
        let right =
            crate::engine::expr::evaluate_expr(wide, &predicate.right, params).map_err(external)?;
        let groups = UInt32Array::from_iter_values(
            row_groups
                .into_iter()
                .map(|group| group.unwrap_or(unmatched)),
        );
        return aggregate
            .keep_rows_against(&groups, &right)
            .map_err(external);
    }
    let verdicts = aggregate.keep_mask().map_err(external)?;
    Ok(row_groups
        .into_iter()
        .map(|group| Some(verdicts.value(group.unwrap_or(unmatched) as usize)))
        .collect())
}

/// Folds every batch of `inner` into `aggregate` as the stream yields it, then
/// drops it, so no inner batch outlives its own fold: the one inner loop of
/// both strategies, which differ only in each row's group (`group_of`: the
/// correlated path's tag column, the key-set path's key group). The block's
/// argument executes in the inner scope.
async fn fold_inner(
    inner: &mut SendableRecordBatchStream,
    aggregate: &mut SubqueryAggregate,
    predicate: &SubqueryPredicate,
    params: &ParamMap,
    reservation: &WorkMemory,
    mut group_of: impl FnMut(&RecordBatch) -> DfResult<UInt32Array>,
) -> DfResult<()> {
    while let Some(batch) = inner.next().await {
        let batch = batch?;
        reservation.metric("input_rows", batch.num_rows());
        if batch.num_rows() == 0 {
            continue;
        }
        let tags = group_of(&batch)?;
        let values = predicate
            .left
            .arg()
            .map(|arg| crate::engine::expr::evaluate_expr(&batch, arg, params))
            .transpose()
            .map_err(external)?;
        aggregate
            .absorb(&tags, values.as_ref(), reservation)
            .map_err(external)?;
    }
    Ok(())
}

/// The correlation tag of every row of a correlated block's inner batch.
fn tag_array(batch: &RecordBatch, tag_column: &str) -> DfResult<UInt32Array> {
    batch
        .column_by_name(tag_column)
        .ok_or_else(|| {
            OmniError::manifest_internal("anti-join inner pipeline dropped the correlation column")
        })
        .and_then(|column| {
            column
                .as_any()
                .downcast_ref::<UInt32Array>()
                .cloned()
                .ok_or_else(|| {
                    OmniError::manifest_internal(format!("'{tag_column}' column is not UInt32"))
                })
        })
        .map_err(external)
}

/// The correlation binding's identity column of a key-set batch.
fn key_array<'a>(batch: &'a RecordBatch, key_column: &str) -> Result<&'a StringArray> {
    batch
        .column_by_name(key_column)
        .ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "key-set anti-join batch carries no '{key_column}' column"
            ))
        })?
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            OmniError::manifest_internal(format!("'{key_column}' key column is not Utf8"))
        })
}
