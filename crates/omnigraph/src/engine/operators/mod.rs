//! The read engine's operators, one per read `PhysicalNode` kind, with
//! shared query memory accounting. Every operator holds one shape from
//! `shape` (`Breaker`, `Streaming`, `Source`) and builds its output stream
//! only through it, so its declared emission is the one it executes; the
//! planner's `PipelineShape` is the same fact, and `lower.rs` `built` refuses
//! a node whose operator emits otherwise. A breaker
//! drains the input it needs, admits retained batches and work storage to
//! the query's pool, and emits results in batch-size slices. The shape
//! counts the polls of the stream it hands out and, where the node declares
//! a switch, the operator sets the `switch` gauge to the side it took; the
//! execution report reads both off `metrics()`.

use std::sync::{Arc, Mutex};

use self::memory::{WorkMemory, locked};
use self::shape::{DRAINED, POLLS};
use arrow_array::RecordBatch;
use arrow_schema::{Field, Schema, SchemaRef};
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::metrics::{
    ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricValue, MetricsSet,
};
use futures::StreamExt;
use omnigraph_planner::{ExpandMode, NodeId};
use serde::{Deserialize, Serialize};

use crate::error::{OmniError, Result};

// Graph operators with only Omnigraph IR or column slots have no DataFusion
// expression roots for the physical-plan visitor.
macro_rules! no_physical_expressions {
    () => {
        fn apply_expressions(
            &self,
            _visit: &mut dyn FnMut(
                &std::sync::Arc<dyn datafusion::physical_expr::PhysicalExpr>,
            ) -> datafusion::common::Result<
                datafusion::common::tree_node::TreeNodeRecursion,
            >,
        ) -> datafusion::common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        }
    };
}

mod anti_join;
mod catalogue;
mod contains_join;
mod correlate;
mod cross_join;
mod csv_source;
mod expand;
mod expand_stream;
mod filter;
#[cfg(test)]
mod fixtures;
mod fragment_sink;
mod fuse;
mod hash_join;
mod hydrate;
mod identity_key_aggregate;
mod key_groups;
mod let_value;
mod limit;
mod load_budget;
pub(in crate::engine) mod memory;
mod metadata_count;
mod optional_join;
mod pair_buffer;
mod projection;
mod scan;
mod score;
mod shape;
mod single_hop;
mod sort;
mod subquery_aggregate;
mod target_cut;
mod text_match;
mod union;
mod validate;

pub(super) use anti_join::{
    AntiJoinMaskExec, KeptByKeys, OuterReferenceExec, OuterSlot, fresh_tag_column, tagged_schema,
};
pub(super) use catalogue::CatalogueExec;
pub(super) use contains_join::ContainsJoinExec;
pub(super) use correlate::{CorrelateExec, CorrelateGroup, CorrelateOuter, CorrelateRead};
pub(super) use cross_join::CrossJoinExec;
pub(super) use csv_source::CsvSourceExec;
pub(super) use expand::{
    ExpandExec, ExpandExecution, ExpandStep, GraphEnv, NamedExpand, validate_expand_structure,
};
pub(super) use filter::FilterExec;
pub(super) use fragment_sink::LanceFragmentSink;
pub(super) use fuse::{FuseExec, FuseMethod};
pub(super) use hash_join::{HashJoinExec, LookupSpec};
pub(super) use hydrate::HydrateExec;
pub(super) use identity_key_aggregate::IdentityKeyAggregateExec;
pub(super) use key_groups::KeyGroups;
pub(super) use let_value::LetExec;
pub(super) use limit::LimitExec;
pub(super) use metadata_count::MetadataCountExec;
pub(super) use optional_join::OptionalJoinExec;
pub(super) use projection::ProjectionExec;
pub(super) use scan::lance_batch;
use scan::{Filled, Needles};
pub(super) use scan::{RuntimeFilterSlot, ScanExec, ScanSource};
pub(super) use score::ScoreExec;
pub(super) use sort::{SortExec, SortKey, TypeOrder};
pub(crate) use subquery_aggregate::RowCountPredicate;
pub(super) use target_cut::{SELECTED_TARGETS, TargetCutExec};
pub(super) use union::UnionExec;
pub(super) use validate::ValidateExec;

/// The `switch` gauge: the slot of the [`Switch`] side an operator with a
/// declared switch took, 0 until it took one.
const SWITCH: &str = "switch";

/// One side of a switch the plan declares on a node: the access path a
/// `HashJoin` ran through, the mode an `Expand` ended on, the pass an exact
/// `bm25` `Score` scored by, the way an `AntiJoin` with a declared fallback
/// reached its kept rows (`Sequential`, its outer scan read whole, or
/// `IdLookup`, the inner tree's keys fetched).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Switch {
    HashJoin,
    IdLookup,
    Csr,
    IndexedScan,
    OnePass,
    TwoPass,
    Sequential,
}

impl Switch {
    const ALL: [Self; 7] = [
        Self::HashJoin,
        Self::IdLookup,
        Self::Csr,
        Self::IndexedScan,
        Self::OnePass,
        Self::TwoPass,
        Self::Sequential,
    ];

    fn from_slot(slot: usize) -> Option<Self> {
        Self::ALL.get(slot.checked_sub(1)?).copied()
    }

    fn slot(self) -> usize {
        Self::ALL
            .iter()
            .position(|switch| *switch == self)
            .map_or(0, |index| index + 1)
    }

    /// The gauge an operator with a declared switch sets; a later `record`
    /// overwrites, so the value is the side the operator ended on.
    fn gauge(metrics: &ExecutionPlanMetricsSet) -> Gauge {
        MetricBuilder::new(metrics).gauge(SWITCH, 0)
    }

    fn record(self, gauge: &Gauge) {
        gauge.set(self.slot());
    }

    /// The side the operator behind `metrics` took, `None` on an operator
    /// without a declared switch or one that took no side yet.
    pub(in crate::engine) fn read(metrics: &MetricsSet) -> Option<Self> {
        metrics.iter().find_map(|metric| match metric.value() {
            MetricValue::Gauge { name, gauge } if name == SWITCH => Self::from_slot(gauge.value()),
            _ => None,
        })
    }
}

/// One choice a run made at a node with a declared switch, with what it had
/// counted when it made it. Integers and sides only: the costs a rule made
/// of them are asked of the planner again when the profile is printed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "switch", rename_all = "snake_case")]
pub(crate) enum RunChoice {
    /// A costed `Expand` asked `choose_expand_mode` again before its first
    /// hop, having counted this first frontier.
    ExpandStart {
        planned: ExpandMode,
        started: ExpandMode,
        observed_frontier: u64,
        csr_ready: bool,
    },
    /// An `Expand` on the indexed path asked `should_switch_to_csr` at the
    /// top of hop `hop`.
    ExpandHop {
        hop: u32,
        observed_frontier: u64,
        prev_frontier: u64,
        remaining_hops: u32,
        csr_ready: bool,
        switched: bool,
    },
    /// A one-hop `Expand` left the indexed path before walking an input batch,
    /// its rule asked of the `observed_rows` input rows read by then. An ask
    /// that stays leaves no record: the plan does not bound the input batches.
    ExpandBatch { observed_rows: u64, csr_ready: bool },
    /// An `exists` block weighed its inner tree's distinct `keys` against
    /// its outer table (`OuterReadMargin`, whose three numbers these are).
    OuterRead {
        keys: u64,
        table_rows: u64,
        hash_join_ratio: u64,
        chosen: Switch,
    },
    /// The pool refused a `HashJoin`'s build at `refused_bytes`, what it held
    /// plus the request, under `limit_bytes`; no rule was asked.
    BuildRefused {
        refused_bytes: u64,
        limit_bytes: u64,
    },
}

/// The run-time choices of one pass of the tree, by plan node, in the order
/// made.
#[derive(Debug, Default)]
pub(crate) struct PassChoices(Mutex<Vec<(NodeId, RunChoice)>>);

impl PassChoices {
    pub(in crate::engine) fn made(&self) -> Vec<(NodeId, RunChoice)> {
        locked(&self.0).clone()
    }
}

/// Where the operator of plan node `node` records its run-time choices, as
/// its lowering hands it over, before the operator has metrics.
#[derive(Debug, Clone)]
pub(crate) struct Choices {
    node: NodeId,
    pass: Arc<PassChoices>,
}

impl Choices {
    pub(in crate::engine) fn of(node: NodeId, pass: &Arc<PassChoices>) -> Self {
        Self {
            node,
            pass: Arc::clone(pass),
        }
    }

    /// The node's declared switch for one execution of its operator, whose
    /// side the report reads back from `metrics`.
    pub(in crate::engine) fn on(&self, metrics: &ExecutionPlanMetricsSet) -> SwitchSite {
        SwitchSite {
            side: Switch::gauge(metrics),
            choices: self.clone(),
        }
    }
}

/// The declared switch of one execution of an operator: the side it ends on,
/// and each choice with what the run had counted when it made it.
#[derive(Debug, Clone)]
pub(crate) struct SwitchSite {
    side: Gauge,
    choices: Choices,
}

impl SwitchSite {
    /// A later side overwrites: the report reads the one the operator ended on.
    pub(in crate::engine) fn took(&self, side: Switch) {
        side.record(&self.side);
    }

    pub(in crate::engine) fn chose(&self, choice: RunChoice) {
        locked(&self.choices.pass.0).push((self.choices.node, choice));
    }
}

/// Whether any stream of the operator behind `metrics` was polled: its
/// `polls` count; a DataFusion operator, which counts no polls, is read
/// through the rows it produced or the end it recorded.
pub(in crate::engine) fn was_polled(metrics: &MetricsSet) -> bool {
    let mut counts_polls = false;
    let mut polled = false;
    let mut produced = false;
    for metric in metrics.iter() {
        match metric.value() {
            MetricValue::Count { name, count } if name == POLLS => {
                counts_polls = true;
                polled = count.value() > 0;
            }
            MetricValue::OutputRows(count) if count.value() > 0 => produced = true,
            MetricValue::EndTimestamp(end) if end.value().is_some() => produced = true,
            _ => {}
        }
    }
    if counts_polls { polled } else { produced }
}

/// Whether the operator behind `metrics` was drained: its consumer pulled a
/// stream to its end. Only an omnigraph operator counts that; a DataFusion
/// operator records its end timestamp on drop as well, which observes
/// nothing, so it reads `None`.
pub(in crate::engine) fn was_drained(metrics: &MetricsSet) -> Option<bool> {
    let mut counts_polls = false;
    let mut drained = false;
    for metric in metrics.iter() {
        match metric.value() {
            MetricValue::Count { name, .. } if name == POLLS => counts_polls = true,
            MetricValue::Count { name, count } if name == DRAINED => drained = count.value() > 0,
            _ => {}
        }
    }
    counts_polls.then_some(drained)
}

pub(super) fn external(error: OmniError) -> DataFusionError {
    error.into_datafusion_external()
}

/// The child's batches, each charged to `reservation` before it is held.
pub(super) async fn drain(
    mut stream: SendableRecordBatchStream,
    reservation: &WorkMemory,
) -> DfResult<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        reservation.metric("input_rows", batch.num_rows());
        reservation.hold(&batch)?;
        reservation.entries::<RecordBatch>(1)?;
        batches.push(batch);
    }
    Ok(batches)
}

/// The child's batches as one batch of the child's schema.
pub(super) async fn drain_one(
    stream: SendableRecordBatchStream,
    schema: &SchemaRef,
    reservation: &WorkMemory,
) -> DfResult<RecordBatch> {
    let input_memory = reservation.child("graph input concatenation")?;
    let batches = drain(stream, &input_memory).await?;
    let batch = input_memory.concat(schema, &batches)?;
    reservation.hold(&batch)?;
    Ok(batch)
}

/// A produced batch under the schema the operator declared: columns matched
/// by name, types exact, nothing missing or extra. A zero-row batch carries
/// no data, so it is re-declared without a check.
pub(super) fn conform(batch: RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    if batch.num_rows() == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    if batch.num_columns() != schema.fields().len() {
        return Err(OmniError::manifest_internal(format!(
            "operator produced {} columns where its schema declares {}",
            batch.num_columns(),
            schema.fields().len()
        )));
    }
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            let column = batch.column_by_name(field.name()).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "operator produced no column '{}' its schema declares",
                    field.name()
                ))
            })?;
            if column.data_type() != field.data_type() {
                return Err(OmniError::manifest_internal(format!(
                    "operator produced column '{}' as {:?} where its schema declares {:?}",
                    field.name(),
                    column.data_type(),
                    field.data_type()
                )));
            }
            Ok(Arc::clone(column))
        })
        .collect::<Result<Vec<_>>>()?;
    RecordBatch::try_new(Arc::clone(schema), columns).map_err(OmniError::arrow_internal)
}

/// `left` beside `right`, refused on a shared column name the way
/// `hconcat_batches` refuses it (#605).
pub(super) fn joined_schema(left: &Schema, right: &Schema) -> Result<SchemaRef> {
    let mut fields: Vec<Field> = left.fields().iter().map(|f| f.as_ref().clone()).collect();
    for field in right.fields() {
        if left.column_with_name(field.name()).is_some() {
            return Err(OmniError::manifest_internal(format!(
                "duplicate column '{}' when joining batches",
                field.name()
            )));
        }
        fields.push(field.as_ref().clone());
    }
    Ok(Arc::new(Schema::new(fields)))
}
