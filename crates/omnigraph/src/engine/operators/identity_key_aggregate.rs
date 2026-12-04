//! `IdentityKeyAggregateExec`: an `AggregateExec` that groups and takes
//! extrema in the fixed value order. DataFusion's grouping treats `-0.0` and
//! `0.0` as one key and keeps the merged group as `0.0`, and its grouped
//! `min` and `max` compare them as equal and keep the first they meet; the
//! fixed value order (the reference interpreter's `identical` and
//! `cmp_values`) keeps them apart, `-0.0` first. The aggregate groups each
//! key, and takes each `min` and `max`, whose type holds a float over its
//! [`FloatIdentityKey`], the float's position in that order, and this
//! operator maps those columns back to their values as the aggregate's
//! batches leave. It is the `Aggregate` node's one operator: its child is
//! the aggregate's input and its metrics are the aggregate's.

use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::Result as DfResult;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::StreamExt;

use crate::engine::adapters::FloatIdentityKey;

pub(crate) struct IdentityKeyAggregateExec {
    aggregate: Arc<dyn ExecutionPlan>,
    /// Per output column of the aggregate, the value type its identity key
    /// maps back to; `None` for a column that leaves as it is.
    restored: Vec<Option<DataType>>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl IdentityKeyAggregateExec {
    /// Over `aggregate`, whose output columns, group keys and then
    /// aggregates, `restored` names.
    pub(crate) fn new(aggregate: Arc<dyn ExecutionPlan>, restored: Vec<Option<DataType>>) -> Self {
        let inner = aggregate.schema();
        let fields: Vec<_> = inner
            .fields()
            .iter()
            .enumerate()
            .map(
                |(index, field)| match restored.get(index).cloned().flatten() {
                    Some(value_type) => Arc::new(field.as_ref().clone().with_data_type(value_type)),
                    None => Arc::clone(field),
                },
            )
            .collect();
        let schema: SchemaRef = Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            inner.metadata().clone(),
        ));
        let declared = aggregate.properties();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            declared.partitioning.clone(),
            declared.emission_type,
            declared.boundedness,
        ));
        Self {
            aggregate,
            restored,
            schema,
            properties,
        }
    }
}

impl fmt::Debug for IdentityKeyAggregateExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IdentityKeyAggregateExec")
            .field("restored", &self.restored)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for IdentityKeyAggregateExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("IdentityKeyAggregateExec: ")?;
        self.aggregate.fmt_as(t, f)
    }
}

impl ExecutionPlan for IdentityKeyAggregateExec {
    fn name(&self) -> &str {
        "IdentityKeyAggregateExec"
    }

    fn apply_expressions(
        &self,
        visit: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        self.aggregate.apply_expressions(visit)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.aggregate.metrics()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.aggregate.children()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            datafusion::physical_plan::replace_children_if_necessary(
                Arc::clone(&self.aggregate),
                children,
            )?,
            self.restored.clone(),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let input = self.aggregate.execute(partition, ctx)?;
        let schema = Arc::clone(&self.schema);
        let restored = self.restored.clone();
        let mapped = input.map(move |batch| {
            let batch = batch?;
            let columns = batch
                .columns()
                .iter()
                .enumerate()
                .map(
                    |(index, column)| match restored.get(index).cloned().flatten() {
                        Some(value_type) => FloatIdentityKey::map(column, &value_type),
                        None => Ok(Arc::clone(column)),
                    },
                )
                .collect::<Result<Vec<_>, _>>()?;
            Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            mapped,
        )))
    }
}
