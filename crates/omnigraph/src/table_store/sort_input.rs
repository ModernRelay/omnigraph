//! Lance splits and deep-copies oversized sort inputs. Omnigraph also enforces
//! the input budget when Lance reaches an indivisible row and passes it on.

use std::fmt;
use std::sync::Arc;

use datafusion::common::{Result, Statistics, tree_node::TreeNodeRecursion};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::{
    ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    SendableRecordBatchStream, StatisticsArgs, execution_plan::CardinalityEffect,
    stream::RecordBatchStreamAdapter,
};
use futures::StreamExt;
use lance_datafusion::exec::HardCapBatchSizeExec;

use crate::error::OmniError;

#[derive(Debug)]
pub(super) struct SortInputExec {
    rechunk: HardCapBatchSizeExec,
    limit: usize,
}

impl SortInputExec {
    pub(super) fn new(input: Arc<dyn ExecutionPlan>, limit: usize) -> Self {
        Self {
            rechunk: HardCapBatchSizeExec::new(input, limit),
            limit,
        }
    }
}

impl DisplayAs for SortInputExec {
    fn fmt_as(&self, _format: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SortInputExec(max_bytes={})", self.limit)
    }
}

impl ExecutionPlan for SortInputExec {
    fn name(&self) -> &str {
        "SortInputExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.rechunk.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.rechunk.children()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.rechunk.apply_expressions(f)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [input] = children.try_into().map_err(|_| {
            datafusion::error::DataFusionError::Internal("SortInputExec requires one child".into())
        })?;
        Ok(Arc::new(Self::new(input, self.limit)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = self.rechunk.execute(partition, context)?;
        let schema = stream.schema();
        let limit = self.limit;
        let checked = stream.map(move |result| {
            let batch = result?;
            if batch.num_rows() == 1 {
                let bytes = batch.get_array_memory_size();
                if bytes > limit {
                    return Err(OmniError::resource_limit(
                        "ordered_scan_input_batch_bytes",
                        limit as u64,
                        bytes as u64,
                    )
                    .into_datafusion_external());
                }
            }
            Ok(batch)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, checked)))
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        self.rechunk.maintains_input_order()
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        self.rechunk.benefits_from_input_partitioning()
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.rechunk.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        self.rechunk.statistics_from_inputs(input_stats, args)
    }

    fn cardinality_effect(&self) -> CardinalityEffect {
        self.rechunk.cardinality_effect()
    }

    fn supports_limit_pushdown(&self) -> bool {
        self.rechunk.supports_limit_pushdown()
    }
}
