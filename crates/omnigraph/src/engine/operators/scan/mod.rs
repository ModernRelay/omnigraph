//! `ScanExec`: a binding's scan under its `SearchMode`, columns prefixed, its
//! `ScanReport` recorded for the search retry ladders. Every unranked table
//! read streams (`pipelined`); a ranked scan is a breaker, since its ladder
//! reruns it whole.

use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use std::fmt;
use std::sync::{Arc, Mutex};

use arrow_schema::SchemaRef;
use datafusion::common::{Result as DfResult, internal_err};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use omnigraph_compiler::catalog::Catalog;
use omnigraph_compiler::ir::ParamMap;

use super::shape::{Breaker, Source, Streaming, work};
use super::{conform, external};
use crate::db::Snapshot;
use crate::engine::planned_scans::PlannedScans;
use crate::engine::scan::{execute_node_scan, prefix_batch, scan_output_schema};
use crate::engine::search::{NeededColumns, ScanFilters, ScanReport, ScanReports, SearchMode};
use crate::error::Result;

mod input;
mod pipelined;
mod runtime_filter;

pub(super) use input::{Lookup, lookup_rows};
pub(super) use runtime_filter::{Filled, Needles};
pub(in crate::engine) use runtime_filter::{RuntimeFilterSlot, lance_batch};

/// The shape a scan holds, decided with its source: a dependent scan streams
/// its input through the id lookup, an unranked table read sends each Lance
/// batch as read, and a ranked read is a breaker (its ladder reruns it whole).
enum ScanShape {
    Dependent(Streaming),
    Pipelined(Source),
    Ranked(Breaker),
}

impl ScanShape {
    fn properties(&self) -> &Arc<PlanProperties> {
        match self {
            Self::Dependent(shape) => shape.properties(),
            Self::Pipelined(shape) => shape.properties(),
            Self::Ranked(shape) => shape.properties(),
        }
    }
}

pub(crate) enum ScanSource {
    Table {
        mode: Box<SearchMode>,
        /// Where a nearest scan reports its ladder, under `node`.
        report: Arc<Mutex<ScanReports>>,
        node: omnigraph_planner::NodeId,
    },
    Dependent {
        input: Arc<dyn ExecutionPlan>,
    },
}

pub(crate) struct ScanExec {
    source: ScanSource,
    type_name: String,
    binding: String,
    filters: Arc<ScanFilters>,
    projection: Option<NeededColumns>,
    params: Arc<ParamMap>,
    snapshot: Snapshot,
    catalog: Arc<Catalog>,
    runtime_filter: Option<Arc<RuntimeFilterSlot>>,
    /// The rows after which a streamed read sends what it gathered, below the
    /// session's batch rows when a `Limit` sits over the scan's projection.
    gather_rows: Option<usize>,
    /// The Lance plans this query's planning built, which an unranked read
    /// takes in place of building its own.
    planned: PlannedScans,
    shape: ScanShape,
    metrics: ExecutionPlanMetricsSet,
}

impl ScanExec {
    /// This scan under the runtime filter its parent fills, when the plan
    /// marked one.
    pub(crate) fn with_runtime_filter(mut self, filter: Option<Arc<RuntimeFilterSlot>>) -> Self {
        self.runtime_filter = filter;
        self
    }

    /// This scan taking its Lance plan from `planned` when planning built it.
    pub(crate) fn with_planned_scans(mut self, planned: PlannedScans) -> Self {
        self.planned = planned;
        self
    }

    /// This scan sending its gathered rows once it holds `rows` of them.
    pub(crate) fn with_gather_rows(mut self, rows: usize) -> Self {
        self.gather_rows = Some(rows.max(1));
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_new(
        source: ScanSource,
        type_name: String,
        binding: String,
        filters: Arc<ScanFilters>,
        projection: Option<NeededColumns>,
        params: Arc<ParamMap>,
        snapshot: Snapshot,
        catalog: Arc<Catalog>,
    ) -> Result<Self> {
        let shape = match &source {
            ScanSource::Dependent { input } => {
                ScanShape::Dependent(Streaming::new(Self::input_schema(
                    &input.schema(),
                    &type_name,
                    &binding,
                    projection.as_ref(),
                    &catalog,
                )?))
            }
            ScanSource::Table { mode, .. } => {
                let schema = scan_output_schema(
                    &type_name,
                    &binding,
                    &filters,
                    &catalog,
                    mode,
                    projection.as_ref(),
                )?;
                if pipelined::streams(mode) {
                    ScanShape::Pipelined(Source::new(schema))
                } else {
                    ScanShape::Ranked(Breaker::new(schema))
                }
            }
        };
        Ok(Self {
            source,
            type_name,
            binding,
            filters,
            projection,
            params,
            snapshot,
            catalog,
            runtime_filter: None,
            gather_rows: None,
            planned: PlannedScans::default(),
            shape,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl fmt::Debug for ScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScanExec")
            .field("type_name", &self.type_name)
            .field("binding", &self.binding)
            .field("filters", &self.filters.expressions())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for ScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ScanExec: ${}: {}", self.binding, self.type_name)?;
        let filters = self.filters.expressions();
        if !filters.is_empty() {
            let filters: Vec<String> = filters.iter().map(ToString::to_string).collect();
            write!(f, ", filters=[{}]", filters.join(", "))?;
        }
        if let Some(NeededColumns(columns)) = &self.projection {
            let mut columns: Vec<&str> = columns.iter().map(String::as_str).collect();
            columns.sort_unstable();
            write!(f, ", projection=[{}]", columns.join(", "))?;
        }
        if matches!(self.source, ScanSource::Dependent { .. }) {
            write!(f, ", id_restriction=input")?;
        }
        if let Some(filter) = &self.runtime_filter {
            write!(f, ", runtime_filter={}", filter.display())?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ScanExec {
    no_physical_expressions!();

    fn name(&self) -> &str {
        "ScanExec"
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.shape.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        match &self.source {
            ScanSource::Table { .. } => Vec::new(),
            ScanSource::Dependent { input } => vec![input],
        }
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let input = match &self.source {
            ScanSource::Table { .. } => {
                assert!(children.is_empty(), "ScanExec input arity");
                return Ok(self);
            }
            ScanSource::Dependent { .. } => {
                assert_eq!(children.len(), 1, "ScanExec input arity");
                children.pop().ok_or_else(|| {
                    datafusion::error::DataFusionError::Internal("ScanExec needs one input".into())
                })?
            }
        };
        Ok(Arc::new(
            Self::try_new(
                ScanSource::Dependent { input },
                self.type_name.clone(),
                self.binding.clone(),
                Arc::clone(&self.filters),
                self.projection.clone(),
                Arc::clone(&self.params),
                self.snapshot.clone(),
                Arc::clone(&self.catalog),
            )
            .map_err(external)?
            .with_runtime_filter(self.runtime_filter.clone()),
        ))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        assert_eq!(partition, 0, "ScanExec has one partition");
        let (mode, report, node, shape) = match (&self.source, &self.shape) {
            (ScanSource::Dependent { input }, ScanShape::Dependent(shape)) => {
                return self.execute_input(input, ctx, shape);
            }
            (ScanSource::Table { mode, .. }, ScanShape::Pipelined(shape)) => {
                let filter = self.runtime_filter.as_ref().and_then(|slot| slot.take());
                return self.execute_pipelined(mode.as_ref().clone(), filter, ctx, shape);
            }
            (ScanSource::Table { mode, report, node }, ScanShape::Ranked(shape)) => {
                (mode.as_ref().clone(), Arc::clone(report), *node, shape)
            }
            (ScanSource::Dependent { .. }, ScanShape::Pipelined(_) | ScanShape::Ranked(_))
            | (ScanSource::Table { .. }, ScanShape::Dependent(_)) => {
                return internal_err!("ScanExec holds a shape its source did not decide");
            }
        };
        let schema: SchemaRef = self.schema();
        let type_name = self.type_name.clone();
        let binding = self.binding.clone();
        let filters = Arc::clone(&self.filters);
        let projection = self.projection.clone();
        let params = Arc::clone(&self.params);
        let snapshot = self.snapshot.clone();
        let catalog = Arc::clone(&self.catalog);
        let declared = Arc::clone(&schema);
        let memory = work(ctx, "ScanExec", &self.metrics)?;
        Ok(
            shape.stream(memory, &self.metrics, move |reservation| async move {
                let mut scan_report = ScanReport::default();
                let batch = execute_node_scan(
                    &type_name,
                    &binding,
                    &filters,
                    &params,
                    &snapshot,
                    &catalog,
                    &mode,
                    &mut scan_report,
                    projection.as_ref(),
                    &reservation,
                )
                .await
                .map_err(external)?;
                if mode.bm25.is_some() {
                    reservation.metric("bm25_scan_rows", batch.num_rows());
                }
                if let Some(nearest) = scan_report.nearest_scan {
                    reservation.metric("nearest_rows", nearest.rows);
                    reservation.metric("nearest_k", nearest.k);
                    reservation.metric(
                        "nearest_maximum_nprobes",
                        nearest.maximum_nprobes.unwrap_or(0),
                    );
                    reservation.metric("nearest_exhausted", usize::from(nearest.exhausted));
                    reservation.metric("nearest_dataset_rows", nearest.dataset_rows as usize);
                }
                if mode.nearest.is_some() {
                    report
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(node, scan_report);
                }
                let prefixed = prefix_batch(&batch, &binding).map_err(external)?;
                conform(prefixed, &declared).map_err(external)
            }),
        )
    }
}
