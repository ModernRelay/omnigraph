//! `SortExec`: a `Sort` node's total order. With a `fetch`, a streaming
//! top-k: every input batch is merged into the retained best `fetch` rows and
//! released, so the pool's steady state is one batch and `fetch` rows, with
//! the merge's transient copies on top. Without one, the whole input is held
//! under the query pool (no spill) and sorted once. The columns the
//! projection below carried for the sort alone (the `HIDDEN` prefix) leave
//! here.

use std::fmt;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt32Array};
use arrow_ord::sort::{SortColumn, lexsort_to_indices};
use arrow_schema::{Schema, SchemaRef, SortOptions};
use datafusion::common::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::StreamExt;

use super::memory::WorkMemory;
use super::shape::{Breaker, drained, empty, work};
use super::{drain, external};
use crate::engine::lower::HIDDEN;
use crate::error::{OmniError, Result};

/// One key of the order: a column of the input, its direction and where
/// nulls go. `types` makes the column an edge identity ordered by its type's
/// stable type id, which a rename never reorders: a column of type names,
/// or an edge object ([`TypeOrder::identity`]).
#[derive(Debug, Clone)]
pub(crate) struct SortKey {
    pub(crate) column: String,
    pub(crate) descending: bool,
    pub(crate) nulls_first: bool,
    pub(crate) types: Option<Arc<TypeOrder>>,
}

/// Each edge type's stable type id by its name, in one accepted catalog: the
/// order of the type part of an edge identity (the GQ 3 RFC, `Order`). A
/// name is a value, ordered as text; an identity's type is ordered by this.
#[derive(Debug)]
pub(crate) struct TypeOrder(std::collections::HashMap<String, u64>);

impl TypeOrder {
    pub(crate) fn of(catalog: &omnigraph_compiler::catalog::Catalog) -> Result<Self> {
        catalog
            .edge_types
            .keys()
            .map(|name| {
                catalog
                    .edge_type_id(name)
                    .map(|id| (name.clone(), id.get()))
                    .ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "edge type `{name}` has no stable type id in the accepted catalog"
                        ))
                    })
            })
            .collect::<Result<_>>()
            .map(Self)
    }

    /// The columns that order `values` as edge identities: a column of type
    /// names as their stable type ids; an edge object (a struct with `@type`
    /// and `@id` members) as its type's stable id, then its `@id`.
    pub(crate) fn identity(
        &self,
        values: &arrow_array::ArrayRef,
    ) -> Result<Vec<arrow_array::ArrayRef>> {
        let Some(object) = values.as_any().downcast_ref::<arrow_array::StructArray>() else {
            return Ok(vec![self.ids(values)?]);
        };
        let member = |name: &str| {
            object.column_by_name(name).cloned().ok_or_else(|| {
                OmniError::manifest_internal(format!("an edge object has no `{name}` member"))
            })
        };
        let types = member(omnigraph_compiler::traversal::EDGE_TYPE_META)?;
        Ok(vec![
            self.ids(&types)?,
            member(omnigraph_compiler::SYSTEM_COLUMNS_META.id)?,
        ])
    }

    /// `names`, a column of edge type names, as their stable type ids.
    fn ids(&self, names: &arrow_array::ArrayRef) -> Result<arrow_array::ArrayRef> {
        let names = names
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .ok_or_else(|| OmniError::manifest_internal("an edge type column is not text"))?;
        let ids = names
            .iter()
            .map(|name| {
                name.map(|name| {
                    self.0.get(name).copied().ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "edge type `{name}` is not in the accepted catalog"
                        ))
                    })
                })
                .transpose()
            })
            .collect::<Result<arrow_array::UInt64Array>>()?;
        Ok(Arc::new(ids))
    }
}

pub(crate) struct SortExec {
    input: Arc<dyn ExecutionPlan>,
    keys: Vec<SortKey>,
    fetch: Option<usize>,
    /// A fetch of zero pulls its input to the end: an expression below it
    /// can fail, and a failing row refuses the read under any fetch (A3).
    drains: bool,
    /// The input columns the output keeps, in input order.
    visible: Vec<usize>,
    shape: Breaker,
    metrics: ExecutionPlanMetricsSet,
}

impl SortExec {
    pub(crate) fn try_new(
        input: Arc<dyn ExecutionPlan>,
        keys: Vec<SortKey>,
        fetch: Option<usize>,
        drains: bool,
    ) -> Result<Self> {
        let input_schema = input.schema();
        for key in &keys {
            if input_schema.column_with_name(&key.column).is_none() {
                return Err(OmniError::manifest_internal(format!(
                    "the sort key column '{}' is not in the sort input",
                    key.column
                )));
            }
        }
        let visible: Vec<usize> = input_schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| !field.name().starts_with(HIDDEN))
            .map(|(index, _)| index)
            .collect();
        let schema = Arc::new(Schema::new(
            visible
                .iter()
                .map(|index| input_schema.field(*index).clone())
                .collect::<Vec<_>>(),
        ));
        Ok(Self {
            input,
            keys,
            fetch,
            drains,
            visible,
            shape: Breaker::new(schema),
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl fmt::Debug for SortExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SortExec")
            .field("keys", &self.keys)
            .field("fetch", &self.fetch)
            .field("drains", &self.drains)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for SortExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let keys: Vec<String> = self
            .keys
            .iter()
            .map(|key| {
                format!(
                    "{} {} NULLS {}",
                    key.column,
                    if key.descending { "DESC" } else { "ASC" },
                    if key.nulls_first { "FIRST" } else { "LAST" }
                )
            })
            .collect();
        write!(f, "SortExec: [{}]", keys.join(", "))?;
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={fetch}")?;
            if fetch == 0 && self.drains {
                f.write_str(", drains")?;
            }
        }
        Ok(())
    }
}

impl ExecutionPlan for SortExec {
    no_physical_expressions!();

    fn name(&self) -> &str {
        "SortExec"
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.shape.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        assert_eq!(children.len(), 1, "SortExec has one child");
        Ok(Arc::new(
            Self::try_new(
                children.pop().expect("one child"),
                self.keys.clone(),
                self.fetch,
                self.drains,
            )
            .map_err(external)?,
        ))
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        assert_eq!(partition, 0, "SortExec has one partition");
        if self.fetch == Some(0) {
            if self.drains {
                let input = self.input.execute(0, ctx)?;
                return Ok(drained(&self.metrics, self.schema(), input));
            }
            return Ok(empty(&self.metrics, self.schema()));
        }
        let input_schema = self.input.schema();
        let input = self.input.execute(0, Arc::clone(&ctx))?;
        let memory = work(ctx, "SortExec", &self.metrics)?;
        let keys = Arc::new(self.keys.clone());
        let fetch = self.fetch;
        let visible = self.visible.clone();
        Ok(self
            .shape
            .stream(memory, &self.metrics, move |reservation| async move {
                let sorted = match fetch {
                    Some(fetch) => top_k(input, &input_schema, &keys, fetch, &reservation).await?,
                    None => {
                        let batches = drain(input, &reservation).await?;
                        let batch = reservation.concat(&input_schema, &batches)?;
                        reservation
                            .blocking(move |reservation| async move {
                                sorted(&batch, &keys, None, &reservation)
                            })
                            .await?
                    }
                };
                Ok(sorted.project(&visible)?)
            }))
    }
}

/// `batch` in the order of `keys`, the first `fetch` rows when bounded,
/// admitted and held under `memory`.
fn sorted(
    batch: &RecordBatch,
    keys: &[SortKey],
    fetch: Option<usize>,
    memory: &WorkMemory,
) -> DfResult<RecordBatch> {
    let mut columns = Vec::with_capacity(keys.len());
    for key in keys {
        let values = batch.column_by_name(&key.column).ok_or_else(|| {
            external(OmniError::manifest_internal(format!(
                "the sort key column '{}' left the sort input",
                key.column
            )))
        })?;
        let values = match &key.types {
            Some(types) => types.identity(values).map_err(external)?,
            None => vec![Arc::clone(values)],
        };
        let options = Some(SortOptions {
            descending: key.descending,
            nulls_first: key.nulls_first,
        });
        columns.extend(
            values
                .into_iter()
                .map(|values| SortColumn { values, options }),
        );
    }
    memory.entries::<u32>(batch.num_rows())?;
    let indices = if columns.is_empty() {
        let rows = fetch.map_or(batch.num_rows(), |fetch| fetch.min(batch.num_rows()));
        let rows = u32::try_from(rows).map_err(|_| {
            external(OmniError::manifest_internal(
                "sort input exceeds row index range",
            ))
        })?;
        UInt32Array::from_iter_values(0..rows)
    } else {
        lexsort_to_indices(&columns, fetch)?
    };
    memory.permute(batch, &indices)
}

/// The best `fetch` rows of `input` under `keys`: each batch is merged into
/// the rows kept so far and released, the kept rows held under their own
/// lease until the next merge replaces them.
async fn top_k(
    mut input: SendableRecordBatchStream,
    schema: &SchemaRef,
    keys: &Arc<Vec<SortKey>>,
    fetch: usize,
    reservation: &Arc<WorkMemory>,
) -> DfResult<RecordBatch> {
    let mut kept: Option<(RecordBatch, WorkMemory)> = None;
    while let Some(batch) = input.next().await {
        let batch = batch?;
        reservation.metric("input_rows", batch.num_rows());
        if batch.num_rows() == 0 {
            continue;
        }
        let previous = kept.take();
        let keys = Arc::clone(keys);
        let schema = Arc::clone(schema);
        kept = Some(
            reservation
                .blocking(move |reservation| async move {
                    let step = reservation.child("sort step")?;
                    step.hold(&batch)?;
                    let merged = match &previous {
                        None => batch,
                        Some((kept, _)) => step.concat(&schema, &[kept.clone(), batch])?,
                    };
                    let next = sorted(&merged, &keys, Some(fetch), &step)?;
                    let retained = reservation.child("sort retained")?;
                    retained.output(&next)?;
                    drop(previous);
                    Ok((next, retained))
                })
                .await?,
        );
    }
    Ok(match kept {
        Some((batch, retained)) => {
            reservation.hold(&batch)?;
            drop(retained);
            batch
        }
        None => RecordBatch::new_empty(Arc::clone(schema)),
    })
}
