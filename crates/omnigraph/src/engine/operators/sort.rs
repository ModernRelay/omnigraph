//! `SortExec`: a `Sort` node's total order. With a `fetch`, a streaming
//! top-k: every input batch is merged into the retained best `fetch` rows and
//! released, so the pool's steady state is one batch and `fetch` rows, with
//! the merge's transient copies on top. A `fetch` within the leading
//! `fetch_per` keys keeps that many rows of each run equal on them: input
//! gathers until it outweighs the rows kept and is cut together with them, so
//! the pool holds at most about twice the answer and one batch. Without one, the whole input is held
//! under the query pool (no spill) and sorted once. The columns the
//! projection below carried for the sort alone (the `HIDDEN` prefix) leave
//! here.

use std::fmt;
use std::sync::Arc;

use arrow_array::{BooleanArray, RecordBatch, UInt32Array};
use arrow_ord::partition::partition;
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
use super::shape::{Breaker, empty, work};
use super::{drain, external};
use crate::engine::lower::HIDDEN;
use crate::error::{OmniError, Result};

/// One key of the order: a column of the input, its direction and where
/// nulls go.
#[derive(Debug, Clone)]
pub(crate) struct SortKey {
    pub(crate) column: String,
    pub(crate) descending: bool,
    pub(crate) nulls_first: bool,
}

pub(crate) struct SortExec {
    input: Arc<dyn ExecutionPlan>,
    keys: Vec<SortKey>,
    fetch: Option<usize>,
    fetch_per: usize,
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
        fetch_per: usize,
    ) -> Result<Self> {
        if fetch_per > keys.len() {
            return Err(OmniError::manifest_internal(format!(
                "a sort on {} keys cuts within {fetch_per} of them",
                keys.len()
            )));
        }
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
            fetch_per,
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
            .field("fetch_per", &self.fetch_per)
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
        }
        if self.fetch_per > 0 {
            write!(f, " within {} keys", self.fetch_per)?;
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
                self.fetch_per,
            )
            .map_err(external)?,
        ))
    }

    /// The most rows of the whole output, which a cut within keys does not
    /// bound.
    fn fetch(&self) -> Option<usize> {
        self.fetch.filter(|_| self.fetch_per == 0)
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        assert_eq!(partition, 0, "SortExec has one partition");
        if self.fetch == Some(0) {
            return Ok(empty(&self.metrics, self.schema()));
        }
        let input_schema = self.input.schema();
        let input = self.input.execute(0, Arc::clone(&ctx))?;
        let memory = work(ctx, "SortExec", &self.metrics)?;
        let keys = Arc::new(self.keys.clone());
        let fetch = self.fetch;
        let fetch_per = self.fetch_per;
        let visible = self.visible.clone();
        Ok(self
            .shape
            .stream(memory, &self.metrics, move |reservation| async move {
                let sorted = match fetch {
                    Some(fetch) if fetch_per > 0 => {
                        top_k_within(input, &input_schema, &keys, fetch, fetch_per, &reservation)
                            .await?
                    }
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
    let columns = keys
        .iter()
        .map(|key| {
            let values = batch.column_by_name(&key.column).ok_or_else(|| {
                external(OmniError::manifest_internal(format!(
                    "the sort key column '{}' left the sort input",
                    key.column
                )))
            })?;
            Ok(SortColumn {
                values: Arc::clone(values),
                options: Some(SortOptions {
                    descending: key.descending,
                    nulls_first: key.nulls_first,
                }),
            })
        })
        .collect::<DfResult<Vec<_>>>()?;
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

/// The best `fetch` rows of each run of `input` equal on the first `within`
/// keys, all runs in the order of `keys`. Every run's rows are kept, so a cut
/// after each batch would sort the answer once per batch: input gathers until
/// it holds as many rows as were kept, which sorts each row a logarithmic
/// number of times.
async fn top_k_within(
    mut input: SendableRecordBatchStream,
    schema: &SchemaRef,
    keys: &Arc<Vec<SortKey>>,
    fetch: usize,
    within: usize,
    reservation: &Arc<WorkMemory>,
) -> DfResult<RecordBatch> {
    let cut = |rows: Vec<RecordBatch>, held: Vec<WorkMemory>| {
        let (keys, schema) = (Arc::clone(keys), Arc::clone(schema));
        reservation.blocking(move |reservation| async move {
            let step = reservation.child("sort step")?;
            let merged = step.concat(&schema, &rows)?;
            let ordered = sorted(&merged, &keys, None, &step)?;
            let next = first_of_each_run(&ordered, &keys[..within], fetch, &step)?;
            let retained = reservation.child("sort retained")?;
            retained.output(&next)?;
            drop(held);
            Ok((next, retained))
        })
    };
    let mut rows: Vec<RecordBatch> = Vec::new();
    let mut held: Vec<WorkMemory> = Vec::new();
    let mut kept = 0;
    let mut gathered = 0;
    while let Some(batch) = input.next().await {
        let batch = batch?;
        reservation.metric("input_rows", batch.num_rows());
        if batch.num_rows() == 0 {
            continue;
        }
        let charge = reservation.child("sort gathered")?;
        charge.hold(&batch)?;
        gathered += batch.num_rows();
        rows.push(batch);
        held.push(charge);
        if gathered >= kept {
            let (next, retained) =
                cut(std::mem::take(&mut rows), std::mem::take(&mut held)).await?;
            (kept, gathered) = (next.num_rows(), 0);
            rows.push(next);
            held.push(retained);
        }
    }
    if rows.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    let (batch, retained) = if gathered == 0 {
        (rows.remove(0), held.remove(0))
    } else {
        cut(rows, held).await?
    };
    reservation.hold(&batch)?;
    drop(retained);
    Ok(batch)
}

/// The first `fetch` rows of each run of `ordered` equal on `keys`.
fn first_of_each_run(
    ordered: &RecordBatch,
    keys: &[SortKey],
    fetch: usize,
    memory: &WorkMemory,
) -> DfResult<RecordBatch> {
    let columns = keys
        .iter()
        .map(|key| {
            ordered.column_by_name(&key.column).cloned().ok_or_else(|| {
                external(OmniError::manifest_internal(format!(
                    "the sort key column '{}' left the sort input",
                    key.column
                )))
            })
        })
        .collect::<DfResult<Vec<_>>>()?;
    let runs = partition(&columns)?.ranges();
    if runs.iter().all(|run| run.len() <= fetch) {
        return Ok(ordered.clone());
    }
    memory.entries::<bool>(ordered.num_rows())?;
    let keep: BooleanArray = runs
        .into_iter()
        .flat_map(|run| (0..run.len()).map(move |place| Some(place < fetch)))
        .collect();
    memory.filter(ordered, &keep)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::operators::fixtures::{context, texts};
    use crate::engine::operators::memory::WorkMemory;
    use arrow_array::StringArray;

    const NAMES: [&str; 2] = ["run", "rank"];

    fn keys() -> Vec<SortKey> {
        NAMES
            .map(|column| SortKey {
                column: column.to_string(),
                descending: column == "rank",
                nulls_first: true,
            })
            .to_vec()
    }

    async fn first_within(
        rows: &[(String, String)],
        batch: usize,
        fetch: usize,
        limit: usize,
    ) -> Result<Vec<(String, String)>> {
        let rows: Vec<_> = rows.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
        let batches: Vec<_> = rows.chunks(batch).collect();
        let (_pool, ctx) = context(limit, batch);
        let sort = SortExec::try_new(texts(NAMES, &batches), keys(), Some(fetch), 1)?;
        let schema = sort.schema();
        let memory = WorkMemory::new(Arc::clone(&ctx), "test").map_err(OmniError::datafusion)?;
        let mut stream = sort.execute(0, ctx).map_err(|error| memory.error(error))?;
        let mut out = Vec::new();
        while let Some(batch) = stream.next().await {
            out.push(batch.map_err(|error| memory.error(error))?);
        }
        let out = arrow_select::concat::concat_batches(&schema, &out).unwrap();
        let text = |at: usize| {
            out.column(at)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
        };
        Ok((0..out.num_rows())
            .map(|row| {
                (
                    text(0).value(row).to_string(),
                    text(1).value(row).to_string(),
                )
            })
            .collect())
    }

    fn shuffled(runs: usize, rows: usize) -> Vec<(String, String)> {
        let mut state = 0x2545_f491_4f6c_dd1d_u64;
        (0..rows)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let run = (state >> 8) as usize % runs;
                (format!("{run:03}"), format!("{:020}", state >> 20))
            })
            .collect()
    }

    /// The cut taken batch by batch is the cut of the whole input sorted.
    #[tokio::test]
    async fn a_cut_within_keys_keeps_the_best_of_every_run() {
        let rows = shuffled(17, 900);
        let mut ordered = rows.clone();
        ordered.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
        for (batch, fetch) in [(1, 1), (7, 3), (64, 1), (64, 50), (900, 4), (64, 1000)] {
            let mut place: std::collections::HashMap<&str, usize> = Default::default();
            let expected: Vec<_> = ordered
                .iter()
                .filter(|(run, _)| {
                    let seen = place.entry(run).or_default();
                    *seen += 1;
                    *seen <= fetch
                })
                .cloned()
                .collect();
            let kept = first_within(&rows, batch, fetch, 64 << 20).await.unwrap();
            assert_eq!(kept, expected, "batch {batch}, fetch {fetch}");
        }
    }

    /// One run of many rows holds what it keeps: a pool the whole input does
    /// not fit in is enough.
    #[tokio::test]
    async fn a_cut_within_keys_does_not_hold_the_input() {
        let rows = shuffled(1, 60_000);
        let limit = 1 << 20;
        assert_eq!(first_within(&rows, 512, 5, limit).await.unwrap().len(), 5);
        let error = first_within(&rows, 512, 60_000, limit).await.unwrap_err();
        assert!(
            matches!(error, OmniError::ResourceLimitExceeded { .. }),
            "{error:?}"
        );
    }
}
