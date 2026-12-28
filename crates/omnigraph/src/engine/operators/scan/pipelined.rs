//! The pipelined path of every unranked table read: bounded Lance batches,
//! each sieved by the `RuntimeFilter` a marking parent left (a contains join),
//! prefixed, conformed, gathered up to the session's batch rows or the byte
//! target and sent, so the scan never holds the table, a consumer that stops
//! early (a `limit`) stops the read, and a table of many small fragments still
//! reaches its consumer in full-size batches.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::Result as DfResult;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::{ExecutionPlan, SendableRecordBatchStream};
use futures::StreamExt;

use super::ScanExec;
use super::runtime_filter::{RuntimeFilter, count_unsieved, lance_batch, scan_counters};
use crate::engine::operators::memory::{WorkMemory, held_bytes};
use crate::engine::operators::shape::{BatchSender, Source, work};
use crate::engine::operators::{conform, external};
use crate::engine::planned_scans::PlannedScans;
use crate::engine::scan::{NodeRead, add_null_blob_columns, prefix_batch};
use crate::engine::search::SearchMode;

/// The pool owner of one streamed batch's hold, from its sieve to its send.
const SCAN_BATCH: &str = "v2 scan batch";
/// The pool owner of the Lance batch being sieved.
const SCAN_INPUT: &str = "v2 scan input";

/// Whether a table read under `mode` streams: it ranks nothing.
pub(super) fn streams(mode: &SearchMode) -> bool {
    mode.bm25.is_none() && mode.nearest.is_none()
}

impl ScanExec {
    /// The table read as a pipeline over `stream_batches`, under the filter a
    /// marking parent left in the slot (`None` when it left none or the scan
    /// is unmarked); only a marked scan counts what its filter read.
    pub(super) fn execute_pipelined(
        &self,
        mode: SearchMode,
        filter: Option<RuntimeFilter>,
        ctx: Arc<TaskContext>,
        shape: &Source,
    ) -> DfResult<SendableRecordBatchStream> {
        let declared: SchemaRef = self.schema();
        let type_name = self.type_name.clone();
        let binding = self.binding.clone();
        let filters = self.filters.clone();
        let projection = self.projection.clone();
        let params = Arc::clone(&self.params);
        let snapshot = self.snapshot.clone();
        let catalog = Arc::clone(&self.catalog);
        let memory = work(ctx, "ScanExec", &self.metrics)?;
        memory.metric("input_rows", 0);
        let marked = self.runtime_filter.is_some();
        let gather_rows = self.gather_rows;
        let planned = self.planned.clone();
        if marked {
            scan_counters(&memory, filter.is_some());
        }
        Ok(
            shape.stream(memory, &self.metrics, move |memory, sender| async move {
                let read = NodeRead::resolve(
                    &type_name,
                    &filters,
                    &params,
                    &snapshot,
                    &catalog,
                    &mode,
                    projection.as_ref(),
                    &memory,
                )
                .await
                .map_err(external)?;
                stream_batches(
                    read,
                    filter.as_ref(),
                    marked,
                    gather_rows,
                    &binding,
                    &declared,
                    &memory,
                    &sender,
                    &planned,
                )
                .await
            }),
        )
    }
}

/// The batches of `read` under `declared`, each sieved by `filter` under its
/// own `SCAN_BATCH` charge (a mixed selection's copy admitted before it is
/// built); an emptied batch is skipped, and the Lance batch let go. Kept rows
/// gather under one charge until they reach the session's batch rows (or the
/// `gather_rows` of a `Limit` over the scan) or the byte target and leave as
/// one batch: Lance yields a batch per fragment, and a per-batch consumer (a
/// traversal's index lookup) would otherwise pay once per fragment. On an
/// unmarked read with no pushed filter, `gather_rows` is also Lance's limit.
/// `marked` scans record the runtime-filter counters, unfiltered reads too.
async fn stream_batches(
    read: NodeRead<'_>,
    filter: Option<&RuntimeFilter>,
    marked: bool,
    gather_rows: Option<usize>,
    binding: &str,
    declared: &SchemaRef,
    memory: &WorkMemory,
    sender: &BatchSender,
    planned: &PlannedScans,
) -> DfResult<()> {
    if read.proven_empty {
        return Ok(());
    }
    let bytes = memory.batch_bytes();
    // A `Limit` over an unfiltered, unsieved read also reaches Lance: with no
    // filter and no ordering it plans only the fragments that hold the first
    // live rows, from the manifest's counts, instead of opening up to its
    // `fragment_readahead` fragments before the engine drops the stream. A
    // pushed or runtime filter keeps the early stop alone (Lance pushes no
    // limit through a filter, and the sieve runs after Lance).
    let lance_limit = gather_rows
        .filter(|_| filter.is_none() && !marked && read.reads_every_row())
        .map(|rows| i64::try_from(rows).unwrap_or(i64::MAX));
    let plan = read
        .unranked_plan(lance_batch(bytes), lance_limit, planned)
        .await
        .map_err(external)?;
    let (_plan, mut stream) = memory.stream(plan)?;
    let in_flight = memory.child(SCAN_INPUT)?;
    let mut inert = false;
    let mut gathered = Gathered::new(memory, gather_rows)?;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        in_flight.hold(&batch)?;
        let work = Arc::new(memory.child(SCAN_BATCH)?);
        let kept = match filter {
            Some(filter) => filter.keep(&batch, &work, SCAN_BATCH, &mut inert)?,
            None => {
                if marked {
                    count_unsieved(&work, &batch);
                }
                batch.clone()
            }
        };
        if kept.num_rows() > 0 {
            work.hold(&kept)?;
            let kept = if read.columns.has_blobs {
                work.grow(
                    read.node_type
                        .blob_properties
                        .len()
                        .saturating_mul(kept.num_rows().saturating_mul(8).saturating_add(128)),
                )?;
                let kept = add_null_blob_columns(&kept, read.node_type).map_err(external)?;
                work.hold(&kept)?;
                kept
            } else {
                kept
            };
            let prefixed = prefix_batch(&kept, binding).map_err(external)?;
            let batch = conform(prefixed, declared).map_err(external)?;
            if gathered.push(batch)? {
                gathered.send(declared, memory, sender).await?;
            }
        }
        in_flight.release_work();
    }
    gathered.send(declared, memory, sender).await
}

/// Kept batches waiting to leave as one, held under their own `SCAN_BATCH`
/// charge until the send hands it to the consumer.
struct Gathered {
    work: Arc<WorkMemory>,
    batches: Vec<RecordBatch>,
    rows: usize,
    bytes: usize,
    /// The session's batch rows, or the rows of a `Limit` over the scan.
    row_target: usize,
    byte_target: usize,
}

impl Gathered {
    fn new(memory: &WorkMemory, gather_rows: Option<usize>) -> DfResult<Self> {
        let rows = memory.batch_rows();
        Ok(Self {
            work: Arc::new(memory.child(SCAN_BATCH)?),
            batches: Vec::new(),
            rows: 0,
            bytes: 0,
            row_target: gather_rows.map_or(rows, |limit| limit.min(rows)),
            byte_target: memory.batch_bytes(),
        })
    }

    /// Hold `batch` and add it; `true` once the gathered rows reach the row
    /// target or the charge of holding them the byte target.
    fn push(&mut self, batch: RecordBatch) -> DfResult<bool> {
        self.work.hold(&batch)?;
        self.rows += batch.num_rows();
        self.bytes = self.bytes.saturating_add(held_bytes(&batch));
        self.batches.push(batch);
        Ok(self.rows >= self.row_target || self.bytes >= self.byte_target)
    }

    /// Send what is gathered as one batch (concatenated under the charge,
    /// which then holds only the result) and start again; nothing when empty.
    async fn send(
        &mut self,
        declared: &SchemaRef,
        memory: &WorkMemory,
        sender: &BatchSender,
    ) -> DfResult<()> {
        if self.batches.is_empty() {
            return Ok(());
        }
        let next = Self {
            work: Arc::new(memory.child(SCAN_BATCH)?),
            batches: Vec::new(),
            rows: 0,
            bytes: 0,
            row_target: self.row_target,
            byte_target: self.byte_target,
        };
        let gathered = std::mem::replace(self, next);
        let batch = match <[RecordBatch; 1]>::try_from(gathered.batches) {
            Ok([batch]) => batch,
            Err(batches) => gathered.work.concat(declared, &batches)?,
        };
        gathered.work.output(&batch)?;
        sender.send(batch, gathered.work).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::operators::fixtures::{context, text_batch};

    /// Reads the pool while the gatherer holds its batches; a case sees rows and errors only.
    #[test]
    fn one_row_batches_gather_no_further_than_the_byte_target() {
        let (pool, ctx) = context(1 << 20, 8_192);
        let memory = WorkMemory::new(ctx, "test scan").unwrap();
        let mut gathered = Gathered::new(&memory, None).unwrap();
        let target = gathered.byte_target;
        let batch = || text_batch(["p.id", "p.text"], &[("p0", "x")]);
        while !gathered.push(batch()).unwrap() {}
        let holding = pool.reserved();
        drop(gathered);
        // The allocation registry stays reserved beside what the gatherer held.
        let held = holding - pool.reserved();
        assert!(
            held <= target + held_bytes(&batch()),
            "{held} bytes held under a target of {target}"
        );
    }
}
