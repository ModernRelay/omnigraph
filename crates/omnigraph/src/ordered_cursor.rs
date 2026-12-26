//! Id-ordered walks over one pinned dataset that never sort payload columns.
//!
//! Every id-ordered walk over complete rows (branch merge, the change feed,
//! export) runs in two phases so no payload column reaches a SortExec input:
//!
//! 1. a narrow bounded ordered scan sorts only `id` + `_rowid` + `_rowaddr`
//!    (a few dozen bytes per row, far below the ordered-scan single-batch
//!    hard cap), then
//! 2. sorted keys are hydrated back into complete rows in bounded chunks via
//!    an unordered, fragment-scoped scan filtered to the chunk's exact
//!    `_rowaddr` set against the same pinned dataset. The scan's decode is
//!    byte-governed and streamed, every retained batch is compacted and
//!    hard-charged, and an over-budget chunk aborts and retries with half the
//!    rows, so the per-chunk memory bound holds for any row-width shape.
//!
//! Sorting complete rows instead trips the hard cap in two ways: a row wider
//! than the cap, and an ordinary row arriving as a one-row slice of a larger
//! decoded batch. Lance's byte-targeted scan slices without copying and sizes
//! each remaining slice by its whole parent buffer, so it keeps re-slicing
//! the tail down to single rows that the cap then measures at the parent's
//! size.

use std::collections::{HashMap, HashSet};
use std::pin::Pin;

use arrow_array::{Array, RecordBatch, StringArray, UInt64Array};
use datafusion::prelude::{Expr, col, lit};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::scanner::{ColumnOrdering, DatasetRecordBatchStream};
use lance_table::format::Fragment;

use crate::error::{OmniError, Result};
use crate::storage_layer::{KEYED_WRITE_MAX_BYTES, KEYED_WRITE_MAX_ROWS};
use crate::table_store::TableStore;

/// Per-chunk decoded-byte planning target when hydrating sorted keys back
/// into complete logical rows. Planning uses the widest per-row average this
/// cursor has measured (decayed geometrically so one wide region does not
/// force single-row chunks over a later narrow tail) — but planning is an
/// efficiency knob only. The memory bound does not depend on it: chunk
/// hydration streams through a byte-governed scan and hard-charges every
/// retained batch, so an over-budget chunk is dropped mid-stream and retried
/// with half the rows regardless of how it was planned.
pub(crate) const HYDRATION_CHUNK_TARGET_BYTES: u64 = KEYED_WRITE_MAX_BYTES;
/// Hard retained-byte ceiling for one hydration chunk. Crossing it aborts
/// the chunk's scan and halves the row count (down to one row, which is
/// always accepted — a single indivisible row must hydrate whatever its
/// width; the staging writer's per-row envelope remains the authority for
/// what a merge may actually write). Peak resident hydration is therefore
/// bounded by this ceiling plus one in-flight scanner batch for every data
/// shape, including widths no sampling could have predicted.
pub(crate) const HYDRATION_CHUNK_HARD_BYTES: u64 = 2 * KEYED_WRITE_MAX_BYTES;
/// First-chunk row count before any width measurement exists.
pub(crate) const HYDRATION_CHUNK_SEED_ROWS: usize = 4;
/// Row and decoded-byte targets for the hydration scan's emitted batches.
/// Small batches make the hard charge granular: the accumulation check runs
/// per batch, so the one uncharged in-flight batch stays near this byte
/// target (an indivisible row still arrives as its own batch).
const HYDRATION_SCAN_BATCH_ROWS: usize = 1024;
pub(crate) const HYDRATION_SCAN_BATCH_BYTES: u64 = 8 * 1024 * 1024;

pub(crate) fn row_id_at(batch: &RecordBatch, row: usize, id_col: &str) -> Result<String> {
    row_id_ref(batch, row, id_col).map(str::to_string)
}

/// The id of `row` borrowed from `batch`, for a comparison that keeps no copy.
pub(crate) fn row_id_ref<'a>(batch: &'a RecordBatch, row: usize, id_col: &str) -> Result<&'a str> {
    let ids = batch
        .column_by_name(id_col)
        .ok_or_else(|| OmniError::manifest(format!("batch missing '{id_col}' column")))?
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| OmniError::manifest(format!("'{id_col}' column is not Utf8")))?;
    Ok(ids.value(row))
}

/// First key at or above `target` in the unconsumed suffix.
fn lower_bound(keys: &RecordBatch, id_col: &str, mut low: usize, target: &str) -> Result<usize> {
    let mut high = keys.num_rows();
    while low < high {
        let middle = low + (high - low) / 2;
        if row_id_ref(keys, middle, id_col)? < target {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    Ok(low)
}

/// The rows of `batches` at `order` (`(batch, row)` pairs), in that order,
/// as one batch: a single interleave that copies each picked row once.
fn ordered_rows(batches: &[RecordBatch], order: &[(usize, usize)]) -> Result<RecordBatch> {
    let batches: Vec<&RecordBatch> = batches.iter().collect();
    arrow_select::interleave::interleave_record_batch(&batches, order)
        .map_err(OmniError::arrow_internal)
}

/// The key filter of an ordered walk: a SQL predicate or a structured one.
pub(crate) enum KeyFilter<'a> {
    Sql(&'a str),
    Expr(Expr),
}

/// What an ordered walk reads and how coarsely it plans.
pub(crate) struct KeyOrder<'a> {
    /// Restrict the walk to exactly these physical fragments.
    pub(crate) fragments: Option<Vec<Fragment>>,
    pub(crate) filter: Option<KeyFilter<'a>>,
    /// Scanner targets for the narrow key scan.
    pub(crate) key_batch_rows: usize,
    pub(crate) key_batch_bytes: u64,
    /// Planning ceilings for one hydration chunk. The hard retained-byte
    /// ceiling applies regardless.
    pub(crate) chunk_rows: usize,
    pub(crate) chunk_bytes: u64,
}

impl KeyOrder<'_> {
    /// A full walk at the keyed-write envelope.
    pub(crate) fn full() -> Self {
        Self {
            fragments: None,
            filter: None,
            key_batch_rows: KEYED_WRITE_MAX_ROWS,
            key_batch_bytes: KEYED_WRITE_MAX_BYTES,
            chunk_rows: KEYED_WRITE_MAX_ROWS,
            chunk_bytes: HYDRATION_CHUNK_TARGET_BYTES,
        }
    }
}

/// Who walks, for error context: the operation, the table, the snapshot role.
#[derive(Debug, Clone)]
pub(crate) struct WalkSubject {
    pub(crate) operation: &'static str,
    pub(crate) table: String,
    pub(crate) role: &'static str,
}

/// One complete row in key order: a position in a hydrated batch. `chunk`
/// increments with every hydrated chunk, so `(chunk, batch_index)` names one
/// batch for a consumer that caches per-batch preparation.
#[derive(Debug, Clone)]
pub(crate) struct HydratedRow {
    pub(crate) id: String,
    pub(crate) batch: RecordBatch,
    pub(crate) row_index: usize,
    pub(crate) chunk: u64,
    pub(crate) batch_index: usize,
}

/// One hydrated chunk: the scanned batches plus the (batch, row) position of
/// every sorted key, so rows are emitted in key order without interleaving
/// or copying batch data.
struct HydratedChunk {
    batches: Vec<RecordBatch>,
    order: Vec<(usize, usize)>,
}

/// Outcome of one bounded chunk-scan attempt.
enum ChunkScan {
    Complete {
        chunk: HydratedChunk,
        bytes: u64,
    },
    OverBudget {
        retained_bytes: u64,
        retained_rows: usize,
    },
}

/// An id-ordered stream of one pinned dataset's complete rows; see the
/// module documentation. Blob columns arrive as descriptors and `_rowid` /
/// `_rowaddr` ride along on every hydrated row.
pub(crate) struct OrderedRowCursor {
    key_stream: Option<Pin<Box<DatasetRecordBatchStream>>>,
    dataset: Option<Dataset>,
    subject: WalkSubject,
    id_col: &'static str,
    chunk_rows: usize,
    chunk_bytes: u64,
    key_batch: Option<RecordBatch>,
    key_row: usize,
    hydrated: Option<HydratedChunk>,
    hydrated_pos: usize,
    chunks: u64,
    /// Widest measured per-row average, decayed by half at each observation
    /// so planning recovers geometrically after a wide region. Zero until the
    /// first measurement; the seed row count governs until then. Planning
    /// only — the retained-byte ceiling is enforced independently.
    max_row_bytes: u64,
}

impl OrderedRowCursor {
    /// Open a walk over `dataset` (none: an empty walk).
    pub(crate) async fn open(
        dataset: Option<Dataset>,
        order: KeyOrder<'_>,
        subject: WalkSubject,
        id_col: &'static str,
    ) -> Result<Self> {
        let KeyOrder {
            fragments,
            filter,
            key_batch_rows,
            key_batch_bytes,
            chunk_rows,
            chunk_bytes,
        } = order;
        let empty_scope = fragments.as_ref().is_some_and(Vec::is_empty);
        let key_stream = match &dataset {
            Some(ds) if !empty_scope => {
                // A filtered or fragment-scoped scan is not a full-table
                // scan; record no cursor-scan probe, so probe-count
                // assertions keep counting full walks only.
                if filter.is_none() && fragments.is_none() {
                    crate::instrumentation::record_ordered_cursor_scan(
                        key_batch_rows,
                        key_batch_bytes,
                    );
                }
                let (sql, expr) = match filter {
                    Some(KeyFilter::Sql(sql)) => (Some(sql), None),
                    Some(KeyFilter::Expr(expr)) => (None, Some(expr)),
                    None => (None, None),
                };
                Some(Box::pin(
                    TableStore::scan_stream_with(
                        ds,
                        Some(&[id_col]),
                        sql,
                        Some(vec![ColumnOrdering::asc_nulls_last(id_col.to_string())]),
                        true,
                        move |scanner| {
                            if let Some(fragments) = fragments {
                                scanner.with_fragments(fragments);
                            }
                            if let Some(expr) = expr {
                                scanner.filter_expr(expr);
                            }
                            scanner.batch_size(key_batch_rows);
                            scanner.batch_size_bytes(key_batch_bytes);
                            // `_rowaddr` addresses the hydration scan against
                            // the same pinned version; payload columns
                            // (including Blob descriptors) arrive only there.
                            scanner.with_row_address();
                            Ok(())
                        },
                    )
                    .await?,
                ))
            }
            _ => None,
        };

        Ok(Self {
            key_stream,
            dataset,
            subject,
            id_col,
            chunk_rows: chunk_rows.clamp(1, KEYED_WRITE_MAX_ROWS),
            chunk_bytes: chunk_bytes.clamp(1, HYDRATION_CHUNK_TARGET_BYTES),
            key_batch: None,
            key_row: 0,
            hydrated: None,
            hydrated_pos: 0,
            chunks: 0,
            max_row_bytes: 0,
        })
    }

    /// Attach the table and snapshot role this walk serves to a typed
    /// resource failure. The generic bounded ordered-scan executor cannot know
    /// which snapshot it was reading; this layer is the one that does.
    fn with_scan_context(&self, error: OmniError) -> OmniError {
        let WalkSubject { table, role, .. } = &self.subject;
        match error {
            OmniError::ResourceLimitExceeded {
                resource,
                limit,
                actual,
            } => OmniError::ResourceLimitExceeded {
                resource: format!("{resource} for {table} ({role} snapshot)"),
                limit,
                actual,
            },
            other => other,
        }
    }

    /// Like [`Self::with_scan_context`], additionally naming the sorted-key id
    /// range of the failing hydration. Storage and manifest failures — the
    /// shapes a hydration actually produces — keep their classification and
    /// gain the context in-message via `with_context`.
    fn with_hydration_context(&self, error: OmniError, first_id: &str, last_id: &str) -> OmniError {
        let WalkSubject {
            operation,
            table,
            role,
        } = &self.subject;
        match error {
            OmniError::ResourceLimitExceeded {
                resource,
                limit,
                actual,
            } => OmniError::ResourceLimitExceeded {
                resource: format!(
                    "{resource} for {table} ({role} snapshot, rows '{first_id}'..='{last_id}')"
                ),
                limit,
                actual,
            },
            other => other.with_context(format!(
                "{operation} hydration for {table} ({role} snapshot, rows '{first_id}'..='{last_id}')"
            )),
        }
    }

    fn hydration_internal(&self, detail: impl std::fmt::Display) -> OmniError {
        OmniError::manifest_internal(format!(
            "ordered cursor hydration for {} ({} snapshot) {detail}",
            self.subject.table, self.subject.role
        ))
    }

    /// The next complete row in key order.
    pub(crate) async fn next(&mut self) -> Result<Option<HydratedRow>> {
        if !self.fill().await? {
            return Ok(None);
        }
        self.pop_hydrated().map(Some)
    }

    fn pop_hydrated(&mut self) -> Result<HydratedRow> {
        let chunk = self
            .hydrated
            .as_ref()
            .expect("a row is ready in the current chunk");
        let (batch_index, row_index) = chunk.order[self.hydrated_pos];
        self.hydrated_pos += 1;
        let batch = chunk.batches[batch_index].clone();
        Ok(HydratedRow {
            id: row_id_at(&batch, row_index, self.id_col)?,
            batch,
            row_index,
            chunk: self.chunks,
            batch_index,
        })
    }

    /// Pass over every row whose id sorts below `target` without hydrating
    /// it: the rest of the current hydrated chunk up to `target` is dropped,
    /// and keys not yet hydrated are passed over in the narrow key batches,
    /// each searched for `target` rather than read row by row. The next row
    /// [`Self::next`] answers is the first whose id is `target` or above.
    /// Answers how many rows were passed over.
    async fn skip_below(&mut self, target: &str) -> Result<u64> {
        let mut skipped = 0u64;
        if let Some(chunk) = &self.hydrated {
            while self.hydrated_pos < chunk.order.len() {
                let (batch, row) = chunk.order[self.hydrated_pos];
                if row_id_ref(&chunk.batches[batch], row, self.id_col)? >= target {
                    return Ok(skipped);
                }
                self.hydrated_pos += 1;
                skipped += 1;
            }
            self.hydrated = None;
            self.hydrated_pos = 0;
        }
        loop {
            self.fill_keys().await?;
            let Some(keys) = &self.key_batch else {
                return Ok(skipped);
            };
            let low = lower_bound(keys, self.id_col, self.key_row, target)?;
            skipped += (low - self.key_row) as u64;
            self.key_row = low;
            if low < keys.num_rows() {
                return Ok(skipped);
            }
        }
    }

    /// Borrow the remaining sorted ids without pulling another chunk.
    pub(crate) fn remaining_ids(&self) -> impl Iterator<Item = Result<&str>> + Send {
        let start = self.hydrated_pos;
        let id_col = self.id_col;
        self.hydrated.iter().flat_map(move |chunk| {
            chunk.order[start..]
                .iter()
                .map(move |&(batch, row)| row_id_ref(&chunk.batches[batch], row, id_col))
        })
    }

    /// Intersect this walk with an increasing stream of targets. The caller
    /// will visit `following` in order after `target`. Only exact matches can
    /// enter a hydration request, even at the beginning or end of a run.
    pub(crate) async fn next_matching<'a>(
        &mut self,
        target: &str,
        following: impl Iterator<Item = Result<&'a str>>,
    ) -> Result<Option<HydratedRow>> {
        self.skip_below(target).await?;
        let current = self.remaining_ids().next().transpose()?;
        if let Some(id) = current {
            if id != target {
                return Ok(None);
            }
        } else {
            let Some(keys) = &self.key_batch else {
                return Ok(None);
            };
            if row_id_ref(keys, self.key_row, self.id_col)? != target {
                return Ok(None);
            }

            // Stay inside both current batches. Missing targets are inserts,
            // so leave the next greater key available for a later match.
            let mut positions = vec![self.key_row];
            let mut start = self.key_row + 1;
            for id in following.take(self.planned_chunk_rows() - 1) {
                let id = id?;
                start = lower_bound(keys, self.id_col, start, id)?;
                if start == keys.num_rows() {
                    break;
                }
                if row_id_ref(keys, start, self.id_col)? == id {
                    positions.push(start);
                    start += 1;
                }
            }
            self.hydrate_chunk(&positions).await?;
        }
        self.pop_hydrated().map(Some)
    }

    /// The rest of the current hydrated chunk, or the next one, as a single
    /// batch in key order. For a caller that consumes rows in bulk; it copies
    /// at most one chunk (the hard retained ceiling), once: the rows are
    /// interleaved straight from the hydrated batches, so the chunk and its
    /// ordered copy are the only two resident.
    pub(crate) async fn next_ordered_batch(&mut self) -> Result<Option<RecordBatch>> {
        if !self.fill().await? {
            return Ok(None);
        }
        let chunk = self
            .hydrated
            .take()
            .expect("fill leaves a chunk with rows remaining");
        let order = &chunk.order[self.hydrated_pos..];
        self.hydrated_pos = 0;
        ordered_rows(&chunk.batches, order).map(Some)
    }

    /// Make a hydrated chunk with rows remaining current; false at the end.
    async fn fill(&mut self) -> Result<bool> {
        if let Some(chunk) = &self.hydrated {
            if self.hydrated_pos < chunk.order.len() {
                return Ok(true);
            }
            self.hydrated = None;
            self.hydrated_pos = 0;
        }
        self.fill_keys().await?;
        let Some(keys) = &self.key_batch else {
            return Ok(false);
        };
        let end = (self.key_row + self.planned_chunk_rows()).min(keys.num_rows());
        let positions: Vec<_> = (self.key_row..end).collect();
        self.hydrate_chunk(&positions).await?;
        Ok(true)
    }

    /// Leave the next unconsumed key current, or no batch at end of stream.
    async fn fill_keys(&mut self) -> Result<()> {
        while self
            .key_batch
            .as_ref()
            .is_none_or(|keys| self.key_row == keys.num_rows())
        {
            self.key_batch = None;
            self.key_row = 0;
            let Some(stream) = self.key_stream.as_mut() else {
                break;
            };
            match stream.try_next().await {
                Ok(Some(batch)) => self.key_batch = Some(batch),
                Ok(None) => self.key_stream = None,
                Err(err) => return Err(self.with_scan_context(TableStore::ordered_scan_error(err))),
            }
        }
        Ok(())
    }

    /// Rows the next chunk may plan, from the pessimistic width estimate.
    /// Planning only: the retained-byte ceiling bounds memory regardless of
    /// this value; a good plan merely avoids abort-and-retry work.
    fn planned_chunk_rows(&self) -> usize {
        let planned = match self.chunk_bytes.checked_div(self.max_row_bytes) {
            // No width measured yet: the seed governs.
            None => HYDRATION_CHUNK_SEED_ROWS,
            Some(rows) => usize::try_from(rows)
                .unwrap_or(KEYED_WRITE_MAX_ROWS)
                .clamp(1, KEYED_WRITE_MAX_ROWS),
        };
        planned.min(self.chunk_rows)
    }

    /// Hydrate the next bounded chunk of sorted keys into complete rows.
    ///
    /// The chunk is read through an unordered, fragment-scoped scan filtered
    /// to exactly the chunk's `_rowaddr` set, so the decode is byte-governed
    /// and streamed. Every retained batch is hard-charged; crossing the
    /// retained ceiling drops the stream and retries with half the rows, so
    /// peak memory is the ceiling plus one in-flight batch for any row-width
    /// shape — no sample or estimate is load-bearing for the bound.
    async fn hydrate_chunk(&mut self, positions: &[usize]) -> Result<()> {
        self.hydrate_with_limit(positions, HYDRATION_CHUNK_HARD_BYTES)
            .await
    }

    async fn hydrate_with_limit(&mut self, positions: &[usize], retained_limit: u64) -> Result<()> {
        let dataset = self
            .dataset
            .clone()
            .ok_or_else(|| OmniError::manifest("cursor keys missing source dataset".to_string()))?;
        let keys = self
            .key_batch
            .clone()
            .ok_or_else(|| OmniError::manifest_internal("hydration without a key batch"))?;
        let mut len = positions.len();
        loop {
            match self
                .scan_chunk(&dataset, &keys, &positions[..len], retained_limit)
                .await?
            {
                ChunkScan::Complete { chunk, bytes } => {
                    crate::instrumentation::record_ordered_cursor_hydration(len, bytes);
                    // Fold the measured chunk into the planning estimate with
                    // decay: a wide region shrinks later plans immediately,
                    // while a narrow tail recovers geometrically instead of
                    // staying at single-row chunks forever.
                    let average = (bytes / len as u64).max(1);
                    self.max_row_bytes = average.max(self.max_row_bytes / 2);
                    // A byte-budget retry consumes only the successful prefix.
                    self.key_row = positions[len - 1] + 1;
                    self.hydrated = Some(chunk);
                    self.hydrated_pos = 0;
                    self.chunks += 1;
                    return Ok(());
                }
                ChunkScan::OverBudget {
                    retained_bytes,
                    retained_rows,
                } => {
                    // Fold what was measured before the abort so both this
                    // retry and future planning shrink; nothing oversized was
                    // retained.
                    let average = (retained_bytes / retained_rows.max(1) as u64).max(1);
                    self.max_row_bytes = self.max_row_bytes.max(average);
                    len = (len / 2).max(1);
                }
            }
        }
    }

    /// One bounded chunk-scan attempt over selected keys in sorted order.
    /// Blob columns come back as descriptors (the typed comparator's identity
    /// unit); `_rowid` and `_rowaddr` ride along for the comparator's Blob
    /// tie-break and fragment-identity mapping. Rows are emitted in scan
    /// order and mapped back to key order positionally — never copied.
    async fn scan_chunk(
        &mut self,
        dataset: &Dataset,
        keys: &RecordBatch,
        positions: &[usize],
        retained_limit: u64,
    ) -> Result<ChunkScan> {
        let len = positions.len();
        let addresses_column = keys
            .column_by_name(lance_core::ROW_ADDR)
            .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| {
                OmniError::manifest_internal("ordered cursor key batch is missing row addresses")
            })?;
        let addresses: Vec<u64> = positions
            .iter()
            .map(|&row| addresses_column.value(row))
            .collect();
        // The chunk's sorted key range is the only stable row identity safely
        // available at this layer; carry it so an operator can find the
        // offending rows without replaying the walk.
        let first_id = row_id_at(keys, positions[0], self.id_col)?;
        let last_id = row_id_at(keys, positions[len - 1], self.id_col)?;

        let fragment_ids: HashSet<u64> = addresses.iter().map(|address| address >> 32).collect();
        let fragments: Vec<Fragment> = dataset
            .get_fragments()
            .into_iter()
            .filter(|fragment| fragment_ids.contains(&fragment.metadata().id))
            .map(|fragment| fragment.metadata().clone())
            .collect();
        if fragments.len() != fragment_ids.len() {
            return Err(self.hydration_internal("could not resolve every chunk fragment"));
        }
        let address_filter = col(lance_core::ROW_ADDR).in_list(
            addresses.iter().map(|address| lit(*address)).collect(),
            false,
        );

        let mut stream = TableStore::scan_stream_with(dataset, None, None, None, true, |scanner| {
            scanner.with_fragments(fragments);
            scanner.filter_expr(address_filter);
            scanner.batch_size(HYDRATION_SCAN_BATCH_ROWS);
            scanner.batch_size_bytes(HYDRATION_SCAN_BATCH_BYTES);
            // Blob columns must yield DESCRIPTORS (not payloads) for the
            // shared typed comparator's data-file identity.
            scanner.blob_handling(lance_core::datatypes::BlobHandling::BlobsDescriptions);
            scanner.with_row_address();
            Ok(())
        })
        .await
        .map_err(|error| self.with_hydration_context(error, &first_id, &last_id))?;

        let mut batches: Vec<RecordBatch> = Vec::new();
        let mut retained_bytes = 0u64;
        let mut retained_rows = 0usize;
        loop {
            match stream.try_next().await {
                Ok(Some(batch)) => {
                    // Compact before charging and retaining: scanned arrays
                    // can be slices of larger decode buffers, so an
                    // uncompacted batch both overcounts (shared parents) and
                    // pins those parent allocations for as long as the chunk
                    // is retained. The copy makes the retained-byte charge
                    // measure exactly the rows the chunk owns.
                    let indices = UInt64Array::from_iter_values(0..batch.num_rows() as u64);
                    let batch = arrow_select::take::take_record_batch(&batch, &indices)
                        .map_err(OmniError::arrow_internal)?;
                    retained_bytes = retained_bytes.saturating_add(
                        u64::try_from(batch.get_array_memory_size()).unwrap_or(u64::MAX),
                    );
                    retained_rows += batch.num_rows();
                    batches.push(batch);
                    // A single key must hydrate whatever its width — that one
                    // indivisible row is the only allowance above the ceiling.
                    if len > 1 && retained_bytes > retained_limit {
                        return Ok(ChunkScan::OverBudget {
                            retained_bytes,
                            retained_rows,
                        });
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    return Err(self.with_hydration_context(
                        TableStore::ordered_scan_error(error),
                        &first_id,
                        &last_id,
                    ));
                }
            }
        }

        // Map every sorted key to its scanned row; any mismatch means this
        // hydration cannot be trusted to feed the caller.
        let mut by_address: HashMap<u64, (usize, usize)> = HashMap::with_capacity(len);
        for (batch_index, batch) in batches.iter().enumerate() {
            let scanned = batch
                .column_by_name(lance_core::ROW_ADDR)
                .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
                .ok_or_else(|| {
                    OmniError::manifest_internal(
                        "ordered cursor hydration batch is missing row addresses",
                    )
                })?;
            for row in 0..batch.num_rows() {
                if by_address
                    .insert(scanned.value(row), (batch_index, row))
                    .is_some()
                {
                    return Err(self.hydration_internal("returned a duplicate row"));
                }
            }
        }
        if retained_rows != len {
            return Err(
                self.hydration_internal(format!("returned {retained_rows} rows for {len} keys"))
            );
        }
        let mut order = Vec::with_capacity(len);
        for (offset, address) in addresses.iter().enumerate() {
            let &(batch_index, row) = by_address
                .get(address)
                .ok_or_else(|| self.hydration_internal("is missing a requested row"))?;
            if row_id_ref(&batches[batch_index], row, self.id_col)?
                != row_id_ref(keys, positions[offset], self.id_col)?
            {
                return Err(self.hydration_internal("returned a row out of key order"));
            }
            order.push((batch_index, row));
        }

        Ok(ChunkScan::Complete {
            chunk: HydratedChunk { batches, order },
            bytes: retained_bytes,
        })
    }
}

#[cfg(test)]
mod ordered_rows_tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use arrow_array::builder::{FixedSizeListBuilder, Float32Builder};
    use arrow_array::{ArrayRef, Float64Array, Int64Array};

    use super::*;

    /// The concat-then-take the interleave replaced, kept here only as the
    /// instrument's baseline and oracle: it copies the chunk twice.
    fn concat_then_take(batches: &[RecordBatch], order: &[(usize, usize)]) -> RecordBatch {
        let mut offsets = Vec::with_capacity(batches.len());
        let mut total = 0u64;
        for batch in batches {
            offsets.push(total);
            total += batch.num_rows() as u64;
        }
        let indices = UInt64Array::from_iter_values(
            order
                .iter()
                .map(|(batch, row)| offsets[*batch] + *row as u64),
        );
        let all = arrow_select::concat::concat_batches(&batches[0].schema(), batches).unwrap();
        arrow_select::take::take_record_batch(&all, &indices).unwrap()
    }

    /// `batches` of `rows` rows each, shaped like a wide export chunk (id,
    /// integer, float, 200-byte text, 128-dimension vector), and every row
    /// once in a shuffled order.
    fn chunk(batches: usize, rows: usize) -> (Vec<RecordBatch>, Vec<(usize, usize)>) {
        let batches: Vec<RecordBatch> = (0..batches)
            .map(|batch| {
                let ids: ArrayRef = Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|row| format!("id-{batch:04}-{row:06}")),
                ));
                let ints: ArrayRef = Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|row| (batch * rows + row) as i64),
                ));
                let floats: ArrayRef = Arc::new(Float64Array::from_iter_values(
                    (0..rows).map(|row| row as f64 / 3.0),
                ));
                let texts: ArrayRef = Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|row| format!("{row:0>200}")),
                ));
                let mut vectors = FixedSizeListBuilder::new(Float32Builder::new(), 128);
                for row in 0..rows {
                    vectors.values().append_slice(&[row as f32; 128]);
                    vectors.append(true);
                }
                let vectors: ArrayRef = Arc::new(vectors.finish());
                RecordBatch::try_from_iter([
                    ("id", ids),
                    ("int", ints),
                    ("float", floats),
                    ("text", texts),
                    ("vector", vectors),
                ])
                .unwrap()
            })
            .collect();
        let mut order: Vec<(usize, usize)> = (0..batches.len())
            .flat_map(|batch| (0..rows).map(move |row| (batch, row)))
            .collect();
        // A fixed multiplicative shuffle, so every run orders the rows alike.
        let len = order.len();
        let mut shuffled = vec![(0, 0); len];
        for (index, pick) in order.drain(..).enumerate() {
            shuffled[(index * 7919) % len] = pick;
        }
        (batches, shuffled)
    }

    /// `skip_below` passes over rows by their keys: inside the hydrated chunk,
    /// across narrow key batches it never hydrates, to a target it is already
    /// at or past, and past the end. The walk then answers the first row at
    /// or above each target, in key order, as `next` alone would.
    #[tokio::test]
    async fn skip_below_seeks_by_key_across_chunks_and_key_batches() {
        let dir = tempfile::tempdir().unwrap();
        let uri = format!("{}/keys", dir.path().to_str().unwrap());
        // 200 ids written out of order over several fragments.
        let ids: Vec<String> = (0..200u32)
            .map(|index| format!("k{:04}", (index * 7) % 200))
            .collect();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(ids)) as ArrayRef],
        )
        .unwrap();
        let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema);
        let params = lance::dataset::WriteParams {
            max_rows_per_file: 64,
            ..Default::default()
        };
        // forbidden-api-allow: test writes a scratch Lance dataset, not a graph table.
        let dataset = Dataset::write(reader, &uri, Some(params)).await.unwrap();
        assert!(dataset.get_fragments().len() > 1);
        let open = || {
            OrderedRowCursor::open(
                Some(dataset.clone()),
                KeyOrder {
                    fragments: None,
                    filter: None,
                    key_batch_rows: 7,
                    key_batch_bytes: 1024 * 1024,
                    chunk_rows: 5,
                    chunk_bytes: HYDRATION_CHUNK_TARGET_BYTES,
                },
                WalkSubject {
                    operation: "test",
                    table: uri.clone(),
                    role: "test",
                },
                "id",
            )
        };
        // A one-byte ceiling forces the sparse request down to one indivisible
        // row. Resume after its physical position in the key batch, leaving
        // the unhydrated suffix available to the next match.
        let mut retry = open().await.unwrap();
        retry.fill_keys().await.unwrap();
        retry.hydrate_with_limit(&[1, 3, 5], 1).await.unwrap();
        assert_eq!(retry.key_row, 2);
        for id in ["k0001", "k0003", "k0005"] {
            let row = retry
                .next_matching(id, std::iter::empty())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.id, id);
        }

        let mut cursor = open().await.unwrap();
        let next =
            async |cursor: &mut OrderedRowCursor| cursor.next().await.unwrap().map(|row| row.id);
        assert_eq!(next(&mut cursor).await.as_deref(), Some("k0000"));
        // Within the hydrated chunk.
        assert_eq!(cursor.skip_below("k0003").await.unwrap(), 2);
        assert_eq!(next(&mut cursor).await.as_deref(), Some("k0003"));
        // Across many key batches, none of them hydrated.
        assert_eq!(cursor.skip_below("k0150").await.unwrap(), 146);
        assert_eq!(next(&mut cursor).await.as_deref(), Some("k0150"));
        // A target at or below where the walk is passes nothing.
        assert_eq!(cursor.skip_below("k0151").await.unwrap(), 0);
        assert_eq!(cursor.skip_below("k0100").await.unwrap(), 0);
        assert_eq!(next(&mut cursor).await.as_deref(), Some("k0151"));
        // An id between two keys lands on the next key.
        assert_eq!(cursor.skip_below("k0160a").await.unwrap(), 9);
        assert_eq!(next(&mut cursor).await.as_deref(), Some("k0161"));
        // A missing target must not consume the next match, even if it
        // was already batched. Continue over a key batch boundary.
        let targets = ["k0170a", "k0171", "k0171a", "k0173", "k0180"];
        for (index, target) in targets.iter().enumerate() {
            let following = targets[index + 1..].iter().copied().map(Ok);
            let row = cursor.next_matching(target, following).await.unwrap();
            let expected = (!target.ends_with('a')).then_some(*target);
            assert_eq!(row.as_ref().map(|row| row.id.as_str()), expected);
        }
        // Past the end.
        assert_eq!(cursor.skip_below("z").await.unwrap(), 19);
        assert_eq!(next(&mut cursor).await, None);
        assert_eq!(cursor.skip_below("zz").await.unwrap(), 0);
    }

    /// The ordered rows equal the concat-then-take's, schema and values,
    /// including a repeated pick and a pick of a sliced batch.
    #[test]
    fn ordered_rows_equal_concat_then_take() {
        let (mut batches, mut order) = chunk(3, 5);
        batches[1] = batches[1].slice(1, 3);
        order.retain(|&(batch, row)| batch != 1 || row < 3);
        order.push(order[0]);
        assert_eq!(
            ordered_rows(&batches, &order).unwrap(),
            concat_then_take(&batches, &order)
        );
    }

    fn best_of(runs: usize, mut run: impl FnMut()) -> Duration {
        (0..runs)
            .map(|_| {
                let start = Instant::now();
                run();
                start.elapsed()
            })
            .min()
            .unwrap()
    }

    /// Decision instrument for the export ordered chunk's CPU: one interleave
    /// against the concat-then-take it replaced, over 8 × 1,024 wide rows in
    /// shuffled key order, best of 30. Run in a release build:
    /// `cargo test --release -p omnigraph-engine --lib ordered_rows_against_concat_then_take_cost -- --ignored --nocapture`.
    #[test]
    #[ignore = "instrument: CPU of the export ordered chunk's interleave against concat-then-take (run with --release)"]
    fn ordered_rows_against_concat_then_take_cost() {
        let (batches, order) = chunk(8, 1024);
        let expected = concat_then_take(&batches, &order);
        let baseline = best_of(30, || {
            assert_eq!(concat_then_take(&batches, &order).num_rows(), order.len());
        });
        let interleaved = best_of(30, || {
            assert_eq!(
                ordered_rows(&batches, &order).unwrap().num_rows(),
                order.len()
            );
        });
        assert_eq!(ordered_rows(&batches, &order).unwrap(), expected);
        println!(
            "ordered chunk of {} rows: concat-then-take {} µs, interleave {} µs",
            order.len(),
            baseline.as_micros(),
            interleaved.as_micros(),
        );
    }
}
