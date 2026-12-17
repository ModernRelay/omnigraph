use super::*;
use crate::changes::row_compare::{RawRow, rows_equal};
use crate::db::manifest::HistoryReleaseBytes;
use crate::db::omnigraph::MergedSource;
use crate::ordered_cursor::{
    HYDRATION_SCAN_BATCH_BYTES, KeyFilter, KeyOrder, OrderedRowCursor, WalkSubject,
};
use crate::seams::{decide_seam, fail};
use crate::session::Session;
use crate::storage_layer::WriteBudget;
use crate::storage_layer::{
    DeletedIdBudget, KEYED_WRITE_MAX_BYTES, KEYED_WRITE_MAX_ROWS, KeyedWriteSemantics,
    ProvenInsertChunk,
};
use crate::table_store::{
    MATERIALIZED_BLOB_PAYLOAD_BYTES, certified_insert_absence_rows, deletion_file_identical,
    fragment_data_identical, fragment_deletion_vector, is_index_only_commit,
};
use futures::StreamExt;
use omnigraph_compiler::settings::MergeLineage;

const MERGE_STAGE_DIR_ENV: &str = "OMNIGRAPH_MERGE_STAGING_DIR";
const DELETE_FILTER_IN: &str = " IN (";
const DELETE_FILTER_SEPARATOR: &str = ", ";
const DELETE_FILTER_SUFFIX: &str = ")";
/// Limit of [`MergeValidationBudget`].
const MERGE_VALIDATION_MAX_BYTES: u64 = KEYED_WRITE_MAX_BYTES;
const MERGE_VALIDATION_RESOURCE: &str = "branch-merge retained validation key bytes";
/// Most detached chunk commits one table may chain in a merge. A larger plan is refused
/// before its first effect.
const MAX_BRANCH_MERGE_DATA_TRANSACTIONS: u64 = 1024;
/// Most versions the pure-insert proof walks back. Past it the merge takes the general
/// route, so this limits cost and never decides the result.
const PURE_INSERT_HISTORY_MAX_VERSIONS: u64 = 1_024;

#[derive(Debug)]
enum CandidateTableState {
    /// Publish the source's registration, with no data transaction. `validation_delta`
    /// holds the changed rows for the constraint checks; `None` means equal rows.
    AdoptSourceState {
        validation_delta: Option<AdoptValidation>,
    },
    /// The target table still equals the merge base, and the source's transaction
    /// history proves that every change was a fenced insert by exact id. Publication
    /// replays the source's new fragments, with no scan of the base.
    AdoptPureInserts(ProvenPureInsertAdopt),
    /// Apply a non-empty delta to the target's own lineage. The delta is computed at
    /// classification, so that publication can stage its whole chain before the
    /// manifest commit.
    AdoptWithDelta(AdoptDelta),
    RewriteMerged(StagedMergeResult),
}

#[derive(Debug)]
enum AdoptValidation {
    RowDelta(Box<AdoptDelta>),
    PureInserts(Box<ProvenPureInsertAdopt>),
}

/// An existing target table, opened at the captured pin under the final gates. The
/// effect phase stages from this handle and opens nothing again.
#[derive(Debug)]
struct PreparedExistingMergeTarget {
    current: SnapshotHandle,
    full_path: String,
    table_branch: Option<String>,
}

impl PreparedExistingMergeTarget {
    fn into_parts(self) -> (SnapshotHandle, String, Option<String>) {
        (self.current, self.full_path, self.table_branch)
    }
}

/// The native ref of the captured target. Looking the branch name up again could find a
/// branch that was deleted and created anew.
fn captured_merge_target_ref(txn: &WriteTxn) -> Result<Option<&str>> {
    match txn.branch.as_deref() {
        None => Ok(None),
        Some(branch) => txn.base.native_branch().map(Some).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "captured merge target '{branch}' has no native branch ref"
            ))
        }),
    }
}

/// The merge already checked that this snapshot is retained, so a missing version is
/// storage damage and not reclaimed history.
async fn open_merge_input(snapshot: &Snapshot, table_key: &str) -> Result<Dataset> {
    snapshot
        .open_lance_dataset(table_key)
        .await
        .map_err(|error| match error {
            OmniError::HistoricalVersionReclaimed {
                published_dataset_version,
            } => OmniError::manifest_internal(format!(
                "retained merge input '{table_key}' is missing version {published_dataset_version}"
            )),
            error => error,
        })
}

/// Open the target's table at its captured pin, whatever branch `db` is bound to. The
/// table's linear HEAD is not read.
async fn prepare_existing_merge_target(
    db: &Omnigraph,
    txn: &WriteTxn,
    table_key: &str,
) -> Result<PreparedExistingMergeTarget> {
    let entry = txn.base.dataset(table_key).ok_or_else(|| {
        OmniError::manifest_internal(format!("captured merge target lacks '{table_key}'"))
    })?;
    let native = entry.native_dataset_branch.as_deref();
    let full_path = db.storage().dataset_uri(&entry.dataset_path);
    let current = db.open_pinned_for_write(&full_path, entry).await?;
    Ok(PreparedExistingMergeTarget {
        current,
        full_path,
        table_branch: native.map(str::to_string),
    })
}

#[derive(Debug)]
struct StagedTable {
    _dir: TempDir,
    dataset: Dataset,
    row_count: u64,
    /// Rows of each chunk as `StagedTableWriter` wrote them. Publication plans its
    /// transactions from these, because Lance's scanner can return other batch
    /// boundaries.
    chunk_rows: Vec<usize>,
    write_budget: WriteBudget,
}

#[derive(Debug)]
struct StagedMergeResult {
    inserts: Option<StagedTable>,
    updates: Option<StagedTable>,
    deleted_ids: DeleteIdChunks,
}

/// Ids collected by the merge walk or by lineage discovery, split into chunks, with one
/// `R` per id.
///
/// [`DeleteIdChunks`] (`R = u64`) pairs each removed row's id, which the change record
/// keeps, with the `_rowid` the target-side read saw, which selects the row (#1295).
/// [`CandidateIdChunks`] (`R = ()`) holds ids only, for an `id IN (...)` filter.
///
/// Three limits apply:
///
/// - Rows per chunk. One delete chunk is one detached transaction.
/// - Filter bytes per chunk: the exact UTF-8 length of the escaped `id IN (...)` text.
///   A candidate chunk sends that text to Lance. A delete chunk does not, but the limit
///   caps the ids its change record keeps.
/// - Retained bytes over all chunks: a conservative heap estimate of the ids, the
///   `_rowid`s and the bookkeeping. Without it a plan of 1,024 chunks could hold tens
///   of GiB before the first effect.
#[derive(Debug)]
struct IdChunks<R> {
    id_col: &'static str,
    chunks: Vec<IdChunk<R>>,
    retained_bytes: u64,
    write_budget: WriteBudget,
}

type DeleteIdChunks = IdChunks<u64>;
type CandidateIdChunks = IdChunks<()>;

#[derive(Debug)]
struct IdChunk<R> {
    ids: Vec<String>,
    /// One entry per id, in the same order.
    row_ids: Vec<R>,
    filter_bytes: u64,
}

type DeleteIdChunk = IdChunk<u64>;

impl<R> IdChunks<R> {
    fn new(id_col: &'static str, write_budget: WriteBudget) -> Self {
        Self {
            id_col,
            chunks: Vec::new(),
            retained_bytes: 0,
            write_budget,
        }
    }

    fn push_with_bounds(
        &mut self,
        id: String,
        row_id: R,
        max_rows: usize,
        max_filter_bytes: u64,
        max_retained_bytes: u64,
    ) -> Result<()> {
        if max_rows == 0 {
            return Err(OmniError::manifest_internal(
                "branch merge delete chunk row bound is zero",
            ));
        }
        let literal_bytes = escaped_delete_literal_bytes(&id)?;
        let empty_filter_bytes = delete_filter_fixed_bytes(self.id_col)?;
        let first_filter_bytes = empty_filter_bytes
            .checked_add(literal_bytes)
            .ok_or_else(|| OmniError::manifest_internal("branch merge delete filter overflow"))?;
        if first_filter_bytes > max_filter_bytes {
            return Err(OmniError::resource_limit(
                "branch-merge delete filter bytes",
                max_filter_bytes,
                first_filter_bytes,
            ));
        }

        let separator_bytes = u64::try_from(DELETE_FILTER_SEPARATOR.len()).map_err(|_| {
            OmniError::manifest_internal("branch merge delete separator bytes exceed u64")
        })?;
        let starts_new_chunk = self.chunks.last().is_none_or(|chunk| {
            chunk.ids.len() >= max_rows
                || chunk
                    .filter_bytes
                    .checked_add(separator_bytes)
                    .and_then(|bytes| bytes.checked_add(literal_bytes))
                    .is_none_or(|bytes| bytes > max_filter_bytes)
        });
        let string_bookkeeping = u64::try_from(std::mem::size_of::<String>())
            .map_err(|_| OmniError::manifest_internal("String size exceeds u64"))?
            .checked_mul(2)
            .ok_or_else(|| {
                OmniError::manifest_internal("branch merge delete bookkeeping overflow")
            })?;
        let row_id_storage = u64::try_from(std::mem::size_of::<R>())
            .map_err(|_| OmniError::manifest_internal("row id size exceeds u64"))?;
        let id_storage = u64::try_from(id.len())
            .map_err(|_| OmniError::manifest_internal("branch merge delete id exceeds u64"))?
            .checked_add(string_bookkeeping)
            .and_then(|bytes| bytes.checked_add(row_id_storage))
            .ok_or_else(|| {
                OmniError::manifest_internal("branch merge delete retained bytes overflow")
            })?;
        let chunk_storage = if starts_new_chunk {
            u64::try_from(std::mem::size_of::<IdChunk<R>>())
                .map_err(|_| OmniError::manifest_internal("delete chunk size exceeds u64"))?
                .checked_mul(2)
                .ok_or_else(|| {
                    OmniError::manifest_internal("branch merge chunk bookkeeping overflow")
                })?
        } else {
            0
        };
        let retained_bytes = self
            .retained_bytes
            .checked_add(id_storage)
            .and_then(|bytes| bytes.checked_add(chunk_storage))
            .ok_or_else(|| {
                OmniError::manifest_internal("branch merge delete retained bytes overflow")
            })?;
        if retained_bytes > max_retained_bytes {
            return Err(OmniError::resource_limit(
                "branch-merge retained delete plan bytes",
                max_retained_bytes,
                retained_bytes,
            ));
        }
        if starts_new_chunk {
            self.chunks.push(IdChunk {
                ids: Vec::new(),
                row_ids: Vec::new(),
                filter_bytes: empty_filter_bytes,
            });
        }

        let chunk = self.chunks.last_mut().ok_or_else(|| {
            OmniError::manifest_internal("branch merge delete chunk was not created")
        })?;
        if !chunk.ids.is_empty() {
            chunk.filter_bytes =
                chunk
                    .filter_bytes
                    .checked_add(separator_bytes)
                    .ok_or_else(|| {
                        OmniError::manifest_internal("branch merge delete filter overflow")
                    })?;
        }
        chunk.filter_bytes = chunk
            .filter_bytes
            .checked_add(literal_bytes)
            .ok_or_else(|| OmniError::manifest_internal("branch merge delete filter overflow"))?;
        chunk.ids.push(id);
        chunk.row_ids.push(row_id);
        self.retained_bytes = retained_bytes;
        Ok(())
    }

    fn chunk_count(&self) -> usize {
        self.chunks.len()
    }

    fn iter(&self) -> impl Iterator<Item = &String> {
        self.chunks.iter().flat_map(|chunk| chunk.ids.iter())
    }
}

impl DeleteIdChunks {
    /// `row_id` must come from a read of the target's own pinned table, or of a base
    /// the target still pins. A row that another lineage added can carry the same
    /// `_rowid`.
    fn push(&mut self, id: String, row_id: u64) -> Result<()> {
        self.push_with_bounds(
            id,
            row_id,
            KEYED_WRITE_MAX_ROWS,
            self.write_budget.bytes(),
            self.write_budget.bytes(),
        )
    }

    fn rows(&self) -> impl Iterator<Item = (&String, &u64)> {
        self.chunks
            .iter()
            .flat_map(|chunk| chunk.ids.iter().zip(chunk.row_ids.iter()))
    }
}

impl CandidateIdChunks {
    fn push_bounded(&mut self, id: String, max_rows: usize, max_bytes: u64) -> Result<()> {
        self.push_with_bounds(id, (), max_rows, max_bytes, self.write_budget.bytes())
    }
}

impl DeleteIdChunk {
    /// Lance takes rows by `_rowid` directly (`TakeOperation`), so the delete reads no
    /// data column and its cost does not depend on index coverage. An `id IN (ids)`
    /// filter would scan the `id` column of every fragment the index does not cover
    /// (#1295).
    fn delete_expr(&self) -> Result<datafusion::prelude::Expr> {
        self.check_bounds()?;
        Ok(datafusion::prelude::col(lance_core::ROW_ID).in_list(
            self.row_ids
                .iter()
                .map(|row_id| datafusion::prelude::lit(*row_id))
                .collect(),
            false,
        ))
    }

    fn row_count(&self) -> Result<u64> {
        u64::try_from(self.row_ids.len())
            .map_err(|_| OmniError::manifest_internal("branch merge delete chunk exceeds u64"))
    }
}

impl<R> IdChunk<R> {
    fn check_bounds(&self) -> Result<()> {
        if self.ids.is_empty() || self.ids.len() > KEYED_WRITE_MAX_ROWS {
            return Err(OmniError::manifest_internal(format!(
                "branch merge delete chunk contains {} ids",
                self.ids.len()
            )));
        }
        if self.filter_bytes > KEYED_WRITE_MAX_BYTES {
            return Err(OmniError::manifest_internal(format!(
                "branch merge delete chunk exceeds its planned byte bound: {} bytes",
                self.filter_bytes
            )));
        }
        Ok(())
    }
    fn filter(&self, id_col: &str) -> Result<String> {
        self.check_bounds()?;
        let capacity = usize::try_from(self.filter_bytes).map_err(|_| {
            OmniError::manifest_internal("branch merge delete filter capacity exceeds usize")
        })?;
        let mut filter = String::with_capacity(capacity);
        filter.push_str(id_col);
        filter.push_str(DELETE_FILTER_IN);
        for (index, id) in self.ids.iter().enumerate() {
            if index > 0 {
                filter.push_str(DELETE_FILTER_SEPARATOR);
            }
            filter.push('\'');
            for character in id.chars() {
                if character == '\'' {
                    filter.push('\'');
                }
                filter.push(character);
            }
            filter.push('\'');
        }
        filter.push_str(DELETE_FILTER_SUFFIX);
        let actual_bytes = u64::try_from(filter.len()).map_err(|_| {
            OmniError::manifest_internal("branch merge delete filter bytes exceed u64")
        })?;
        if actual_bytes != self.filter_bytes {
            return Err(OmniError::manifest_internal(format!(
                "branch merge delete filter built {actual_bytes} bytes against a {}-byte plan",
                self.filter_bytes
            )));
        }
        Ok(filter)
    }
}

fn delete_filter_fixed_bytes(id_col: &str) -> Result<u64> {
    u64::try_from(id_col.len() + DELETE_FILTER_IN.len() + DELETE_FILTER_SUFFIX.len())
        .map_err(|_| OmniError::manifest_internal("branch merge delete filter framing exceeds u64"))
}

fn escaped_delete_literal_bytes(id: &str) -> Result<u64> {
    let id_bytes = u64::try_from(id.len())
        .map_err(|_| OmniError::manifest_internal("branch merge delete id bytes exceed u64"))?;
    let escaped_quotes = u64::try_from(id.bytes().filter(|byte| *byte == b'\'').count())
        .map_err(|_| OmniError::manifest_internal("branch merge delete quote count exceeds u64"))?;
    id_bytes
        .checked_add(escaped_quotes)
        .and_then(|bytes| bytes.checked_add(2))
        .ok_or_else(|| OmniError::manifest_internal("branch merge delete literal overflow"))
}

/// What an adopt applies to the target's own lineage.
///
/// It works row by row because Lance has no branch merge at fragment level ([#7263],
/// [#7185]). With one, a fast-forward could take the source's fragments and indexes by
/// reference, and this type, [`compute_adopt_delta`] and [`publish_adopted_delta`]
/// could go. Keep them self-contained until then.
///
/// [#7263]: https://github.com/lance-format/lance/issues/7263
/// [#7185]: https://github.com/lance-format/lance/issues/7185
#[derive(Debug)]
struct AdoptDelta {
    inserts: Option<StagedTable>,
    /// Rows the source changed. They are staged as updates only, because the target
    /// holds their ids.
    upserts: Option<StagedTable>,
    deleted_ids: DeleteIdChunks,
}

/// A source table whose only row changes since the merge base are exact-id fenced
/// inserts. [`try_proven_pure_insert_history`] checks each transaction and the row count.
#[derive(Debug)]
struct ProvenPureInsertAdopt {
    source: Dataset,
    source_identity: crate::db::manifest::TableIdentity,
    source_table_path: String,
    source_table_branch: Option<String>,
    /// The native ref of the merge base, which the proof that the inserted ids are
    /// absent refers to. [`revalidate_proven_pure_insert_target_incarnation`] checks it
    /// again before the first effect.
    target_base_branch_identifier: lance::dataset::refs::BranchIdentifier,
    source_version: u64,
    inserted_rows: u64,
    /// The fragments that the source's chain of commits added.
    interval: crate::table_store::ProvenInsertInterval,
    /// Rows of each chunk, observed by a scan before the first effect. Each chunk
    /// becomes one transaction.
    chunk_rows: Vec<usize>,
    write_budget: WriteBudget,
}

#[derive(Debug, Clone)]
struct CursorRow {
    id: String,
    /// The row as the shared comparator `rows_equal` takes it, so that merge and the
    /// change feed classify rows alike. `None` on a lazy cursor, where [`Self::typed`]
    /// builds it.
    typed: Option<RawRow>,
    dataset: Dataset,
    batch: RecordBatch,
    row_index: usize,
    id_col: &'static str,
}

impl CursorRow {
    /// The `_rowid` this row has in the pinned table its cursor reads.
    fn row_id(&self) -> Result<u64> {
        self.batch
            .column_by_name(lance_core::ROW_ID)
            .and_then(|column| column.as_any().downcast_ref::<arrow_array::UInt64Array>())
            .filter(|column| !column.is_null(self.row_index))
            .map(|column| column.value(self.row_index))
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "branch merge row '{}' was read without its _rowid",
                    self.id
                ))
            })
    }

    fn typed(&self) -> Result<RawRow> {
        match &self.typed {
            Some(typed) => Ok(typed.clone()),
            None => RawRow::single(&self.dataset, &self.batch, self.row_index, self.id_col),
        }
    }

    async fn equals(&self, other: &CursorRow) -> Result<bool> {
        let this = self.typed()?;
        let that = other.typed()?;
        rows_equal(&self.dataset, &this, &other.dataset, &that).await
    }

    /// Add the row's Blob descriptors to the operation-wide preflight. It opens no
    /// external object.
    fn include_blob_selection(
        &self,
        selection: &mut crate::table_store::PersistedBlobSelection,
    ) -> Result<()> {
        selection.include_batch(&self.batch.slice(self.row_index, 1))
    }
}

/// Two absent rows are equal. An absent and a present row differ.
async fn cursor_rows_equal(a: Option<&CursorRow>, b: Option<&CursorRow>) -> Result<bool> {
    match (a, b) {
        (None, None) => Ok(true),
        (Some(a), Some(b)) => a.equals(b).await,
        _ => Ok(false),
    }
}

/// The rows of one pinned table in id order: an [`OrderedRowCursor`] with one row of
/// look-ahead.
struct OrderedTableCursor {
    rows: OrderedRowCursor,
    dataset: Option<Dataset>,
    peeked: Option<CursorRow>,
    /// Build the typed comparison unit with each row. An adopt compares only the ids
    /// present on both sides, so it leaves this off.
    eager_signatures: bool,
    id_col: &'static str,
}

impl OrderedTableCursor {
    async fn from_snapshot(
        snapshot: &Snapshot,
        table_key: &str,
        role: &'static str,
        id_col: &'static str,
    ) -> Result<Self> {
        Self::open(snapshot, table_key, role, true, id_col).await
    }

    async fn from_snapshot_lazy(
        snapshot: &Snapshot,
        table_key: &str,
        role: &'static str,
        id_col: &'static str,
    ) -> Result<Self> {
        Self::open(snapshot, table_key, role, false, id_col).await
    }

    async fn open(
        snapshot: &Snapshot,
        table_key: &str,
        role: &'static str,
        eager_signatures: bool,
        id_col: &'static str,
    ) -> Result<Self> {
        let dataset = match snapshot.dataset(table_key) {
            Some(_) => Some(open_merge_input(snapshot, table_key).await?),
            None => None,
        };
        Self::from_dataset_with(
            dataset,
            eager_signatures,
            None,
            None,
            table_key,
            role,
            id_col,
        )
        .await
    }

    /// `fragments` must hold every live row that `filter` matches
    /// ([`LineageSideScope`]).
    async fn from_dataset_scoped(
        dataset: Option<Dataset>,
        filter: &str,
        fragments: Vec<lance_table::format::Fragment>,
        table_key: &str,
        role: &'static str,
        id_col: &'static str,
    ) -> Result<Self> {
        Self::from_dataset_with(
            dataset,
            true,
            Some(filter),
            Some(fragments),
            table_key,
            role,
            id_col,
        )
        .await
    }

    async fn from_dataset_scoped_lazy(
        dataset: Option<Dataset>,
        filter: &str,
        fragments: Vec<lance_table::format::Fragment>,
        table_key: &str,
        role: &'static str,
        id_col: &'static str,
    ) -> Result<Self> {
        Self::from_dataset_with(
            dataset,
            false,
            Some(filter),
            Some(fragments),
            table_key,
            role,
            id_col,
        )
        .await
    }

    async fn from_dataset_with(
        dataset: Option<Dataset>,
        eager_signatures: bool,
        filter: Option<&str>,
        fragments: Option<Vec<lance_table::format::Fragment>>,
        table_key: &str,
        role: &'static str,
        id_col: &'static str,
    ) -> Result<Self> {
        let rows = OrderedRowCursor::open(
            dataset.clone(),
            KeyOrder {
                filter: filter.map(KeyFilter::Sql),
                fragments,
                ..KeyOrder::full()
            },
            WalkSubject {
                operation: "branch-merge",
                table: table_key.to_string(),
                role,
            },
            id_col,
        )
        .await?;
        Ok(Self {
            rows,
            dataset,
            peeked: None,
            eager_signatures,
            id_col,
        })
    }

    async fn peek_cloned(&mut self) -> Result<Option<CursorRow>> {
        if self.peeked.is_none() {
            self.peeked = self.next_row().await?;
        }
        Ok(self.peeked.clone())
    }

    async fn pop(&mut self) -> Result<Option<CursorRow>> {
        if self.peeked.is_some() {
            return Ok(self.peeked.take());
        }
        self.next_row().await
    }

    async fn next_row(&mut self) -> Result<Option<CursorRow>> {
        let Some(row) = self.rows.next().await? else {
            return Ok(None);
        };
        let dataset = self
            .dataset
            .clone()
            .ok_or_else(|| OmniError::manifest("cursor row missing source dataset".to_string()))?;
        let typed = if self.eager_signatures {
            Some(RawRow::single(
                &dataset,
                &row.batch,
                row.row_index,
                self.id_col,
            )?)
        } else {
            None
        };
        Ok(Some(CursorRow {
            id: row.id,
            typed,
            dataset,
            batch: row.batch,
            row_index: row.row_index,
            id_col: self.id_col,
        }))
    }
}

struct StagedTableWriter {
    schema: SchemaRef,
    materialize_blobs: bool,
    dataset_uri: String,
    dir: TempDir,
    dataset: Option<Dataset>,
    buffered_rows: usize,
    buffered_bytes: u64,
    buffered_payload_bytes: u64,
    row_count: u64,
    chunk_rows: Vec<usize>,
    write_budget: WriteBudget,
    batches: Vec<RecordBatch>,
    external_payloads: crate::table_store::ExternalBlobPayloadCache,
}

impl StagedTableWriter {
    fn new(table_key: &str, schema: SchemaRef, write_budget: WriteBudget) -> Result<Self> {
        let dir = merge_stage_tempdir(table_key)?;
        let dataset_uri = dir.path().join("table.lance").to_string_lossy().to_string();
        let materialize_blobs = schema_has_blob(&schema)?;
        Ok(Self {
            schema,
            materialize_blobs,
            dataset_uri,
            dir,
            dataset: None,
            buffered_rows: 0,
            buffered_bytes: 0,
            buffered_payload_bytes: 0,
            row_count: 0,
            chunk_rows: Vec::new(),
            write_budget,
            batches: Vec::new(),
            external_payloads: crate::table_store::ExternalBlobPayloadCache::new(),
        })
    }

    async fn push_row(
        &mut self,
        row: &CursorRow,
        materializer: &crate::table_store::TableStore,
        external_preflight: &crate::table_store::ExternalBlobPreflight,
    ) -> Result<()> {
        // A slice would keep the whole scanner buffer alive, so copy the one row.
        let indices = UInt64Array::from(vec![row.row_index as u64]);
        let input = arrow_select::take::take_record_batch(&row.batch, &indices)
            .map_err(OmniError::arrow_internal)?;
        let predicted = if self.materialize_blobs {
            materializer.predicted_materialized_blob_batch_bytes(
                &row.dataset,
                &input,
                external_preflight,
                self.write_budget.bytes(),
            )?
        } else {
            crate::table_store::write_batch_bytes(&input)?
        };
        self.write_budget
            .check("branch-merge fenced entity bytes", predicted.rows)?;
        self.write_budget
            .check(MATERIALIZED_BLOB_PAYLOAD_BYTES, predicted.payload)?;
        let predicted_overflow = self
            .buffered_bytes
            .checked_add(predicted.rows)
            .is_none_or(|bytes| bytes > self.write_budget.bytes())
            || self
                .buffered_payload_bytes
                .checked_add(predicted.payload)
                .is_none_or(|bytes| bytes > self.write_budget.bytes());
        if self.buffered_rows > 0
            && (self.buffered_rows >= KEYED_WRITE_MAX_ROWS || predicted_overflow)
        {
            self.flush().await?;
        }
        let batch = self
            .row_batch(row, input, materializer, external_preflight)
            .await?;
        let usage = crate::table_store::write_batch_bytes(&batch)?;
        let row_bytes = usage.rows;
        self.write_budget
            .check("branch-merge fenced entity bytes", row_bytes)?;
        self.write_budget
            .check(MATERIALIZED_BLOB_PAYLOAD_BYTES, usage.payload)?;
        let would_exceed_bytes = self
            .buffered_bytes
            .checked_add(row_bytes)
            .is_none_or(|bytes| bytes > self.write_budget.bytes())
            || self
                .buffered_payload_bytes
                .checked_add(usage.payload)
                .is_none_or(|bytes| bytes > self.write_budget.bytes());
        if self.buffered_rows > 0
            && (self.buffered_rows >= KEYED_WRITE_MAX_ROWS || would_exceed_bytes)
        {
            self.flush().await?;
        }
        self.buffered_payload_bytes = self
            .buffered_payload_bytes
            .checked_add(usage.payload)
            .ok_or_else(|| {
                OmniError::manifest_internal("branch merge payload byte count overflow")
            })?;
        self.row_count = self
            .row_count
            .checked_add(1)
            .ok_or_else(|| OmniError::manifest_internal("branch merge row count overflow"))?;
        self.buffered_rows += 1;
        self.buffered_bytes = self
            .buffered_bytes
            .checked_add(row_bytes)
            .ok_or_else(|| OmniError::manifest_internal("branch merge byte count overflow"))?;
        self.batches.push(batch);
        if self.buffered_rows >= KEYED_WRITE_MAX_ROWS
            || self.buffered_bytes >= self.write_budget.bytes()
            || self.buffered_payload_bytes >= self.write_budget.bytes()
        {
            self.flush().await?;
        }
        Ok(())
    }

    async fn row_batch(
        &mut self,
        row: &CursorRow,
        batch: RecordBatch,
        materializer: &crate::table_store::TableStore,
        external_preflight: &crate::table_store::ExternalBlobPreflight,
    ) -> Result<RecordBatch> {
        if self.materialize_blobs {
            return materializer
                .materialize_blob_batch_bounded_with_preflight_cache(
                    &row.dataset,
                    batch,
                    self.write_budget.bytes(),
                    external_preflight,
                    &mut self.external_payloads,
                )
                .await;
        }
        let columns = self
            .schema
            .fields()
            .iter()
            .map(|field| {
                batch.column_by_name(field.name()).cloned().ok_or_else(|| {
                    OmniError::manifest_internal(format!("batch missing column '{}'", field.name()))
                })
            })
            .collect::<Result<Vec<_>>>()?;
        RecordBatch::try_new(self.schema.clone(), columns).map_err(OmniError::arrow_internal)
    }

    async fn finish(mut self) -> Result<StagedTable> {
        self.flush().await?;
        if self.dataset.is_none() {
            self.dataset = Some(
                crate::table_store::TableStore::create_empty_dataset(
                    &self.dataset_uri,
                    &self.schema,
                )
                .await?,
            );
        }
        Ok(StagedTable {
            _dir: self.dir,
            dataset: self.dataset.unwrap(),
            row_count: self.row_count,
            chunk_rows: self.chunk_rows,
            write_budget: self.write_budget,
        })
    }

    async fn flush(&mut self) -> Result<()> {
        if self.batches.is_empty() {
            return Ok(());
        }

        let batch = if self.batches.len() == 1 {
            self.batches.pop().unwrap()
        } else {
            let batches = std::mem::take(&mut self.batches);
            arrow_select::concat::concat_batches(&self.schema, &batches)
                .map_err(OmniError::arrow_internal)?
        };
        self.buffered_rows = 0;
        self.buffered_bytes = 0;
        self.buffered_payload_bytes = 0;
        self.chunk_rows.push(batch.num_rows());
        let chunk_count = u64::try_from(self.chunk_rows.len())
            .map_err(|_| OmniError::manifest_internal("branch merge chunk count exceeds u64"))?;
        if chunk_count > MAX_BRANCH_MERGE_DATA_TRANSACTIONS {
            return Err(OmniError::resource_limit(
                "branch-merge detached transaction chain",
                MAX_BRANCH_MERGE_DATA_TRANSACTIONS,
                chunk_count,
            ));
        }

        let ds = crate::table_store::TableStore::append_or_create_batch(
            &self.dataset_uri,
            self.dataset.take(),
            batch,
        )
        .await?;
        self.dataset = Some(ds);
        self.external_payloads.clear();
        Ok(())
    }
}

fn merge_stage_tempdir(table_key: &str) -> Result<TempDir> {
    if let Ok(root) = env::var(MERGE_STAGE_DIR_ENV) {
        return TempDirBuilder::new()
            .prefix(&format!(
                "omnigraph-merge-{}-",
                sanitize_table_key(table_key)
            ))
            .tempdir_in(PathBuf::from(root))
            .map_err(OmniError::from);
    }
    TempDirBuilder::new()
        .prefix(&format!(
            "omnigraph-merge-{}-",
            sanitize_table_key(table_key)
        ))
        .tempdir()
        .map_err(OmniError::from)
}

fn sanitize_table_key(table_key: &str) -> String {
    table_key
        .chars()
        .map(|ch| match ch {
            ':' | '/' | '\\' => '-',
            other => other,
        })
        .collect()
}

/// Return `None` unless every source commit since the merge base is a certified
/// insert or an index-only commit.
///
/// A missing transaction file or an unknown operation is a normal miss, and the caller
/// takes the general diff. After a proof, a scan or a count that does not match it is
/// an error.
///
/// Chunks are planned in a separate pass, because a Blob table must first add this
/// interval's descriptors to the operation-wide preflight.
async fn try_proven_pure_insert_history(
    table_key: &str,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    id_col: &'static str,
    write_budget: WriteBudget,
) -> Result<Option<ProvenPureInsertAdopt>> {
    let Some(base_entry) = base_snapshot.dataset(table_key) else {
        return Ok(None);
    };
    let Some(source_entry) = source_snapshot.dataset(table_key) else {
        return Ok(None);
    };
    if source_entry.identity != base_entry.identity
        || source_entry.dataset_path != base_entry.dataset_path
    {
        return Ok(None);
    }
    let base_pin = pin_version(base_entry);
    let source_pin = pin_version(source_entry);
    if source_pin == base_pin {
        return Ok(None);
    }
    let Some(inserted_rows) = source_entry
        .entity_count
        .checked_sub(base_entry.entity_count)
        .filter(|rows| *rows > 0)
    else {
        return Ok(None);
    };

    let history_timing = crate::instrumentation::start_merge_timing(
        crate::instrumentation::MergeTimingPhase::ProvenInsertHistory,
    );
    let base = open_merge_input(base_snapshot, table_key).await?;
    let source = open_merge_input(source_snapshot, table_key).await?;
    if !opened_at_pin(&source, source_entry)
        || !opened_at_pin(&base, base_entry)
        || !source.manifest.uses_stable_row_ids()
        || !base.manifest.uses_stable_row_ids()
    {
        return Ok(None);
    }
    let base_identifier = crate::branch_control::dataset_branch_identifier(&base)
        .await
        .map_err(OmniError::storage)?;
    let source_identifier = crate::branch_control::dataset_branch_identifier(&source)
        .await
        .map_err(OmniError::storage)?;
    if base_entry.native_dataset_branch == source_entry.native_dataset_branch
        && source_identifier != base_identifier
    {
        return Err(OmniError::manifest_read_set_changed(
            format!("branch_merge_source_dataset_incarnation:{table_key}"),
            Some(format!("{base_identifier:?}")),
            Some(format!("{source_identifier:?}")),
        ));
    }
    if base_entry.native_dataset_branch != source_entry.native_dataset_branch
        && source_identifier.find_referenced_version(&base_identifier)
            != Some(base_entry.published_dataset_version)
    {
        tracing::debug!(
            table_key,
            ?base_identifier,
            ?source_identifier,
            "source table is not a provable descendant at the merge base; using general branch-merge diff"
        );
        return Ok(None);
    }
    let primary_key = source.schema().unenforced_primary_key();
    if primary_key.len() != 1
        || primary_key[0].name != id_col
        || primary_key[0].nullable
        || primary_key[0].data_type() != arrow_schema::DataType::Utf8
    {
        return Ok(None);
    }
    let id_field_id = primary_key[0].id;
    let Some(expected_schema_preorder_ids) = source
        .schema()
        .fields_pre_order()
        .map(|field| u32::try_from(field.id).ok())
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let Some((fragments, proven_inserted_rows)) = proven_chain_fragments(
        &source,
        &base,
        [base_pin, base_entry.published_dataset_version],
        id_field_id,
        &expected_schema_preorder_ids,
    )
    .await
    else {
        return Ok(None);
    };
    if proven_inserted_rows != inserted_rows {
        return Ok(None);
    }
    history_timing.finish();
    Ok(Some(ProvenPureInsertAdopt {
        source,
        source_identity: source_entry.identity,
        source_table_path: source_entry.dataset_path.clone(),
        source_table_branch: source_entry.native_dataset_branch.clone(),
        target_base_branch_identifier: base_identifier,
        source_version: source_pin,
        inserted_rows,
        interval: crate::table_store::ProvenInsertInterval::Fragments {
            source_version: source_pin,
            fragments,
        },
        chunk_rows: Vec::new(),
        write_budget,
    }))
}

/// The version a registration pins: its staged detached commit, or its
/// linear version when it names none.
fn pin_version(entry: &crate::db::DatasetEntry) -> u64 {
    entry
        .version_metadata
        .staged_version()
        .unwrap_or(entry.published_dataset_version)
}

fn opened_at_pin(dataset: &Dataset, entry: &crate::db::DatasetEntry) -> bool {
    let opened = dataset.version().version;
    opened == entry.published_dataset_version || opened == pin_version(entry)
}

/// Walk the source's commits by `read_version` down to either base pin. Each must be a
/// certified fenced insert or an index-only commit, which moves no row. Returns the
/// fragments the base lacks and the number of rows they hold.
async fn proven_chain_fragments(
    source: &Dataset,
    base: &Dataset,
    base_pins: [u64; 2],
    id_field_id: i32,
    expected_schema_preorder_ids: &[u32],
) -> Option<(Vec<lance_table::format::Fragment>, u64)> {
    let mut dataset = source.clone();
    let mut proven_rows = 0_u64;
    for _ in 0..PURE_INSERT_HISTORY_MAX_VERSIONS {
        let identity = crate::table_store::StagedTransactionIdentity::recorded_by(&dataset)?;
        crate::instrumentation::record_proven_insert_history_read();
        let transaction = dataset.read_transaction().await.ok()??;
        let rows = if is_index_only_commit(&transaction, identity.read_version) {
            0
        } else {
            certified_insert_absence_rows(
                &transaction,
                identity.read_version,
                id_field_id,
                expected_schema_preorder_ids,
            )?
        };
        proven_rows = proven_rows.checked_add(rows)?;
        if base_pins.contains(&transaction.read_version) {
            let base_ids: std::collections::HashSet<u64> = base
                .manifest
                .fragments
                .iter()
                .map(|fragment| fragment.id)
                .collect();
            let fragments: Vec<_> = source
                .manifest
                .fragments
                .iter()
                .filter(|fragment| !base_ids.contains(&fragment.id))
                .cloned()
                .collect();
            let fragment_rows = fragments.iter().try_fold(0_u64, |rows, fragment| {
                rows.checked_add(fragment.physical_rows? as u64)
            })?;
            return (fragment_rows == proven_rows).then_some((fragments, proven_rows));
        }
        dataset = dataset
            .checkout_version(transaction.read_version)
            .await
            .ok()?;
    }
    None
}

async fn finalize_proven_pure_insert_adopt(
    db: &Omnigraph,
    table_key: &str,
    mut proven: ProvenPureInsertAdopt,
    external_preflight: &crate::table_store::ExternalBlobPreflight,
    system_columns: SystemColumns,
    write_budget: WriteBudget,
) -> Result<Option<ProvenPureInsertAdopt>> {
    let Some(chunk_rows) = plan_proven_pure_insert_chunks(
        db,
        table_key,
        &proven.source,
        &proven.interval,
        proven.inserted_rows,
        external_preflight,
        system_columns,
        write_budget,
    )
    .await?
    else {
        return Ok(None);
    };
    proven.chunk_rows = chunk_rows;
    Ok(Some(proven))
}

async fn try_proven_pure_insert_adopt(
    db: &Omnigraph,
    table_key: &str,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    system_columns: SystemColumns,
    write_budget: WriteBudget,
) -> Result<Option<ProvenPureInsertAdopt>> {
    let Some(proven) = try_proven_pure_insert_history(
        table_key,
        base_snapshot,
        source_snapshot,
        system_columns.id,
        write_budget,
    )
    .await?
    else {
        return Ok(None);
    };
    let empty_external_preflight = crate::table_store::ExternalBlobPreflight::default();
    finalize_proven_pure_insert_adopt(
        db,
        table_key,
        proven,
        &empty_external_preflight,
        system_columns,
        write_budget,
    )
    .await
}

#[cfg(test)]
mod pure_insert_certificate_tests {
    use crate::table_store::{
        INSERT_ABSENCE_PROPERTY, INSERT_ABSENCE_V1, certified_insert_absence_rows,
    };
    use lance::dataset::transaction::{Operation, Transaction, UpdateMode};
    use lance::dataset::write::merge_insert::inserted_rows::{KeyExistenceFilterBuilder, KeyValue};
    use lance_table::format::Fragment;
    use std::collections::HashMap;
    use std::sync::Arc;

    const READ_VERSION: u64 = 7;
    const ID_FIELD: i32 = 3;
    const PREORDER_FIELDS: &[u32] = &[3, 4, 5];

    fn certified_transaction() -> Transaction {
        let mut fragment = Fragment::new(0);
        fragment.physical_rows = Some(1);
        let mut filter = KeyExistenceFilterBuilder::new(vec![ID_FIELD]);
        filter
            .insert(KeyValue::String("row-1".to_string()))
            .unwrap();
        Transaction {
            read_version: READ_VERSION,
            uuid: "certified-transaction".to_string(),
            operation: Operation::Update {
                removed_fragment_ids: Vec::new(),
                updated_fragments: Vec::new(),
                new_fragments: vec![fragment],
                fields_modified: Vec::new(),
                compacted_sstables: Vec::new(),
                mem_wal_dir_id: None,
                fields_for_preserving_frag_bitmap: PREORDER_FIELDS.to_vec(),
                update_mode: Some(UpdateMode::RewriteRows),
                inserted_rows_filter: Some(filter.build()),
                updated_fragment_offsets: None,
            },
            tag: None,
            transaction_properties: Some(Arc::new(HashMap::from([(
                INSERT_ABSENCE_PROPERTY.to_string(),
                INSERT_ABSENCE_V1.to_string(),
            )]))),
        }
    }

    fn accepted(transaction: &Transaction) -> Option<u64> {
        certified_insert_absence_rows(transaction, READ_VERSION, ID_FIELD, PREORDER_FIELDS)
    }

    #[test]
    fn certificate_requires_exact_versioned_property_and_complete_insert_shape() {
        let valid = certified_transaction();
        assert_eq!(accepted(&valid), Some(1));

        let mut missing = valid.clone();
        missing.transaction_properties = None;
        assert_eq!(accepted(&missing), None);

        let mut unknown = valid.clone();
        Arc::make_mut(unknown.transaction_properties.as_mut().unwrap())
            .insert(INSERT_ABSENCE_PROPERTY.to_string(), "v2".to_string());
        assert_eq!(accepted(&unknown), None);

        let mut wrong_parent = valid.clone();
        wrong_parent.read_version += 1;
        assert_eq!(accepted(&wrong_parent), None);

        let mut wrong_fields = valid.clone();
        if let Operation::Update {
            fields_for_preserving_frag_bitmap,
            ..
        } = &mut wrong_fields.operation
        {
            fields_for_preserving_frag_bitmap.pop();
        }
        assert_eq!(accepted(&wrong_fields), None);

        let mut wrong_filter = valid.clone();
        if let Operation::Update {
            inserted_rows_filter: Some(filter),
            ..
        } = &mut wrong_filter.operation
        {
            filter.field_ids = vec![ID_FIELD + 1];
        }
        assert_eq!(accepted(&wrong_filter), None);

        let mut missing_filter = valid.clone();
        if let Operation::Update {
            inserted_rows_filter,
            ..
        } = &mut missing_filter.operation
        {
            *inserted_rows_filter = None;
        }
        assert_eq!(accepted(&missing_filter), None);

        let mut wrong_mode = valid.clone();
        if let Operation::Update { update_mode, .. } = &mut wrong_mode.operation {
            *update_mode = Some(UpdateMode::RewriteColumns);
        }
        assert_eq!(accepted(&wrong_mode), None);

        let mut offsets = valid.clone();
        if let Operation::Update {
            updated_fragment_offsets,
            ..
        } = &mut offsets.operation
        {
            *updated_fragment_offsets = Some(Default::default());
        }
        assert_eq!(accepted(&offsets), None);

        let mut rewrite = valid.clone();
        if let Operation::Update {
            removed_fragment_ids,
            ..
        } = &mut rewrite.operation
        {
            removed_fragment_ids.push(0);
        }
        assert_eq!(accepted(&rewrite), None);

        let mut missing_rows = valid.clone();
        if let Operation::Update { new_fragments, .. } = &mut missing_rows.operation {
            new_fragments[0].physical_rows = None;
        }
        assert_eq!(accepted(&missing_rows), None);

        let mut append = valid;
        append.operation = Operation::Append {
            fragments: Vec::new(),
        };
        assert_eq!(accepted(&append), None);
    }

    fn key_bytes() -> u64 {
        "key".len() as u64 + 2 * std::mem::size_of::<String>() as u64
    }

    fn deletion_vectors() -> (
        lance_core::utils::deletion::DeletionVector,
        lance_core::utils::deletion::DeletionVector,
    ) {
        (
            lance_core::utils::deletion::DeletionVector::from_iter(0..10_000),
            lance_core::utils::deletion::DeletionVector::from_iter(0..20_000),
        )
    }

    /// Byte accounting is invisible to a `.gqt` case; `merge_cost.rs` owns the
    /// row-level result.
    #[test]
    fn lineage_candidate_ids_are_retained_only_within_the_budget() {
        use std::collections::BTreeSet;

        let mut candidates = BTreeSet::new();
        let mut retained = 0;
        let key_bytes = key_bytes();
        assert!(
            !super::retain_candidate_id("key", &mut candidates, &mut retained, key_bytes - 1)
                .unwrap()
        );
        assert!(candidates.is_empty());
        assert_eq!(retained, 0);
        assert!(
            super::retain_candidate_id("key", &mut candidates, &mut retained, key_bytes).unwrap()
        );
        assert!(
            super::retain_candidate_id("key", &mut candidates, &mut retained, key_bytes).unwrap()
        );
        assert_eq!(candidates.len(), 1);
        assert_eq!(retained, key_bytes);
    }

    /// The reserved working bytes are a budget split, not a row-visible fact.
    #[test]
    fn deletion_candidate_key_limit_reserves_the_working_bytes() {
        let key_bytes = key_bytes();
        let (base, side) = deletion_vectors();
        let limit = super::LINEAGE_CANDIDATE_MAX_BYTES;
        let key_limit = super::deletion_candidate_key_limit(&base, &side, 0, limit).unwrap();
        let working_bytes = limit - key_limit;
        assert!(working_bytes > 0);
        assert_eq!(
            super::deletion_candidate_key_limit(
                &base,
                &side,
                key_bytes,
                working_bytes + key_bytes - 1
            ),
            None,
        );
        assert_eq!(
            super::deletion_candidate_key_limit(&base, &side, key_bytes, working_bytes + key_bytes),
            Some(key_bytes),
        );
    }

    /// Chunk boundaries never reach a row result; only the mechanism sees them.
    #[test]
    fn candidate_offset_chunks_are_bounded_sorted_and_exhaustive() {
        let (base, side) = deletion_vectors();
        let visited = std::cell::Cell::new(0);
        let mut offsets = side
            .iter()
            .filter(|offset| !base.contains(*offset))
            .inspect(|_| {
                visited.set(visited.get() + 1);
            });
        let mut chunk = Vec::with_capacity(super::LINEAGE_FILTER_MAX_IDS);
        super::fill_candidate_offset_chunk(&mut offsets, &mut chunk);
        assert_eq!(visited.get(), super::LINEAGE_FILTER_MAX_IDS);
        assert_eq!(chunk.len(), super::LINEAGE_FILTER_MAX_IDS);
        assert!(chunk.windows(2).all(|pair| pair[0] < pair[1]));
        let mut total = chunk.len();
        loop {
            super::fill_candidate_offset_chunk(&mut offsets, &mut chunk);
            assert!(chunk.len() <= super::LINEAGE_FILTER_MAX_IDS);
            if chunk.is_empty() {
                break;
            }
            total += chunk.len();
        }
        assert_eq!(total, 10_000);

        let sparse = lance_core::utils::deletion::DeletionVector::from_iter([8, 2, 9, 1]);
        super::fill_candidate_offset_chunk(&mut sparse.iter(), &mut chunk);
        assert_eq!(chunk, [1, 2, 8, 9]);
    }
}

/// Fix the rows of each chunk with a scan before the first effect. Publication rebuilds
/// exactly these chunks, because Lance can return other batch boundaries the second
/// time. `None` when the chain would pass its limit: the caller takes the general
/// route.
async fn plan_proven_pure_insert_chunks(
    db: &Omnigraph,
    table_key: &str,
    source: &Dataset,
    interval: &crate::table_store::ProvenInsertInterval,
    expected_rows: u64,
    external_preflight: &crate::table_store::ExternalBlobPreflight,
    system_columns: SystemColumns,
    write_budget: WriteBudget,
) -> Result<Option<Vec<usize>>> {
    let scan_timing = crate::instrumentation::start_merge_timing(
        crate::instrumentation::MergeTimingPhase::ProvenInsertPlanScan,
    );
    let source = SnapshotHandle::new(source.clone());
    let mut stream = db
        .storage()
        .scan_proven_insert_delta_bounded(
            &source,
            table_key,
            interval,
            external_preflight,
            system_columns,
            write_budget,
        )
        .await?;
    let mut chunk_rows = Vec::new();
    let mut observed_rows = 0_u64;
    while let Some(batch) = stream
        .try_next()
        .await
        .map_err(OmniError::datafusion_internal)?
    {
        if batch.num_rows() == 0 {
            continue;
        }
        observed_rows = observed_rows
            .checked_add(batch.num_rows() as u64)
            .ok_or_else(|| {
                OmniError::manifest_internal("branch merge pure-insert plan row count overflow")
            })?;
        chunk_rows.push(batch.num_rows());
        if chunk_rows.len() > MAX_BRANCH_MERGE_DATA_TRANSACTIONS as usize {
            return Ok(None);
        }
    }
    scan_timing.finish();
    if observed_rows != expected_rows || chunk_rows.is_empty() {
        return Err(OmniError::manifest_internal(format!(
            "branch merge pure-insert plan for '{table_key}' observed {observed_rows} rows in {} chunks against a provenance proof for {expected_rows}",
            chunk_rows.len()
        )));
    }
    Ok(Some(chunk_rows))
}

/// Check that the source table is still the one the proof was made on. A later commit
/// on it is harmless: the merge reads the captured version, which the merge-input tag
/// retains.
async fn revalidate_proven_pure_insert_source(
    table_key: &str,
    proven: &ProvenPureInsertAdopt,
    live_source: &Snapshot,
) -> Result<()> {
    let Some(live_entry) = live_source.dataset(table_key) else {
        return Err(OmniError::manifest_read_set_changed(
            format!("branch_merge_source_dataset:{table_key}"),
            Some(format!(
                "{}@{}",
                proven.source_table_path, proven.source_version
            )),
            None,
        ));
    };
    if live_entry.identity != proven.source_identity
        || live_entry.dataset_path != proven.source_table_path
        || live_entry.native_dataset_branch != proven.source_table_branch
    {
        return Err(OmniError::manifest_read_set_changed(
            format!("branch_merge_source_dataset:{table_key}"),
            Some(format!(
                "{:?}:{}:{:?}@{}",
                proven.source_identity,
                proven.source_table_path,
                proven.source_table_branch,
                proven.source_version
            )),
            Some(format!(
                "{:?}:{}:{:?}@{}",
                live_entry.identity,
                live_entry.dataset_path,
                live_entry.native_dataset_branch,
                pin_version(live_entry)
            )),
        ));
    }

    Ok(())
}

/// Check that the target's native ref is the one the proof refers to. Lance versions
/// repeat after a ref is deleted and created again, so the same path and version can
/// hold other rows.
async fn revalidate_proven_pure_insert_target_incarnation(
    db: &Omnigraph,
    table_key: &str,
    proven: &ProvenPureInsertAdopt,
    current: &SnapshotHandle,
) -> Result<()> {
    let live_identifier = db.storage().branch_identifier(current).await?;
    if live_identifier != proven.target_base_branch_identifier {
        return Err(OmniError::manifest_read_set_changed(
            format!("branch_merge_target_dataset_incarnation:{table_key}"),
            Some(format!("{:?}", proven.target_base_branch_identifier)),
            Some(format!("{live_identifier:?}")),
        ));
    }
    Ok(())
}

/// What the source changed since the base, or `None` when nothing differs. `verify`
/// runs the full walk and the lineage path, and fails the merge on the first
/// difference.
#[allow(clippy::too_many_arguments)]
async fn compute_adopt_delta(
    target_db: &Omnigraph,
    table_key: &str,
    catalog: &Catalog,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    materialize_blobs: bool,
    external_preflight: &crate::table_store::ExternalBlobPreflight,
    write_budget: WriteBudget,
    lineage: MergeLineage,
) -> Result<Option<AdoptDelta>> {
    let plan = match lineage {
        MergeLineage::Off => None,
        MergeLineage::On | MergeLineage::Verify => {
            Box::pin(plan_lineage_merge(
                catalog,
                base_snapshot,
                source_snapshot,
                base_snapshot,
                table_key,
            ))
            .await?
        }
    };
    let Some(plan) = plan else {
        return Box::pin(compute_adopt_delta_with(
            target_db,
            table_key,
            catalog,
            base_snapshot,
            source_snapshot,
            None,
            materialize_blobs,
            external_preflight,
            write_budget,
            None,
        ))
        .await;
    };
    if lineage == MergeLineage::On {
        return Box::pin(compute_adopt_delta_with(
            target_db,
            table_key,
            catalog,
            base_snapshot,
            source_snapshot,
            Some(&plan),
            materialize_blobs,
            external_preflight,
            write_budget,
            None,
        ))
        .await;
    }
    let mut walk_log = Vec::new();
    let walk = Box::pin(compute_adopt_delta_with(
        target_db,
        table_key,
        catalog,
        base_snapshot,
        source_snapshot,
        None,
        materialize_blobs,
        external_preflight,
        write_budget,
        Some(&mut walk_log),
    ))
    .await?;
    let mut lineage_log = Vec::new();
    let _ = Box::pin(compute_adopt_delta_with(
        target_db,
        table_key,
        catalog,
        base_snapshot,
        source_snapshot,
        Some(&plan),
        materialize_blobs,
        external_preflight,
        write_budget,
        Some(&mut lineage_log),
    ))
    .await?;
    if walk_log != lineage_log {
        let first_difference = walk_log
            .iter()
            .zip(lineage_log.iter())
            .find(|(walk, lineage)| walk != lineage)
            .map(|(walk, lineage)| format!("walk {walk:?} vs lineage {lineage:?}"))
            .unwrap_or_else(|| {
                format!(
                    "walk logged {} outcomes, lineage logged {}",
                    walk_log.len(),
                    lineage_log.len()
                )
            });
        return Err(OmniError::manifest_internal(format!(
            "lineage-adopt verify divergence for '{table_key}': {first_difference}; set \
             merge_lineage = off to run the walk only"
        )));
    }
    Ok(walk)
}

/// What an adopt did with one id, recorded for `verify`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AdoptOutcome {
    Deleted,
    Inserted,
    Updated,
}

/// Classifies one pair of ordered cursors. The full walk runs it once over both tables,
/// and the lineage path once per candidate chunk, in ascending id order.
struct AdoptClassification<'a> {
    append_writer: &'a mut StagedTableWriter,
    upsert_writer: &'a mut StagedTableWriter,
    deleted_ids: &'a mut DeleteIdChunks,
    needs_update: bool,
    log: Option<&'a mut Vec<(String, AdoptOutcome)>>,
}

impl AdoptClassification<'_> {
    async fn classify(
        &mut self,
        mut base: OrderedTableCursor,
        mut source: OrderedTableCursor,
        materializer: &crate::table_store::TableStore,
        external_preflight: &crate::table_store::ExternalBlobPreflight,
    ) -> Result<()> {
        loop {
            let base_row = base.peek_cloned().await?;
            let source_row = source.peek_cloned().await?;

            let next_id = [base_row.as_ref(), source_row.as_ref()]
                .into_iter()
                .flatten()
                .map(|row| row.id.clone())
                .min();
            let Some(next_id) = next_id else { break };

            let base_row = if base_row.as_ref().map(|r| r.id.as_str()) == Some(next_id.as_str()) {
                base.pop().await?
            } else {
                None
            };
            let source_row = if source_row.as_ref().map(|r| r.id.as_str()) == Some(next_id.as_str())
            {
                source.pop().await?
            } else {
                None
            };

            let outcome = match (&base_row, &source_row) {
                (Some(base), None) => {
                    // Adopt runs only while the target pins the base table, so the base
                    // row's `_rowid` is the target's.
                    self.deleted_ids.push(next_id.clone(), base.row_id()?)?;
                    Some(AdoptOutcome::Deleted)
                }
                (None, Some(src)) => {
                    self.append_writer
                        .push_row(src, materializer, external_preflight)
                        .await?;
                    Some(AdoptOutcome::Inserted)
                }
                (Some(base), Some(src)) => {
                    if !src.equals(base).await? {
                        self.upsert_writer
                            .push_row(src, materializer, external_preflight)
                            .await?;
                        Some(AdoptOutcome::Updated)
                    } else {
                        None
                    }
                }
                (None, None) => unreachable!(),
            };
            if let Some(outcome) = outcome {
                self.needs_update = true;
                if let Some(log) = self.log.as_deref_mut() {
                    log.push((next_id, outcome));
                }
            }
        }
        Ok(())
    }
}

/// The delta from one walk of both tables (`plan` absent), or from the plan's candidate
/// ids with each side scanned only over its scoped fragments. Both see the same ids in
/// the same order as long as the scope holds every candidate's live rows.
#[allow(clippy::too_many_arguments)]
async fn compute_adopt_delta_with(
    target_db: &Omnigraph,
    table_key: &str,
    catalog: &Catalog,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    plan: Option<&LineageMergePlan>,
    materialize_blobs: bool,
    external_preflight: &crate::table_store::ExternalBlobPreflight,
    write_budget: WriteBudget,
    log: Option<&mut Vec<(String, AdoptOutcome)>>,
) -> Result<Option<AdoptDelta>> {
    let full_schema = schema_for_table_key(catalog, table_key)?;
    let schema = if materialize_blobs {
        full_schema
    } else {
        validation_schema(catalog, table_key, &full_schema)?
    };
    let materializer = target_db.blob_materializer();
    let mut append_writer = StagedTableWriter::new(
        &format!("{}_adopt_append", table_key),
        schema.clone(),
        write_budget,
    )?;
    let mut upsert_writer =
        StagedTableWriter::new(&format!("{}_adopt_upsert", table_key), schema, write_budget)?;
    let id_col = catalog.system_columns.id;
    let mut deleted_ids = DeleteIdChunks::new(id_col, write_budget);

    let mut state = AdoptClassification {
        append_writer: &mut append_writer,
        upsert_writer: &mut upsert_writer,
        deleted_ids: &mut deleted_ids,
        needs_update: false,
        log,
    };
    match plan {
        None => {
            let base =
                OrderedTableCursor::from_snapshot_lazy(base_snapshot, table_key, "base", id_col)
                    .await?;
            let source = OrderedTableCursor::from_snapshot_lazy(
                source_snapshot,
                table_key,
                "source",
                id_col,
            )
            .await?;
            Box::pin(state.classify(base, source, &materializer, external_preflight)).await?;
        }
        Some(plan) => {
            let base_fragments =
                LineageSideScope::fragments(plan.base.as_ref(), &plan.source_scope.base);
            let source_fragments =
                LineageSideScope::fragments(plan.source.as_ref(), &plan.source_scope.side);
            for chunk in &plan.candidate_chunks.chunks {
                let filter = chunk.filter(id_col)?;
                let base = OrderedTableCursor::from_dataset_scoped_lazy(
                    plan.base.clone(),
                    &filter,
                    base_fragments.clone(),
                    table_key,
                    "base",
                    id_col,
                )
                .await?;
                let source = OrderedTableCursor::from_dataset_scoped_lazy(
                    plan.source.clone(),
                    &filter,
                    source_fragments.clone(),
                    table_key,
                    "source",
                    id_col,
                )
                .await?;
                Box::pin(state.classify(base, source, &materializer, external_preflight)).await?;
            }
        }
    }
    let needs_update = state.needs_update;

    if !needs_update {
        return Ok(None);
    }

    let inserts = if append_writer.row_count > 0 {
        Some(append_writer.finish().await?)
    } else {
        None
    };
    let upserts = if upsert_writer.row_count > 0 {
        Some(upsert_writer.finish().await?)
    } else {
        None
    };

    Ok(Some(AdoptDelta {
        inserts,
        upserts,
        deleted_ids,
    }))
}

/// First pass of an adopt with Blobs: collect the external descriptors of the rows the
/// delta will copy. One preflight can then cover the whole operation, without holding
/// the rows in memory.
async fn collect_adopt_blob_selection(
    table_key: &str,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    blob_selection: &mut crate::table_store::PersistedBlobSelection,
    id_col: &'static str,
) -> Result<()> {
    let mut base =
        OrderedTableCursor::from_snapshot_lazy(base_snapshot, table_key, "base", id_col).await?;
    let mut source =
        OrderedTableCursor::from_snapshot_lazy(source_snapshot, table_key, "source", id_col)
            .await?;

    loop {
        let base_row = base.peek_cloned().await?;
        let source_row = source.peek_cloned().await?;
        let next_id = [base_row.as_ref(), source_row.as_ref()]
            .into_iter()
            .flatten()
            .map(|row| row.id.clone())
            .min();
        let Some(next_id) = next_id else { break };

        let base_row = if base_row.as_ref().map(|row| row.id.as_str()) == Some(next_id.as_str()) {
            base.pop().await?
        } else {
            None
        };
        let source_row = if source_row.as_ref().map(|row| row.id.as_str()) == Some(next_id.as_str())
        {
            source.pop().await?
        } else {
            None
        };

        match (&base_row, &source_row) {
            (Some(_), None) => {}
            (None, Some(source)) => {
                source.include_blob_selection(blob_selection)?;
            }
            (Some(base), Some(source)) => {
                if !source.equals(base).await? {
                    source.include_blob_selection(blob_selection)?;
                }
            }
            (None, None) => unreachable!(),
        }
    }
    Ok(())
}

fn min_cursor_id(
    base_row: &Option<CursorRow>,
    source_row: &Option<CursorRow>,
    target_row: &Option<CursorRow>,
) -> Option<String> {
    [base_row.as_ref(), source_row.as_ref(), target_row.as_ref()]
        .into_iter()
        .flatten()
        .map(|row| row.id.clone())
        .min()
}

/// One row decision of the three-way classification, recorded for `verify`. An
/// unchanged row records nothing, whether or not a path visited it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum RowOutcomeKind {
    Deleted,
    Inserted,
    Updated,
    Conflict,
}

/// The three-way decision. The full walk runs it once, and the lineage path once per
/// candidate chunk.
#[allow(clippy::too_many_arguments)]
async fn run_three_way_classification(
    base: &mut OrderedTableCursor,
    source: &mut OrderedTableCursor,
    target: &mut OrderedTableCursor,
    insert_writer: &mut StagedTableWriter,
    update_writer: &mut StagedTableWriter,
    deleted_ids: &mut DeleteIdChunks,
    conflicts: &mut Vec<MergeConflict>,
    prior_conflict_count: usize,
    needs_update: &mut bool,
    table_key: &str,
    materializer: &crate::table_store::TableStore,
    external_preflight: &crate::table_store::ExternalBlobPreflight,
    mut outcome_log: Option<&mut Vec<(String, RowOutcomeKind)>>,
) -> Result<()> {
    loop {
        let base_row = base.peek_cloned().await?;
        let source_row = source.peek_cloned().await?;
        let target_row = target.peek_cloned().await?;
        let Some(next_id) = min_cursor_id(&base_row, &source_row, &target_row) else {
            break;
        };

        let base_row = if base_row.as_ref().map(|row| row.id.as_str()) == Some(next_id.as_str()) {
            base.pop().await?
        } else {
            None
        };
        let source_row = if source_row.as_ref().map(|row| row.id.as_str()) == Some(next_id.as_str())
        {
            source.pop().await?
        } else {
            None
        };
        let target_row = if target_row.as_ref().map(|row| row.id.as_str()) == Some(next_id.as_str())
        {
            target.pop().await?
        } else {
            None
        };

        let source_changed = !cursor_rows_equal(source_row.as_ref(), base_row.as_ref()).await?;
        let target_changed = !cursor_rows_equal(target_row.as_ref(), base_row.as_ref()).await?;

        let selection = if !source_changed {
            target_row.as_ref()
        } else if !target_changed {
            source_row.as_ref()
        } else if cursor_rows_equal(source_row.as_ref(), target_row.as_ref()).await? {
            // Both sides made the same change, and the target already has it.
            target_row.as_ref()
        } else {
            conflicts.push(classify_merge_conflict(
                table_key,
                &next_id,
                base_row.is_some(),
                source_row.is_some(),
                target_row.is_some(),
            ));
            if let Some(log) = outcome_log.as_deref_mut() {
                log.push((next_id.clone(), RowOutcomeKind::Conflict));
            }
            None
        };

        if conflicts.len() > prior_conflict_count {
            continue;
        }

        if let (None, Some(target)) = (selection, target_row.as_ref()) {
            deleted_ids.push(next_id.clone(), target.row_id()?)?;
            *needs_update = true;
            if let Some(log) = outcome_log.as_deref_mut() {
                log.push((next_id.clone(), RowOutcomeKind::Deleted));
            }
            continue;
        }

        if let Some(selection) = selection {
            if !cursor_rows_equal(Some(selection), target_row.as_ref()).await? {
                let (writer, outcome) = if target_row.is_some() {
                    (&mut *update_writer, RowOutcomeKind::Updated)
                } else {
                    (&mut *insert_writer, RowOutcomeKind::Inserted)
                };
                writer
                    .push_row(selection, materializer, external_preflight)
                    .await?;
                *needs_update = true;
                if let Some(log) = outcome_log.as_deref_mut() {
                    log.push((next_id.clone(), outcome));
                }
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn stage_streaming_table_merge_walk(
    target_db: &Omnigraph,
    table_key: &str,
    catalog: &Catalog,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    target_snapshot: &Snapshot,
    conflicts: &mut Vec<MergeConflict>,
    external_preflight: &crate::table_store::ExternalBlobPreflight,
    outcome_log: Option<&mut Vec<(String, RowOutcomeKind)>>,
    write_budget: WriteBudget,
) -> Result<Option<StagedMergeResult>> {
    let schema = schema_for_table_key(catalog, table_key)?;
    let prior_conflict_count = conflicts.len();
    let materializer = target_db.blob_materializer();
    let mut insert_writer = StagedTableWriter::new(
        &format!("{}_inserts", table_key),
        schema.clone(),
        write_budget,
    )?;
    let mut update_writer =
        StagedTableWriter::new(&format!("{}_updates", table_key), schema, write_budget)?;
    let id_col = catalog.system_columns.id;
    let mut deleted_ids = DeleteIdChunks::new(id_col, write_budget);
    let mut base =
        OrderedTableCursor::from_snapshot(base_snapshot, table_key, "base", id_col).await?;
    let mut source =
        OrderedTableCursor::from_snapshot(source_snapshot, table_key, "source", id_col).await?;
    let mut target =
        OrderedTableCursor::from_snapshot(target_snapshot, table_key, "target", id_col).await?;

    let mut needs_update = false;
    run_three_way_classification(
        &mut base,
        &mut source,
        &mut target,
        &mut insert_writer,
        &mut update_writer,
        &mut deleted_ids,
        conflicts,
        prior_conflict_count,
        &mut needs_update,
        table_key,
        &materializer,
        external_preflight,
        outcome_log,
    )
    .await?;

    if conflicts.len() > prior_conflict_count {
        return Ok(None);
    }
    if !needs_update {
        return Ok(None);
    }

    let inserts = if insert_writer.row_count > 0 {
        Some(insert_writer.finish().await?)
    } else {
        None
    };
    let updates = if update_writer.row_count > 0 {
        Some(update_writer.finish().await?)
    } else {
        None
    };

    Ok(Some(StagedMergeResult {
        inserts,
        updates,
        deleted_ids,
    }))
}

// ---------------------------------------------------------------------------
// Lineage candidates: find the rows that can differ from the metadata of the pinned
// versions, without a full scan.
//
// A fragment with the same data, overlay and deletion files in two manifests holds the
// same live rows in both, because Lance names those files uniquely and never rewrites
// one in place. So every row that differs is in a fragment that is new, gone or
// rewritten on one side, or in the difference of a shared fragment's deletion vectors.
// A row that only moved, as in a compaction, is a candidate too, and the comparison
// finds it unchanged.
// ---------------------------------------------------------------------------

/// Ids per `id IN (...)` filter, and offsets per take, on the candidate path.
const LINEAGE_FILTER_MAX_IDS: usize = 512;
/// Limit on the bytes of the candidate ids held in memory. Past it the merge takes the
/// full walk, which suits a candidate set close to the whole table.
const LINEAGE_CANDIDATE_MAX_BYTES: u64 = KEYED_WRITE_MAX_BYTES;

/// The three pinned tables and the ids of the rows that can differ. Every budget is
/// checked while planning, so that a miss can still fall back to the walk.
struct LineageMergePlan {
    base: Option<Dataset>,
    source: Option<Dataset>,
    target: Option<Dataset>,
    candidate_chunks: CandidateIdChunks,
    /// Fragments of the base and of the source that hold a candidate row of their
    /// comparison.
    source_scope: LineageSideScope,
    /// The same for the base and the target. Empty when the target pins the base.
    target_scope: LineageSideScope,
}

impl LineageMergePlan {
    /// The fragments of each table that can hold a live row of a candidate id. A row
    /// that one side changed is live on the other side, if at all, at its base
    /// position, which the changing side's `base` scope names. So the base scans both
    /// `base` scopes, and each side its own changed fragments plus the base fragments
    /// the other side changed.
    fn three_way_fragments(&self) -> [Vec<lance_table::format::Fragment>; 3] {
        let union = |a: &std::collections::BTreeSet<u64>, b: &std::collections::BTreeSet<u64>| {
            a.union(b)
                .copied()
                .collect::<std::collections::BTreeSet<u64>>()
        };
        [
            LineageSideScope::fragments(
                self.base.as_ref(),
                &union(&self.source_scope.base, &self.target_scope.base),
            ),
            LineageSideScope::fragments(
                self.source.as_ref(),
                &union(&self.source_scope.side, &self.target_scope.base),
            ),
            LineageSideScope::fragments(
                self.target.as_ref(),
                &union(&self.target_scope.side, &self.source_scope.base),
            ),
        ]
    }
}

/// The fragments, on each side of one comparison, that hold every candidate row live
/// there: those the other side lacks or rewrote, and those where the other side deleted
/// a row. A row outside the scope is live at the same position on both sides. The
/// exact-id primary key makes a live id unique within a version, so a candidate's live
/// row is always inside the scope.
#[derive(Debug, Default, Clone)]
struct LineageSideScope {
    base: std::collections::BTreeSet<u64>,
    side: std::collections::BTreeSet<u64>,
}

impl LineageSideScope {
    fn fragments(
        dataset: Option<&Dataset>,
        ids: &std::collections::BTreeSet<u64>,
    ) -> Vec<lance_table::format::Fragment> {
        dataset
            .map(|dataset| {
                dataset
                    .get_fragments()
                    .into_iter()
                    .filter(|fragment| ids.contains(&fragment.metadata().id))
                    .map(|fragment| fragment.metadata().clone())
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// Check the budget before copying a key into the set. `false` means the key does not
/// fit. A key already held costs nothing.
fn retain_candidate_id(
    id: &str,
    candidates: &mut std::collections::BTreeSet<String>,
    retained_bytes: &mut u64,
    key_limit: u64,
) -> Result<bool> {
    if candidates.contains(id) {
        return Ok(true);
    }
    let id_storage = u64::try_from(id.len())
        .map_err(|_| OmniError::manifest_internal("lineage candidate id bytes exceed u64"))?
        .saturating_add(2 * std::mem::size_of::<String>() as u64);
    let next_bytes = retained_bytes.saturating_add(id_storage);
    if next_bytes > key_limit {
        return Ok(false);
    }
    candidates.insert(id.to_owned());
    *retained_bytes = next_bytes;
    Ok(true)
}

fn retain_candidate_batch(
    batch: &RecordBatch,
    candidates: &mut std::collections::BTreeSet<String>,
    retained_bytes: &mut u64,
    key_limit: u64,
    id_col: &str,
) -> Result<bool> {
    let ids = batch
        .column_by_name(id_col)
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| OmniError::manifest_internal("lineage candidate id column is not utf8"))?;
    for row in 0..ids.len() {
        if ids.is_null(row) {
            return Err(OmniError::manifest_internal("lineage candidate id is null"));
        }
        if !retain_candidate_id(ids.value(row), candidates, retained_bytes, key_limit)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Collect every live id of `full_fragments`, which are new, gone or rewritten on one
/// side. A fragment whose deletions alone differ goes to
/// [`gather_offset_candidate_ids`].
async fn gather_candidate_ids(
    dataset: &Dataset,
    full_fragments: Vec<lance_table::format::Fragment>,
    candidates: &mut std::collections::BTreeSet<String>,
    retained_bytes: &mut u64,
    id_col: &'static str,
) -> Result<bool> {
    if full_fragments.is_empty() {
        return Ok(true);
    }
    let mut stream = crate::table_store::TableStore::scan_stream_with(
        dataset,
        Some(&[id_col]),
        None,
        None,
        false,
        |scanner| {
            scanner.with_fragments(full_fragments);
            scanner.batch_size(LINEAGE_FILTER_MAX_IDS);
            scanner.batch_size_bytes(HYDRATION_SCAN_BATCH_BYTES);
            Ok(())
        },
    )
    .await?;
    while let Some(batch) = stream.try_next().await.map_err(OmniError::storage)? {
        crate::instrumentation::record_lineage_candidate_scan_rows(batch.num_rows());
        if !retain_candidate_batch(
            &batch,
            candidates,
            retained_bytes,
            LINEAGE_CANDIDATE_MAX_BYTES,
            id_col,
        )? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Take the next chunk of offsets. A deletion vector can iterate in any order, and
/// Lance's V2 take needs strictly increasing offsets.
fn fill_candidate_offset_chunk(offsets: &mut impl Iterator<Item = u32>, chunk: &mut Vec<u32>) {
    chunk.clear();
    chunk.extend(offsets.take(LINEAGE_FILTER_MAX_IDS));
    chunk.sort_unstable();
}

fn deletion_candidate_key_limit(
    base: &lance_core::utils::deletion::DeletionVector,
    side: &lance_core::utils::deletion::DeletionVector,
    retained_bytes: u64,
    limit: u64,
) -> Option<u64> {
    use lance_core::deepsize::DeepSizeOf;

    // Reserve what stays in memory while the ids are read: both compressed deletion
    // vectors, and the chunk of offsets with the copies the take reader makes.
    let working_bytes = (base.deep_size_of() as u64)
        .saturating_add(side.deep_size_of() as u64)
        .saturating_add((4 * LINEAGE_FILTER_MAX_IDS * std::mem::size_of::<u32>()) as u64);
    limit
        .checked_sub(working_bytes)
        .filter(|key_limit| retained_bytes <= *key_limit)
}

async fn gather_offset_candidate_ids(
    dataset: &Dataset,
    fragment: &lance::dataset::fragment::FileFragment,
    mut offsets: impl Iterator<Item = u32> + Send,
    candidates: &mut std::collections::BTreeSet<String>,
    retained_bytes: &mut u64,
    key_limit: u64,
    id_col: &str,
) -> Result<bool> {
    let mut chunk = Vec::with_capacity(LINEAGE_FILTER_MAX_IDS);
    fill_candidate_offset_chunk(&mut offsets, &mut chunk);
    if chunk.is_empty() {
        return Ok(true);
    }
    let projection = dataset
        .schema()
        .project(&[id_col])
        .map_err(OmniError::storage)?;
    let reader = fragment
        .open(
            &projection,
            lance::dataset::fragment::FragReadConfig::default().with_row_address(true),
        )
        .await
        .map_err(OmniError::storage)?;
    loop {
        crate::instrumentation::record_lineage_candidate_address_take(chunk.len());
        // `FragmentReader::take` takes physical offsets, `FileFragment::take` logical
        // ones. One id per batch, so that very wide ids are not joined into one
        // allocation.
        let mut stream = reader
            .take(&chunk, 1, None)
            .await
            .map_err(OmniError::storage)?
            .buffered(1);
        let mut returned = 0;
        while let Some(batch) = stream.try_next().await.map_err(OmniError::storage)? {
            let addresses = batch
                .column_by_name(lance_core::ROW_ADDR)
                .ok_or_else(|| {
                    OmniError::manifest_internal("lineage candidate take missing row addresses")
                })?
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| {
                    OmniError::manifest_internal("lineage candidate row address column is not u64")
                })?;
            for row in 0..batch.num_rows() {
                let address =
                    lance_core::utils::address::RowAddress::new_from_u64(addresses.value(row));
                if addresses.is_null(row)
                    || u64::from(address.fragment_id()) != fragment.metadata().id
                    || chunk.get(returned) != Some(&address.row_offset())
                {
                    return Err(OmniError::manifest_internal(
                        "lineage candidate take returned an unexpected live row address",
                    ));
                }
                returned += 1;
            }
            if !retain_candidate_batch(&batch, candidates, retained_bytes, key_limit, id_col)? {
                return Ok(false);
            }
        }
        if returned != chunk.len() {
            return Err(OmniError::manifest_internal(
                "lineage candidate take omitted a proven live row address",
            ));
        }
        fill_candidate_offset_chunk(&mut offsets, &mut chunk);
        if chunk.is_empty() {
            break;
        }
    }
    Ok(true)
}

/// Add the ids that can differ between `base` and one side: every live row of a
/// fragment that is new, gone or rewritten, and the rows in the difference of a shared
/// fragment's deletion vectors, read from the version where they are live. `false`
/// means the budget is spent.
async fn lineage_side_candidates(
    base: Option<&Dataset>,
    side: Option<&Dataset>,
    candidates: &mut std::collections::BTreeSet<String>,
    retained_bytes: &mut u64,
    id_col: &'static str,
    scope: &mut LineageSideScope,
) -> Result<bool> {
    let base_fragments: HashMap<u64, lance::dataset::fragment::FileFragment> = base
        .map(|dataset| {
            dataset
                .get_fragments()
                .into_iter()
                .map(|fragment| (fragment.metadata().id, fragment))
                .collect()
        })
        .unwrap_or_default();
    let side_fragments: HashMap<u64, lance::dataset::fragment::FileFragment> = side
        .map(|dataset| {
            dataset
                .get_fragments()
                .into_iter()
                .map(|fragment| (fragment.metadata().id, fragment))
                .collect()
        })
        .unwrap_or_default();

    let mut base_full: Vec<lance_table::format::Fragment> = Vec::new();
    let mut side_full: Vec<lance_table::format::Fragment> = Vec::new();

    for (fragment_id, side_fragment) in &side_fragments {
        let side_meta = side_fragment.metadata();
        match (base_fragments.get(fragment_id), base, side) {
            (Some(base_fragment), Some(base_dataset), Some(side_dataset)) => {
                let base_meta = base_fragment.metadata();
                if fragment_data_identical(base_dataset, base_meta, side_dataset, side_meta) {
                    if deletion_file_identical(base_meta, side_meta) {
                        continue;
                    }
                    let base_dv = fragment_deletion_vector(base_fragment).await?;
                    let side_dv = fragment_deletion_vector(side_fragment).await?;
                    let Some(key_limit) = deletion_candidate_key_limit(
                        &base_dv,
                        &side_dv,
                        *retained_bytes,
                        LINEAGE_CANDIDATE_MAX_BYTES,
                    ) else {
                        crate::instrumentation::record_lineage_candidate_budget_fallback();
                        return Ok(false);
                    };
                    if side_dv.iter().any(|offset| !base_dv.contains(offset)) {
                        scope.base.insert(*fragment_id);
                    }
                    if base_dv.iter().any(|offset| !side_dv.contains(offset)) {
                        scope.side.insert(*fragment_id);
                    }
                    // Read one fragment's offsets at a time, not every changed
                    // fragment's up front. Boxed to keep the reader's large future out
                    // of the merge's.
                    if !Box::pin(gather_offset_candidate_ids(
                        base_dataset,
                        base_fragment,
                        side_dv.iter().filter(|offset| !base_dv.contains(*offset)),
                        candidates,
                        retained_bytes,
                        key_limit,
                        id_col,
                    ))
                    .await?
                    {
                        crate::instrumentation::record_lineage_candidate_budget_fallback();
                        return Ok(false);
                    }
                    // Forward writes never restore a deleted row. Read this direction
                    // anyway, so that the candidate set does not rest on that.
                    if !Box::pin(gather_offset_candidate_ids(
                        side_dataset,
                        side_fragment,
                        base_dv.iter().filter(|offset| !side_dv.contains(*offset)),
                        candidates,
                        retained_bytes,
                        key_limit,
                        id_col,
                    ))
                    .await?
                    {
                        crate::instrumentation::record_lineage_candidate_budget_fallback();
                        return Ok(false);
                    }
                } else {
                    // The same fragment id over other files. Every live row of both
                    // versions is a candidate.
                    side_full.push(side_meta.clone());
                    base_full.push(base_meta.clone());
                    scope.side.insert(*fragment_id);
                    scope.base.insert(*fragment_id);
                }
            }
            _ => {
                side_full.push(side_meta.clone());
                scope.side.insert(*fragment_id);
            }
        }
    }
    for (fragment_id, base_fragment) in &base_fragments {
        if !side_fragments.contains_key(fragment_id) {
            base_full.push(base_fragment.metadata().clone());
            scope.base.insert(*fragment_id);
        }
    }

    if let Some(base) = base {
        if !gather_candidate_ids(base, base_full, candidates, retained_bytes, id_col).await? {
            crate::instrumentation::record_lineage_candidate_budget_fallback();
            return Ok(false);
        }
    }
    if let Some(side) = side {
        if !gather_candidate_ids(side, side_full, candidates, retained_bytes, id_col).await? {
            crate::instrumentation::record_lineage_candidate_budget_fallback();
            return Ok(false);
        }
    }
    Ok(true)
}

/// A plan, or `None` (the full walk) when a precondition fails. No side needs to
/// descend from the base, because the manifests are compared by file identity.
async fn plan_lineage_merge(
    catalog: &Catalog,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    target_snapshot: &Snapshot,
    table_key: &str,
) -> Result<Option<LineageMergePlan>> {
    // A Blob column needs no gate of its own. Its cells are descriptors stored
    // in the fragment's data files, naming immutable payload objects, so a
    // byte-identical fragment holds unchanged Blob cells exactly as it holds
    // unchanged scalars. Compaction that moves descriptors rewrites the data
    // file, so its rows become candidates and the cursor compares them.
    let base_entry = base_snapshot.dataset(table_key);
    let source_entry = source_snapshot.dataset(table_key);
    let target_entry = target_snapshot.dataset(table_key);
    let mut table_paths = [base_entry, source_entry, target_entry]
        .into_iter()
        .flatten()
        .map(|entry| entry.dataset_path.as_str());
    if let Some(first_path) = table_paths.next() {
        if table_paths.any(|path| path != first_path) {
            tracing::debug!(
                table_key,
                "lineage merge gate: table paths differ; using the walk"
            );
            return Ok(None);
        }
    }

    let base = match base_entry {
        Some(_) => Some(open_merge_input(base_snapshot, table_key).await?),
        None => None,
    };
    let source = match source_entry {
        Some(_) => Some(open_merge_input(source_snapshot, table_key).await?),
        None => None,
    };
    // A target that pins the base's exact state, as in an adopt, adds no candidates.
    let target_is_base = same_manifest_state(base_entry, target_entry);
    let target = match target_entry {
        Some(_) if target_is_base => base.clone(),
        Some(_) => Some(open_merge_input(target_snapshot, table_key).await?),
        None => None,
    };

    for (dataset, entry) in [
        (&base, base_entry),
        (&source, source_entry),
        (&target, target_entry),
    ] {
        let (Some(dataset), Some(entry)) = (dataset, entry) else {
            continue;
        };
        if !opened_at_pin(dataset, entry) || !dataset.manifest.uses_stable_row_ids() {
            tracing::debug!(
                table_key,
                "lineage merge gate: version pin or stable-row-id check failed; using the walk"
            );
            return Ok(None);
        }
        // An `id IN (...)` filter drops a row whose id is null, which the walk would
        // visit. So the id must be a non-null primary key.
        if crate::table_store::exact_id_primary_key_field_id(
            dataset,
            catalog.system_columns,
            "lineage merge gate",
        )
        .is_err()
        {
            tracing::debug!(
                table_key,
                "lineage merge gate: exact-id primary-key contract missing; using the walk"
            );
            return Ok(None);
        }
        // No gate for `base_id` references, such as a branch that reuses its parent's
        // files. `fragment_data_identical` resolves them, and a fragment with one it
        // cannot resolve counts as changed.
    }

    // After a schema change that rewrote no fragment, the files are identical while
    // every row compares as changed. So all pins must share one schema.
    {
        let mut schemas = [&base, &source, &target].into_iter().flatten();
        if let Some(first_schema) = schemas.next().map(|dataset| dataset.schema()) {
            if schemas.any(|dataset| dataset.schema() != first_schema) {
                tracing::debug!(
                    table_key,
                    "lineage merge gate: schemas differ across the pins; using the walk"
                );
                return Ok(None);
            }
        }
    }

    let discovery_started = std::time::Instant::now();
    let mut candidate_ids = std::collections::BTreeSet::new();
    let mut retained_bytes = 0u64;
    let mut source_scope = LineageSideScope::default();
    let mut target_scope = LineageSideScope::default();
    let within_budget = lineage_side_candidates(
        base.as_ref(),
        source.as_ref(),
        &mut candidate_ids,
        &mut retained_bytes,
        catalog.system_columns.id,
        &mut source_scope,
    )
    .await?
        && (target_is_base
            || lineage_side_candidates(
                base.as_ref(),
                target.as_ref(),
                &mut candidate_ids,
                &mut retained_bytes,
                catalog.system_columns.id,
                &mut target_scope,
            )
            .await?);
    if !within_budget {
        tracing::debug!(
            table_key,
            candidates = candidate_ids.len(),
            "lineage merge gate: candidate set exceeds the retained-byte budget; using the walk"
        );
        return Ok(None);
    }
    tracing::debug!(
        table_key,
        candidates = candidate_ids.len(),
        elapsed_ms = discovery_started.elapsed().as_secs_f64() * 1000.0,
        "lineage merge: candidate discovery complete"
    );

    let mut candidate_chunks =
        CandidateIdChunks::new(catalog.system_columns.id, WriteBudget::default());
    for id in candidate_ids {
        match candidate_chunks.push_bounded(id, LINEAGE_FILTER_MAX_IDS, KEYED_WRITE_MAX_BYTES) {
            Ok(()) => {}
            // Discovery charged the same bytes per id, so this should not happen. Fall
            // back to the walk all the same, because it can complete the merge.
            Err(OmniError::ResourceLimitExceeded { .. }) => {
                tracing::debug!(
                    table_key,
                    "lineage merge gate: candidate chunk budget exceeded; using the walk"
                );
                return Ok(None);
            }
            Err(error) => return Err(error),
        }
    }

    Ok(Some(LineageMergePlan {
        base,
        source,
        target,
        candidate_chunks,
        source_scope,
        target_scope,
    }))
}

/// Stage the merge from the plan's candidate ids. The chunks are in ascending id order,
/// so the delta comes out in the order the walk produces.
#[allow(clippy::too_many_arguments)]
async fn stage_lineage_table_merge(
    target_db: &Omnigraph,
    table_key: &str,
    catalog: &Catalog,
    plan: &LineageMergePlan,
    conflicts: &mut Vec<MergeConflict>,
    external_preflight: &crate::table_store::ExternalBlobPreflight,
    mut outcome_log: Option<&mut Vec<(String, RowOutcomeKind)>>,
    write_budget: WriteBudget,
) -> Result<Option<StagedMergeResult>> {
    let schema = schema_for_table_key(catalog, table_key)?;
    let prior_conflict_count = conflicts.len();
    let materializer = target_db.blob_materializer();
    let mut insert_writer = StagedTableWriter::new(
        &format!("{}_inserts", table_key),
        schema.clone(),
        write_budget,
    )?;
    let mut update_writer =
        StagedTableWriter::new(&format!("{}_updates", table_key), schema, write_budget)?;
    let id_col = catalog.system_columns.id;
    let mut deleted_ids = DeleteIdChunks::new(id_col, write_budget);
    let mut needs_update = false;

    let [base_fragments, source_fragments, target_fragments] = plan.three_way_fragments();
    for chunk in &plan.candidate_chunks.chunks {
        let filter = chunk.filter(id_col)?;
        let mut base = OrderedTableCursor::from_dataset_scoped(
            plan.base.clone(),
            &filter,
            base_fragments.clone(),
            table_key,
            "base",
            id_col,
        )
        .await?;
        let mut source = OrderedTableCursor::from_dataset_scoped(
            plan.source.clone(),
            &filter,
            source_fragments.clone(),
            table_key,
            "source",
            id_col,
        )
        .await?;
        let mut target = OrderedTableCursor::from_dataset_scoped(
            plan.target.clone(),
            &filter,
            target_fragments.clone(),
            table_key,
            "target",
            id_col,
        )
        .await?;
        run_three_way_classification(
            &mut base,
            &mut source,
            &mut target,
            &mut insert_writer,
            &mut update_writer,
            &mut deleted_ids,
            conflicts,
            prior_conflict_count,
            &mut needs_update,
            table_key,
            &materializer,
            external_preflight,
            outcome_log.as_deref_mut(),
        )
        .await?;
    }

    if conflicts.len() > prior_conflict_count {
        return Ok(None);
    }
    if !needs_update {
        return Ok(None);
    }

    let inserts = if insert_writer.row_count > 0 {
        Some(insert_writer.finish().await?)
    } else {
        None
    };
    let updates = if update_writer.row_count > 0 {
        Some(update_writer.finish().await?)
    } else {
        None
    };

    Ok(Some(StagedMergeResult {
        inserts,
        updates,
        deleted_ids,
    }))
}

/// Fail the merge unless both paths made the same decisions, deleted the same rows in
/// the same order and staged the same number of rows.
fn verify_lineage_agreement(
    table_key: &str,
    walk_log: &[(String, RowOutcomeKind)],
    lineage_log: &[(String, RowOutcomeKind)],
    walk_result: Option<&StagedMergeResult>,
    lineage_result: Option<&StagedMergeResult>,
) -> Result<()> {
    let mut walk_sorted = walk_log.to_vec();
    let mut lineage_sorted = lineage_log.to_vec();
    walk_sorted.sort();
    lineage_sorted.sort();
    if walk_sorted != lineage_sorted {
        let first_difference = walk_sorted
            .iter()
            .zip(lineage_sorted.iter())
            .find(|(walk, lineage)| walk != lineage)
            .map(|(walk, lineage)| format!("walk {walk:?} vs lineage {lineage:?}"))
            .unwrap_or_else(|| {
                format!(
                    "walk logged {} outcomes, lineage logged {}",
                    walk_sorted.len(),
                    lineage_sorted.len()
                )
            });
        return Err(OmniError::manifest_internal(format!(
            "lineage-merge verify divergence for '{table_key}': {first_difference}; set \
             merge_lineage = off to run the walk only"
        )));
    }
    let walk_deleted: Vec<(&String, &u64)> = walk_result
        .map(|result| result.deleted_ids.rows().collect())
        .unwrap_or_default();
    let lineage_deleted: Vec<(&String, &u64)> = lineage_result
        .map(|result| result.deleted_ids.rows().collect())
        .unwrap_or_default();
    if walk_deleted != lineage_deleted {
        let detail = walk_deleted
            .iter()
            .zip(lineage_deleted.iter())
            .find(|(walk, lineage)| walk != lineage)
            .map(|((walk, walk_row), (lineage, lineage_row))| {
                format!(
                    "first differing row: walk '{walk}' (_rowid {walk_row}) vs lineage \
                     '{lineage}' (_rowid {lineage_row})"
                )
            })
            .unwrap_or_else(|| {
                format!(
                    "{} walk vs {} lineage",
                    walk_deleted.len(),
                    lineage_deleted.len()
                )
            });
        return Err(OmniError::manifest_internal(format!(
            "lineage-merge verify divergence for '{table_key}': deleted ids differ ({detail}); \
             set merge_lineage = off to run the walk only"
        )));
    }
    let counts = |result: Option<&StagedMergeResult>| {
        result.map_or((0, 0), |result| {
            (
                result.inserts.as_ref().map_or(0, |staged| staged.row_count),
                result.updates.as_ref().map_or(0, |staged| staged.row_count),
            )
        })
    };
    let walk_counts = counts(walk_result);
    let lineage_counts = counts(lineage_result);
    if walk_counts != lineage_counts {
        return Err(OmniError::manifest_internal(format!(
            "lineage-merge verify divergence for '{table_key}': staged insert/update counts differ \
             ({walk_counts:?} walk vs {lineage_counts:?} lineage); set \
             merge_lineage = off to run the walk only"
        )));
    }
    tracing::debug!(
        table_key,
        outcomes = walk_sorted.len(),
        deleted = walk_deleted.len(),
        inserted_rows = walk_counts.0,
        updated_rows = walk_counts.1,
        "lineage merge verify: paths agree"
    );
    Ok(())
}

// Build this future in its own frame and box it. The two writers reach a deep Lance
// write stack, and building them in the outer merge's poll frame can exhaust a normal
// thread stack. It still runs in the same task.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn stage_streaming_table_merge<'a>(
    target_db: &'a Omnigraph,
    table_key: &'a str,
    catalog: &'a Catalog,
    base_snapshot: &'a Snapshot,
    source_snapshot: &'a Snapshot,
    target_snapshot: &'a Snapshot,
    conflicts: &'a mut Vec<MergeConflict>,
    external_preflight: &'a crate::table_store::ExternalBlobPreflight,
    lineage: MergeLineage,
    write_budget: WriteBudget,
) -> std::pin::Pin<
    Box<impl std::future::Future<Output = Result<Option<StagedMergeResult>>> + Send + 'a>,
> {
    Box::pin(async move {
        match lineage {
            MergeLineage::Off => {
                let result = stage_streaming_table_merge_walk(
                    target_db,
                    table_key,
                    catalog,
                    base_snapshot,
                    source_snapshot,
                    target_snapshot,
                    conflicts,
                    external_preflight,
                    None,
                    write_budget,
                )
                .await?;
                crate::instrumentation::record_completed_merge_classification(false);
                Ok(result)
            }
            MergeLineage::On => {
                match plan_lineage_merge(
                    catalog,
                    base_snapshot,
                    source_snapshot,
                    target_snapshot,
                    table_key,
                )
                .await?
                {
                    Some(plan) => {
                        let result = stage_lineage_table_merge(
                            target_db,
                            table_key,
                            catalog,
                            &plan,
                            conflicts,
                            external_preflight,
                            None,
                            write_budget,
                        )
                        .await?;
                        crate::instrumentation::record_completed_merge_classification(true);
                        Ok(result)
                    }
                    None => {
                        let result = stage_streaming_table_merge_walk(
                            target_db,
                            table_key,
                            catalog,
                            base_snapshot,
                            source_snapshot,
                            target_snapshot,
                            conflicts,
                            external_preflight,
                            None,
                            write_budget,
                        )
                        .await?;
                        crate::instrumentation::record_completed_merge_classification(false);
                        Ok(result)
                    }
                }
            }
            MergeLineage::Verify => {
                let mut walk_log = Vec::new();
                let walk_result = stage_streaming_table_merge_walk(
                    target_db,
                    table_key,
                    catalog,
                    base_snapshot,
                    source_snapshot,
                    target_snapshot,
                    conflicts,
                    external_preflight,
                    Some(&mut walk_log),
                    write_budget,
                )
                .await?;
                crate::instrumentation::record_completed_merge_classification(false);
                let Some(plan) = plan_lineage_merge(
                    catalog,
                    base_snapshot,
                    source_snapshot,
                    target_snapshot,
                    table_key,
                )
                .await?
                else {
                    return Ok(walk_result);
                };
                let mut lineage_log = Vec::new();
                let mut lineage_conflicts: Vec<MergeConflict> = Vec::new();
                let lineage_result = stage_lineage_table_merge(
                    target_db,
                    table_key,
                    catalog,
                    &plan,
                    &mut lineage_conflicts,
                    external_preflight,
                    Some(&mut lineage_log),
                    write_budget,
                )
                .await?;
                crate::instrumentation::record_completed_merge_classification(true);
                verify_lineage_agreement(
                    table_key,
                    &walk_log,
                    &lineage_log,
                    walk_result.as_ref(),
                    lineage_result.as_ref(),
                )?;
                Ok(walk_result)
            }
        }
    })
}

/// The same first pass for a three-way merge, over the whole table. It repeats the
/// row decision and stages nothing. Used when no lineage plan covers the table.
async fn collect_three_way_blob_selection(
    table_key: &str,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    target_snapshot: &Snapshot,
    conflicts: &mut Vec<MergeConflict>,
    blob_selection: &mut crate::table_store::PersistedBlobSelection,
    id_col: &'static str,
) -> Result<()> {
    let prior_conflict_count = conflicts.len();
    let mut base =
        OrderedTableCursor::from_snapshot(base_snapshot, table_key, "base", id_col).await?;
    let mut source =
        OrderedTableCursor::from_snapshot(source_snapshot, table_key, "source", id_col).await?;
    let mut target =
        OrderedTableCursor::from_snapshot(target_snapshot, table_key, "target", id_col).await?;
    select_three_way_blob_rows(
        &mut base,
        &mut source,
        &mut target,
        table_key,
        conflicts,
        prior_conflict_count,
        blob_selection,
    )
    .await
}

/// First pass for a Blob-bearing three-way merge over the lineage plan's
/// candidate rows only, read through the same chunked, fragment-scoped cursors
/// `stage_lineage_table_merge` uses. A row outside the candidates is identical
/// on all three pins, so the whole-table pass selects nothing for it.
async fn collect_lineage_blob_selection(
    table_key: &str,
    plan: &LineageMergePlan,
    conflicts: &mut Vec<MergeConflict>,
    blob_selection: &mut crate::table_store::PersistedBlobSelection,
    id_col: &'static str,
) -> Result<()> {
    let prior_conflict_count = conflicts.len();
    let [base_fragments, source_fragments, target_fragments] = plan.three_way_fragments();
    for chunk in &plan.candidate_chunks.chunks {
        let filter = chunk.filter(id_col)?;
        let mut base = OrderedTableCursor::from_dataset_scoped(
            plan.base.clone(),
            &filter,
            base_fragments.clone(),
            table_key,
            "base",
            id_col,
        )
        .await?;
        let mut source = OrderedTableCursor::from_dataset_scoped(
            plan.source.clone(),
            &filter,
            source_fragments.clone(),
            table_key,
            "source",
            id_col,
        )
        .await?;
        let mut target = OrderedTableCursor::from_dataset_scoped(
            plan.target.clone(),
            &filter,
            target_fragments.clone(),
            table_key,
            "target",
            id_col,
        )
        .await?;
        select_three_way_blob_rows(
            &mut base,
            &mut source,
            &mut target,
            table_key,
            conflicts,
            prior_conflict_count,
            blob_selection,
        )
        .await?;
    }
    Ok(())
}

/// The Blob descriptor selection for a table both sides changed, by
/// `merge_lineage`. `on` plans the table once and selects over its candidates
/// only, returning the plan so staging reads the same candidates; a returned
/// `Some(None)` records that the gate refused the table, so staging walks
/// without planning it again. `off` selects over the whole table. `verify`
/// selects both ways, fails the merge on any difference, and keeps the
/// whole-table selection; staging then runs and compares both classifiers as
/// for any other table.
#[allow(clippy::too_many_arguments)]
async fn collect_three_way_blob_table(
    catalog: &Catalog,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    target_snapshot: &Snapshot,
    table_key: &str,
    conflicts: &mut Vec<MergeConflict>,
    blob_selection: &mut crate::table_store::PersistedBlobSelection,
    lineage: MergeLineage,
) -> Result<Option<Option<LineageMergePlan>>> {
    let id_col = catalog.system_columns.id;
    match lineage {
        MergeLineage::Off => {
            collect_three_way_blob_selection(
                table_key,
                base_snapshot,
                source_snapshot,
                target_snapshot,
                conflicts,
                blob_selection,
                id_col,
            )
            .await?;
            Ok(None)
        }
        MergeLineage::On => {
            let plan = plan_lineage_merge(
                catalog,
                base_snapshot,
                source_snapshot,
                target_snapshot,
                table_key,
            )
            .await?;
            match &plan {
                Some(plan) => {
                    collect_lineage_blob_selection(
                        table_key,
                        plan,
                        conflicts,
                        blob_selection,
                        id_col,
                    )
                    .await?
                }
                None => {
                    collect_three_way_blob_selection(
                        table_key,
                        base_snapshot,
                        source_snapshot,
                        target_snapshot,
                        conflicts,
                        blob_selection,
                        id_col,
                    )
                    .await?
                }
            }
            Ok(Some(plan))
        }
        MergeLineage::Verify => {
            let prior_conflict_count = conflicts.len();
            let mut walk_selection = crate::table_store::PersistedBlobSelection::default();
            collect_three_way_blob_selection(
                table_key,
                base_snapshot,
                source_snapshot,
                target_snapshot,
                conflicts,
                &mut walk_selection,
                id_col,
            )
            .await?;
            if let Some(plan) = plan_lineage_merge(
                catalog,
                base_snapshot,
                source_snapshot,
                target_snapshot,
                table_key,
            )
            .await?
            {
                let mut lineage_conflicts = Vec::new();
                let mut lineage_selection = crate::table_store::PersistedBlobSelection::default();
                collect_lineage_blob_selection(
                    table_key,
                    &plan,
                    &mut lineage_conflicts,
                    &mut lineage_selection,
                    id_col,
                )
                .await?;
                verify_blob_selection_agreement(
                    table_key,
                    &conflicts[prior_conflict_count..],
                    &lineage_conflicts,
                    &walk_selection,
                    &lineage_selection,
                )?;
            }
            blob_selection.absorb(walk_selection)?;
            Ok(None)
        }
    }
}

/// Verify-mode comparison of the two Blob descriptor selections: the same
/// conflicts, in the same id order, and the same selected cells.
fn verify_blob_selection_agreement(
    table_key: &str,
    walk_conflicts: &[MergeConflict],
    lineage_conflicts: &[MergeConflict],
    walk_selection: &crate::table_store::PersistedBlobSelection,
    lineage_selection: &crate::table_store::PersistedBlobSelection,
) -> Result<()> {
    let conflict_keys = |conflicts: &[MergeConflict]| {
        conflicts
            .iter()
            .map(|conflict| (conflict.entity_id.clone(), conflict.kind))
            .collect::<Vec<_>>()
    };
    let walk_keys = conflict_keys(walk_conflicts);
    let lineage_keys = conflict_keys(lineage_conflicts);
    if walk_keys != lineage_keys {
        return Err(OmniError::manifest_internal(format!(
            "lineage-merge verify divergence for '{table_key}': Blob selection conflicts differ \
             ({walk_keys:?} walk vs {lineage_keys:?} lineage); set merge_lineage = off to run \
             the walk only"
        )));
    }
    if walk_selection != lineage_selection {
        return Err(OmniError::manifest_internal(format!(
            "lineage-merge verify divergence for '{table_key}': Blob descriptor selections \
             differ ({walk_selection:?} walk vs {lineage_selection:?} lineage); set \
             merge_lineage = off to run the walk only"
        )));
    }
    Ok(())
}

/// Stage a table from a lineage plan its Blob selection already made, so the
/// candidates are discovered once. Boxed in its own frame for the reason
/// `stage_streaming_table_merge` gives.
#[inline(never)]
#[allow(clippy::too_many_arguments)]
fn stage_planned_lineage_table_merge<'a>(
    target_db: &'a Omnigraph,
    table_key: &'a str,
    catalog: &'a Catalog,
    plan: LineageMergePlan,
    conflicts: &'a mut Vec<MergeConflict>,
    external_preflight: &'a crate::table_store::ExternalBlobPreflight,
    write_budget: WriteBudget,
) -> std::pin::Pin<
    Box<impl std::future::Future<Output = Result<Option<StagedMergeResult>>> + Send + 'a>,
> {
    Box::pin(async move {
        let result = stage_lineage_table_merge(
            target_db,
            table_key,
            catalog,
            &plan,
            conflicts,
            external_preflight,
            None,
            write_budget,
        )
        .await?;
        crate::instrumentation::record_completed_merge_classification(true);
        Ok(result)
    })
}

/// The row decision both first passes share. It repeats the immutable row
/// decision without spilling data, collecting descriptors only for rows that
/// differ from the target and will be copied into the merge delta.
async fn select_three_way_blob_rows(
    base: &mut OrderedTableCursor,
    source: &mut OrderedTableCursor,
    target: &mut OrderedTableCursor,
    table_key: &str,
    conflicts: &mut Vec<MergeConflict>,
    prior_conflict_count: usize,
    blob_selection: &mut crate::table_store::PersistedBlobSelection,
) -> Result<()> {
    loop {
        let base_row = base.peek_cloned().await?;
        let source_row = source.peek_cloned().await?;
        let target_row = target.peek_cloned().await?;
        let Some(next_id) = min_cursor_id(&base_row, &source_row, &target_row) else {
            break;
        };
        let base_row = if base_row.as_ref().map(|row| row.id.as_str()) == Some(next_id.as_str()) {
            base.pop().await?
        } else {
            None
        };
        let source_row = if source_row.as_ref().map(|row| row.id.as_str()) == Some(next_id.as_str())
        {
            source.pop().await?
        } else {
            None
        };
        let target_row = if target_row.as_ref().map(|row| row.id.as_str()) == Some(next_id.as_str())
        {
            target.pop().await?
        } else {
            None
        };

        let source_changed = !cursor_rows_equal(source_row.as_ref(), base_row.as_ref()).await?;
        let target_changed = !cursor_rows_equal(target_row.as_ref(), base_row.as_ref()).await?;
        let selection = if !source_changed {
            target_row.as_ref()
        } else if !target_changed {
            source_row.as_ref()
        } else if cursor_rows_equal(source_row.as_ref(), target_row.as_ref()).await? {
            target_row.as_ref()
        } else {
            conflicts.push(classify_merge_conflict(
                table_key,
                &next_id,
                base_row.is_some(),
                source_row.is_some(),
                target_row.is_some(),
            ));
            None
        };

        if conflicts.len() > prior_conflict_count {
            continue;
        }
        if let Some(selection) = selection {
            if !cursor_rows_equal(Some(selection), target_row.as_ref()).await? {
                selection.include_blob_selection(blob_selection)?;
            }
        }
    }

    Ok(())
}

fn schema_for_table_key(catalog: &Catalog, table_key: &str) -> Result<SchemaRef> {
    if let Some(name) = table_key.strip_prefix("node:") {
        return catalog
            .node_types
            .get(name)
            .map(|t| t.arrow_schema.clone())
            .ok_or_else(|| OmniError::manifest(format!("unknown node type '{}'", name)));
    }
    if let Some(name) = table_key.strip_prefix("edge:") {
        return catalog
            .edge_types
            .get(name)
            .map(|t| t.arrow_schema.clone())
            .ok_or_else(|| OmniError::manifest(format!("unknown edge type '{}'", name)));
    }
    Err(OmniError::manifest(format!(
        "invalid table key '{}'",
        table_key
    )))
}

fn schema_has_blob(schema: &SchemaRef) -> Result<bool> {
    for field in schema.fields() {
        if matches!(field.data_type(), arrow_schema::DataType::LargeBinary) {
            // The compiler does not depend on Lance, so it spells a Blob as
            // LargeBinary.
            return Ok(true);
        }
        let lance_field =
            lance::datatypes::Field::try_from(field.as_ref()).map_err(OmniError::lance_internal)?;
        if lance_field.is_blob() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The columns validation reads. A pointer adoption copies no row, so it must not read
/// the heavy ones.
fn validation_schema(
    catalog: &Catalog,
    table_key: &str,
    full_schema: &SchemaRef,
) -> Result<SchemaRef> {
    let fields = validation_projection(catalog, table_key)
        .into_iter()
        .map(|name| {
            full_schema.field_with_name(&name).cloned().map_err(|error| {
                OmniError::manifest_internal(format!(
                    "branch merge validation schema for '{table_key}' is missing '{name}': {error}"
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Arc::new(arrow_schema::Schema::new(fields)))
}

/// Compares every field that is table state. `type_key` is the lookup key, and
/// `manifest_version` only says which publish wrote the row.
fn same_manifest_state(
    left: Option<&crate::db::DatasetEntry>,
    right: Option<&crate::db::DatasetEntry>,
) -> bool {
    match (left, right) {
        (Some(left), Some(right)) => {
            let crate::db::DatasetEntry {
                identity,
                type_key: _,
                dataset_path,
                published_dataset_version,
                native_dataset_branch,
                entity_count,
                version_metadata,
                manifest_version: _,
            } = left;
            *identity == right.identity
                && *dataset_path == right.dataset_path
                && *published_dataset_version == right.published_dataset_version
                && *native_dataset_branch == right.native_dataset_branch
                && *entity_count == right.entity_count
                && *version_metadata == right.version_metadata
        }
        (None, None) => true,
        _ => false,
    }
}

fn same_graph_state(left: &Snapshot, right: &Snapshot) -> bool {
    left.schema_contract() == right.schema_contract()
        && left.datasets().chain(right.datasets()).all(|entry| {
            same_manifest_state(
                left.dataset(&entry.type_key),
                right.dataset(&entry.type_key),
            )
        })
}

fn ensure_merge_identity_compatible(
    table_key: &str,
    base: Option<crate::db::manifest::TableIdentity>,
    source: Option<crate::db::manifest::TableIdentity>,
    target: Option<crate::db::manifest::TableIdentity>,
) -> Result<()> {
    let mut observed = None;
    for candidate_identity in [base, source, target].into_iter().flatten() {
        if let Some(observed_identity) = observed {
            if candidate_identity != observed_identity {
                return Err(OmniError::manifest_read_set_changed(
                    format!("branch_merge_dataset_identity:{table_key}"),
                    Some(observed_identity.to_string()),
                    Some(candidate_identity.to_string()),
                ));
            }
        } else {
            observed = Some(candidate_identity);
        }
    }
    Ok(())
}

#[cfg(test)]
mod table_identity_tests {
    use super::ensure_merge_identity_compatible;
    use crate::db::manifest::TableIdentity;

    #[test]
    fn merge_identity_guard_includes_base_and_allows_absence() {
        let old = TableIdentity::new(1, 1).unwrap();
        let replacement = TableIdentity::new(2, 2).unwrap();

        let error = ensure_merge_identity_compatible(
            "node:Person",
            Some(old),
            Some(replacement),
            Some(replacement),
        )
        .unwrap_err();
        assert!(error.is_read_set_changed());

        assert!(
            ensure_merge_identity_compatible("node:Person", Some(old), None, Some(old)).is_ok(),
            "absence is a row-lifecycle change, not a different table lifetime"
        );
        assert!(
            ensure_merge_identity_compatible(
                "node:Person",
                None,
                Some(replacement),
                Some(replacement),
            )
            .is_ok()
        );
    }
}

fn classify_merge_conflict(
    table_key: &str,
    row_id: &str,
    base_present: bool,
    source_present: bool,
    target_present: bool,
) -> MergeConflict {
    let (kind, message) = match (base_present, source_present, target_present) {
        (false, true, true) => (
            MergeConflictKind::DivergentInsert,
            format!("divergent insert for id '{}'", row_id),
        ),
        (true, false, true) | (true, true, false) => (
            MergeConflictKind::DeleteVsUpdate,
            format!("delete/update conflict for id '{}'", row_id),
        ),
        _ => (
            MergeConflictKind::DivergentUpdate,
            format!("divergent update for id '{}'", row_id),
        ),
    };
    MergeConflict {
        type_key: table_key.to_string(),
        entity_id: Some(row_id.to_string()),
        kind,
        message,
    }
}

/// Limits the key bytes that merge validation takes in, over the whole delta.
///
/// A check within one row is judged in its batch, and the sweep
/// ([`crate::validate::load::Sweep`]) then drops the batch. The checks across rows need
/// the whole delta, so their key columns stay until judgment: ids, uniqueness groups,
/// an edge's source and endpoints, and the removed ids. This budget charges the value
/// bytes of those columns, and a delta past it is refused before the first effect. It
/// does not bound memory: the facts built from the keys take several times their bytes.
///
/// The limit is fixed. `write_max_bytes` does not move it, because that limits a write
/// and a pointer adoption writes no row. It applies to everything since the merge base,
/// so a larger delta must merge in stages, through a branch at an intermediate source
/// commit.
#[derive(Debug)]
struct MergeValidationBudget {
    retained_bytes: u64,
    limit: u64,
}

impl Default for MergeValidationBudget {
    fn default() -> Self {
        Self {
            retained_bytes: 0,
            limit: MERGE_VALIDATION_MAX_BYTES,
        }
    }
}

impl MergeValidationBudget {
    fn reserve(&mut self, bytes: u64) -> Result<()> {
        let actual = self.retained_bytes.checked_add(bytes).ok_or_else(|| {
            OmniError::manifest_internal("branch merge validation byte count overflow")
        })?;
        if actual > self.limit {
            return Err(OmniError::resource_limit(
                MERGE_VALIDATION_RESOURCE,
                self.limit,
                actual,
            ));
        }
        self.retained_bytes = actual;
        Ok(())
    }

    /// Charge the id and its `String` slot, so that a delta of only deletes meets the
    /// limit too.
    fn reserve_deleted_id(&mut self, id: &str) -> Result<()> {
        let payload = u64::try_from(id.len()).map_err(|_| {
            OmniError::manifest_internal("branch merge validation id bytes exceed u64")
        })?;
        let slot = u64::try_from(std::mem::size_of::<String>()).map_err(|_| {
            OmniError::manifest_internal("branch merge validation String size exceeds u64")
        })?;
        self.reserve(payload.checked_add(slot).ok_or_else(|| {
            OmniError::manifest_internal("branch merge validation id byte count overflow")
        })?)
    }
}

fn retain_deleted_ids_for_validation(
    source: &DeleteIdChunks,
    budget: &mut MergeValidationBudget,
    output: &mut Vec<String>,
) -> Result<()> {
    for id in source.iter() {
        budget.reserve_deleted_id(id)?;
        output.push(id.clone());
    }
    Ok(())
}

/// One source of a delta's rows, which stay in storage until the sweep reads them.
#[derive(Clone, Copy)]
enum ValidationRows<'c> {
    Staged(&'c StagedTable),
    ProvenInserts(&'c ProvenPureInsertAdopt),
}

impl ValidationRows<'_> {
    fn rows(self) -> u64 {
        match self {
            Self::Staged(table) => table.row_count,
            Self::ProvenInserts(proven) => proven.inserted_rows,
        }
    }
}

struct ValidationDelta<'c> {
    table_key: String,
    added: Vec<ValidationRows<'c>>,
    changed: Vec<ValidationRows<'c>>,
    deleted_ids: Vec<String>,
}

impl ValidationDelta<'_> {
    fn added_rows(&self) -> u64 {
        self.added.iter().map(|rows| rows.rows()).sum()
    }

    fn changed_rows(&self) -> u64 {
        self.changed.iter().map(|rows| rows.rows()).sum()
    }
}

/// The deltas in the judge's order, with the removed ids copied out of the delete plan
/// and charged. An empty delta is left out.
fn merge_validation_deltas<'c>(
    candidates: &'c HashMap<String, CandidateTableState>,
    budget: &mut MergeValidationBudget,
) -> Result<Vec<ValidationDelta<'c>>> {
    use crate::validate::plan::judgment_rank;
    // HashMap order must not decide which table crosses the shared budget.
    let mut ordered_table_keys = candidates.keys().collect::<Vec<_>>();
    ordered_table_keys.sort_by(|a, b| judgment_rank(a).cmp(&judgment_rank(b)));
    let mut deltas = Vec::new();
    for table_key in ordered_table_keys {
        let candidate = candidates.get(table_key).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "branch merge validation candidate '{table_key}' disappeared"
            ))
        })?;
        let mut delta = ValidationDelta {
            table_key: table_key.clone(),
            added: Vec::new(),
            changed: Vec::new(),
            deleted_ids: Vec::new(),
        };
        let mut row_delta = |inserts: &'c Option<StagedTable>,
                             changed: &'c Option<StagedTable>,
                             deleted: &'c DeleteIdChunks,
                             delta: &mut ValidationDelta<'c>|
         -> Result<()> {
            delta
                .added
                .extend(inserts.as_ref().map(ValidationRows::Staged));
            delta
                .changed
                .extend(changed.as_ref().map(ValidationRows::Staged));
            retain_deleted_ids_for_validation(deleted, budget, &mut delta.deleted_ids)
        };
        match candidate {
            CandidateTableState::AdoptSourceState {
                validation_delta: None,
            } => continue,
            CandidateTableState::AdoptSourceState {
                validation_delta: Some(AdoptValidation::RowDelta(adopt)),
            } => row_delta(
                &adopt.inserts,
                &adopt.upserts,
                &adopt.deleted_ids,
                &mut delta,
            )?,
            CandidateTableState::AdoptWithDelta(adopt) => row_delta(
                &adopt.inserts,
                &adopt.upserts,
                &adopt.deleted_ids,
                &mut delta,
            )?,
            CandidateTableState::AdoptSourceState {
                validation_delta: Some(AdoptValidation::PureInserts(proven)),
            } => delta.added.push(ValidationRows::ProvenInserts(proven)),
            CandidateTableState::AdoptPureInserts(proven) => {
                delta.added.push(ValidationRows::ProvenInserts(proven))
            }
            CandidateTableState::RewriteMerged(staged) => row_delta(
                &staged.inserts,
                &staged.updates,
                &staged.deleted_ids,
                &mut delta,
            )?,
        }
        if delta.added_rows() == 0 && delta.changed_rows() == 0 && delta.deleted_ids.is_empty() {
            continue;
        }
        deltas.push(delta);
    }
    Ok(deltas)
}

/// The columns a constraint can read. Vectors and Blobs are left out, so the size of a
/// batch does not depend on embedding width or payloads.
fn validation_projection(catalog: &Catalog, table_key: &str) -> Vec<String> {
    use omnigraph_compiler::types::{PropType, ScalarType};
    let is_heavy = |ty: &PropType| matches!(ty.scalar, ScalarType::Vector(_) | ScalarType::Blob);
    let mut cols = vec![catalog.system_columns.id.to_string()];
    if let Some(name) = table_key.strip_prefix("node:") {
        if let Some(node_type) = catalog.node_types.get(name) {
            let mut __dst_np: Vec<_> = node_type.properties.iter().collect();
            __dst_np.sort_by(|a, b| a.0.cmp(b.0));
            for (prop, ty) in __dst_np {
                if !is_heavy(ty) {
                    cols.push(prop.clone());
                }
            }
        }
    } else if let Some(name) = table_key.strip_prefix("edge:") {
        cols.push(catalog.system_columns.src.to_string());
        cols.push(catalog.system_columns.dst.to_string());
        if let Some(edge_type) = catalog.edge_types.get(name) {
            let mut __dst_ep: Vec<_> = edge_type.properties.iter().collect();
            __dst_ep.sort_by(|a, b| a.0.cmp(b.0));
            for (prop, ty) in __dst_ep {
                if !is_heavy(ty) {
                    cols.push(prop.clone());
                }
            }
        }
    }
    cols
}

/// Hand the projected rows of one source to `sweep`, a batch at a time, and keep none.
/// The rows read must be exactly as many as validation was planned with.
async fn sweep_validation_rows(
    table_key: &str,
    rows: ValidationRows<'_>,
    projection: &[&str],
    mut sweep: impl FnMut(&RecordBatch) -> Result<()>,
) -> Result<()> {
    // Lance reads ahead of the consumer outside any budget, by default up to 32 MiB per
    // IO thread. Cap that, so that about one batch is in flight.
    let (dataset, fragments) = match rows {
        ValidationRows::Staged(table) => (&table.dataset, None),
        ValidationRows::ProvenInserts(proven) => match &proven.interval {
            crate::table_store::ProvenInsertInterval::Fragments { fragments, .. } => {
                (&proven.source, Some(fragments.clone()))
            }
        },
    };
    let mut stream = crate::table_store::TableStore::scan_stream_with(
        dataset,
        Some(projection),
        None,
        None,
        false,
        move |scanner| {
            if let Some(fragments) = fragments {
                scanner.with_fragments(fragments);
            }
            scanner.batch_size(KEYED_WRITE_MAX_ROWS);
            scanner.batch_size_bytes(KEYED_WRITE_MAX_BYTES);
            scanner.pipelined();
            Ok(())
        },
    )
    .await?;
    let proven = matches!(rows, ValidationRows::ProvenInserts(_));
    let mut observed_rows = 0_u64;
    while let Some(batch) = stream.try_next().await.map_err(OmniError::storage)? {
        if batch.num_rows() == 0 {
            continue;
        }
        let batch_bytes = u64::try_from(batch.get_array_memory_size()).map_err(|_| {
            OmniError::manifest_internal("branch merge validation batch bytes exceed u64")
        })?;
        if proven && batch.num_rows() > KEYED_WRITE_MAX_ROWS {
            return Err(OmniError::resource_limit(
                format!("branch-merge pure-insert validation batch entities for {table_key}"),
                KEYED_WRITE_MAX_ROWS as u64,
                batch.num_rows() as u64,
            ));
        }
        // No byte limit per batch: the scanner's size is a target and cannot split a
        // row. A row wider than 32 MiB was written under a raised `write_max_bytes`. A
        // merge that writes it again applies its own limit, and a pointer adoption
        // writes no row.
        observed_rows = observed_rows
            .checked_add(batch.num_rows() as u64)
            .ok_or_else(|| {
                OmniError::manifest_internal("branch merge validation row count overflow")
            })?;
        crate::instrumentation::record_merge_validation_batch(batch_bytes);
        sweep(&batch)?;
    }
    if observed_rows != rows.rows() {
        return Err(OmniError::manifest_internal(match rows {
            ValidationRows::Staged(_) => format!(
                "branch merge validation for '{table_key}' read {observed_rows} rows of a staged delta of {}",
                rows.rows()
            ),
            ValidationRows::ProvenInserts(_) => format!(
                "branch merge pure-insert validation for '{table_key}' observed {observed_rows} rows against a provenance proof for {}",
                rows.rows()
            ),
        }));
    }
    Ok(())
}

/// Whether a fast-forward can skip validation: every candidate is proven inserts into a
/// node type whose new rows can break no constraint. The target holds the base's rows,
/// so the proof already rules out a repeated key. Edges are always validated, for their
/// checks across tables.
fn proven_fast_forward_needs_no_validation(
    catalog: &Catalog,
    candidates: &HashMap<String, CandidateTableState>,
) -> bool {
    !candidates.is_empty()
        && candidates.iter().all(|(table_key, candidate)| {
            matches!(
                candidate,
                CandidateTableState::AdoptPureInserts(_)
                    | CandidateTableState::AdoptSourceState {
                        validation_delta: Some(AdoptValidation::PureInserts(_))
                    }
            ) && table_key
                .strip_prefix("node:")
                .is_some_and(|type_name| node_inserts_need_no_validation(catalog, type_name))
        })
}

/// Whether new rows of `type_name` alone can break no constraint. A new node with no
/// edge breaks a non-zero `@card` minimum of an edge type from it. This binary refuses
/// such a node on its branch, but a branch written by an older one can hold it.
fn node_inserts_need_no_validation(catalog: &Catalog, type_name: &str) -> bool {
    let Some(node_type) = catalog.node_types.get(type_name) else {
        return false;
    };
    node_type.range_constraints.is_empty()
        && node_type.check_constraints.is_empty()
        && node_type.unique_constraints.is_empty()
        && node_type
            .properties
            .values()
            .all(|property| property.enum_values.is_none())
        && !catalog
            .edge_types
            .values()
            .any(|edge| edge.from_type == type_name && edge.cardinality.min > 0)
}

fn adopt_advances_head(
    target_active: Option<&str>,
    source_entry: &crate::db::DatasetEntry,
) -> bool {
    target_active.is_none() && source_entry.native_dataset_branch.is_some()
}

/// Classify a table whose target still equals the base: proven inserts that main
/// replays, a delta that main applies, or a pointer switch (RFC 0062 orders the
/// switch). `None` when a publish would change nothing.
async fn classify_adopt(
    target_db: &Omnigraph,
    catalog: &Catalog,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    target_snapshot: &Snapshot,
    table_key: &str,
    target_active: Option<&str>,
    external_preflight: &crate::table_store::ExternalBlobPreflight,
    write_budget: WriteBudget,
    lineage: MergeLineage,
) -> Result<Option<CandidateTableState>> {
    let Some(source_entry) = source_snapshot.dataset(table_key) else {
        return Ok(Some(CandidateTableState::AdoptSourceState {
            validation_delta: None,
        }));
    };
    let target_entry = target_snapshot.dataset(table_key);
    ensure_merge_identity_compatible(
        table_key,
        base_snapshot.dataset(table_key).map(|entry| entry.identity),
        Some(source_entry.identity),
        target_entry.map(|entry| entry.identity),
    )?;
    let advances_head = adopt_advances_head(target_active, source_entry);
    if advances_head
        && let Some(proven) = try_proven_pure_insert_adopt(
            target_db,
            table_key,
            base_snapshot,
            source_snapshot,
            catalog.system_columns,
            write_budget,
        )
        .await?
    {
        return Ok(Some(CandidateTableState::AdoptPureInserts(proven)));
    }
    if let Some(proven) = try_proven_pure_insert_history(
        table_key,
        base_snapshot,
        source_snapshot,
        catalog.system_columns.id,
        write_budget,
    )
    .await?
    {
        return Ok(Some(CandidateTableState::AdoptSourceState {
            validation_delta: Some(AdoptValidation::PureInserts(Box::new(proven))),
        }));
    }

    let candidate = classify_general_adopt(
        target_db,
        catalog,
        base_snapshot,
        source_snapshot,
        table_key,
        advances_head,
        external_preflight,
        write_budget,
        lineage,
    )
    .await?;

    Ok(keep_publishing_candidate(
        candidate,
        target_active,
        source_entry,
        target_entry,
        table_key,
    ))
}

/// The general route of [`classify_adopt`]. The caller has checked the table's
/// identity.
#[allow(clippy::too_many_arguments)]
async fn classify_general_adopt(
    target_db: &Omnigraph,
    catalog: &Catalog,
    base_snapshot: &Snapshot,
    source_snapshot: &Snapshot,
    table_key: &str,
    advances_head: bool,
    external_preflight: &crate::table_store::ExternalBlobPreflight,
    write_budget: WriteBudget,
    lineage: MergeLineage,
) -> Result<CandidateTableState> {
    let delta_budget = if advances_head {
        write_budget
    } else {
        WriteBudget::default()
    };
    let validation_delta = compute_adopt_delta(
        target_db,
        table_key,
        catalog,
        base_snapshot,
        source_snapshot,
        advances_head,
        external_preflight,
        delta_budget,
        lineage,
    )
    .await?;
    match (advances_head, validation_delta) {
        (true, Some(delta)) => Ok(CandidateTableState::AdoptWithDelta(delta)),
        (_, validation_delta) => Ok(CandidateTableState::AdoptSourceState {
            validation_delta: validation_delta
                .map(|delta| AdoptValidation::RowDelta(Box::new(delta))),
        }),
    }
}

/// What publishing an adopted source state does to `__manifest`. An empty delta can
/// still publish: source and target can hold equal content at different Lance versions
/// (#473).
#[must_use = "the adopt plan decides whether this table is a merge candidate"]
// `Pointer` is the common case, so boxing it buys nothing.
#[allow(clippy::large_enum_variant)]
enum AdoptPublish {
    /// The registration would not change.
    Nothing,
    Pointer(crate::db::DatasetUpdate),
}

/// A named target takes the source's exact registration. Main keeps its own version
/// when the source is on a branch, and takes only the entity count.
fn plan_adopted_source_state(
    target_active: Option<&str>,
    source_entry: &crate::db::DatasetEntry,
    target_entry: Option<&crate::db::DatasetEntry>,
    table_key: &str,
) -> AdoptPublish {
    let identity = source_entry.identity;
    let planned = match (target_active, source_entry.native_dataset_branch.as_deref()) {
        (None, None) | (Some(_), _) => crate::db::DatasetUpdate {
            identity,
            type_key: table_key.to_string(),
            published_dataset_version: source_entry.published_dataset_version,
            native_dataset_branch: source_entry.native_dataset_branch.clone(),
            entity_count: source_entry.entity_count,
            version_metadata: source_entry.version_metadata.clone(),
        },
        (None, Some(_)) => crate::db::DatasetUpdate {
            identity,
            type_key: table_key.to_string(),
            published_dataset_version: target_entry
                .map(|entry| entry.published_dataset_version)
                .unwrap_or(source_entry.published_dataset_version),
            native_dataset_branch: None,
            entity_count: source_entry.entity_count,
            version_metadata: target_entry
                .map(|entry| entry.version_metadata.clone())
                .unwrap_or_else(|| source_entry.version_metadata.clone()),
        },
    };

    if target_entry.is_some_and(|current| reregisters_current_entry(&planned, current)) {
        return AdoptPublish::Nothing;
    }
    AdoptPublish::Pointer(planned)
}

/// The path is not compared: [`crate::db::DatasetUpdate`] carries none, because a
/// pointer switch never moves a table.
fn reregisters_current_entry(
    planned: &crate::db::DatasetUpdate,
    current: &crate::db::DatasetEntry,
) -> bool {
    planned.identity == current.identity
        && planned.published_dataset_version == current.published_dataset_version
        && planned.native_dataset_branch == current.native_dataset_branch
        && planned.entity_count == current.entity_count
        && planned.version_metadata == current.version_metadata
}

/// Drop a candidate whose publish would not change `__manifest`. Only an empty delta
/// qualifies: a non-empty one must still be validated, even when the publish is a
/// pointer switch.
fn keep_publishing_candidate(
    candidate: CandidateTableState,
    target_active: Option<&str>,
    source_entry: &crate::db::DatasetEntry,
    target_entry: Option<&crate::db::DatasetEntry>,
    table_key: &str,
) -> Option<CandidateTableState> {
    let empty_delta = matches!(
        candidate,
        CandidateTableState::AdoptSourceState {
            validation_delta: None
        }
    );
    let main_retains_lineage_after_empty_delta = target_active.is_none();
    let publishes_nothing = empty_delta
        && (main_retains_lineage_after_empty_delta
            || matches!(
                plan_adopted_source_state(target_active, source_entry, target_entry, table_key),
                AdoptPublish::Nothing
            ));
    if publishes_nothing {
        return None;
    }
    Some(candidate)
}

#[cfg(test)]
mod adopt_plan_tests {
    use super::*;

    /// `TableVersionMetadata` has private fields, so a test can build one only through
    /// its `Deserialize`.
    fn metadata(manifest_path: &str) -> crate::db::manifest::TableVersionMetadata {
        serde_json::from_value(serde_json::json!({
            "manifest_path": manifest_path,
            "manifest_size": null,
            "e_tag": null,
            "naming_scheme": null,
        }))
        .expect("construct table version metadata")
    }

    fn entry(
        version: u64,
        branch: Option<&str>,
        row_count: u64,
        manifest_path: &str,
    ) -> crate::db::DatasetEntry {
        crate::db::DatasetEntry {
            identity: crate::db::manifest::TableIdentity::new(3, 12).unwrap(),
            type_key: "edge:Knows".to_string(),
            dataset_path: "edges/0000000000000003-000000000000000c".to_string(),
            published_dataset_version: version,
            native_dataset_branch: branch.map(ToOwned::to_owned),
            entity_count: row_count,
            version_metadata: metadata(manifest_path),
            manifest_version: 0,
        }
    }

    /// #473: the source moved two versions on a branch and came back to the target's
    /// content.
    #[test]
    fn net_zero_source_on_a_branch_plans_nothing() {
        let target = entry(2, None, 3, "manifest-v2");
        let source = entry(4, Some("b0"), 3, "manifest-v4");
        assert!(matches!(
            plan_adopted_source_state(None, &source, Some(&target), "edge:Knows"),
            AdoptPublish::Nothing
        ));
    }

    #[test]
    fn identical_state_on_main_plans_nothing() {
        let target = entry(2, None, 3, "manifest-v2");
        let source = entry(2, None, 3, "manifest-v2");
        assert!(matches!(
            plan_adopted_source_state(None, &source, Some(&target), "edge:Knows"),
            AdoptPublish::Nothing
        ));
    }

    #[test]
    fn target_owned_branch_table_adopts_the_exact_source_endpoint() {
        let target = entry(5, Some("target"), 3, "manifest-v5");
        for source_version in [3, 5, 7] {
            let source = entry(source_version, Some("source"), 3, "manifest-source");
            assert!(!adopt_advances_head(Some("target"), &source));
            assert!(matches!(
                plan_adopted_source_state(Some("target"), &source, Some(&target), "edge:Knows"),
                AdoptPublish::Pointer(update) if update.native_dataset_branch.as_deref() == Some("source")
                    && update.published_dataset_version == source_version
                    && update.version_metadata == source.version_metadata
            ));
        }
    }

    #[test]
    fn source_on_main_into_an_owning_branch_target_plans_a_pointer() {
        let target = entry(5, Some("target"), 3, "manifest-v5");
        for source_version in [3, 5, 7] {
            let source = entry(source_version, None, 3, "manifest-main");
            assert!(!adopt_advances_head(Some("target"), &source));
            assert!(matches!(
                plan_adopted_source_state(Some("target"), &source, Some(&target), "edge:Knows"),
                AdoptPublish::Pointer(update) if update.native_dataset_branch.is_none()
                    && update.published_dataset_version == source_version
            ));
        }
    }

    #[test]
    fn source_on_main_matching_a_branch_target_plans_nothing() {
        let target = entry(2, None, 3, "manifest-v2");
        let source = entry(2, None, 3, "manifest-v2");
        assert!(matches!(
            plan_adopted_source_state(Some("target"), &source, Some(&target), "edge:Knows"),
            AdoptPublish::Nothing
        ));
    }

    #[test]
    fn source_on_main_ahead_of_a_branch_target_plans_a_pointer() {
        let target = entry(2, None, 3, "manifest-v2");
        let source = entry(5, None, 6, "manifest-v5");
        assert!(matches!(
            plan_adopted_source_state(Some("target"), &source, Some(&target), "edge:Knows"),
            AdoptPublish::Pointer(_)
        ));
    }

    #[test]
    fn differing_row_count_plans_a_pointer() {
        let target = entry(2, None, 3, "manifest-v2");
        let source = entry(4, Some("b0"), 4, "manifest-v4");
        assert!(matches!(
            plan_adopted_source_state(None, &source, Some(&target), "edge:Knows"),
            AdoptPublish::Pointer(_)
        ));
    }

    #[test]
    fn advanced_source_on_main_plans_a_pointer() {
        let target = entry(2, None, 3, "manifest-v2");
        let source = entry(3, None, 4, "manifest-v3");
        assert!(matches!(
            plan_adopted_source_state(None, &source, Some(&target), "edge:Knows"),
            AdoptPublish::Pointer(_)
        ));
    }

    #[test]
    fn absent_target_entry_plans_a_pointer() {
        let source = entry(4, Some("b0"), 3, "manifest-v4");
        assert!(matches!(
            plan_adopted_source_state(None, &source, None, "edge:Knows"),
            AdoptPublish::Pointer(_)
        ));
    }

    #[test]
    fn unowned_target_branch_plans_a_source_pointer() {
        let target = entry(2, None, 3, "manifest-v2");
        let source = entry(4, Some("source"), 3, "manifest-v4");
        assert!(matches!(
            plan_adopted_source_state(Some("target"), &source, Some(&target), "edge:Knows"),
            AdoptPublish::Pointer(update) if update.native_dataset_branch.as_deref() == Some("source")
                && update.published_dataset_version == 4
        ));
    }
}

fn publish_adopted_source_state(
    source_snapshot: &Snapshot,
    target_snapshot: &Snapshot,
    table_key: &str,
    target_active: Option<&str>,
) -> Result<crate::db::DatasetUpdate> {
    let source_entry = source_snapshot
        .dataset(table_key)
        .ok_or_else(|| OmniError::manifest(format!("missing source entry for {}", table_key)))?;
    let target_entry = target_snapshot.dataset(table_key);
    ensure_merge_identity_compatible(
        table_key,
        None,
        Some(source_entry.identity),
        target_entry.map(|entry| entry.identity),
    )?;

    match plan_adopted_source_state(target_active, source_entry, target_entry, table_key) {
        AdoptPublish::Pointer(update) => Ok(update),
        AdoptPublish::Nothing => Err(OmniError::manifest_internal(format!(
            "branch merge table '{table_key}' publishes nothing and must not be a merge candidate"
        ))),
    }
}

fn staged_keyed_chunk_count(table_key: &str, table: &StagedTable) -> Result<usize> {
    if table.row_count == 0 || table.chunk_rows.is_empty() {
        return Err(OmniError::manifest_internal(format!(
            "branch merge strict-insert table '{table_key}' is empty"
        )));
    }
    let planned_rows = table.chunk_rows.iter().try_fold(0_u64, |total, rows| {
        total
            .checked_add(*rows as u64)
            .ok_or_else(|| OmniError::manifest_internal("branch merge planned row overflow"))
    })?;
    if planned_rows != table.row_count {
        return Err(OmniError::manifest_internal(format!(
            "branch merge strict-insert chunks for '{table_key}' contain {planned_rows} rows, expected {}",
            table.row_count
        )));
    }
    Ok(table.chunk_rows.len())
}

fn proven_insert_chunk_count(table_key: &str, proven: &ProvenPureInsertAdopt) -> Result<usize> {
    if proven.inserted_rows == 0 || proven.chunk_rows.is_empty() {
        return Err(OmniError::manifest_internal(format!(
            "branch merge proven pure-insert table '{table_key}' is empty"
        )));
    }
    let planned_rows = proven.chunk_rows.iter().try_fold(0_u64, |total, rows| {
        total.checked_add(*rows as u64).ok_or_else(|| {
            OmniError::manifest_internal("branch merge pure-insert planned row overflow")
        })
    })?;
    if planned_rows != proven.inserted_rows {
        return Err(OmniError::manifest_internal(format!(
            "branch merge pure-insert chunks for '{table_key}' contain {planned_rows} rows, expected {}",
            proven.inserted_rows
        )));
    }
    Ok(proven.chunk_rows.len())
}

fn enforce_merge_transaction_ceiling(table_key: &str, transaction_count: usize) -> Result<u64> {
    let transaction_count = u64::try_from(transaction_count).map_err(|_| {
        OmniError::manifest_internal(format!(
            "branch merge transaction count for '{table_key}' exceeds u64"
        ))
    })?;
    if transaction_count > MAX_BRANCH_MERGE_DATA_TRANSACTIONS {
        return Err(OmniError::resource_limit(
            format!("branch-merge detached transactions for {table_key}"),
            MAX_BRANCH_MERGE_DATA_TRANSACTIONS,
            transaction_count,
        ));
    }
    Ok(transaction_count)
}

/// The number of links the candidate's chain will have, checked against the limit
/// before any effect.
fn plan_merge_chain_length(table_key: &str, candidate: &CandidateTableState) -> Result<u64> {
    let transaction_count = match candidate {
        CandidateTableState::RewriteMerged(staged) => {
            staged
                .inserts
                .as_ref()
                .map(|table| staged_keyed_chunk_count(table_key, table))
                .transpose()?
                .unwrap_or(0)
                + staged
                    .updates
                    .as_ref()
                    .map(|table| staged_keyed_chunk_count(table_key, table))
                    .transpose()?
                    .unwrap_or(0)
                + staged.deleted_ids.chunk_count()
        }
        CandidateTableState::AdoptWithDelta(delta) => {
            delta
                .inserts
                .as_ref()
                .map(|table| staged_keyed_chunk_count(table_key, table))
                .transpose()?
                .unwrap_or(0)
                + delta
                    .upserts
                    .as_ref()
                    .map(|table| staged_keyed_chunk_count(table_key, table))
                    .transpose()?
                    .unwrap_or(0)
                + delta.deleted_ids.chunk_count()
        }
        CandidateTableState::AdoptPureInserts(proven) => {
            proven_insert_chunk_count(table_key, proven)?
        }
        CandidateTableState::AdoptSourceState { .. } => 0,
    };
    if transaction_count == 0 {
        return Err(OmniError::manifest_internal(format!(
            "HEAD-advancing branch merge candidate '{table_key}' has no logical data transaction"
        )));
    }
    enforce_merge_transaction_ceiling(table_key, transaction_count)
}

#[cfg(test)]
mod chain_limit_tests {
    use super::*;
    use omnigraph_compiler::SYSTEM_COLUMNS_LEGACY;

    fn delete_only_candidate(chunk_count: usize) -> CandidateTableState {
        let filter_bytes = delete_filter_fixed_bytes(SYSTEM_COLUMNS_LEGACY.id).unwrap()
            + escaped_delete_literal_bytes("id").unwrap();
        CandidateTableState::RewriteMerged(StagedMergeResult {
            inserts: None,
            updates: None,
            deleted_ids: DeleteIdChunks {
                write_budget: WriteBudget::default(),
                id_col: SYSTEM_COLUMNS_LEGACY.id,
                chunks: (0..chunk_count)
                    .map(|_| IdChunk {
                        ids: vec!["id".to_string()],
                        row_ids: vec![0],
                        filter_bytes,
                    })
                    .collect(),
                retained_bytes: 0,
            },
        })
    }

    #[tokio::test]
    async fn write_max_bytes_staged_publication_compacts_the_planned_prefix() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Utf8,
            false,
        )]));
        let parent = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::StringArray::from(vec![
                "small".to_string(),
                "x".repeat(10_000),
            ]))],
        )
        .unwrap();
        let reader = arrow_array::RecordBatchIterator::new([Ok(parent)], schema.clone());
        let mut stream = lance_datafusion::utils::reader_to_stream(Box::new(reader));
        let settings = omnigraph_compiler::settings::SessionSettings::default()
            .with("write_max_bytes", "4093")
            .unwrap();
        let budget = WriteBudget::from_settings(&settings);
        let mut pending = None;
        let chunk = next_exact_staged_chunk(&mut stream, &mut pending, &schema, 1, budget)
            .await
            .unwrap();
        assert_eq!(chunk.num_rows(), 1);
        assert!(crate::table_store::write_batch_bytes(&chunk).unwrap().rows <= budget.bytes());
    }

    #[tokio::test]
    async fn write_max_bytes_staged_publication_preserves_an_exact_whole_batch() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::StringArray::from(vec![
                "exact".to_string(),
            ]))],
        )
        .unwrap();
        let bytes = crate::table_store::write_batch_bytes(&batch).unwrap().rows;
        let settings = omnigraph_compiler::settings::SessionSettings::default()
            .with("write_max_bytes", &bytes.to_string())
            .unwrap();
        let budget = WriteBudget::from_settings(&settings);
        let reader = arrow_array::RecordBatchIterator::new([Ok(batch)], schema.clone());
        let mut stream = lance_datafusion::utils::reader_to_stream(Box::new(reader));
        let chunk = next_exact_staged_chunk(&mut stream, &mut None, &schema, 1, budget)
            .await
            .unwrap();
        assert_eq!(
            crate::table_store::write_batch_bytes(&chunk).unwrap().rows,
            bytes
        );
    }

    /// #1427: the scan returns the chunk as two batches over one decode buffer, and the
    /// null in the second spans the first row's bytes. `concat` would copy that span
    /// and double the chunk.
    #[tokio::test]
    async fn staged_publication_copies_no_bytes_a_null_spans_issue_1427() {
        use datafusion::arrow::buffer::{Buffer, NullBuffer, OffsetBuffer};

        const VALUE: usize = 1024 * 1024;
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Utf8, false),
            arrow_schema::Field::new("wide", arrow_schema::DataType::Utf8, true),
        ]));
        let shared = Buffer::from(vec![b'w'; 2 * VALUE]);
        let wide = |offsets: Vec<i32>, valid: bool| {
            Arc::new(arrow_array::StringArray::new(
                OffsetBuffer::new(offsets.into()),
                shared.clone(),
                Some(NullBuffer::from(vec![valid])),
            )) as arrow_array::ArrayRef
        };
        let span = i32::try_from(VALUE).unwrap();
        let first = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::StringArray::from(vec!["big"])),
                wide(vec![0, span], true),
            ],
        )
        .unwrap();
        let second = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::StringArray::from(vec!["small"])),
                wide(vec![span, 2 * span], false),
            ],
        )
        .unwrap();
        let reader = arrow_array::RecordBatchIterator::new([Ok(first), Ok(second)], schema.clone());
        let mut stream = lance_datafusion::utils::reader_to_stream(Box::new(reader));
        let chunk =
            next_exact_staged_chunk(&mut stream, &mut None, &schema, 2, WriteBudget::default())
                .await
                .unwrap();
        let wide = chunk
            .column(1)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .unwrap();
        assert_eq!(chunk.num_rows(), 2);
        assert_eq!(wide.value(0).len(), VALUE);
        assert!(wide.is_null(1));
        assert_eq!(
            wide.value_offsets()[2] as usize,
            VALUE,
            "the null's span was copied into the chunk"
        );
    }

    #[test]
    fn branch_merge_delete_ids_split_on_row_and_escaped_byte_bounds() {
        let mut row_bounded = DeleteIdChunks::new(SYSTEM_COLUMNS_LEGACY.id, WriteBudget::default());
        for row in 0..=KEYED_WRITE_MAX_ROWS {
            row_bounded
                .push(format!("id-{row}"), 1_000 + row as u64)
                .unwrap();
        }
        assert_eq!(row_bounded.chunk_count(), 2);
        assert_eq!(row_bounded.chunks[0].ids.len(), KEYED_WRITE_MAX_ROWS);
        assert_eq!(row_bounded.chunks[1].ids.len(), 1);
        for chunk in &row_bounded.chunks {
            let filter = chunk.filter(SYSTEM_COLUMNS_LEGACY.id).unwrap();
            assert_eq!(filter.len() as u64, chunk.filter_bytes);
            assert!(filter.len() as u64 <= KEYED_WRITE_MAX_BYTES);
        }
        assert_eq!(
            row_bounded.chunks[1].delete_expr().unwrap(),
            datafusion::prelude::col(lance_core::ROW_ID).in_list(
                vec![datafusion::prelude::lit(
                    1_000 + KEYED_WRITE_MAX_ROWS as u64
                )],
                false
            )
        );
        assert_eq!(
            row_bounded.rows().nth(7),
            Some((&"id-7".to_string(), &1_007))
        );

        // The escaped literal `'a''b'` takes 6 bytes and `id IN (` with `)` takes 8, so
        // one id fills the 14-byte limit.
        let mut byte_bounded =
            CandidateIdChunks::new(SYSTEM_COLUMNS_LEGACY.id, WriteBudget::default());
        byte_bounded
            .push_bounded("a'b".to_string(), KEYED_WRITE_MAX_ROWS, 14)
            .unwrap();
        byte_bounded
            .push_bounded("x".to_string(), KEYED_WRITE_MAX_ROWS, 14)
            .unwrap();
        assert_eq!(byte_bounded.chunk_count(), 2);
        assert_eq!(
            byte_bounded.chunks[0]
                .filter(SYSTEM_COLUMNS_LEGACY.id)
                .unwrap(),
            "id IN ('a''b')"
        );
        assert_eq!(
            byte_bounded.chunks[1]
                .filter(SYSTEM_COLUMNS_LEGACY.id)
                .unwrap(),
            "id IN ('x')"
        );

        let error = CandidateIdChunks::new(SYSTEM_COLUMNS_LEGACY.id, WriteBudget::default())
            .push_bounded("a''b".to_string(), KEYED_WRITE_MAX_ROWS, 14)
            .unwrap_err();
        assert!(matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: 14,
                actual: 16,
            } if resource == "branch-merge delete filter bytes"
        ));

        let mut retained_bounded =
            CandidateIdChunks::new(SYSTEM_COLUMNS_LEGACY.id, WriteBudget::default());
        retained_bounded
            .push_with_bounds("a".to_string(), (), KEYED_WRITE_MAX_ROWS, 1024, 256)
            .unwrap();
        let retained_error = loop {
            match retained_bounded.push_with_bounds(
                "b".to_string(),
                (),
                KEYED_WRITE_MAX_ROWS,
                1024,
                256,
            ) {
                Ok(()) => continue,
                Err(error) => break error,
            }
        };
        assert!(matches!(
            retained_error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: 256,
                actual,
            } if resource == "branch-merge retained delete plan bytes" && actual > 256
        ));
    }

    #[test]
    fn branch_merge_delete_chunks_chain_one_link_each() {
        let mut deleted_ids = DeleteIdChunks::new(SYSTEM_COLUMNS_LEGACY.id, WriteBudget::default());
        for row in 0..=KEYED_WRITE_MAX_ROWS {
            deleted_ids.push(format!("id-{row}"), row as u64).unwrap();
        }
        let candidate = CandidateTableState::RewriteMerged(StagedMergeResult {
            inserts: None,
            updates: None,
            deleted_ids,
        });
        assert_eq!(
            plan_merge_chain_length("node:Person", &candidate).unwrap(),
            2
        );
    }

    #[test]
    fn branch_merge_chain_ceiling_is_inclusive() {
        let limit = MAX_BRANCH_MERGE_DATA_TRANSACTIONS as usize;
        assert_eq!(
            enforce_merge_transaction_ceiling("node:Person", limit).unwrap(),
            limit as u64
        );
        assert_eq!(
            plan_merge_chain_length("node:Person", &delete_only_candidate(limit)).unwrap(),
            limit as u64
        );

        let error =
            plan_merge_chain_length("node:Person", &delete_only_candidate(limit + 1)).unwrap_err();
        assert!(matches!(
            error,
            OmniError::ResourceLimitExceeded {
                ref resource,
                limit: actual_limit,
                actual,
            } if resource == "branch-merge detached transactions for node:Person"
                && actual_limit == limit as u64
                && actual == limit as u64 + 1
        ));
    }
}

/// One table's detached chunk commits, oldest first. The pin names the last one (RFC
/// 0067). Until the manifest publish nothing names any of them, so a failure leaves
/// only garbage that `cleanup` collects.
struct MergeChain {
    links: Vec<SnapshotHandle>,
    uuids: Vec<String>,
    witness: crate::table_store::StagingWitness,
    declared_full_text: Vec<String>,
}

impl MergeChain {
    fn new(witness: crate::table_store::StagingWitness, declared_full_text: Vec<String>) -> Self {
        Self {
            links: Vec::new(),
            uuids: Vec::new(),
            witness,
            declared_full_text,
        }
    }

    fn len(&self) -> u64 {
        self.links.len() as u64
    }

    fn tip(&self) -> Result<(&SnapshotHandle, &str)> {
        match (self.links.last(), self.uuids.last()) {
            (Some(tip), Some(uuid)) => Ok((tip, uuid)),
            _ => Err(OmniError::manifest_internal(
                "branch merge chain has no detached link",
            )),
        }
    }
}

async fn commit_detached_merge_stage(
    target_db: &Omnigraph,
    current: SnapshotHandle,
    staged: crate::storage_layer::StagedHandle,
    chain: &mut MergeChain,
) -> Result<SnapshotHandle> {
    let (detached, identity) = target_db
        .storage()
        .commit_staged_detached(current, staged, &chain.witness, &chain.declared_full_text)
        .await?;
    chain.links.push(detached.clone());
    chain.uuids.push(identity.uuid);
    Ok(detached)
}

decide_seam! {
    /// After one delete chunk committed, with a later one still to come.
    pub static BRANCH_MERGE_BETWEEN_DELETE_CHUNKS = ("branch_merge.between_delete_chunks", BranchMerge, [Fail]);
}

async fn commit_staged_delete_chunks(
    target_db: &Omnigraph,
    table_key: &str,
    deleted_ids: &DeleteIdChunks,
    mut current: SnapshotHandle,
    chain: &mut MergeChain,
) -> Result<SnapshotHandle> {
    for (chunk_index, chunk) in deleted_ids.chunks.iter().enumerate() {
        let filter = chunk.delete_expr()?;
        let mut staged_delete = target_db
            .storage()
            .stage_delete(&current, filter)
            .await?
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "branch merge delete chunk {} for table '{table_key}' matched no rows",
                    chunk_index + 1
                ))
            })?;
        // The change record lists every id of the chunk, so Lance must have removed
        // exactly that many rows. A count is enough: stable row ids are never reused
        // within a lineage, and only a target-side read supplies them, so a stale
        // `_rowid` can miss its row but never hit another (#1295).
        let expected_rows = chunk.row_count()?;
        if staged_delete.deleted_rows() != Some(expected_rows) {
            return Err(OmniError::manifest_internal(format!(
                "branch merge delete chunk {} for table '{table_key}' removed {} of its {expected_rows} rows",
                chunk_index + 1,
                staged_delete
                    .deleted_rows()
                    .map_or_else(|| "an unknown number".to_string(), |rows| rows.to_string()),
            )));
        }
        staged_delete
            .record_deleted_ids(current.dataset(), &chunk.ids)
            .await?;
        current = commit_detached_merge_stage(target_db, current, staged_delete, chain).await?;
        if chunk_index + 1 < deleted_ids.chunks.len() {
            fail(&BRANCH_MERGE_BETWEEN_DELETE_CHUNKS)?;
        }
    }
    Ok(current)
}

decide_seam! {
    pub static BRANCH_MERGE_REWRITE_AFTER_DELETE_PRE_CONFIRM = ("branch_merge.rewrite_after_delete_pre_confirm", BranchMerge, [Fail]);
}

decide_seam! {
    pub static BRANCH_MERGE_REWRITE_AFTER_MERGE_PRE_DELETE = ("branch_merge.rewrite_after_merge_pre_delete", BranchMerge, [Fail]);
}

decide_seam! {
    pub static BRANCH_MERGE_REWRITE_AFTER_INSERT_PRE_UPDATE = ("branch_merge.rewrite_after_insert_pre_update", BranchMerge, [Fail]);
}

async fn publish_rewritten_merge_table(
    target_db: &Omnigraph,
    target_txn: &WriteTxn,
    table_key: &str,
    identity: crate::db::manifest::TableIdentity,
    staged: &StagedMergeResult,
    prepared_target: Option<PreparedExistingMergeTarget>,
    expected_version: u64,
) -> Result<(crate::db::DatasetUpdate, MergeChain)> {
    let (mut current_ds, full_path, table_branch) = prepared_target
        .ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "branch merge table '{table_key}' lacks its verified existing target handle"
            ))
        })?
        .into_parts();

    // The classification proved which ids the target holds. New ids take the strict
    // insert, which refuses an id that exists. Existing ids take the update-only stage,
    // which can use an id index because it never inserts.
    let mut chain = MergeChain::new(
        target_txn.authority.staging_witness()?,
        crate::db::omnigraph::table_ops::declared_full_text_columns(&target_txn.catalog, table_key),
    );
    for (payload, semantics) in [
        (&staged.inserts, KeyedWriteSemantics::StrictInsert),
        (&staged.updates, KeyedWriteSemantics::KnownPresentUpdate),
    ] {
        let Some(delta) = payload else { continue };
        current_ds = commit_staged_keyed_chunks(
            target_db,
            table_key,
            delta,
            semantics,
            current_ds,
            &mut chain,
            None,
            target_txn.catalog.system_columns,
        )
        .await?;
        if semantics == KeyedWriteSemantics::StrictInsert {
            fail(&BRANCH_MERGE_REWRITE_AFTER_INSERT_PRE_UPDATE)?;
        }
    }

    fail(&BRANCH_MERGE_REWRITE_AFTER_MERGE_PRE_DELETE)?;

    current_ds = commit_staged_delete_chunks(
        target_db,
        table_key,
        &staged.deleted_ids,
        current_ds,
        &mut chain,
    )
    .await?;

    fail(&BRANCH_MERGE_REWRITE_AFTER_DELETE_PRE_CONFIRM)?;

    // Indexes are not built here. `optimize` and `ensure_indices` cover the new
    // fragments later, and reads are correct without them.
    let final_state = target_db
        .storage()
        .table_state(&full_path, &current_ds)
        .await?;
    let (_, tip_uuid) = chain.tip()?;
    let update = crate::db::DatasetUpdate {
        identity,
        type_key: table_key.to_string(),
        published_dataset_version: expected_version + chain.len(),
        native_dataset_branch: table_branch,
        entity_count: final_state.row_count,
        version_metadata: final_state
            .version_metadata
            .with_table_fork_owner(captured_merge_target_ref(target_txn)?)
            .with_staged(final_state.version, tip_uuid.to_string())
            .with_last_linear_version(
                target_txn
                    .base
                    .dataset(table_key)
                    .and_then(|entry| entry.version_metadata.last_linear_version()),
            ),
    };
    Ok((update, chain))
}

/// Rebuild one planned chunk from a scan. Lance can return shorter batches than asked,
/// so its batches do not decide the chunk. Holds at most one scanner batch and one
/// chunk.
async fn next_exact_staged_chunk(
    stream: &mut datafusion::physical_plan::SendableRecordBatchStream,
    carry: &mut Option<RecordBatch>,
    schema: &SchemaRef,
    expected_rows: usize,
    write_budget: WriteBudget,
) -> Result<RecordBatch> {
    if expected_rows == 0 {
        return Err(OmniError::manifest_internal(
            "branch merge planned an empty keyed chunk",
        ));
    }
    let mut remaining = expected_rows;
    let mut slices = Vec::new();
    let mut partial_batch = false;
    while remaining > 0 {
        let batch = match carry.take() {
            Some(batch) => batch,
            None => loop {
                match stream
                    .try_next()
                    .await
                    .map_err(OmniError::datafusion_internal)?
                {
                    Some(batch) if batch.num_rows() > 0 => break batch,
                    Some(_) => continue,
                    None => {
                        return Err(OmniError::manifest_internal(format!(
                            "branch merge keyed stream ended with {remaining} rows missing from a planned {expected_rows}-row chunk"
                        )));
                    }
                }
            },
        };
        let take = remaining.min(batch.num_rows());
        partial_batch |= take < batch.num_rows();
        slices.push(batch.slice(0, take));
        remaining -= take;
        if take < batch.num_rows() {
            *carry = Some(batch.slice(take, batch.num_rows() - take));
        }
    }
    // A scan can return a null whose offsets span a neighbour's bytes in a shared
    // buffer. `concat` copies those bytes and can take the chunk past its planned size.
    // `copy_batch_range` copies valid values only.
    let chunk = if slices.len() == 1 {
        let slice = slices.pop().expect("one slice");
        let usage = crate::table_store::write_batch_bytes(&slice)?;
        let retained = slice.get_array_memory_size() as u64;
        let logical = crate::table_store::batch_logical_bytes(&slice);
        if !partial_batch
            && usage.rows <= write_budget.bytes()
            && usage.payload <= write_budget.bytes()
            && retained <= write_budget.bytes().saturating_mul(2)
            && retained <= logical.saturating_add(64 * 1024)
        {
            slice
        } else {
            crate::table_store::copy_batch_range(&slice, 0, slice.num_rows())?
        }
    } else {
        let compact = slices
            .iter()
            .map(|slice| crate::table_store::copy_batch_range(slice, 0, slice.num_rows()))
            .collect::<Result<Vec<_>>>()?;
        drop(slices);
        arrow_select::concat::concat_batches(schema, &compact).map_err(OmniError::arrow_internal)?
    };
    let usage = crate::table_store::write_batch_bytes(&chunk)?;
    let chunk_bytes = usage.rows;
    if chunk.num_rows() > KEYED_WRITE_MAX_ROWS
        || chunk_bytes > write_budget.bytes()
        || usage.payload > write_budget.bytes()
    {
        return Err(OmniError::manifest_internal(format!(
            "branch merge reconstructed a keyed chunk outside its planned bound: {} rows / {chunk_bytes} bytes",
            chunk.num_rows()
        )));
    }
    Ok(chunk)
}

async fn commit_staged_keyed_chunks(
    target_db: &Omnigraph,
    table_key: &str,
    table: &StagedTable,
    semantics: KeyedWriteSemantics,
    current: SnapshotHandle,
    chain: &mut MergeChain,
    between_chunk_failpoint: Option<&'static crate::seams::DecideSeam>,
    system_columns: SystemColumns,
) -> Result<SnapshotHandle> {
    let write_budget = table.write_budget;
    let source = SnapshotHandle::new(table.dataset.clone());
    let stream = target_db
        .storage()
        .scan_stream_for_rewrite_bounded(&source, KEYED_WRITE_MAX_ROWS, write_budget.bytes())
        .await?;
    let schema: SchemaRef = Arc::new(table.dataset.schema().into());
    commit_keyed_stream_chunks(
        target_db,
        table_key,
        stream,
        &schema,
        &table.chunk_rows,
        table.row_count,
        KeyedChunkStage::General(semantics),
        current,
        chain,
        between_chunk_failpoint,
        system_columns,
        write_budget,
    )
    .await
}

#[derive(Debug, Clone, Copy)]
enum KeyedChunkStage {
    General(KeyedWriteSemantics),
    // Only `publish_proven_pure_insert_adopt` may use this, because it skips the check
    // that the ids are absent from the target. `forbidden_apis` counts its uses in this
    // file.
    ProvenStrictInsert,
}

async fn commit_keyed_stream_chunks(
    target_db: &Omnigraph,
    table_key: &str,
    mut stream: datafusion::physical_plan::SendableRecordBatchStream,
    schema: &SchemaRef,
    chunk_rows: &[usize],
    expected_row_count: u64,
    stage_kind: KeyedChunkStage,
    mut current: SnapshotHandle,
    chain: &mut MergeChain,
    between_chunk_failpoint: Option<&'static crate::seams::DecideSeam>,
    system_columns: SystemColumns,
    write_budget: WriteBudget,
) -> Result<SnapshotHandle> {
    let mut carry = None;
    let mut observed_rows = 0_u64;
    for (chunk_index, expected_rows) in chunk_rows.iter().copied().enumerate() {
        let batch =
            next_exact_staged_chunk(&mut stream, &mut carry, schema, expected_rows, write_budget)
                .await?;
        observed_rows = observed_rows
            .checked_add(batch.num_rows() as u64)
            .ok_or_else(|| OmniError::manifest_internal("branch merge row count overflow"))?;
        let stage_timing = crate::instrumentation::start_merge_timing(
            crate::instrumentation::MergeTimingPhase::KeyedStage,
        );
        let staged = match stage_kind {
            KeyedChunkStage::General(semantics) => {
                target_db
                    .storage()
                    .stage_keyed_write(
                        current.clone(),
                        table_key,
                        batch,
                        semantics,
                        system_columns,
                        write_budget,
                    )
                    .await?
            }
            KeyedChunkStage::ProvenStrictInsert => {
                let chunk = ProvenInsertChunk::from_verified_history(
                    &current,
                    table_key,
                    batch,
                    chunk_index,
                )?;
                target_db
                    .storage()
                    .stage_proven_strict_insert(
                        current.clone(),
                        chunk,
                        system_columns,
                        write_budget,
                    )
                    .await?
            }
        };
        stage_timing.finish();
        let commit_timing = crate::instrumentation::start_merge_timing(
            crate::instrumentation::MergeTimingPhase::KeyedCommit,
        );
        current = commit_detached_merge_stage(target_db, current, staged, chain).await?;
        commit_timing.finish();
        if chunk_index + 1 < chunk_rows.len()
            && let Some(failpoint) = between_chunk_failpoint
        {
            fail(failpoint)?;
        }
    }

    let mut has_extra_rows = carry.as_ref().is_some_and(|batch| batch.num_rows() > 0);
    while !has_extra_rows {
        match stream
            .try_next()
            .await
            .map_err(OmniError::datafusion_internal)?
        {
            Some(batch) => has_extra_rows = batch.num_rows() > 0,
            None => break,
        }
    }
    if has_extra_rows || observed_rows != expected_row_count {
        return Err(OmniError::manifest_internal(format!(
            "branch merge table '{table_key}' streamed {observed_rows} keyed entities against a plan for {}",
            expected_row_count
        )));
    }
    Ok(current)
}

decide_seam! {
    /// After one insert chunk committed, with a later one still to come.
    pub static BRANCH_MERGE_ADOPT_BETWEEN_INSERT_CHUNKS = ("branch_merge.adopt_between_insert_chunks", BranchMerge, [Fail]);
}

/// Replay proven inserts as a chain of detached inserts. The proof and the final checks
/// of the target make a lookup of the ids and a merge join against the target
/// unnecessary. The new fragments still belong to the target, with their own row ids
/// and versions.
async fn publish_proven_pure_insert_adopt(
    target_db: &Omnigraph,
    target_txn: &WriteTxn,
    table_key: &str,
    identity: crate::db::manifest::TableIdentity,
    proven: &ProvenPureInsertAdopt,
    external_preflight: &crate::table_store::ExternalBlobPreflight,
    prepared_target: PreparedExistingMergeTarget,
    expected_version: u64,
    system_columns: SystemColumns,
) -> Result<(crate::db::DatasetUpdate, MergeChain)> {
    let write_budget = proven.write_budget;
    let (current, full_path, table_branch) = prepared_target.into_parts();
    let source = SnapshotHandle::new(proven.source.clone());
    let stream = target_db
        .storage()
        .scan_proven_insert_delta_bounded(
            &source,
            table_key,
            &proven.interval,
            external_preflight,
            system_columns,
            write_budget,
        )
        .await?;
    let schema: SchemaRef = Arc::new(proven.source.schema().into());
    let mut chain = MergeChain::new(
        target_txn.authority.staging_witness()?,
        crate::db::omnigraph::table_ops::declared_full_text_columns(&target_txn.catalog, table_key),
    );
    let committed = commit_keyed_stream_chunks(
        target_db,
        table_key,
        stream,
        &schema,
        &proven.chunk_rows,
        proven.inserted_rows,
        KeyedChunkStage::ProvenStrictInsert,
        current,
        &mut chain,
        Some(&BRANCH_MERGE_ADOPT_BETWEEN_INSERT_CHUNKS),
        system_columns,
        write_budget,
    )
    .await?;
    let final_state = target_db
        .storage()
        .table_state(&full_path, &committed)
        .await?;
    let (_, tip_uuid) = chain.tip()?;
    let update = crate::db::DatasetUpdate {
        identity,
        type_key: table_key.to_string(),
        published_dataset_version: expected_version + chain.len(),
        native_dataset_branch: table_branch,
        entity_count: final_state.row_count,
        version_metadata: final_state
            .version_metadata
            .with_staged(final_state.version, tip_uuid.to_string())
            .with_last_linear_version(
                target_txn
                    .base
                    .dataset(table_key)
                    .and_then(|entry| entry.version_metadata.last_linear_version()),
            ),
    };
    Ok((update, chain))
}

decide_seam! {
    pub static BRANCH_MERGE_ADOPT_AFTER_UPSERT_PRE_DELETE = ("branch_merge.adopt_after_upsert_pre_delete", BranchMerge, [Fail]);
}

decide_seam! {
    pub static BRANCH_MERGE_ADOPT_AFTER_APPEND_PRE_UPSERT = ("branch_merge.adopt_after_append_pre_upsert", BranchMerge, [Fail]);
}

/// Apply an [`AdoptDelta`] to the target's own lineage, so that the result survives the
/// deletion of the source branch.
async fn publish_adopted_delta(
    target_db: &Omnigraph,
    target_txn: &WriteTxn,
    table_key: &str,
    identity: crate::db::manifest::TableIdentity,
    delta: &AdoptDelta,
    prepared_target: Option<PreparedExistingMergeTarget>,
    expected_version: u64,
) -> Result<(crate::db::DatasetUpdate, MergeChain)> {
    let (mut current_ds, full_path, table_branch) = prepared_target
        .ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "branch merge table '{table_key}' lacks its verified existing target handle"
            ))
        })?
        .into_parts();

    let mut chain = MergeChain::new(
        target_txn.authority.staging_witness()?,
        crate::db::omnigraph::table_ops::declared_full_text_columns(&target_txn.catalog, table_key),
    );
    if let Some(insert_table) = &delta.inserts {
        current_ds = commit_staged_keyed_chunks(
            target_db,
            table_key,
            insert_table,
            KeyedWriteSemantics::StrictInsert,
            current_ds,
            &mut chain,
            Some(&BRANCH_MERGE_ADOPT_BETWEEN_INSERT_CHUNKS),
            target_txn.catalog.system_columns,
        )
        .await?;
    }

    fail(&BRANCH_MERGE_ADOPT_AFTER_APPEND_PRE_UPSERT)?;

    if let Some(upsert_table) = &delta.upserts {
        current_ds = commit_staged_keyed_chunks(
            target_db,
            table_key,
            upsert_table,
            KeyedWriteSemantics::KnownPresentUpdate,
            current_ds,
            &mut chain,
            None,
            target_txn.catalog.system_columns,
        )
        .await?;
    }

    fail(&BRANCH_MERGE_ADOPT_AFTER_UPSERT_PRE_DELETE)?;

    current_ds = commit_staged_delete_chunks(
        target_db,
        table_key,
        &delta.deleted_ids,
        current_ds,
        &mut chain,
    )
    .await?;

    let final_state = target_db
        .storage()
        .table_state(&full_path, &current_ds)
        .await?;
    let (_, tip_uuid) = chain.tip()?;
    let update = crate::db::DatasetUpdate {
        identity,
        type_key: table_key.to_string(),
        published_dataset_version: expected_version + chain.len(),
        native_dataset_branch: table_branch,
        entity_count: final_state.row_count,
        version_metadata: final_state
            .version_metadata
            .with_table_fork_owner(captured_merge_target_ref(target_txn)?)
            .with_staged(final_state.version, tip_uuid.to_string())
            .with_last_linear_version(
                target_txn
                    .base
                    .dataset(table_key)
                    .and_then(|entry| entry.version_metadata.last_linear_version()),
            ),
    };
    Ok((update, chain))
}

/// Refuse the merge when an input no longer reads as captured: its authority (branch
/// incarnation, graph head, accepted schema) or its graph state (schema contract and
/// every table's pin). The manifest version is not compared. A publication that changes
/// none of these, such as a branch row that a create or delete adds to `main`'s
/// catalog, leaves the plan exact, and the publisher's CAS asserts the same head and
/// pins.
fn ensure_merge_input_unchanged(
    member: &str,
    captured: &WriteTxn,
    live_authority: &crate::db::WriteAuthorityToken,
    live: &Snapshot,
) -> Result<()> {
    ensure_merge_authority_unchanged(captured, live_authority)?;
    if !same_graph_state(&captured.base, live) {
        return Err(OmniError::manifest_read_set_changed(
            member.to_string(),
            Some(captured.base.graph_manifest_version().to_string()),
            Some(live.graph_manifest_version().to_string()),
        ));
    }
    Ok(())
}

fn ensure_merge_authority_unchanged(
    captured: &WriteTxn,
    live: &crate::db::WriteAuthorityToken,
) -> Result<()> {
    let branch = captured.branch.as_deref().unwrap_or("main");
    if live.branch_identifier != captured.authority.branch_identifier {
        return Err(OmniError::manifest_read_set_changed(
            format!("branch_identifier:{branch}"),
            Some(
                serde_json::to_string(&captured.authority.branch_identifier).map_err(|error| {
                    OmniError::manifest_internal(format!(
                        "serialize captured branch identifier: {error}"
                    ))
                })?,
            ),
            Some(
                serde_json::to_string(&live.branch_identifier).map_err(|error| {
                    OmniError::manifest_internal(format!(
                        "serialize live branch identifier: {error}"
                    ))
                })?,
            ),
        ));
    }
    if live.graph_head != captured.authority.graph_head {
        return Err(OmniError::manifest_read_set_changed(
            format!("graph_head:{branch}"),
            captured.authority.graph_head.clone(),
            live.graph_head.clone(),
        ));
    }
    for (scope, expected, observed) in [
        (
            "schema_ir_hash",
            captured.authority.schema_ir_hash.as_str(),
            live.schema_ir_hash.as_str(),
        ),
        (
            "schema_identity_domain",
            captured.authority.schema_identity_domain.as_str(),
            live.schema_identity_domain.as_str(),
        ),
    ] {
        if expected != observed {
            return Err(OmniError::manifest_read_set_changed(
                scope.to_string(),
                Some(expected.to_string()),
                Some(observed.to_string()),
            ));
        }
    }
    if live.schema_identity_version != captured.authority.schema_identity_version {
        return Err(OmniError::manifest_read_set_changed(
            "schema_identity_version".to_string(),
            Some(captured.authority.schema_identity_version.to_string()),
            Some(live.schema_identity_version.to_string()),
        ));
    }
    Ok(())
}

decide_seam! {
    pub static BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT = ("branch_merge.post_phase_b_pre_manifest_commit", BranchMerge, [Fail]);
}

decide_seam! {
    /// One table's whole chain exists, before the next table's. Nothing is visible.
    pub static BRANCH_MERGE_POST_TABLE_EFFECT = ("branch_merge.post_table_effect", BranchMerge, [Fail]);
}

decide_seam! {
    /// Classification and validation are done, before the final gates and the first
    /// effect. Tests delete and recreate a native source ref here, to prove that the
    /// merge refuses the new one.
    pub static BRANCH_MERGE_POST_CANDIDATE_VALIDATION = ("branch_merge.post_candidate_validation", BranchMerge, [Fail]);
}

decide_seam! {
    /// Before the first tag PUT. A cleanup can finish a release while those PUTs are
    /// delayed.
    pub static BRANCH_MERGE_PRE_INPUT_TAGS = ("branch_merge.pre_input_tags", BranchMerge, [Fail]);
}

decide_seam! {
    /// The input versions are tagged (a dry run tags nothing), before the probe that
    /// proves them current. A publication parked here makes the capture check take its
    /// stale path.
    pub static BRANCH_MERGE_POST_INPUT_TAGS_PRE_PROBE = ("branch_merge.post_input_tags_pre_probe", BranchMerge, [Fail]);
}

decide_seam! {
    /// Both inputs are captured under the schema and branch gates, before planning and
    /// before any effect.
    pub static BRANCH_MERGE_POST_AUTHORITY_CAPTURE = ("branch_merge.post_authority_capture", BranchMerge, [Fail]);
}

decide_seam! {
    /// The result is fixed and the gates are released, before the caller gets its
    /// receipt.
    pub static BRANCH_MERGE_PRE_RETURN = ("branch_merge.pre_return", BranchMerge, [Fail]);
}

impl Session {
    pub async fn branch_merge(&self, source: &str, target: &str) -> Result<MergeResult> {
        self.branch_merge_as(source, target, None).await
    }

    pub async fn branch_merge_as(
        &self,
        source: &str,
        target: &str,
        actor_id: Option<&str>,
    ) -> Result<MergeResult> {
        self.branch_merge_as_with_options(source, target, actor_id, false)
            .await
    }

    /// [`Self::branch_merge_as`], which stores its result as an unpublished commit when
    /// `as_commit` is set (RFC "Unpublished graph commits"). The target head does not
    /// move, and the proposal holds its merge inputs until it is published or dropped.
    /// An up-to-date merge has no commit.
    pub async fn branch_merge_as_with_options(
        &self,
        source: &str,
        target: &str,
        actor_id: Option<&str>,
        as_commit: bool,
    ) -> Result<MergeResult> {
        // The scope is the transition, as on the HTTP route. So a rule with
        // `target_branch_scope: protected` gates a merge into a protected branch and
        // not one out of it.
        self.enforce(
            omnigraph_policy::PolicyAction::BranchMerge,
            &omnigraph_policy::ResourceScope::BranchTransition {
                source: source.to_string(),
                target: target.to_string(),
            },
            actor_id,
        )?;
        let mode = if as_commit {
            MergeMode::Propose
        } else {
            MergeMode::Publish
        };
        // Every failure before the one publisher call is definite: the chains it
        // committed are detached versions that no manifest names. The publisher marks
        // its own in-doubt outcomes, which `unpublished` never overwrites. No fallible
        // step follows the publish in `branch_merge_impl`, and one added there must
        // mark its own evidence.
        //
        // Boxed to keep the large merge future out of the callers' frames.
        let result = Box::pin(self.branch_merge_impl(
            source,
            target,
            actor_id,
            self.settings().merge_lineage(),
            HistoryReleaseBytes(self.settings().history_release_bytes()),
            WriteBudget::from_settings(self.settings()),
            mode,
        ))
        .await
        .map_err(OmniError::unpublished);
        if let Err(error) = fail(&BRANCH_MERGE_PRE_RETURN) {
            // The result is already fixed, so a lost receipt must read as uncertain and
            // not as a refusal. A real failure keeps its own evidence.
            return match result {
                Ok(_) => {
                    Err(error.with_completion_evidence(crate::error::CompletionEvidence::Uncertain))
                }
                Err(original) => Err(original),
            };
        }
        result
    }

    /// Run `branch merge` through classification and validation, then stop (RFC 0030
    /// §8.4): the outcome or the conflicts that merging would give now. It is a read:
    /// it takes no branch gate and no merge-input tag, stages only to local scratch and
    /// publishes nothing, so `commit` is always `None`. Transports authorize it as a
    /// read of both branches.
    pub async fn branch_merge_dry_run(&self, source: &str, target: &str) -> Result<MergeResult> {
        Box::pin(self.branch_merge_impl(
            source,
            target,
            None,
            self.settings().merge_lineage(),
            HistoryReleaseBytes(self.settings().history_release_bytes()),
            WriteBudget::from_settings(self.settings()),
            MergeMode::DryRun,
        ))
        .await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MergeMode {
    Publish,
    /// Store an unpublished commit (`branch merge … as commit`).
    Propose,
    /// Stop after validation and write nothing.
    DryRun,
}

impl Omnigraph {
    pub(crate) async fn resolve_merge_base(
        source: &crate::db::commit_graph::CommitGraph,
        target: &crate::db::commit_graph::CommitGraph,
        source_commit_id: &str,
        target_commit_id: &str,
    ) -> Result<crate::db::commit_graph::GraphCommit> {
        if source.head().graph_commit_id != source_commit_id
            || target.head().graph_commit_id != target_commit_id
        {
            return Err(OmniError::manifest_internal(
                "captured merge heads do not match the accepted inputs",
            ));
        }
        source.merge_base(target).await?.ok_or_else(|| {
            OmniError::manifest(
                "captured branch commits are unavailable or have no common ancestor".to_string(),
            )
        })
    }

    async fn branch_merge_impl(
        &self,
        source: &str,
        target: &str,
        actor_id: Option<&str>,
        lineage: MergeLineage,
        history_release_bytes: HistoryReleaseBytes,
        write_budget: WriteBudget,
        mode: MergeMode,
    ) -> Result<MergeResult> {
        let as_commit = mode == MergeMode::Propose;
        let dry_run = mode == MergeMode::DryRun;
        let outer_prepare_timing = crate::instrumentation::start_merge_timing(
            crate::instrumentation::MergeTimingPhase::OuterPrepare,
        );
        let source_branch = Omnigraph::normalize_branch_name(source)?;
        let target_branch = Omnigraph::normalize_branch_name(target)?;
        if source_branch == target_branch {
            return Err(OmniError::manifest(
                "branch_merge requires distinct source and target branches".to_string(),
            ));
        }

        // A dry run takes no gate, so it neither waits for a writer nor blocks one.
        let _schema_permit = if dry_run {
            None
        } else {
            Some(self.write_queue().acquire_schema_shared().await?)
        };
        // The target gate is held through publication. It keeps the branch from being
        // deleted and created again under the plan, and it serializes merges into one
        // target. The source gate is held only until the source snapshot is captured,
        // tagged and proved current. From then on the tagged snapshot is the input, so
        // writes and deletes on the source need not wait. Take both in the sorted order
        // of `acquire_branches`, or two callers can deadlock.
        let queue = self.write_queue();
        let (source_gate, _target_gate) = if dry_run {
            (None, None)
        } else if source_branch <= target_branch {
            let source_gate = queue.acquire_branch(source_branch.as_deref()).await?;
            (
                Some(source_gate),
                Some(queue.acquire_branch(target_branch.as_deref()).await?),
            )
        } else {
            let target_gate = queue.acquire_branch(target_branch.as_deref()).await?;
            (
                Some(queue.acquire_branch(source_branch.as_deref()).await?),
                Some(target_gate),
            )
        };
        // The publish checks the target's authority. The source's only pins the input:
        // the source head may move before the target's CAS.
        let (source_txn, target_txn, source_commits, target_commits) = self
            .open_merge_write_txns(source_branch.as_deref(), target_branch.as_deref())
            .await
            .map_err(OmniError::before_effect)?;
        let source_head_commit_id = source_txn
            .effective_graph_head
            .clone()
            .ok_or_else(|| OmniError::manifest("source branch has no head commit".to_string()))?;
        let target_head_commit_id = target_txn
            .effective_graph_head
            .clone()
            .ok_or_else(|| OmniError::manifest("target branch has no head commit".to_string()))?;
        let merged_source = (mode == MergeMode::Publish).then(|| MergedSource {
            branch: source_branch.clone(),
            identifier: source_txn.authority.branch_identifier.clone(),
            head_commit_id: source_head_commit_id.clone(),
        });
        let base_commit = Self::resolve_merge_base(
            &source_commits.graph,
            &target_commits.graph,
            &source_head_commit_id,
            &target_head_commit_id,
        )
        .await
        .map_err(OmniError::before_effect)?;

        if source_head_commit_id == target_head_commit_id
            || base_commit.graph_commit_id == source_head_commit_id
        {
            return Ok(MergeResult {
                outcome: MergeOutcome::AlreadyUpToDate,
                commit: None,
                plans: Vec::new(),
                merged_source,
            });
        }
        let head_is_base = base_commit.graph_commit_id == target_head_commit_id;
        use crate::db::manifest::cleanup_release::ReleaseSnapshot;
        let source_input = ReleaseSnapshot::from_commit(source_commits.graph.head())?;
        let target_input = ReleaseSnapshot::from_commit(target_commits.graph.head())?;
        let base_input = ReleaseSnapshot::from_commit(&base_commit)?;
        let inputs = std::iter::once(&source_input)
            .chain(std::iter::once(&target_input))
            .chain((!head_is_base).then_some(&base_input));
        let merged_parent =
            source_commits.into_records(&base_commit.graph_commit_id, &target_commits);
        if merged_parent.head.commit.graph_commit_id != source_head_commit_id {
            return Err(OmniError::manifest_internal(format!(
                "the captured source head record names commit '{}', and the captured source \
                 head is '{source_head_commit_id}'",
                merged_parent.head.commit.graph_commit_id
            )));
        }

        let witness = target_txn.authority.staging_witness()?;
        let mut input_guard = crate::db::manifest::retention::MergeInputGuard::new(
            source_txn.manifest_probe.dataset(),
            &witness,
        );
        let preparation = async {
            // Check eligibility from lineage before opening a historical base. A
            // released version is refused even if it still happens to open.
            let current_release = || source_txn.manifest_probe.current_cleanup_release();
            let release = current_release().await?;
            for input in inputs.clone() {
                release.check_snapshot(input, None)?;
            }
            if !dry_run {
                fail(&BRANCH_MERGE_PRE_INPUT_TAGS)?;
                for input in inputs.clone() {
                    if let Err(error) = input_guard.pin(input).await {
                        // A cleanup may have reclaimed the input while the PUT was in
                        // flight. Ask before calling it damage.
                        current_release().await?.check_snapshot(input, None)?;
                        return Err(error);
                    }
                }
            }
            fail(&BRANCH_MERGE_POST_INPUT_TAGS_PRE_PROBE)?;
            if !dry_run {
                // A cleanup may have run since the first read. Only this read, after
                // every tag PUT, admits the pins.
                let release = current_release().await?;
                for (input, tag) in inputs.clone().zip(input_guard.tag_names()) {
                    release.check_snapshot(input, Some(tag))?;
                }
            }
            // The tags must name what the merge still reads. A control publication can
            // move a probed head and leave its graph snapshot as it was, so then
            // compare the heads, schemas and pins.
            if !source_txn.manifest_probe.is_current().await?
                || !target_txn.manifest_probe.is_current().await?
            {
                let (live_source_authority, live_source, live_target_authority, live_target) = self
                    .revalidate_merge_inputs(&source_txn, &target_txn)
                    .await?;
                ensure_merge_input_unchanged(
                    "branch_merge_input_capture",
                    &source_txn,
                    &live_source_authority,
                    &live_source,
                )?;
                ensure_merge_input_unchanged(
                    "branch_merge_input_capture",
                    &target_txn,
                    &live_target_authority,
                    &live_target,
                )?;
            }
            let base_snapshot = if head_is_base {
                target_txn.base.clone()
            } else {
                let base = ManifestCoordinator::pinned_graph_commit_with_session(
                    self.uri(),
                    &base_commit,
                    &self.control_session(),
                )
                .await?;
                Snapshot::wrap(base.snapshot)
            };
            fail(&BRANCH_MERGE_POST_AUTHORITY_CAPTURE)?;
            Ok(base_snapshot)
        }
        .await;
        let base_snapshot = match preparation {
            Ok(snapshot) => snapshot,
            Err(error) => {
                if let Err(release_error) = input_guard.release().await {
                    tracing::warn!(%release_error, "merge input release failed; cleanup will retry");
                }
                return Err(error);
            }
        };
        drop(source_gate);
        let is_fast_forward = head_is_base || same_graph_state(&base_snapshot, &target_txn.base);
        // The merge never rebinds this handle. The captured transaction names every
        // target.
        let target_was_active = self.active_branch().await == target_branch;
        let publication = if as_commit {
            crate::db::omnigraph::Publication::Propose(Some(
                crate::db::manifest::UnpublishedMergeInputs {
                    source_branch: source_branch.clone().unwrap_or_else(|| "main".to_string()),
                    source_native: (source_input.native != "main").then_some(source_input.native),
                    source_manifest_version: source_input.version,
                    source_head_commit_id: source_head_commit_id.clone(),
                    merge_base_commit_id: base_commit.graph_commit_id.clone(),
                    input_tags: input_guard.tag_names().to_vec(),
                },
            ))
        } else {
            crate::db::omnigraph::Publication::Publish
        };
        outer_prepare_timing.finish();
        // Boxed because the inner future is large, and a debug build would keep its
        // temporaries in this frame.
        let merge_result = Box::pin(self.branch_merge_on_captured_target(
            &base_snapshot,
            &source_txn,
            &target_txn,
            source_branch.as_deref(),
            target_branch.as_deref(),
            &target_head_commit_id,
            merged_parent,
            is_fast_forward,
            actor_id,
            lineage,
            history_release_bytes,
            write_budget,
            publication,
            dry_run,
        ))
        .await;
        let proposal_holds_inputs = as_commit && merge_result.is_ok();
        if !dry_run
            && !proposal_holds_inputs
            && !merge_result
                .as_ref()
                .is_err_and(|error| error.is_manifest_publish_in_doubt())
            && let Err(release_error) = input_guard.release().await
        {
            tracing::warn!(%release_error, "merge input release failed; cleanup will retry");
        }
        let outer_restore_timing = crate::instrumentation::start_merge_timing(
            crate::instrumentation::MergeTimingPhase::OuterRestoreRefresh,
        );
        // After a success the publisher has already folded the new snapshot into an
        // active target's coordinator. After an error the publish may still have
        // landed, so refresh. The full `refresh` would take the schema gate that this
        // task still holds.
        if target_was_active && merge_result.is_err() {
            if let Err(refresh_err) = self.refresh_coordinator_only().await {
                tracing::warn!(
                    error = %refresh_err,
                    "post-merge coordinator refresh failed on the error path; \
                     the next op or open will re-sync"
                );
            }
        }

        outer_restore_timing.finish();

        merge_result.map(|result| MergeResult {
            merged_source,
            ..result
        })
    }

    async fn branch_merge_on_captured_target(
        &self,
        base_snapshot: &Snapshot,
        source_txn: &WriteTxn,
        target_txn: &WriteTxn,
        source_branch: Option<&str>,
        target_branch: Option<&str>,
        target_head_commit_id: &str,
        merged_parent: crate::db::manifest::BranchRecords,
        is_fast_forward: bool,
        actor_id: Option<&str>,
        lineage: MergeLineage,
        history_release_bytes: HistoryReleaseBytes,
        write_budget: WriteBudget,
        publication: crate::db::omnigraph::Publication,
        dry_run: bool,
    ) -> Result<MergeResult> {
        let source_snapshot = &source_txn.base;
        let target_snapshot = &target_txn.base;
        let catalog = target_txn.catalog.as_ref();
        let mut table_keys = HashSet::new();
        for entry in base_snapshot.datasets() {
            table_keys.insert(entry.type_key.clone());
        }
        for entry in source_snapshot.datasets() {
            table_keys.insert(entry.type_key.clone());
        }
        for entry in target_snapshot.datasets() {
            table_keys.insert(entry.type_key.clone());
        }

        let mut ordered_table_keys: Vec<String> = table_keys.into_iter().collect();
        ordered_table_keys.sort();

        let mut conflicts = Vec::new();
        // The native ref, which names the target's tables. Gates and lineage use the
        // logical branch name.
        let target_active = captured_merge_target_ref(target_txn)?.map(str::to_string);
        let mut candidates: HashMap<String, CandidateTableState> = HashMap::new();
        let mut fenced_but_unpublished_table_keys: Vec<String> = Vec::new();
        let empty_external_preflight = crate::table_store::ExternalBlobPreflight::default();
        let mut blob_table_keys = HashSet::new();
        let mut blob_selection = crate::table_store::PersistedBlobSelection::default();
        let mut blob_adopt_proof_attempted = HashSet::new();
        let mut blob_pure_insert_histories: HashMap<String, ProvenPureInsertAdopt> = HashMap::new();
        // `on` only: each three-way Blob table's lineage plan, made once for
        // its descriptor selection and reused by its staging (`None`: the gate
        // refused the table).
        let mut blob_lineage_plans: HashMap<String, Option<LineageMergePlan>> = HashMap::new();
        let materializer = self.blob_materializer();

        for table_key in &ordered_table_keys {
            let base_entry = base_snapshot.dataset(table_key);
            let source_entry = source_snapshot.dataset(table_key);
            let target_entry = target_snapshot.dataset(table_key);
            if same_manifest_state(source_entry, target_entry)
                || same_manifest_state(base_entry, source_entry)
            {
                continue;
            }
            ensure_merge_identity_compatible(
                table_key,
                base_entry.map(|entry| entry.identity),
                source_entry.map(|entry| entry.identity),
                target_entry.map(|entry| entry.identity),
            )?;
            let has_blob = schema_has_blob(&schema_for_table_key(catalog, table_key)?)?;
            if !has_blob {
                if same_manifest_state(base_entry, target_entry) {
                    match classify_adopt(
                        self,
                        catalog,
                        base_snapshot,
                        source_snapshot,
                        target_snapshot,
                        table_key,
                        target_active.as_deref(),
                        &empty_external_preflight,
                        write_budget,
                        lineage,
                    )
                    .await?
                    {
                        Some(candidate) => {
                            candidates.insert(table_key.clone(), candidate);
                        }
                        None => fenced_but_unpublished_table_keys.push(table_key.clone()),
                    }
                } else {
                    let table_walk_timing = crate::instrumentation::start_merge_timing(
                        crate::instrumentation::MergeTimingPhase::TableWalk,
                    );
                    let staged = stage_streaming_table_merge(
                        self,
                        table_key,
                        catalog,
                        base_snapshot,
                        source_snapshot,
                        target_snapshot,
                        &mut conflicts,
                        &empty_external_preflight,
                        lineage,
                        write_budget,
                    )
                    .await?;
                    table_walk_timing.finish();
                    if let Some(staged) = staged {
                        candidates.insert(
                            table_key.clone(),
                            CandidateTableState::RewriteMerged(staged),
                        );
                    }
                }
                continue;
            }
            blob_table_keys.insert(table_key.clone());
            if same_manifest_state(base_entry, target_entry) {
                let Some(source_entry) = source_entry else {
                    continue;
                };
                if !adopt_advances_head(target_active.as_deref(), source_entry) {
                    continue;
                }
                blob_adopt_proof_attempted.insert(table_key.clone());
                if let Some(proven) = try_proven_pure_insert_history(
                    table_key,
                    base_snapshot,
                    source_snapshot,
                    catalog.system_columns.id,
                    write_budget,
                )
                .await?
                {
                    let external_cells_before = blob_selection.external_cell_count();
                    materializer
                        .include_proven_insert_blob_selection(
                            &proven.source,
                            table_key,
                            &proven.interval,
                            proven.inserted_rows,
                            &mut blob_selection,
                            catalog.system_columns,
                        )
                        .await?;
                    if blob_selection.external_cell_count() == external_cells_before {
                        blob_pure_insert_histories.insert(table_key.clone(), proven);
                    } else {
                        // Supported writers store URI inputs as managed payloads, so an
                        // external descriptor here comes from a legacy or forged
                        // interval. The proven route scans its source twice and would
                        // fetch each object twice. The general route reads each range
                        // once.
                        tracing::debug!(
                            table_key,
                            "pure-insert history retained external Blob descriptors; using the general cached adopt path"
                        );
                    }
                } else {
                    collect_adopt_blob_selection(
                        table_key,
                        base_snapshot,
                        source_snapshot,
                        &mut blob_selection,
                        catalog.system_columns.id,
                    )
                    .await?;
                }
            } else if let Some(plan) = collect_three_way_blob_table(
                catalog,
                base_snapshot,
                source_snapshot,
                target_snapshot,
                table_key,
                &mut conflicts,
                &mut blob_selection,
                lineage,
            )
            .await?
            {
                blob_lineage_plans.insert(table_key.clone(), plan);
            }
        }
        if !conflicts.is_empty() {
            return Err(OmniError::MergeConflicts(conflicts));
        }

        let external_preflight = materializer
            .preflight_persisted_blob_selection(&blob_selection)
            .await?;
        let carried_blob_bytes = blob_selection.materialized_payload_bytes(&external_preflight)?;
        write_budget.check(MATERIALIZED_BLOB_PAYLOAD_BYTES, carried_blob_bytes)?;

        for table_key in &ordered_table_keys {
            if !blob_table_keys.contains(table_key) {
                continue;
            }
            let base_entry = base_snapshot.dataset(table_key);
            let source_entry = source_snapshot.dataset(table_key);
            let target_entry = target_snapshot.dataset(table_key);
            if same_manifest_state(source_entry, target_entry) {
                continue;
            }
            if same_manifest_state(base_entry, source_entry) {
                continue;
            }
            // A branch can still point at a dropped table while the other branch holds
            // its replacement under the same name. Merging rows across the two would
            // adopt stale data, so only the unchanged-source path above may ignore a
            // mismatch.
            ensure_merge_identity_compatible(
                table_key,
                base_entry.map(|entry| entry.identity),
                source_entry.map(|entry| entry.identity),
                target_entry.map(|entry| entry.identity),
            )?;
            if same_manifest_state(base_entry, target_entry) {
                let candidate = if blob_adopt_proof_attempted.contains(table_key) {
                    let advances_head = source_entry.is_some_and(|source_entry| {
                        adopt_advances_head(target_active.as_deref(), source_entry)
                    });
                    if !advances_head {
                        return Err(OmniError::manifest_internal(format!(
                            "branch merge Blob proof for '{table_key}' lost its HEAD-advancing classification"
                        )));
                    }
                    let classified = match blob_pure_insert_histories.remove(table_key) {
                        Some(proven) => match finalize_proven_pure_insert_adopt(
                            self,
                            table_key,
                            proven,
                            &external_preflight,
                            catalog.system_columns,
                            write_budget,
                        )
                        .await?
                        {
                            Some(proven) => CandidateTableState::AdoptPureInserts(proven),
                            None => {
                                classify_general_adopt(
                                    self,
                                    catalog,
                                    base_snapshot,
                                    source_snapshot,
                                    table_key,
                                    true,
                                    &external_preflight,
                                    write_budget,
                                    lineage,
                                )
                                .await?
                            }
                        },
                        None => {
                            classify_general_adopt(
                                self,
                                catalog,
                                base_snapshot,
                                source_snapshot,
                                table_key,
                                true,
                                &external_preflight,
                                write_budget,
                                lineage,
                            )
                            .await?
                        }
                    };
                    match source_entry {
                        Some(source_entry) => keep_publishing_candidate(
                            classified,
                            target_active.as_deref(),
                            source_entry,
                            target_entry,
                            table_key,
                        ),
                        // Unreachable: the proof is attempted only for a table the
                        // source has.
                        None => Some(classified),
                    }
                } else {
                    classify_adopt(
                        self,
                        catalog,
                        base_snapshot,
                        source_snapshot,
                        target_snapshot,
                        table_key,
                        target_active.as_deref(),
                        &external_preflight,
                        write_budget,
                        lineage,
                    )
                    .await?
                };
                match candidate {
                    Some(candidate) => {
                        candidates.insert(table_key.clone(), candidate);
                    }
                    None => fenced_but_unpublished_table_keys.push(table_key.clone()),
                }
                continue;
            }

            let table_walk_timing = crate::instrumentation::start_merge_timing(
                crate::instrumentation::MergeTimingPhase::TableWalk,
            );
            let staged = match blob_lineage_plans.remove(table_key) {
                Some(Some(plan)) => {
                    stage_planned_lineage_table_merge(
                        self,
                        table_key,
                        catalog,
                        plan,
                        &mut conflicts,
                        &external_preflight,
                        write_budget,
                    )
                    .await?
                }
                // The descriptor selection already ran the gate for this table
                // and it refused: walk, as `on` does after a refusal.
                Some(None) => {
                    stage_streaming_table_merge(
                        self,
                        table_key,
                        catalog,
                        base_snapshot,
                        source_snapshot,
                        target_snapshot,
                        &mut conflicts,
                        &external_preflight,
                        MergeLineage::Off,
                        write_budget,
                    )
                    .await?
                }
                None => {
                    stage_streaming_table_merge(
                        self,
                        table_key,
                        catalog,
                        base_snapshot,
                        source_snapshot,
                        target_snapshot,
                        &mut conflicts,
                        &external_preflight,
                        lineage,
                        write_budget,
                    )
                    .await?
                }
            };
            table_walk_timing.finish();
            if let Some(staged) = staged {
                candidates.insert(
                    table_key.clone(),
                    CandidateTableState::RewriteMerged(staged),
                );
            }
        }

        if !conflicts.is_empty() {
            return Err(OmniError::MergeConflicts(conflicts));
        }

        let validation_is_redundant =
            is_fast_forward && proven_fast_forward_needs_no_validation(catalog, &candidates);
        let mut plans = Vec::new();
        if !validation_is_redundant {
            let validation_timing = crate::instrumentation::start_merge_timing(
                crate::instrumentation::MergeTimingPhase::CandidateValidation,
            );
            // Boxed to keep the deep futures of the sweep and the judge out of this
            // frame.
            plans = Box::pin(self.validate_merge_candidates(
                target_txn,
                catalog,
                &candidates,
                write_budget,
            ))
            .await?;
            validation_timing.finish();
        }
        fail(&BRANCH_MERGE_POST_CANDIDATE_VALIDATION)?;
        if dry_run {
            return Ok(MergeResult {
                outcome: if is_fast_forward {
                    MergeOutcome::FastForward
                } else {
                    MergeOutcome::Merged
                },
                commit: None,
                plans,
                merged_source: None,
            });
        }

        // Take every table gate of the target, then read both inputs again before the
        // first effect. Planning ran outside these gates, and a plan made from a stale
        // target must not reach an effect. The source's gates are not taken, because
        // its input is the tagged snapshot.
        let final_revalidation_timing = crate::instrumentation::start_merge_timing(
            crate::instrumentation::MergeTimingPhase::FinalRevalidation,
        );
        let merge_branches = [target_branch.map(str::to_string)];
        let merge_queue_keys = self.table_queue_keys_for_branches(&merge_branches, catalog);
        let _merge_queue_guards = self.write_queue().acquire_many(&merge_queue_keys).await?;

        let (
            live_source_authority,
            live_source_snapshot,
            live_target_authority,
            fresh_target_snapshot,
        ) = self.revalidate_merge_inputs(source_txn, target_txn).await?;
        ensure_merge_input_unchanged(
            &format!("branch_merge_target:{}", target_branch.unwrap_or("main")),
            target_txn,
            &live_target_authority,
            &fresh_target_snapshot,
        )?;

        // The source is an input and not part of the target's CAS, so its head may
        // move. Its branch must not have been deleted and created again, and its schema
        // must be the same.
        if live_source_authority.branch_identifier != source_txn.authority.branch_identifier {
            return Err(OmniError::manifest_read_set_changed(
                format!(
                    "branch_merge_source_incarnation:{}",
                    source_branch.unwrap_or("main")
                ),
                Some(
                    serde_json::to_string(&source_txn.authority.branch_identifier).map_err(
                        |error| {
                            OmniError::manifest_internal(format!(
                                "serialize captured source branch identifier: {error}"
                            ))
                        },
                    )?,
                ),
                Some(
                    serde_json::to_string(&live_source_authority.branch_identifier).map_err(
                        |error| {
                            OmniError::manifest_internal(format!(
                                "serialize live source branch identifier: {error}"
                            ))
                        },
                    )?,
                ),
            ));
        }
        if live_source_authority.schema_identity_domain
            != source_txn.authority.schema_identity_domain
            || live_source_authority.schema_ir_hash != source_txn.authority.schema_ir_hash
            || live_source_authority.schema_identity_version
                != source_txn.authority.schema_identity_version
        {
            return Err(OmniError::manifest_read_set_changed(
                "branch_merge_source_schema".to_string(),
                Some(format!(
                    "{}:{}:{}",
                    source_txn.authority.schema_identity_domain,
                    source_txn.authority.schema_identity_version,
                    source_txn.authority.schema_ir_hash
                )),
                Some(format!(
                    "{}:{}:{}",
                    live_source_authority.schema_identity_domain,
                    live_source_authority.schema_identity_version,
                    live_source_authority.schema_ir_hash
                )),
            ));
        }
        let mut __dst_cand: Vec<_> = candidates.iter().collect();
        __dst_cand.sort_by(|a, b| a.0.cmp(b.0));
        for (table_key, candidate) in __dst_cand {
            let proven = match candidate {
                CandidateTableState::AdoptPureInserts(proven) => Some(proven),
                CandidateTableState::AdoptSourceState {
                    validation_delta: Some(AdoptValidation::PureInserts(proven)),
                } => Some(proven.as_ref()),
                _ => None,
            };
            if let Some(proven) = proven {
                revalidate_proven_pure_insert_source(table_key, proven, &live_source_snapshot)
                    .await?;
            }
        }

        let expected_versions = candidates
            .keys()
            .chain(fenced_but_unpublished_table_keys.iter())
            .filter_map(|table_key| {
                let identity = target_snapshot
                    .dataset(table_key)
                    .or_else(|| source_snapshot.dataset(table_key))
                    .or_else(|| base_snapshot.dataset(table_key))?
                    .identity;
                Some((
                    identity,
                    crate::db::manifest::TableVersionExpectation {
                        table_key: table_key.clone(),
                        table_version: target_snapshot
                            .dataset(table_key)
                            .map(|entry| entry.published_dataset_version)
                            .unwrap_or(0),
                        native_ref: match target_snapshot.dataset(table_key) {
                            Some(entry) => crate::db::manifest::NativeRefPin::Exact(
                                entry.native_dataset_branch.clone(),
                            ),
                            None => crate::db::manifest::NativeRefPin::Unchecked,
                        },
                    },
                ))
            })
            .collect::<crate::db::manifest::ExpectedTableVersions>();
        let mut merge_lineage = self
            .new_lineage_intent_for_branch(target_branch, actor_id, history_release_bytes)
            .await?;
        merge_lineage.merged_parent = Some(merged_parent);

        let mut prepared_existing_targets = HashMap::new();
        for table_key in &ordered_table_keys {
            let Some(candidate) = candidates.get(table_key) else {
                continue;
            };
            let source_entry = source_snapshot.dataset(table_key).ok_or_else(|| {
                OmniError::manifest(format!(
                    "branch merge candidate '{}' has no captured source entry",
                    table_key
                ))
            })?;
            let target_entry = target_snapshot.dataset(table_key);
            ensure_merge_identity_compatible(
                table_key,
                base_snapshot.dataset(table_key).map(|entry| entry.identity),
                Some(source_entry.identity),
                target_entry.map(|entry| entry.identity),
            )?;
            match candidate {
                CandidateTableState::RewriteMerged(_)
                | CandidateTableState::AdoptWithDelta(_)
                | CandidateTableState::AdoptPureInserts(_) => {
                    prepared_existing_targets.insert(
                        table_key.clone(),
                        prepare_existing_merge_target(self, target_txn, table_key).await?,
                    );
                    plan_merge_chain_length(table_key, candidate)?;
                }
                CandidateTableState::AdoptSourceState { .. } => {}
            }
        }

        // Checked last, after every target handle is open and under all the gates.
        for table_key in &ordered_table_keys {
            if let Some(prepared) = prepared_existing_targets.get(table_key)
                && let Some(CandidateTableState::AdoptPureInserts(proven)) =
                    candidates.get(table_key)
            {
                revalidate_proven_pure_insert_target_incarnation(
                    self,
                    table_key,
                    proven,
                    &prepared.current,
                )
                .await?;
            }
        }
        final_revalidation_timing.finish();

        let (changed_edge_tables, commit) = Box::pin(async {
            let physical_publish_timing = crate::instrumentation::start_merge_timing(
                crate::instrumentation::MergeTimingPhase::PhysicalPublish,
            );
            let mut updates = Vec::new();
            let mut changed_edge_tables: Vec<String> = Vec::new();
            for table_key in &ordered_table_keys {
                let Some(candidate_state) = candidates.get(table_key) else {
                    continue;
                };
                let identity = source_snapshot
                    .dataset(table_key)
                    .ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "branch merge candidate '{table_key}' lost its source identity"
                        ))
                    })?
                    .identity;
                let expected_version = target_snapshot
                    .dataset(table_key)
                    .map(|entry| entry.published_dataset_version)
                    .unwrap_or(0);
                let prepared_target = match candidate_state {
                    CandidateTableState::RewriteMerged(_)
                    | CandidateTableState::AdoptWithDelta(_)
                    | CandidateTableState::AdoptPureInserts(_) => {
                        Some(prepared_existing_targets.remove(table_key).ok_or_else(|| {
                            OmniError::manifest_internal(format!(
                                "branch merge table '{table_key}' lacks its verified existing target handle"
                            ))
                        })?)
                    }
                    CandidateTableState::AdoptSourceState { .. } => None,
                };
                let (update, chain) = match candidate_state {
                    CandidateTableState::AdoptSourceState { .. } => (
                        publish_adopted_source_state(
                            source_snapshot,
                            target_snapshot,
                            table_key,
                            target_active.as_deref(),
                        )?,
                        None,
                    ),
                    CandidateTableState::AdoptWithDelta(delta) => {
                        let (update, chain) = publish_adopted_delta(
                            self,
                            target_txn,
                            table_key,
                            identity,
                            delta,
                            prepared_target,
                            expected_version,
                        )
                        .await?;
                        (update, Some(chain))
                    }
                    CandidateTableState::AdoptPureInserts(proven) => {
                        let prepared_target = prepared_target.ok_or_else(|| {
                            OmniError::manifest_internal(format!(
                                "branch merge pure-insert table '{table_key}' lacks its verified existing target handle"
                            ))
                        })?;
                        let (update, chain) = publish_proven_pure_insert_adopt(
                            self,
                            target_txn,
                            table_key,
                            identity,
                            proven,
                            &external_preflight,
                            prepared_target,
                            expected_version,
                            catalog.system_columns,
                        )
                        .await?;
                        (update, Some(chain))
                    }
                    CandidateTableState::RewriteMerged(staged) => {
                        let (update, chain) = publish_rewritten_merge_table(
                            self,
                            target_txn,
                            table_key,
                            identity,
                            staged,
                            prepared_target,
                            expected_version,
                        )
                        .await?;
                        (update, Some(chain))
                    }
                };
                if chain.is_some() {
                    fail(&BRANCH_MERGE_POST_TABLE_EFFECT)?;
                }
                if table_key.starts_with("edge:") {
                    changed_edge_tables.push(table_key.clone());
                }
                updates.push(update);
            }
            physical_publish_timing.finish();

            fail(&BRANCH_MERGE_POST_PHASE_B_PRE_MANIFEST_COMMIT)?;

            // One manifest CAS makes every table's chain and pointer switch visible
            // together, under the target authority captured before classification.
            debug_assert_eq!(
                target_txn.effective_graph_head.as_deref(),
                Some(target_head_commit_id)
            );
            let manifest_publish_timing = crate::instrumentation::start_merge_timing(
                crate::instrumentation::MergeTimingPhase::ManifestPublish,
            );
            // Boxed to keep the large futures of Lance and DataFusion out of this
            // frame.
            let commit = Box::pin(self.commit_updates_on_branch_with_expected(
                target_branch,
                &updates,
                &expected_versions,
                actor_id,
                target_txn,
                merge_lineage,
                publication,
            ))
            .await?;
            manifest_publish_timing.finish();
            Ok::<_, OmniError>((changed_edge_tables, commit))
        })
        .await?;

        self.invalidate_graph_index_for(changed_edge_tables.iter().map(String::as_str))
            .await;

        Ok(MergeResult {
            outcome: if is_fast_forward {
                MergeOutcome::FastForward
            } else {
                MergeOutcome::Merged
            },
            commit: Some(commit),
            plans,
            merged_source: None,
        })
    }

    /// Judge the delta against the target at its pinned version. Every violation
    /// becomes a [`MergeConflict`], and the plans go to the receipt. Tables are swept
    /// in the judge's order, added rows before changed ones.
    async fn validate_merge_candidates(
        &self,
        target_txn: &WriteTxn,
        catalog: &Catalog,
        candidates: &HashMap<String, CandidateTableState>,
        write_budget: WriteBudget,
    ) -> Result<Vec<omnigraph_planner::Explain>> {
        use crate::validate::load::{
            JudgedSide, LoadAdmission, RepeatRule, Report, Sweep, WriteJudge,
        };
        use crate::validate::plan::{WriteTable, plan_write};
        use omnigraph_compiler::ir::{DeltaClass, WriteKind};
        use omnigraph_planner::CommittedSide;

        let mut budget = MergeValidationBudget::default();
        let mut deltas = merge_validation_deltas(candidates, &mut budget)?;
        if deltas.is_empty() {
            return Ok(Vec::new());
        }
        let tables = deltas
            .iter_mut()
            .map(|delta| {
                let added = delta.added_rows();
                let changed = delta.changed_rows();
                WriteTable {
                    table: delta.table_key.clone(),
                    delta: if added == 0 && changed == 0 {
                        DeltaClass::Removal
                    } else if changed == 0 {
                        DeltaClass::Insert
                    } else {
                        DeltaClass::Upsert
                    },
                    rows: added + changed,
                    deleted_ids: std::mem::take(&mut delta.deleted_ids),
                }
            })
            .collect();
        let mut base = target_txn.base.clone();
        base.set_read_caches(crate::db::manifest::SnapshotReadCaches {
            session: self.read_caches().session.clone(),
            handles: self.read_caches().handles.clone(),
            table_wrapper: None,
        });
        let (judged, plans): (Vec<_>, Vec<_>) = plan_write(
            &base,
            &target_txn.catalog,
            WriteKind::BranchMerge,
            CommittedSide::MergeTarget,
            tables,
            write_budget.bytes(),
        )
        .await?
        .into_iter()
        .unzip();
        let judge = WriteJudge {
            tables: judged,
            committed: JudgedSide::MergeTarget(base),
            write_budget,
            catalog: Arc::clone(&target_txn.catalog),
            report: Report::Every,
            repeat: RepeatRule::for_write(WriteKind::BranchMerge),
        };
        let mut sweep = Sweep::streamed(&judge);
        for (index, delta) in deltas.iter().enumerate() {
            if judge.tables[index].table != delta.table_key {
                return Err(OmniError::manifest_internal(format!(
                    "branch merge validation planned {} where it sweeps {}",
                    judge.tables[index].table, delta.table_key
                )));
            }
            let projection = validation_projection(catalog, &delta.table_key);
            let projection: Vec<&str> = projection.iter().map(String::as_str).collect();
            for rows in delta.added.iter().chain(&delta.changed) {
                Box::pin(sweep_validation_rows(
                    &delta.table_key,
                    *rows,
                    &projection,
                    |batch| {
                        // Charge first, so that a refused batch never has its facts
                        // extracted.
                        budget.reserve(sweep.fact_bytes(index, batch)?)?;
                        sweep.observe(index, batch)
                    },
                ))
                .await?;
            }
        }
        let mut deleted = DeletedIdBudget::new(write_budget);
        let mut admit_removed = |id: &str| deleted.retain(id);
        let mut admit_retained = |_: &RecordBatch| Ok(());
        let violations = Box::pin(sweep.judge(
            self,
            &mut LoadAdmission {
                phase: None,
                bytes: None,
                reuse: None,
                removed: &mut admit_removed,
                retained: &mut admit_retained,
            },
        ))
        .await?;
        if violations.is_empty() {
            Ok(plans)
        } else {
            Err(OmniError::MergeConflicts(
                violations
                    .into_iter()
                    .map(crate::validate::Violation::into_merge_conflict)
                    .collect(),
            ))
        }
    }
}

#[cfg(test)]
mod fast_forward_validation_tests {
    use super::*;
    use omnigraph_compiler::catalog::build_catalog;
    use omnigraph_compiler::schema::parser::parse_schema;

    /// Inserted nodes cannot break a `@card` maximum, or a minimum on an edge type they
    /// only receive.
    #[test]
    fn node_inserts_skip_validation_only_when_they_can_break_nothing() {
        let catalog = build_catalog(
            &parse_schema(
                "node Plain { name: String @key }\n\
                 node Ranged { name: String @key\n age: I32\n @range(age, 0..200) }\n\
                 node Employee { name: String @key }\n\
                 node Company { name: String @key }\n\
                 node Member { name: String @key }\n\
                 edge WorksAt: Employee -> Company @card(1..)\n\
                 edge Follows: Member -> Plain @card(0..2)\n",
            )
            .unwrap(),
        )
        .unwrap();
        for (type_name, skips) in [
            ("Plain", true),
            ("Ranged", false),
            ("Employee", false),
            ("Company", true),
            ("Member", true),
            ("Missing", false),
        ] {
            assert_eq!(
                node_inserts_need_no_validation(&catalog, type_name),
                skips,
                "{type_name}"
            );
        }
    }
}
