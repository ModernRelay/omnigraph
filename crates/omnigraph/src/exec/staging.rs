//! Per-query staging accumulator for direct-publish writes.
//!
//! `MutationStaging` accumulates per-table input batches in memory during a
//! `mutate_as` or `load` query. At end-of-query it prepares one staged Lance
//! transaction per touched table, on the dataset its registration names, then
//! joins the RFC-022 protocol: acquire ordered gates, revalidate the complete
//! read set, commit each effect as a detached version (ADR 0067), and return
//! the exact publisher inputs while retaining the guards through manifest CAS.
//!
//! Read-your-writes within the same query is satisfied by the in-memory
//! pending batches (see `pending_batches`) — read sites union the committed
//! Lance scan with the pending Arrow batches via DataFusion `MemTable` (see
//! `crate::table_store::TableStore::scan_with_pending`).
//!
//! This module is shared by the engine's mutation path (`exec/mutation.rs`)
//! and the bulk loader (`loader/mod.rs`); both feed insert/update batches
//! into `pending` and route end-of-query work through `stage_all` then
//! `commit_all`, followed by one exact manifest publish.
//! Deletes accumulate as predicates in `delete_predicates` (via
//! `record_delete`) and stage through the same `stage_*` then
//! `commit_staged_detached` path as writes — `stage_delete` produces a
//! deletion-vector transaction that advances no Lance HEAD. The parse-time
//! D₂ rule keeps inserts/updates and deletes from mixing in one query, so
//! `pending` and `delete_predicates` never overlap on a table.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::storage_layer::{
    DeletedIdBudget, KEYED_WRITE_MAX_ROWS, KeyedWriteSemantics, PendingUsage, SnapshotHandle,
    StagedHandle, WriteBudget, retain_keyed_batch, retained_keyed_bytes,
};
use arrow_array::{Array, BooleanArray, RecordBatch, StringArray, UInt32Array};
use arrow_schema::SchemaRef;
use datafusion::prelude::Expr;
use futures::stream::StreamExt;
use omnigraph_compiler::SystemColumns;

use crate::db::{DatasetUpdate, Omnigraph, WriteTxn};
use crate::error::{OmniError, Result};
use crate::seams::{catalog, decide_seam, fail};
use crate::table_store::{ExternalBlobUriCollector, OverwriteChunk};

/// Logical semantics for one accumulated table write.
///
/// Both additive modes route through RFC-023's exact-`id` fenced adapter.
/// The names deliberately describe graph semantics rather than Lance
/// operations: keyed graph tables never select a bare `Append` transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingMode {
    StrictInsert,
    Upsert,
    Overwrite,
    /// An `update` that patches columns of present rows (issue #1264): its
    /// batch carries every column except the unassigned Blob and vector
    /// columns, for validation, and stages only `id` plus the table's
    /// [`PendingTable::patch_columns`]. It is the only write to its table in
    /// the mutation, so it never mixes with another mode.
    ColumnPatch,
}

/// Per-table accumulator. Each insert/update op pushes a `RecordBatch` into
/// `batches`; at end-of-query the accumulated batches concat into a single
/// stage call.
#[derive(Debug)]
pub(crate) struct PendingTable {
    pub(crate) schema: SchemaRef,
    pub(crate) mode: PendingMode,
    pub(crate) batches: Vec<RecordBatch>,
    /// [`PendingMode::ColumnPatch`]: `id` and the assigned columns, schema
    /// order, the columns Lance writes.
    pub(crate) patch_columns: Vec<String>,
}

impl PendingTable {
    fn new(schema: SchemaRef, mode: PendingMode) -> Self {
        Self {
            schema,
            mode,
            batches: Vec::new(),
            patch_columns: Vec::new(),
        }
    }

    fn total_rows(&self) -> usize {
        self.batches.iter().map(|b| b.num_rows()).sum()
    }

    fn total_bytes(&self) -> Result<u64> {
        self.batches.iter().try_fold(0_u64, |bytes, batch| {
            let batch_bytes = crate::table_store::write_batch_bytes(batch)?.rows;
            bytes
                .checked_add(batch_bytes)
                .ok_or_else(|| OmniError::manifest_internal("pending keyed byte count overflow"))
        })
    }

    fn total_payload_bytes(&self) -> Result<u64> {
        self.batches.iter().try_fold(0_u64, |bytes, batch| {
            let batch_payload = crate::table_store::write_batch_bytes(batch)?.payload;
            bytes.checked_add(batch_payload).ok_or_else(|| {
                OmniError::manifest_internal("pending Blob payload byte count overflow")
            })
        })
    }
}

/// Stable per-table identifiers captured on first touch and reused at
/// finalize time. Avoids re-resolving the dataset path / branch.
#[derive(Debug, Clone)]
pub(crate) struct StagedTablePath {
    pub(crate) full_path: String,
    /// Final Lance ref recorded in the manifest update.
    pub(crate) table_branch: Option<String>,
    /// The manifest registration the pin was read from (ADR 0067).
    pub(crate) entry: crate::db::DatasetEntry,
}

/// All statements in a query stage against one transaction. Table changes
/// become visible together through the manifest CAS.
#[derive(Default)]
pub(crate) struct MutationStaging {
    /// Per-table identifiers captured on first touch.
    pub(crate) paths: HashMap<String, StagedTablePath>,
    /// In-memory accumulated batches per table (insert/update path).
    pub(crate) pending: HashMap<String, PendingTable>,
    /// Insert-only obligations survive replacing the pending row. For a
    /// mixed table, probe these ids together before validating the final image.
    pub(crate) strict_keys: std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    /// Retained-batch accounting over every table's pending batches, kept by
    /// `append_batch` and `upsert_statement_batch`.
    pending_bytes: u64,
    pending_payload_bytes: u64,
    write_budget: WriteBudget,
    /// Per-table predicates of the rows the query removes, staged as one
    /// combined `stage_delete` per table at end-of-query (no inline HEAD
    /// advance) — see `stage_delete_table`. Under D₂ a table with pending
    /// rows is here only for the rows [`Self::supersede`] recorded.
    pub(crate) delete_predicates: HashMap<String, Vec<Expr>>,
    /// Ids removed per table, captured by the delete ops from their matched
    /// rows: validation recounts the srcs a delete empties, and the staged
    /// delete records them on its transaction as the commit's change set.
    pub(crate) deleted_ids: HashMap<String, Vec<String>>,
    /// Row addresses removed per table, captured by the same scans as
    /// `deleted_ids`, at the table's pinned version: the staged delete
    /// writes their deletion vectors without scanning the table again.
    /// Every recorded delete predicate records its addresses, so their
    /// union is exactly the rows the combined predicate selects.
    pub(crate) deleted_row_addrs: HashMap<String, (u64, lance_select::mask::RowAddrTreeMap)>,
    pub(crate) deleted_id_budget: DeletedIdBudget,
    /// The Lance writers one table's overwrite runs at once; `Default` leaves
    /// 0 and the store treats 0 as one writer, [`Self::with_overwrite_writers`]
    /// widens it.
    overwrite_writers: usize,
}

decide_seam! {
    /// Between per-table fragment uploads
    /// inside `stage_all_with_concurrency`. A crash here
    /// leaves a PARTIAL set of staged files across tables with no breadcrumb
    /// — benign by construction (unreferenced, reclaimable by cleanup), which
    /// is exactly what the window lets a universe prove.
    pub static LOAD_BETWEEN_TABLE_STAGES = ("load.between_table_stages", Unreachable, [Fail]);
}

impl MutationStaging {
    pub(crate) fn new(write_budget: WriteBudget) -> Self {
        Self {
            write_budget,
            deleted_id_budget: DeletedIdBudget::new(write_budget),
            overwrite_writers: 1,
            ..Self::default()
        }
    }

    /// Run each table's overwrite through up to `writers` Lance writers at
    /// once; see `TableStore::stage_overwrite_batches`.
    pub(crate) fn with_overwrite_writers(mut self, writers: usize) -> Self {
        self.overwrite_writers = writers.max(1);
        self
    }

    pub(crate) fn write_budget(&self) -> WriteBudget {
        self.write_budget
    }

    /// Staging and publication derive the path, version and read witness
    /// from one accepted registration. A branch can inherit a table's native ref.
    pub(crate) fn register_table(
        &mut self,
        db: &Omnigraph,
        txn: &WriteTxn,
        table_key: &str,
    ) -> Result<&StagedTablePath> {
        let entry = txn.base.dataset(table_key).ok_or_else(|| {
            OmniError::manifest(crate::error::missing_graph_type_at_snapshot(table_key))
        })?;
        let path = self
            .paths
            .entry(table_key.to_string())
            .or_insert_with(|| StagedTablePath {
                full_path: format!("{}/{}", db.uri(), entry.dataset_path),
                table_branch: txn
                    .branch
                    .as_ref()
                    .and_then(|_| entry.native_dataset_branch.clone()),
                entry: entry.clone(),
            });
        if path.entry.identity != entry.identity {
            return Err(OmniError::manifest_read_set_changed(
                format!("dataset_identity:{table_key}"),
                Some(path.entry.identity.to_string()),
                Some(entry.identity.to_string()),
            ));
        }
        Ok(path)
    }

    /// Read-modify-write and overwrite operations check the pin up front.
    /// Inserts and merges need only the registration until they read or stage.
    pub(crate) async fn open_table(
        &mut self,
        db: &Omnigraph,
        txn: &WriteTxn,
        table_key: &str,
    ) -> Result<SnapshotHandle> {
        let path = self.register_table(db, txn, table_key)?;
        db.open_pinned_for_write(&path.full_path, &path.entry).await
    }

    /// Refuse a batch that cannot join the table's accumulator: overwrite
    /// mixed with an additive mode, a column patch beside another write, or a
    /// schema that differs from the batches already pending.
    fn check_accumulable(
        &self,
        table_key: &str,
        mode: PendingMode,
        batch: &RecordBatch,
    ) -> Result<()> {
        if let Some(existing) = self.pending.get(table_key) {
            if existing.mode == PendingMode::Overwrite || mode == PendingMode::Overwrite {
                if existing.mode != mode {
                    return Err(OmniError::manifest_internal(format!(
                        "table '{}' cannot mix overwrite staging with append/merge staging",
                        table_key
                    )));
                }
            }
            if existing.mode == PendingMode::ColumnPatch || mode == PendingMode::ColumnPatch {
                return Err(OmniError::manifest_internal(format!(
                    "table '{table_key}' cannot stage a column patch beside another write"
                )));
            }
            if !schemas_compatible(&existing.schema, &batch.schema()) {
                return Err(OmniError::manifest(format!(
                    "table '{}' accumulated mutation batches with mismatched schemas: \
                     prior batches have {} columns, this batch has {}. \
                     This typically happens on a blob-bearing table when one \
                     op uses the full schema (e.g. an `insert`) and another \
                     omits unassigned blob columns (e.g. an `update` that \
                     doesn't set every blob property). Split the mutation \
                     into two queries: one for the inserts, one for the \
                     updates.",
                    table_key,
                    existing.schema.fields().len(),
                    batch.schema().fields().len(),
                )));
            }
        }
        Ok(())
    }

    /// Append a batch to the per-table accumulator.
    ///
    /// `mode` is asserted-consistent with prior pushes for the same table:
    /// `StrictInsert`+`StrictInsert` stays strict; any `Upsert` upgrades the
    /// table to upsert (e.g. an update after an insert in one mutation). The
    /// mutation retains the keyed inserts' separate strict probes in
    /// `strict_keys`. A load uses one mode for the complete operation.
    pub(crate) fn append_batch(
        &mut self,
        table_key: &str,
        schema: SchemaRef,
        mode: PendingMode,
        batch: RecordBatch,
    ) -> Result<()> {
        if batch.num_rows() == 0 && mode != PendingMode::Overwrite {
            // No-op for additive modes. For Overwrite, an empty batch is
            // observable: it means "replace this table with zero rows".
            return Ok(());
        }
        // If we've already accumulated a batch on this table, the new
        // batch's schema MUST match the existing accumulator's schema.
        // The mismatch case in practice is a blob-bearing table that
        // sees an `insert` (full schema, blob columns included) and
        // then an `update` whose `apply_assignments` output omits
        // unassigned blob columns (subset schema). Concat-time and
        // MemTable-construction errors would catch this later, but
        // surfacing it at the offending `append_batch` call gives the
        // caller a clearer point of failure attached to the specific
        // op that introduced the drift.
        self.check_accumulable(table_key, mode, &batch)?;
        let batch_usage = crate::table_store::write_batch_bytes(&batch)?;
        let batch_bytes = batch_usage.rows;
        let pending_payload_bytes = self
            .pending_payload_bytes
            .checked_add(batch_usage.payload)
            .ok_or_else(|| {
                OmniError::manifest_internal("pending Blob payload byte count overflow")
            })?;
        let pending_bytes = if matches!(
            mode,
            PendingMode::StrictInsert | PendingMode::Upsert | PendingMode::ColumnPatch
        ) {
            let existing_rows = self
                .pending
                .get(table_key)
                .map(PendingTable::total_rows)
                .unwrap_or(0);
            let rows = existing_rows
                .checked_add(batch.num_rows())
                .ok_or_else(|| OmniError::manifest_internal("pending keyed row count overflow"))?;
            if rows > KEYED_WRITE_MAX_ROWS {
                return Err(OmniError::resource_limit(
                    format!("keyed entities for {table_key}"),
                    KEYED_WRITE_MAX_ROWS as u64,
                    rows as u64,
                ));
            }
            let existing_bytes = match self.pending.get(table_key) {
                Some(existing) => existing.total_bytes()?,
                None => 0,
            };
            let bytes = existing_bytes
                .checked_add(batch_bytes)
                .ok_or_else(|| OmniError::manifest_internal("pending keyed byte count overflow"))?;
            self.write_budget
                .check(format!("keyed entity bytes for {table_key}"), bytes)?;
            self.write_budget.check(
                "decoded blob input bytes per operation",
                pending_payload_bytes,
            )?;
            retained_keyed_bytes(self.pending_bytes, batch_bytes, self.write_budget)?
        } else {
            self.pending_bytes
                .checked_add(batch_bytes)
                .ok_or_else(|| OmniError::manifest_internal("pending keyed byte count overflow"))?
        };
        let entry = self
            .pending
            .entry(table_key.to_string())
            .or_insert_with(|| PendingTable::new(schema.clone(), mode));
        // Upgrade StrictInsert -> Upsert if any op needs upsert semantics.
        // Overwrite is never mixed with additive modes (guarded above).
        if mode == PendingMode::Upsert && entry.mode == PendingMode::StrictInsert {
            entry.mode = PendingMode::Upsert;
        }
        entry.batches.push(batch);
        self.pending_bytes = pending_bytes;
        self.pending_payload_bytes = pending_payload_bytes;
        Ok(())
    }

    /// Append a batch to the per-table accumulator with statement-ordered
    /// keyed replacement: an `Upsert` batch replaces prior pending rows for
    /// the same `id` on this table.
    ///
    /// This gives mutations a consistent keyed image for read-your-writes,
    /// bounding pending rows to distinct entities per type (issue #925).
    /// Unordered bulk loads use [`Self::append_batch`] directly, so duplicate
    /// intake keys across load batches continue to fail validation.
    pub(crate) fn upsert_statement_batch(
        &mut self,
        table_key: &str,
        schema: SchemaRef,
        mode: PendingMode,
        batch: RecordBatch,
        system_columns: SystemColumns,
    ) -> Result<()> {
        if mode != PendingMode::Upsert || !self.pending.contains_key(table_key) {
            return self.append_batch(table_key, schema, mode, batch);
        }
        if batch.num_rows() == 0 {
            return Ok(());
        }
        self.check_accumulable(table_key, mode, &batch)?;
        let existing = &self.pending[table_key];

        let mut incoming_ids = HashSet::new();
        if let Some(id_col) = batch.column_by_name(system_columns.id) {
            if let Some(str_arr) = id_col.as_any().downcast_ref::<StringArray>() {
                for i in 0..str_arr.len() {
                    if str_arr.is_valid(i) {
                        incoming_ids.insert(str_arr.value(i));
                    }
                }
            }
        }

        if incoming_ids.is_empty() {
            return self.append_batch(table_key, schema, mode, batch);
        }

        let mut replacement_batches = Vec::with_capacity(existing.batches.len());
        for existing_batch in &existing.batches {
            let Some(id_col) = existing_batch.column_by_name(system_columns.id) else {
                replacement_batches.push(existing_batch.clone());
                continue;
            };
            let Some(str_arr) = id_col.as_any().downcast_ref::<StringArray>() else {
                replacement_batches.push(existing_batch.clone());
                continue;
            };

            let mut keep_mask = Vec::with_capacity(existing_batch.num_rows());
            let mut any_evicted = false;
            for i in 0..existing_batch.num_rows() {
                if str_arr.is_valid(i) && incoming_ids.contains(str_arr.value(i)) {
                    keep_mask.push(false);
                    any_evicted = true;
                } else {
                    keep_mask.push(true);
                }
            }

            if any_evicted {
                let mask = BooleanArray::from(keep_mask);
                let filtered = arrow_select::filter::filter_record_batch(existing_batch, &mask)
                    .map_err(OmniError::arrow_internal)?;
                if filtered.num_rows() > 0 {
                    replacement_batches.push(filtered);
                }
            } else {
                replacement_batches.push(existing_batch.clone());
            }
        }

        let incoming_usage = crate::table_store::write_batch_bytes(&batch)?;
        let incoming_bytes = incoming_usage.rows;
        let incoming_payload = incoming_usage.payload;

        let post_eviction_rows: usize = replacement_batches.iter().map(|b| b.num_rows()).sum();
        let post_eviction_bytes: u64 = replacement_batches.iter().try_fold(0_u64, |b, batch| {
            let bytes = crate::table_store::write_batch_bytes(batch)?.rows;
            b.checked_add(bytes)
                .ok_or_else(|| OmniError::manifest_internal("pending keyed byte count overflow"))
        })?;
        let post_eviction_payload: u64 =
            replacement_batches.iter().try_fold(0_u64, |p, batch| {
                let bytes = crate::table_store::write_batch_bytes(batch)?.payload;
                p.checked_add(bytes).ok_or_else(|| {
                    OmniError::manifest_internal("pending Blob payload byte count overflow")
                })
            })?;

        let new_table_rows = post_eviction_rows
            .checked_add(batch.num_rows())
            .ok_or_else(|| OmniError::manifest_internal("pending keyed row count overflow"))?;
        if new_table_rows > KEYED_WRITE_MAX_ROWS {
            return Err(OmniError::resource_limit(
                format!("keyed entities for {table_key}"),
                KEYED_WRITE_MAX_ROWS as u64,
                new_table_rows as u64,
            ));
        }

        let new_table_bytes = post_eviction_bytes
            .checked_add(incoming_bytes)
            .ok_or_else(|| OmniError::manifest_internal("pending keyed byte count overflow"))?;
        self.write_budget.check(
            format!("keyed entity bytes for {table_key}"),
            new_table_bytes,
        )?;

        let old_table_bytes = existing.total_bytes()?;
        let other_tables_bytes = self.pending_bytes.saturating_sub(old_table_bytes);
        let new_global_bytes = other_tables_bytes
            .checked_add(new_table_bytes)
            .ok_or_else(|| OmniError::manifest_internal("pending keyed byte count overflow"))?;
        self.write_budget
            .check("retained keyed batch bytes per operation", new_global_bytes)?;

        let old_table_payload = existing.total_payload_bytes()?;
        let other_tables_payload = self.pending_payload_bytes.saturating_sub(old_table_payload);
        let new_global_payload = other_tables_payload
            .checked_add(post_eviction_payload)
            .and_then(|p| p.checked_add(incoming_payload))
            .ok_or_else(|| {
                OmniError::manifest_internal("pending Blob payload byte count overflow")
            })?;
        self.write_budget
            .check("decoded blob input bytes per operation", new_global_payload)?;

        let entry = self.pending.get_mut(table_key).unwrap();
        replacement_batches.push(batch);
        entry.batches = replacement_batches;
        if entry.mode == PendingMode::StrictInsert {
            entry.mode = PendingMode::Upsert;
        }

        self.pending_bytes = new_global_bytes;
        self.pending_payload_bytes = new_global_payload;
        Ok(())
    }

    /// Stage an `update`'s column patch: `batch` holds every carried column
    /// of the matched rows (validation reads them), `patch_columns` the `id`
    /// and assigned columns Lance writes. The table must have nothing pending.
    pub(crate) fn append_column_patch(
        &mut self,
        table_key: &str,
        batch: RecordBatch,
        patch_columns: Vec<String>,
    ) -> Result<()> {
        let schema = batch.schema();
        if let Some(missing) = patch_columns
            .iter()
            .find(|name| schema.column_with_name(name).is_none())
        {
            return Err(OmniError::manifest_internal(format!(
                "column patch of '{table_key}' names '{missing}', which its batch lacks"
            )));
        }
        self.append_batch(table_key, schema, PendingMode::ColumnPatch, batch)?;
        if let Some(entry) = self.pending.get_mut(table_key) {
            entry.patch_columns = patch_columns;
        }
        Ok(())
    }

    /// Delete statements share the table pin captured by [`Self::open_table`].
    /// Staging combines their predicates into a single transaction.
    pub(crate) fn record_delete(&mut self, table_key: &str, predicate: Expr) {
        self.delete_predicates
            .entry(table_key.to_string())
            .or_default()
            .push(predicate);
    }

    /// Record ids removed by a delete op on `table_key`, captured from the op's
    /// own scan, for validation (so cardinality recounts an emptied src). The
    /// caller scans with a dedup filter that excludes prior-scheduled matches, so
    /// no id is recorded twice across statements.
    pub(crate) fn record_deleted_ids(&mut self, table_key: &str, ids: Vec<String>) {
        if ids.is_empty() {
            return;
        }
        self.deleted_ids
            .entry(table_key.to_string())
            .or_default()
            .extend(ids);
    }

    /// Record the row addresses, at table version `version`, of the rows a
    /// delete op on `table_key` removes; see `deleted_row_addrs`. A second
    /// version for one table is an internal contract failure (one pin per
    /// table per query).
    pub(crate) fn record_deleted_row_addrs(
        &mut self,
        table_key: &str,
        version: u64,
        addrs: lance_select::mask::RowAddrTreeMap,
    ) -> Result<()> {
        let entry = self
            .deleted_row_addrs
            .entry(table_key.to_string())
            .or_insert_with(|| (version, lance_select::mask::RowAddrTreeMap::new()));
        if entry.0 != version {
            return Err(OmniError::manifest_internal(format!(
                "delete row addresses for '{table_key}' captured at versions {} and {version}",
                entry.0
            )));
        }
        entry.1 |= addrs;
        Ok(())
    }

    /// Remove committed rows of `table_key` whose replacements are pending
    /// under other ids: a row whose key changed. Both are staged on the pin.
    /// The table commits the removal first and its pending rows on that
    /// version, and the manifest names the second, so no reader sees one
    /// without the other.
    pub(crate) fn supersede(
        &mut self,
        table_key: &str,
        version: u64,
        predicate: Expr,
        ids: Vec<String>,
        addrs: lance_select::mask::RowAddrTreeMap,
    ) -> Result<()> {
        self.record_delete(table_key, predicate);
        self.record_deleted_ids(table_key, ids);
        self.record_deleted_row_addrs(table_key, version, addrs)?;
        Ok(())
    }

    /// Whether this query removes the committed row `id` of `table_key`.
    pub(crate) fn removes(&self, table_key: &str, id: &str) -> bool {
        self.deleted_ids
            .get(table_key)
            .is_some_and(|ids| ids.iter().any(|removed| removed == id))
    }

    /// The ids of `table_key` this query removes and gives no new row.
    pub(crate) fn vacated_ids(
        &self,
        table_key: &str,
        system_columns: SystemColumns,
    ) -> Result<Vec<String>> {
        let mut vacated = Vec::new();
        for id in self.deleted_ids.get(table_key).into_iter().flatten() {
            let batches = self.pending_batches(table_key);
            if super::upsert::pending_row(batches, system_columns.id, id)?.is_none() {
                vacated.push(id.clone());
            }
        }
        Ok(vacated)
    }

    /// Read-your-writes accessor: the accumulated pending batches for
    /// `table_key`, or `&[]` if none.
    pub(crate) fn pending_batches(&self, table_key: &str) -> &[RecordBatch] {
        self.pending
            .get(table_key)
            .map(|p| p.batches.as_slice())
            .unwrap_or(&[])
    }

    /// Schema of the accumulated batches for `table_key`, or `None` if no
    /// op has touched the table. Used by `scan_with_pending` to construct
    /// the in-memory `MemTable`.
    pub(crate) fn pending_schema(&self, table_key: &str) -> Option<SchemaRef> {
        self.pending.get(table_key).map(|p| p.schema.clone())
    }

    /// Arrow resources already retained before a later pending-aware update
    /// scan allocates its matched full-row batch. Rows remain a per-table
    /// keyed-write fence, while bytes include every pending table so one graph
    /// mutation cannot multiply the 32 MiB retained-memory budget by touching
    /// several tables.
    pub(crate) fn pending_resource_usage(&self, table_key: &str) -> Result<PendingUsage> {
        let rows = u64::try_from(
            self.pending
                .get(table_key)
                .map(PendingTable::total_rows)
                .unwrap_or(0),
        )
        .map_err(|_| OmniError::manifest_internal("pending keyed row count exceeds u64"))?;
        Ok(PendingUsage {
            rows,
            bytes: self.pending_bytes,
            payload_bytes: self.pending_payload_bytes,
        })
    }

    /// `true` if neither pending writes nor delete predicates have any state —
    /// the query made no observable writes.
    pub(crate) fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.delete_predicates.is_empty()
    }

    /// End-of-query: for each pending table, concat batches and stage
    /// uncommitted fragments for every table in `pending`. No Lance commit,
    /// no manifest publish. Returns a [`StagedMutation`] carrying the
    /// staged transactions so that the queue acquisition can
    /// run between staging (slow S3 PUTs, no queue) and commit (fast,
    /// under per-`(table_key, branch)` queue).
    ///
    /// Stages independent constructive (insert/update/overwrite) Lance
    /// datasets `concurrency` at a time, the session's
    /// `stage_write_concurrency` setting, shared by the loader and the
    /// mutation path. Each staged write is an independent Lance dataset;
    /// ops within a single table stay serial under Lance's manifest OCC, so
    /// cross-table staging has no shared state to race. Delete transactions
    /// remain serial. Publication is
    /// untouched: everything after staging still funnels through the single
    /// manifest CAS. The constructive staging stream drains before the first
    /// error surfaces (any staged-but-unpublished residue is reclaimable, not
    /// graph-visible).
    pub(crate) async fn stage_all_with_concurrency(
        self,
        db: &crate::db::Omnigraph,
        concurrency: usize,
    ) -> Result<StagedMutation> {
        let MutationStaging {
            paths,
            pending,
            strict_keys: _,
            pending_bytes: _,
            pending_payload_bytes: _,
            write_budget,
            mut delete_predicates,
            mut deleted_ids,
            mut deleted_row_addrs,
            deleted_id_budget: _,
            overwrite_writers,
        } = self;

        let mut stage_inputs: Vec<(String, PreparedPendingTable, StagedTablePath)> =
            Vec::with_capacity(pending.len());
        let mut __dst_pt: Vec<_> = pending.into_iter().collect();
        __dst_pt.sort_by(|a, b| a.0.cmp(&b.0));
        for (table_key, table) in __dst_pt {
            let path = paths.get(&table_key).cloned().ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "MutationStaging::stage_all_with_concurrency: missing path for table '{}'",
                    table_key
                ))
            })?;
            let table = prepare_pending_table(
                &table_key,
                table,
                db.catalog().system_columns,
                write_budget,
            )?;
            // Finish the per-table last-write-wins fold before looking at URI
            // inputs. A superseded row is not part of the graph operation and
            // must not trigger policy checks, source probes, or byte charges.
            for batch in table.batches() {
                db.storage().validate_keyed_write_batch(
                    &table_key,
                    batch,
                    db.catalog().system_columns,
                )?;
            }
            stage_inputs.push((table_key, table, path));
        }

        // External sources are a graph-operation input, not a per-table
        // staging detail. Discover every surviving URI after folding, then
        // authorize and probe the complete set before reading any payload or
        // letting a participant future write an uncommitted Lance file.
        let mut external_blob_uris = ExternalBlobUriCollector::default();
        let mut copied_external_blob_uri_indices = Vec::new();
        for (_, table, _) in &stage_inputs {
            for batch in table.batches() {
                let added = external_blob_uris.include_batch(batch)?;
                if table.keyed_batch().is_some() {
                    copied_external_blob_uri_indices.extend(added);
                }
            }
        }
        let external_blob_preflight = db
            .storage()
            .preflight_external_blob_uris(external_blob_uris.as_slice())
            .await?;
        let copied_external_blob_uris = copied_external_blob_uri_indices
            .iter()
            .map(|index| external_blob_uris.as_slice()[*index].as_str())
            .collect::<Vec<_>>();
        let copied_external_blob_bytes =
            external_blob_preflight.materialized_payload_bytes(&copied_external_blob_uris)?;
        write_budget.check(
            "materialized external blob payload bytes",
            copied_external_blob_bytes,
        )?;
        let mut retained_batch_bytes = 0;
        let mut payload_bytes = copied_external_blob_bytes;
        for (_, table, _) in &stage_inputs {
            if let Some(batch) = table.keyed_batch() {
                retained_batch_bytes =
                    retain_keyed_batch(retained_batch_bytes, batch, write_budget)?;
                payload_bytes = payload_bytes
                    .checked_add(crate::table_store::write_batch_bytes(batch)?.payload)
                    .ok_or_else(|| {
                        OmniError::manifest_internal(
                            "materialized Blob payload byte count overflow",
                        )
                    })?;
            }
        }
        write_budget.check(
            crate::table_store::MATERIALIZED_BLOB_PAYLOAD_BYTES,
            payload_bytes,
        )?;

        // Only after the complete operation has passed policy, source, and
        // aggregate-copy admission do we read payload bytes. Reuse remains
        // batch-bounded so this vector cannot retain an operation-sized cache.
        let mut materialized_keyed_bytes = 0;
        for (table_key, table, _) in &mut stage_inputs {
            match table {
                PreparedPendingTable::Keyed { batch, .. } => {
                    *batch = db
                        .storage()
                        .prepare_keyed_write_batch_with_preflight(
                            table_key,
                            batch.clone(),
                            &external_blob_preflight,
                            db.catalog().system_columns,
                            write_budget,
                        )
                        .await?;
                    materialized_keyed_bytes =
                        retain_keyed_batch(materialized_keyed_bytes, batch, write_budget)?;
                }
                PreparedPendingTable::Overwrite { batches } => {
                    for batch in batches.iter_mut() {
                        *batch = db
                            .storage()
                            .prepare_overwrite_blob_references_with_preflight(
                                table_key,
                                batch.clone(),
                                &external_blob_preflight,
                                db.catalog().system_columns,
                            )?;
                    }
                }
            }
        }
        let concurrency = concurrency.min(stage_inputs.len()).max(1);
        let stage_inputs: Vec<_> = stage_inputs
            .into_iter()
            .map(|(table_key, table, path)| {
                let removal = delete_predicates
                    .remove(&table_key)
                    .and_then(combine_delete_predicates)
                    .map(|predicate| TableRemoval {
                        predicate,
                        ids: deleted_ids.remove(&table_key).unwrap_or_default(),
                        row_addrs: deleted_row_addrs.remove(&table_key),
                    });
                (table_key, table, path, removal)
            })
            .collect();
        let mut staged_entries: Vec<StagedTableEntry> =
            futures::stream::iter(stage_inputs.into_iter().enumerate().map(
                |(stage_idx, (table_key, table, path, removal))| async move {
                    // DST window (loader walk, inside D2): between per-table
                    // fragment uploads — a partial staged set with no
                    // breadcrumb (benign by construction; cleanup reclaims).
                    if stage_idx > 0 {
                        fail(&LOAD_BETWEEN_TABLE_STAGES)?;
                    }
                    let removed_ids = removal
                        .as_ref()
                        .map(|removal| removal.ids.clone())
                        .unwrap_or_default();
                    let removal = match removal {
                        None => None,
                        Some(removal) => Some(stage_removal(db, &table_key, &path, removal).await?),
                    };
                    let entry = stage_pending_table(
                        db,
                        table_key,
                        table,
                        path,
                        &removed_ids,
                        write_budget,
                        overwrite_writers,
                    )
                    .await?;
                    Ok(entry.map(|entry| StagedTableEntry { removal, ..entry }))
                },
            ))
            .buffered(concurrency)
            .collect::<Vec<Result<Option<StagedTableEntry>>>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .flatten()
            .collect();

        // Second pass: stage the deletes of the tables with no pending row
        // through the same staged path, each a fresh `StagedTableEntry`. Multiple
        // predicates on one table (a cascade hitting an edge table twice, or
        // two delete statements) combine into a single `(p₁) OR (p₂) …` staged
        // delete, so the table commits exactly one transaction. A
        // predicate matching zero committed rows yields `None` and is skipped.
        let mut __dst_dp: Vec<_> = delete_predicates.into_iter().collect();
        __dst_dp.sort_by(|a, b| a.0.cmp(&b.0));
        for (table_key, predicates) in __dst_dp {
            let path = paths.get(&table_key).cloned().ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "MutationStaging::stage_all_with_concurrency: missing path for delete table '{}'",
                    table_key
                ))
            })?;
            let Some(combined) = combine_delete_predicates(predicates) else {
                continue;
            };
            let removal = TableRemoval {
                predicate: combined,
                ids: deleted_ids.remove(&table_key).unwrap_or_default(),
                row_addrs: deleted_row_addrs.remove(&table_key),
            };
            if let Some(entry) = stage_delete_table(db, table_key, removal, path).await? {
                staged_entries.push(entry);
            }
        }

        let expected_versions = expected_table_versions(&paths);

        Ok(StagedMutation {
            staged: staged_entries,
            expected_versions,
        })
    }
}

impl MutationStaging {
    /// Stage one table's overwrite from chunks as the load's sink cuts them,
    /// the table registered by [`Self::register_table`] and nothing else
    /// pending: every batch passes the keyed-write contract and its external
    /// Blob references are authorized per chunk before that chunk's writer
    /// starts, then `TableStorage::stage_overwrite_stream` writes it. The
    /// result is the [`StagedMutation`] `stage_all` would build for the table.
    pub(crate) async fn stage_overwrite_stream<S>(
        self,
        db: &crate::db::Omnigraph,
        table_key: &str,
        chunks: S,
        schema: SchemaRef,
    ) -> Result<StagedMutation>
    where
        S: futures::Stream<Item = Result<OverwriteChunk>> + Send,
    {
        let MutationStaging {
            paths,
            pending,
            write_budget,
            overwrite_writers,
            ..
        } = self;
        if !pending.is_empty() {
            return Err(OmniError::manifest_internal(
                "MutationStaging::stage_overwrite_stream: the staging also holds pending batches",
            ));
        }
        let path = paths.get(table_key).cloned().ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "MutationStaging::stage_overwrite_stream: missing path for table '{table_key}'"
            ))
        })?;
        let ds = db
            .open_pinned_for_write(&path.full_path, &path.entry)
            .await?;
        let system_columns = db.catalog().system_columns;
        let prepared = chunks.then(|chunk| async move {
            let mut chunk = chunk?;
            let mut uris = ExternalBlobUriCollector::default();
            for batch in &chunk.batches {
                db.storage()
                    .validate_keyed_write_batch(table_key, batch, system_columns)?;
                uris.include_batch(batch)?;
            }
            if !uris.as_slice().is_empty() {
                let preflight = db
                    .storage()
                    .preflight_external_blob_uris(uris.as_slice())
                    .await?;
                for batch in chunk.batches.iter_mut() {
                    *batch = db
                        .storage()
                        .prepare_overwrite_blob_references_with_preflight(
                            table_key,
                            batch.clone(),
                            &preflight,
                            system_columns,
                        )?;
                }
            }
            Ok(chunk)
        });
        let staged = db
            .storage()
            .stage_overwrite_stream(
                &ds,
                Box::pin(prepared),
                Some(schema),
                write_budget,
                overwrite_writers,
            )
            .await?;
        let staged_entries = vec![StagedTableEntry {
            table_key: table_key.to_string(),
            path,
            dataset: ds,
            removal: None,
            staged_write: Some(staged),
        }];
        let expected_versions = expected_table_versions(&paths);
        Ok(StagedMutation {
            staged: staged_entries,
            expected_versions,
        })
    }
}

/// The publisher's CAS fence from the staging's pins: every touched table's
/// identity with the version and native ref it was read at.
fn expected_table_versions(
    paths: &HashMap<String, StagedTablePath>,
) -> crate::db::manifest::ExpectedTableVersions {
    paths
        .iter()
        .map(|(table_key, path)| {
            (
                path.entry.identity,
                crate::db::manifest::TableVersionExpectation {
                    table_key: table_key.clone(),
                    table_version: path.entry.published_dataset_version,
                    native_ref: crate::db::manifest::NativeRefPin::Exact(
                        path.entry.native_dataset_branch.clone(),
                    ),
                },
            )
        })
        .collect()
}

/// One table's input as its Lance writer consumes it: a keyed adapter takes
/// one batch, an overwrite takes the batches as they were appended.
enum PreparedPendingTable {
    Keyed {
        semantics: KeyedWriteSemantics,
        batch: RecordBatch,
    },
    Overwrite {
        batches: Vec<RecordBatch>,
    },
}

impl PreparedPendingTable {
    fn batches(&self) -> std::slice::Iter<'_, RecordBatch> {
        match self {
            PreparedPendingTable::Keyed { batch, .. } => std::slice::from_ref(batch).iter(),
            PreparedPendingTable::Overwrite { batches } => batches.iter(),
        }
    }

    fn keyed_batch(&self) -> Option<&RecordBatch> {
        match self {
            PreparedPendingTable::Keyed { batch, .. } => Some(batch),
            PreparedPendingTable::Overwrite { .. } => None,
        }
    }
}

/// Enforce raw accumulated keyed ceilings, then collapse a keyed table to the
/// single input its Lance writer consumes (Upsert folded last-write-wins
/// before any payload accounting or read); an overwrite keeps its batches.
fn prepare_pending_table(
    table_key: &str,
    table: PendingTable,
    system_columns: SystemColumns,
    write_budget: WriteBudget,
) -> Result<PreparedPendingTable> {
    if table.batches.is_empty() {
        return Err(OmniError::manifest_internal(format!(
            "pending table '{table_key}' has no batches"
        )));
    }

    if matches!(
        table.mode,
        PendingMode::StrictInsert | PendingMode::Upsert | PendingMode::ColumnPatch
    ) {
        let (rows, bytes) =
            table
                .batches
                .iter()
                .try_fold((0_u64, 0_u64), |(rows, bytes), batch| {
                    let batch_rows = u64::try_from(batch.num_rows())
                        .map_err(|_| OmniError::manifest_internal("keyed batch rows exceed u64"))?;
                    let batch_bytes = crate::table_store::write_batch_bytes(batch)?.rows;
                    Ok::<_, OmniError>((
                        rows.checked_add(batch_rows).ok_or_else(|| {
                            OmniError::manifest_internal("keyed row count overflow")
                        })?,
                        bytes.checked_add(batch_bytes).ok_or_else(|| {
                            OmniError::manifest_internal("keyed byte count overflow")
                        })?,
                    ))
                })?;
        if rows > KEYED_WRITE_MAX_ROWS as u64 {
            return Err(OmniError::resource_limit(
                format!("keyed entities for {table_key}"),
                KEYED_WRITE_MAX_ROWS as u64,
                rows,
            ));
        }
        write_budget.check(format!("keyed entity bytes for {table_key}"), bytes)?;
    }

    Ok(match table.mode {
        PendingMode::Upsert => PreparedPendingTable::Keyed {
            semantics: KeyedWriteSemantics::Upsert,
            batch: dedupe_merge_batches_by_id(&table.schema, table.batches, system_columns)?,
        },
        PendingMode::StrictInsert => PreparedPendingTable::Keyed {
            semantics: KeyedWriteSemantics::StrictInsert,
            batch: if table.batches.len() == 1 {
                table.batches.into_iter().next().unwrap()
            } else {
                arrow_select::concat::concat_batches(&table.schema, &table.batches)
                    .map_err(OmniError::arrow_internal)?
            },
        },
        PendingMode::Overwrite => PreparedPendingTable::Overwrite {
            batches: table.batches,
        },
        PendingMode::ColumnPatch => {
            let carried = dedupe_merge_batches_by_id(&table.schema, table.batches, system_columns)?;
            let indices = table
                .patch_columns
                .iter()
                .map(|name| {
                    carried.schema().index_of(name).map_err(|_| {
                        OmniError::manifest_internal(format!(
                            "column patch of '{table_key}' lacks its column '{name}'"
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            PreparedPendingTable::Keyed {
                semantics: KeyedWriteSemantics::KnownPresentColumnPatch,
                batch: carried
                    .project(&indices)
                    .map_err(OmniError::arrow_internal)?,
            }
        }
    })
}

/// The committed rows of one table a query removes, as its statements
/// captured them at the pin.
struct TableRemoval {
    predicate: Expr,
    ids: Vec<String>,
    row_addrs: Option<(u64, lance_select::mask::RowAddrTreeMap)>,
}

/// Stage, on the table's pin and beside the rows that replace them, the removal
/// of the committed rows a query supersedes. Nothing commits here:
/// `StagedMutation::commit_all` commits the removal and then the replacement
/// under the writer gates.
async fn stage_removal(
    db: &crate::db::Omnigraph,
    table_key: &str,
    path: &StagedTablePath,
    removal: TableRemoval,
) -> Result<StagedHandle> {
    stage_delete_table(db, table_key.to_string(), removal, path.clone())
        .await?
        .and_then(|entry| entry.staged_write)
        .ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "the superseded rows of '{table_key}' are absent from its pinned version"
            ))
        })
}

async fn stage_pending_table(
    db: &crate::db::Omnigraph,
    table_key: String,
    table: PreparedPendingTable,
    path: StagedTablePath,
    removed_ids: &[String],
    write_budget: WriteBudget,
    overwrite_writers: usize,
) -> Result<Option<StagedTableEntry>> {
    let ds = db
        .open_pinned_for_write(&path.full_path, &path.entry)
        .await?;

    // Bracket the actual storage future, not preparation or publication. The
    // task-local probe is unset in production; tests use its rendezvous to
    // prove that the configured cross-table width is exercised.
    let _stage_write_probe = crate::instrumentation::enter_stage_write_probe().await;

    // Stage produces uncommitted fragments + transaction. Nothing is
    // committed until `commit_all` runs `commit_staged_detached`.
    let staged = match table {
        PreparedPendingTable::Keyed { semantics, batch } => {
            db.storage()
                .stage_keyed_write_beside_removal(
                    ds.clone(),
                    &table_key,
                    batch,
                    removed_ids,
                    semantics,
                    db.catalog().system_columns,
                    write_budget,
                )
                .await?
        }
        PreparedPendingTable::Overwrite { batches } => {
            db.storage()
                .stage_overwrite_batches(&ds, batches, write_budget, overwrite_writers)
                .await?
        }
    };
    Ok(Some(StagedTableEntry {
        table_key,
        path,
        dataset: ds,
        removal: None,
        staged_write: Some(staged),
    }))
}

/// The rows of a table that any of a mutation's delete statements matched.
/// One predicate is used as written. Several are joined as
/// `p1 IS TRUE OR p2 IS TRUE`, which selects the same rows as `p1 OR p2`, but
/// keeps one statement's tests from sitting beside another's: Lance's
/// simplifier folds two disjoint `NOT IN` tests of one nullable column to
/// `true`, which would also delete the rows whose value is null (#1277).
fn combine_delete_predicates(predicates: Vec<Expr>) -> Option<Expr> {
    if predicates.len() < 2 {
        return predicates.into_iter().next();
    }
    predicates.into_iter().map(Expr::is_true).reduce(Expr::or)
}

/// Stage a delete on `table_key` from a combined predicate, mirroring
/// [`stage_pending_table`] for the delete path. Reopens the dataset at the
/// pinned version and stages a deletion-vector
/// transaction via `TableStorage::stage_delete` — staging writes the deletion
/// file but commits nothing until `commit_all` runs `commit_staged_detached`.
/// Returns `None` when the predicate matches zero committed rows, so a no-op
/// delete stages nothing and never moves HEAD (the zero-row drift fix carried
/// onto the staged path).
async fn stage_delete_table(
    db: &crate::db::Omnigraph,
    table_key: String,
    removal: TableRemoval,
    path: StagedTablePath,
) -> Result<Option<StagedTableEntry>> {
    let TableRemoval {
        predicate,
        ids: deleted_ids,
        row_addrs,
    } = removal;
    let ds = db
        .open_pinned_for_write(&path.full_path, &path.entry)
        .await?;
    // The delete ops captured the matched rows' addresses at the pin; stage
    // their deletion vectors directly. Addresses from another version than
    // the one reopened here would name other rows, so that case (and a
    // predicate recorded without addresses) takes Lance's scanning delete.
    let staged = match row_addrs {
        Some((version, addrs)) if version == ds.version() => {
            db.storage()
                .stage_delete_rows(&ds, &predicate, &addrs)
                .await?
        }
        _ => db.storage().stage_delete(&ds, predicate).await?,
    };
    match staged {
        Some(mut staged) => {
            staged
                .record_deleted_ids(ds.dataset(), &deleted_ids)
                .await?;
            Ok(Some(StagedTableEntry {
                table_key,
                path,
                dataset: ds,
                removal: None,
                staged_write: Some(staged),
            }))
        }
        None => Ok(None),
    }
}

/// Output of [`MutationStaging::stage_all_with_concurrency`]. Carries one ready Lance
/// transaction per touched table, plus the metadata needed to commit the
/// detached effects and produce the publisher's input.
///
/// Splitting `stage_all` and `commit_all` keeps reclaimable preparation outside
/// writer gates while the latter owns ordered acquisition, revalidation, and
/// effects.
pub(crate) struct StagedMutation {
    /// One entry per table that had pending write batches or delete
    /// predicates prepared (and, for an existing ref, successfully staged).
    /// Deletes flow through this same vector as inserts/updates/overwrites —
    /// there is no separate inline-commit path.
    staged: Vec<StagedTableEntry>,
    /// Pre-write manifest pin per table — the publisher's CAS fence. Covers
    /// every touched table, including a zero-row delete that produced no
    /// physical staged effect.
    expected_versions: crate::db::manifest::ExpectedTableVersions,
}

impl StagedMutation {
    /// The tables with a staged effect, in staging order.
    #[cfg(test)]
    pub(crate) fn staged_table_keys(&self) -> Vec<&str> {
        self.staged
            .iter()
            .map(|entry| entry.table_key.as_str())
            .collect()
    }
}

/// Per-table state from `stage_all` for `commit_all`: the opened snapshot and
/// its staged Lance transaction, both opaque storage handles.
struct StagedTableEntry {
    table_key: String,
    path: StagedTablePath,
    dataset: SnapshotHandle,
    /// The removal of committed rows the table's `staged_write` replaces, staged
    /// on the same pin. It commits first, and `staged_write` on its version.
    removal: Option<StagedHandle>,
    staged_write: Option<StagedHandle>,
}

/// Output of [`StagedMutation::commit_all`] after its detached effects: the
/// publisher's input plus the queue guards the caller must hold through the
/// manifest publish.
pub(crate) struct CommittedMutation {
    /// Per-table updates to publish to the manifest.
    pub(crate) updates: Vec<DatasetUpdate>,
    /// Per-table physical pins captured in the immutable `WriteTxn`; the
    /// publisher checks them together with native branch identity, exact graph
    /// head, and schema identity as one authority precondition.
    pub(crate) expected_versions: crate::db::manifest::ExpectedTableVersions,
    /// Each table's detached commit, keyed by table: the exact version its
    /// pin will name, before publication. A Blob write reads its validator
    /// evidence from here, never from a branch head.
    pub(crate) detached: Vec<(String, crate::storage_layer::SnapshotHandle)>,
    /// The write envelope: shared schema permit, coarse branch gate, and
    /// sorted `(table, branch)` guards. The caller MUST hold the complete
    /// set across manifest publish (see `commit_all`) so no same-process
    /// writer interleaves after revalidation.
    pub(crate) gates: crate::db::write_queue::HeldWriteGates,
    /// The attempt re-anchored on the current head when revalidation carried
    /// it over publications that changed no row; the publisher must expect
    /// that head, not the captured one. `None` when the captured authority
    /// was current.
    pub(crate) carried_txn: Option<crate::db::WriteTxn>,
}

decide_seam! {
    /// After each table's detached effect is durable, before the next table's
    /// (ADR 0067). Nothing is graph-visible yet: a failure here leaves the
    /// graph unchanged and the detached manifests as reclaimable garbage.
    pub static MUTATION_POST_TABLE_COMMIT = ("mutation.post_table_commit", Mutation, [Fail]);
}

impl StagedMutation {
    /// Acquire ordered schema/branch/table gates, revalidate the complete read
    /// set, commit every staged effect as a detached version of its pinned
    /// base (ADR 0067), and return the publisher input plus guards. No Lance
    /// HEAD moves here, and the published pins stay detached.
    ///
    /// **Caller must hold the returned gates across the
    /// subsequent manifest publish.** Releasing guards before publish
    /// would let another same-process writer publish between our detached
    /// commits and our publish. The exact publisher precondition would still
    /// reject stale authority, but our detached versions would be wasted
    /// garbage and the attempt would restart. Holding the guards closes that
    /// avoidable same-process window; the manifest CAS remains the
    /// crash/foreign-process correctness authority.
    ///
    /// Revalidation: between `stage_all` and `commit_all`, another writer may
    /// change any member of the attempt's branch-wide read authority, including
    /// a table this attempt does not write. Under the ordered gates we compare
    /// the complete immutable token. A safe insert/Append/Merge caller discards
    /// and fully reprepares; strict Update/Delete/Overwrite returns
    /// `ReadSetChanged`, unless every publication in between changed no row
    /// and only Lance refused the carry (`attempt` records it, and the write
    /// prepares again). Both outcomes occur before any detached commit, so
    /// staged transaction files remain unreferenced and reclaimable. An
    /// attempt that prepared under its writer gates brings them in `attempt`.
    pub(crate) async fn commit_all(
        self,
        db: &crate::db::Omnigraph,
        branch: Option<&str>,
        txn: &crate::db::WriteTxn,
        early: Option<crate::db::EarlyRevalidation>,
        attempt: &mut crate::db::reprepare::WriteAttempt,
    ) -> Result<CommittedMutation> {
        let StagedMutation {
            mut staged,
            mut expected_versions,
        } = self;

        // Per-(table_key, branch) queues for every touched table. Sorted by
        // `acquire_many` internally so all multi-table writers (mutation,
        // branch_merge, schema_apply, the fork path) agree on acquisition
        // order — prevents lock-order inversion deadlock. Deletes are staged
        // like every other write, so the queue is held from before the detached
        // commits through the publish.
        let mut queue_keys: Vec<(String, Option<String>)> = Vec::with_capacity(staged.len());
        for entry in &staged {
            queue_keys.push((entry.table_key.clone(), branch.map(str::to_string)));
        }
        // Total order shared with schema apply: schema permit (SHARED — a
        // writer only reads the accepted contract view; schema apply's
        // exclusive side excludes every writer, RFC
        // 2026-09-18-shared-schema-gate), branch gate, then sorted
        // per-table gates. Hold the full set through manifest publish.
        let branch_gates = match attempt.admitted_gates()? {
            Some(held) if held.branch_key() == branch => held,
            Some(held) => {
                return Err(OmniError::manifest_internal(format!(
                    "a write on branch '{}' prepared under the gates of branch '{}'",
                    branch.unwrap_or("main"),
                    held.branch_key().unwrap_or("main"),
                )));
            }
            None => db.write_queue().acquire_branch_write_gates(branch).await?,
        };
        let table_guards = db.write_queue().acquire_many(&queue_keys).await?;
        let gates = branch_gates.with_tables(table_guards);

        // Re-capture manifest pins under the queue.
        //
        // expected_versions was captured when the mutation first opened
        // each table for mutation (the query's read-time pin). Any writer may
        // advance the branch while we stage reclaimable files outside the
        // gate. A mismatch rejects the complete attempt before effects, unless
        // every publication since the capture changed no row (optimize
        // compaction, index builds): the captured authority is then still
        // logically current, and the attempt is re-anchored on the current
        // head. Each staged table whose pin such a publication moved is carried
        // over that pin's chain by Lance's own conflict resolver, so its
        // detached commit reads the table's current pin; a table the write
        // only read keeps its moved pin. Otherwise mutation inserts and load
        // append/merge reprepare at their outer bounded retry loop, and strict
        // read-modify-write operations return the typed conflict.
        let (snapshot, carried_txn, mut carried) = match db
            .revalidate_write_txn_carrying(txn, early)
            .await?
        {
            crate::db::WriteRevalidation::Current(snapshot) => (*snapshot, None, HashMap::new()),
            crate::db::WriteRevalidation::RowPreserving { txn, tables } => {
                (txn.base.clone(), Some(txn), tables)
            }
        };
        let txn = carried_txn.as_deref().unwrap_or(txn);
        let pins = txn
            .unattached_base
            .as_ref()
            .map_or(&snapshot, |_| &txn.base);
        for entry in &mut staged {
            let current = pins
                .dataset(&entry.table_key)
                .map(|e| e.published_dataset_version)
                .ok_or_else(|| {
                    OmniError::manifest_conflict(format!(
                        "table '{}' missing from manifest at commit time",
                        entry.table_key,
                    ))
                })?;
            if entry.path.entry.published_dataset_version == current {
                continue;
            }
            let refused = OmniError::manifest_read_set_changed(
                format!("published_dataset_version:{}", entry.table_key),
                Some(entry.path.entry.published_dataset_version.to_string()),
                Some(current.to_string()),
            );
            // Without a row-preserving chain, a moved pin is a stale read set:
            // restart the whole validation attempt before effects.
            let Some(table) = carried.remove(&entry.table_key) else {
                return Err(refused);
            };
            let Some(staged_write) = entry.staged_write.take() else {
                return Err(refused);
            };
            // A removal and its replacement read the same pin, so each is
            // carried over the chain on its own.
            let removal = match entry.removal.take() {
                None => None,
                Some(removal) => match db
                    .storage()
                    .rebase_staged_write(&entry.dataset, removal, &table.current, &table.chain)
                    .await?
                {
                    Ok(rebased) => Some(rebased),
                    Err(reason) => {
                        tracing::debug!(
                            table = %entry.table_key,
                            %reason,
                            "Lance's conflict rules refuse to carry the staged removal over the \
                             table's row-preserving commits"
                        );
                        return Err(refused);
                    }
                },
            };
            match db
                .storage()
                .rebase_staged_write(&entry.dataset, staged_write, &table.current, &table.chain)
                .await?
            {
                Ok(rebased) => {
                    entry.removal = removal;
                    entry.staged_write = Some(rebased);
                    entry.dataset = table.current;
                    entry.path.entry = table.entry;
                    if let Some(expected) = expected_versions.get_mut(&entry.path.entry.identity) {
                        expected.table_version = current;
                    }
                }
                Err(reason) => {
                    tracing::debug!(
                        table = %entry.table_key,
                        %reason,
                        "Lance's conflict rules refuse to carry the staged write over the table's \
                         row-preserving commits"
                    );
                    return Err(refused);
                }
            }
        }
        // A touched table without a staged effect (a delete that matched no
        // row) stages nothing to carry; its rows are unchanged, so it expects
        // its current pin.
        if carried_txn.is_some() {
            for expected in expected_versions.values_mut() {
                if let Some(entry) = pins.dataset(&expected.table_key) {
                    expected.table_version = entry.published_dataset_version;
                }
            }
            crate::instrumentation::record_write_carried_over_row_preserving();
        }
        // An empty load/mutation has no independently durable table effect.
        // It may still publish its fixed lineage intent.
        if staged.is_empty() {
            return Ok(CommittedMutation {
                updates: Vec::new(),
                expected_versions,
                detached: Vec::new(),
                gates,
                carried_txn: carried_txn.map(|txn| *txn),
            });
        }

        let table_fork_owner = match txn.branch.as_deref() {
            None => None,
            Some(branch) => Some(txn.base.native_branch().ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "branch '{branch}' has no captured native fork owner"
                ))
            })?),
        };

        // Deterministic pre-effect race point: the authority is validated and
        // nothing durable exists yet. A concurrent winner may publish; this
        // attempt then loses the manifest CAS and reprepares.
        fail(&catalog::FORK_BEFORE_CLASSIFY)?;

        let witness = txn.authority.staging_witness()?;
        let witness = &witness;
        let commits = staged.into_iter().map(|entry| async move {
            let StagedTableEntry {
                table_key,
                path,
                dataset,
                removal,
                staged_write,
            } = entry;
            let staged_write = staged_write.ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "table '{}' reached commit without a staged transaction",
                    table_key
                ))
            })?;
            let declared_full_text = crate::db::omnigraph::table_ops::declared_full_text_columns(
                &txn.catalog,
                &table_key,
            );
            let (detached, identity) = match removal {
                None => {
                    db.storage()
                        .commit_staged_detached(dataset, staged_write, witness, &declared_full_text)
                        .await?
                }
                Some(removal) => match db
                    .storage()
                    .commit_staged_detached_after_removal(
                        dataset,
                        removal,
                        staged_write,
                        witness,
                        &declared_full_text,
                    )
                    .await?
                {
                    Ok(committed) => committed,
                    Err(reason) => {
                        tracing::debug!(
                            %table_key,
                            %reason,
                            "Lance's conflict rules refuse to carry the replacement rows over \
                             the removal of the rows they supersede"
                        );
                        return Err(OmniError::manifest_read_set_changed(
                            format!("staged_removal:{table_key}"),
                            None,
                            None,
                        ));
                    }
                },
            };
            let state = db.storage().table_state(&path.full_path, &detached).await?;
            let target = path.entry.published_dataset_version + 1;
            let version_metadata = state
                .version_metadata
                .with_table_fork_owner(table_fork_owner)
                .with_staged(state.version, identity.uuid.clone())
                .with_last_linear_version(path.entry.version_metadata.last_linear_version());
            db.read_caches()
                .handles
                .insert(
                    &path.entry.dataset_path,
                    path.table_branch.as_deref(),
                    target,
                    Some(state.version),
                    version_metadata.e_tag(),
                    detached.dataset().clone(),
                )
                .await;
            let update = DatasetUpdate {
                identity: path.entry.identity,
                type_key: table_key.clone(),
                published_dataset_version: target,
                native_dataset_branch: path.table_branch,
                entity_count: state.row_count,
                version_metadata,
            };
            fail(&MUTATION_POST_TABLE_COMMIT)?;
            Ok::<_, OmniError>((table_key, detached, update))
        });
        let committed = futures::future::join_all(commits).await;
        let mut updates: Vec<DatasetUpdate> = Vec::with_capacity(committed.len());
        let mut detached_tables = Vec::with_capacity(committed.len());
        for result in committed {
            let (table_key, detached, update) = result?;
            detached_tables.push((table_key, detached));
            updates.push(update);
        }

        Ok(CommittedMutation {
            updates,
            expected_versions,
            detached: detached_tables,
            gates,
            carried_txn: carried_txn.map(|txn| *txn),
        })
    }
}

/// Compare two schemas for the purposes of `MutationStaging::append_batch`'s
/// accumulator-compatibility check. We treat schemas as compatible if
/// they have the same field names and data types in the same order.
/// Nullability and field metadata differences are tolerated — Lance and
/// Arrow round-trip these freely and the accumulator's downstream
/// `concat_batches` is also permissive on those.
fn schemas_compatible(a: &SchemaRef, b: &SchemaRef) -> bool {
    if a.fields().len() != b.fields().len() {
        return false;
    }
    for (af, bf) in a.fields().iter().zip(b.fields().iter()) {
        if af.name() != bf.name() || af.data_type() != bf.data_type() {
            return false;
        }
    }
    true
}

/// Fold pending upserts to unique ids before `stage_keyed_write`, which
/// rejects duplicate source ids. Walking backwards keeps the last occurrence's
/// values; the result retains input order among the surviving rows.
///
/// `batches` must be non-empty and all share `schema` (caller enforces).
fn dedupe_merge_batches_by_id(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    system_columns: SystemColumns,
) -> Result<RecordBatch> {
    if batches.is_empty() {
        return Err(OmniError::manifest_internal(
            "dedupe_merge_batches_by_id: batches is empty".to_string(),
        ));
    }

    // Walk in reverse, tracking seen ids. For each row whose id we
    // haven't seen yet, record (batch_idx, row_idx) for the kept set.
    let mut seen: HashSet<String> = HashSet::new();
    let mut keep: Vec<Vec<u32>> = vec![Vec::new(); batches.len()];
    let mut any_duplicates = false;

    for (b_idx, batch) in batches.iter().enumerate().rev() {
        let id_col = batch
            .column_by_name(system_columns.id)
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "dedupe_merge_batches_by_id: batch has no '{}' column",
                    system_columns.id
                ))
            })?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "dedupe_merge_batches_by_id: '{}' column is not Utf8",
                    system_columns.id
                ))
            })?;
        for r_idx in (0..batch.num_rows()).rev() {
            if !id_col.is_valid(r_idx) {
                // NULL ids — keep all (NULL != NULL in Lance/SQL semantics).
                keep[b_idx].push(r_idx as u32);
                continue;
            }
            let id = id_col.value(r_idx);
            if seen.insert(id.to_string()) {
                keep[b_idx].push(r_idx as u32);
            } else {
                any_duplicates = true;
            }
        }
        // We pushed in reverse-row order; flip to forward order so the
        // emitted batch reflects insertion order.
        keep[b_idx].reverse();
    }

    // Fast path: no duplicates → simple concat.
    if !any_duplicates {
        if batches.len() == 1 {
            return Ok(batches.into_iter().next().unwrap());
        }
        return arrow_select::concat::concat_batches(schema, &batches)
            .map_err(OmniError::arrow_internal);
    }

    // Slow path: build per-batch slices via `take`, then concat.
    let mut sliced: Vec<RecordBatch> = Vec::with_capacity(batches.len());
    for (b_idx, idxs) in keep.into_iter().enumerate() {
        if idxs.is_empty() {
            continue;
        }
        let take_array = UInt32Array::from(idxs);
        let columns: Vec<Arc<dyn Array>> = batches[b_idx]
            .columns()
            .iter()
            .map(|col| arrow_select::take::take(col, &take_array, None))
            .collect::<std::result::Result<_, _>>()
            .map_err(OmniError::arrow_internal)?;
        let new_batch = RecordBatch::try_new(batches[b_idx].schema(), columns)
            .map_err(OmniError::arrow_internal)?;
        sliced.push(new_batch);
    }
    if sliced.is_empty() {
        return Err(OmniError::manifest_internal(
            "dedupe_merge_batches_by_id: all rows were dropped (unexpected)".to_string(),
        ));
    }
    if sliced.len() == 1 {
        return Ok(sliced.into_iter().next().unwrap());
    }
    arrow_select::concat::concat_batches(schema, &sliced).map_err(OmniError::arrow_internal)
}

#[cfg(test)]
mod delete_predicate_tests {
    use super::combine_delete_predicates;
    use crate::engine::lance_filter_support::selected_rows;
    use datafusion::prelude::{col, lit, not};

    /// Two statements whose disjoint `NOT IN` tests are null for the row whose
    /// `s` is null matched only the other rows, and the combined predicate
    /// that Lance's scanning delete takes deletes only those.
    #[test]
    fn combined_disjoint_not_in_statements_leave_a_null_row_issue_1277() {
        let combined = combine_delete_predicates(vec![
            not(col("s").in_list(vec![lit("y")], false)),
            not(col("s").in_list(vec![lit("x")], false)),
        ])
        .expect("two predicates");
        assert_eq!(selected_rows(combined.clone(), false), vec![1, 2]);
        assert_eq!(selected_rows(combined, true), vec![1, 2]);
        let single = not(col("s").in_list(vec![lit("y")], false));
        assert_eq!(
            combine_delete_predicates(vec![single.clone()]),
            Some(single)
        );
        assert_eq!(combine_delete_predicates(Vec::new()), None);
    }
}
