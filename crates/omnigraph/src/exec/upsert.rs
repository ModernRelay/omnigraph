//! Resolve omitted cells while field presence is still known. Null validity
//! is separate: a supplied null must never take the old value. No mask is
//! persisted. Validation and staging see the same complete logical row.

use std::collections::HashMap;

use arrow_array::{Array, BooleanArray, RecordBatch, StringArray};
use arrow_select::interleave::interleave;

use crate::db::{Omnigraph, WriteTxn};
use crate::engine::id_in_list_expr;
use crate::error::{OmniError, Result};
use crate::storage_layer::{PendingProjection, PendingScanBudget};

fn ids<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    batch
        .column_by_name(name)
        .and_then(|column| column.as_any().downcast_ref::<StringArray>())
        .filter(|ids| ids.null_count() == 0)
        .ok_or_else(|| OmniError::manifest_internal("upsert needs non-null string ids"))
}

/// An earlier statement owns the whole current row for this id. A lookup
/// here also avoids opening or reading an already superseded stored Blob.
pub(super) fn pending_row(
    batches: &[RecordBatch],
    column: &str,
    id: &str,
) -> Result<Option<RecordBatch>> {
    for batch in batches {
        if let Some(row) = ids(batch, column)?.iter().position(|key| key == Some(id)) {
            return Ok(Some(batch.slice(row, 1)));
        }
    }
    Ok(None)
}

/// Resolve omissions against the same snapshot the transaction will validate.
/// The caller supplies the remaining operation allowance and checks required
/// properties after the fill so a skip load can report the original line.
pub(crate) async fn fill_rows(
    db: &Omnigraph,
    txn: &WriteTxn,
    table_key: &str,
    batch: RecordBatch,
    supplied: &[BooleanArray],
    budget: PendingScanBudget,
    pending: &[RecordBatch],
) -> Result<RecordBatch> {
    if supplied.len() != batch.num_columns()
        || supplied
            .iter()
            .any(|mask| mask.len() != batch.num_rows() || mask.null_count() != 0)
    {
        return Err(OmniError::manifest_internal("invalid upsert presence mask"));
    }
    let schema = batch.schema();
    let id = txn.catalog.system_columns.id;
    let keys = ids(&batch, id)?;
    let mut rows = HashMap::new();
    let mut wanted = Vec::new();
    let mut stored = Vec::new();
    let incomplete = supplied
        .iter()
        .filter(|m| m.true_count() != batch.num_rows())
        .collect::<Vec<_>>();
    for row in 0..batch.num_rows() {
        let key = keys.value(row);
        if rows.insert(key, row).is_some() {
            return Err(OmniError::manifest(format!(
                "duplicate key in upsert of '{table_key}' at row {}",
                row + 1
            )));
        }
        if incomplete.iter().any(|mask| !mask.value(row)) {
            if let Some(current) = pending_row(pending, id, key)? {
                stored.push(current);
            } else {
                wanted.push(key.to_owned());
            }
        }
    }
    if wanted.is_empty() {
        return overlay(batch, supplied, id, &stored);
    }
    let entry = txn.base.dataset(table_key).ok_or_else(|| {
        OmniError::manifest_internal(format!("missing pinned table '{table_key}'"))
    })?;
    let path = format!("{}/{}", db.root_uri(), entry.dataset_path);
    let handle = db.open_pinned_for_write(&path, entry).await?;
    let projection = PendingProjection::Upsert {
        rows,
        supplied: schema
            .fields()
            .iter()
            .zip(supplied)
            .map(|(field, mask)| (field.name().as_str(), mask))
            .collect(),
    };
    stored.extend(
        db.storage()
            .scan_with_pending_materialized_blobs(
                &handle,
                &[],
                None,
                crate::storage_layer::PendingFilter::Predicate(id_in_list_expr(&wanted, id)),
                id,
                projection,
                budget,
            )
            .await?,
    );
    overlay(batch, supplied, id, &stored)
}

/// Select each cell from the incoming or matched array by id, independently
/// of scan order. An unmatched row retains its input nulls.
pub(super) fn overlay(
    batch: RecordBatch,
    supplied: &[BooleanArray],
    id: &str,
    stored: &[RecordBatch],
) -> Result<RecordBatch> {
    if stored.is_empty() {
        return Ok(batch);
    }
    let mut positions = HashMap::new();
    for (source, old) in stored.iter().enumerate() {
        let keys = ids(old, id)?;
        for row in 0..keys.len() {
            if positions.insert(keys.value(row), (source, row)).is_some() {
                return Err(OmniError::manifest_internal(
                    "upsert matched more than one stored row per id",
                ));
            }
        }
    }
    let keys = ids(&batch, id)?;
    let matches: Vec<_> = (0..keys.len())
        .map(|row| positions.get(keys.value(row)).copied())
        .collect();
    let schema = batch.schema();
    let mut columns = batch.columns().to_vec();
    for (index, mask) in supplied.iter().enumerate() {
        if mask.true_count() == batch.num_rows() {
            continue;
        }
        let field = schema.field(index);
        let mut arrays = vec![batch.column(index).as_ref()];
        let mut sources = Vec::with_capacity(stored.len());
        for old in stored {
            sources.push(old.column_by_name(field.name()).map(|column| {
                arrays.push(column.as_ref());
                arrays.len() - 1
            }));
        }
        let mut offsets = Vec::with_capacity(matches.len());
        for (row, matched) in matches.iter().enumerate() {
            if !mask.value(row)
                && let Some((source, old_row)) = matched
            {
                let column = sources[*source].ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "upsert scan omitted required column '{}'",
                        field.name()
                    ))
                })?;
                offsets.push((column, *old_row));
            } else {
                offsets.push((0, row));
            }
        }
        columns[index] = interleave(&arrays, &offsets).map_err(OmniError::arrow_internal)?;
    }
    RecordBatch::try_new(schema, columns).map_err(OmniError::arrow_internal)
}
