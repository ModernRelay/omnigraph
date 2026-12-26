//! Resolve partial load records against the same snapshot the write validates.
//! Only the normalization input may contain holes. Staging, the judge and
//! publication always see the original catalog schema and complete rows.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_schema::{Schema, SchemaRef};
use omnigraph_compiler::catalog::Catalog;
use serde_json::Value;

use super::{LoadMode, RejectCollector, normalize_json_rows, record_fault, rejected_key_id};
use crate::db::omnigraph::schema_for_table_key;
use crate::db::{Omnigraph, WriteTxn};
use crate::error::{OmniError, Result};
use crate::storage_layer::{PendingScanBudget, PendingUsage, WriteBudget, retained_keyed_bytes};
use crate::table_store::{MATERIALIZED_BLOB_PAYLOAD_BYTES, write_batch_bytes};

/// A key and the structural columns are required even for an existing row.
/// Defer the other required-property checks until the stored row is known.
pub(super) fn input_schema(catalog: &Catalog, table: &str, mode: LoadMode) -> Result<SchemaRef> {
    let schema = schema_for_table_key(catalog, table)?;
    if mode != LoadMode::Upsert {
        return Ok(schema);
    }
    let (key, leading) = if let Some(name) = table.strip_prefix("node:") {
        (catalog.node_types[name].key.as_ref(), 1)
    } else if let Some(name) = table.strip_prefix("edge:") {
        (catalog.edge_types[name].key.as_ref(), 3)
    } else {
        return Err(OmniError::manifest_internal(format!(
            "invalid load table '{table}'"
        )));
    };
    let key = key.ok_or_else(|| OmniError::manifest(format!("upsert requires @key on {table}")))?;
    let fields: Vec<_> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            if index < leading || field.is_nullable() || key.contains(field.name()) {
                Arc::clone(field)
            } else {
                Arc::new(field.as_ref().clone().with_nullable(true))
            }
        })
        .collect();
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    )))
}

pub(super) struct Preparation<'a> {
    pub db: &'a Omnigraph,
    pub txn: &'a WriteTxn,
    pub mode: LoadMode,
    pub write_budget: WriteBudget,
    /// Each table is prepared once, so the scan starts with no rows on
    /// that table. Both byte allowances span all node and edge tables.
    pub retained: PendingUsage,
}

/// Reject edges to a skipped node even when an older row with that id exists.
#[derive(Default)]
pub(super) struct RejectedNodes(HashMap<(String, String), usize>);

impl Preparation<'_> {
    fn with_payload(&self, incoming: u64) -> Result<u64> {
        let bytes = self
            .retained
            .payload_bytes
            .checked_add(incoming)
            .ok_or_else(|| {
                OmniError::manifest_internal("retained Blob payload byte count overflow")
            })?;
        self.write_budget
            .check(MATERIALIZED_BLOB_PAYLOAD_BYTES, bytes)?;
        Ok(bytes)
    }

    /// Charge the completed batch before retaining it for staging. The
    /// parser alone cannot account for bytes inherited from stored rows.
    pub(super) fn retain(&mut self, batch: &RecordBatch) -> Result<()> {
        if self.mode == LoadMode::Overwrite {
            return Ok(());
        }
        let bytes = write_batch_bytes(batch)?;
        self.retained.bytes =
            retained_keyed_bytes(self.retained.bytes, bytes.rows, self.write_budget)?;
        self.retained.payload_bytes = self.with_payload(bytes.payload)?;
        Ok(())
    }

    /// Preserve presence independently of validity. A CSV column is supplied
    /// on every row, including its empty cells. JSON membership is per row.
    pub(super) async fn resolve_omissions(
        &self,
        table: &str,
        batch: RecordBatch,
        supplied: impl Fn(usize, &str) -> bool,
        mut reject: impl FnMut(usize, String) -> Result<()>,
    ) -> Result<RecordBatch> {
        if self.mode != LoadMode::Upsert {
            return Ok(batch);
        }
        let schema = schema_for_table_key(&self.txn.catalog, table)?;
        let leading = if table.starts_with("node:") { 1 } else { 3 };
        let masks: Vec<_> = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                BooleanArray::from_iter(
                    (0..batch.num_rows())
                        .map(|row| Some(index < leading || supplied(row, field.name()))),
                )
            })
            .collect();
        // Supplied Blobs are already in memory. The scan omits those
        // cells, so charge them exactly once alongside prior tables.
        let initial = PendingUsage {
            payload_bytes: self.with_payload(write_batch_bytes(&batch)?.payload)?,
            ..self.retained
        };
        let budget = PendingScanBudget::new(table, initial, self.write_budget);
        let batch =
            crate::exec::upsert::fill_rows(self.db, self.txn, table, batch, &masks, budget, &[])
                .await?;
        let mut keep = vec![true; batch.num_rows()];
        for (column, field) in batch.columns().iter().zip(schema.fields()) {
            if field.is_nullable() || column.null_count() == 0 {
                continue;
            }
            for (row, accepted) in keep.iter_mut().enumerate() {
                if *accepted && column.is_null(row) {
                    reject(
                        row,
                        format!(
                            "upsert into {table}: non-nullable property '{}' has no value",
                            field.name()
                        ),
                    )?;
                    *accepted = false;
                }
            }
        }
        let batch = if keep.contains(&false) {
            arrow_select::filter::filter_record_batch(&batch, &BooleanArray::from(keep))
                .map_err(OmniError::arrow_internal)?
        } else {
            batch
        };
        RecordBatch::try_new(schema, batch.columns().to_vec()).map_err(OmniError::arrow_internal)
    }

    /// Type each skip candidate alone before admitting it to the batch. A
    /// missing required field is a record fault only if no matched row fills
    /// it. Keep original line numbers through both stages of rejection.
    pub(super) async fn json_batch(
        &self,
        table: &str,
        rows: Vec<Value>,
        lines: &[usize],
        arrow_limit: Option<u64>,
        rejects: &mut RejectCollector,
        rejected_nodes: &mut RejectedNodes,
    ) -> Result<Option<RecordBatch>> {
        let catalog = &self.txn.catalog;
        let schema = input_schema(catalog, table, self.mode)?;
        let skipping = rejects.skipping();
        let mut reject = |nodes: &mut RejectedNodes, row: &Value, line, reason: String| {
            if let Some(name) = table.strip_prefix("node:") {
                nodes.record(
                    catalog,
                    name,
                    row,
                    row.get(catalog.system_columns.id).and_then(Value::as_str),
                    line,
                    self.write_budget,
                );
            }
            rejects.reject(line, reason)
        };
        let (accepted, original_lines) = if skipping {
            if rows.len() != lines.len() {
                return Err(OmniError::manifest_internal(
                    "strict load lost its source lines",
                ));
            }
            let mut accepted = Vec::with_capacity(rows.len());
            let mut original_lines = Vec::with_capacity(rows.len());
            for (row, &line) in rows.into_iter().zip(lines) {
                let fault = record_fault(catalog, table, &row, &schema, self.write_budget)?;
                if let Some(reason) = fault {
                    reject(rejected_nodes, &row, line, reason)?;
                } else if let Some(endpoint) = rejected_nodes.endpoint(catalog, table, &row) {
                    reject(
                        rejected_nodes,
                        &row,
                        line,
                        format!("endpoint rejected at line {endpoint}"),
                    )?;
                } else {
                    accepted.push(row);
                    original_lines.push(line);
                }
            }
            (accepted, Some(original_lines))
        } else {
            (rows, None)
        };
        if accepted.is_empty() {
            return Ok(None);
        }
        let batch = normalize_json_rows(
            catalog,
            table,
            &accepted,
            &schema,
            self.write_budget,
            arrow_limit,
        )?;
        let batch = self
            .resolve_omissions(
                table,
                batch,
                |row, name| accepted[row].get(name).is_some(),
                |row, reason| match &original_lines {
                    Some(lines) => reject(rejected_nodes, &accepted[row], lines[row], reason),
                    None => Err(OmniError::manifest(reason)),
                },
            )
            .await?;
        Ok((batch.num_rows() != 0).then_some(batch))
    }
}

impl RejectedNodes {
    pub(super) fn record(
        &mut self,
        catalog: &Catalog,
        name: &str,
        row: &Value,
        explicit: Option<&str>,
        line: usize,
        budget: WriteBudget,
    ) {
        let Some(node_type) = catalog.node_types.get(name) else {
            return;
        };
        // When the explicit id and key disagree, neither is safe as an endpoint.
        let key_id = rejected_key_id(node_type, row, budget);
        let explicit = explicit.filter(|id| Some(*id) != key_id.as_deref());
        for id in key_id.into_iter().chain(explicit.map(str::to_owned)) {
            let first = self.0.entry((name.to_string(), id)).or_insert(line);
            *first = (*first).min(line);
        }
    }

    fn endpoint(&self, catalog: &Catalog, table: &str, row: &Value) -> Option<usize> {
        let edge = catalog.edge_types.get(table.strip_prefix("edge:")?)?;
        let columns = catalog.system_columns;
        [(columns.src, &edge.from_type), (columns.dst, &edge.to_type)]
            .into_iter()
            .find_map(|(column, node_type)| {
                let id = row.get(column)?.as_str()?;
                self.0.get(&(node_type.clone(), id.to_owned())).copied()
            })
    }
}
