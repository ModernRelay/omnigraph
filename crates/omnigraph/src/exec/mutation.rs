use super::edge_statements::EdgeStatement;
use super::*;
use omnigraph_compiler::query::ast::{EdgeEnd, InsertMode, Statement};

use crate::db::manifest::HistoryReleaseBytes;
use crate::engine::{
    MAX_NULL_SPLIT_COLUMNS, evaluate_constant, exceeds_null_split_columns, fill_declared_params,
    id_in_list_expr, ir_expr_to_df_expr, validate_params,
};
use crate::instrumentation::record_mutation_table_open;
use crate::loader::append_blob_value;
use crate::seams::{decide_seam, fail};
use crate::session::Session;
use crate::storage_layer::{DeletedIdBudget, PendingScanBudget, SnapshotHandle, WriteBudget};
use datafusion::prelude::Expr;
use futures::TryStreamExt;
use lance_select::mask::{RowAddrTreeMap, RowSetOps};

// ─── Mutation helpers ────────────────────────────────────────────────────────

/// The assignments evaluated per attempt over the invocation's fixed parameter
/// map (`now()` bound before the retry loop, so every attempt gets one value); a
/// null result on a non-nullable property, `Blob` included, is refused before any batch.
pub(super) fn resolve_assignments(
    type_name: &str,
    schema: &Schema,
    assignments: &[IRAssignment],
    params: &ParamMap,
) -> Result<HashMap<String, Literal>> {
    let mut resolved = HashMap::with_capacity(assignments.len());
    for assignment in assignments {
        let value = evaluate_constant(&assignment.value, params)?;
        let non_nullable = schema
            .field_with_name(&assignment.property)
            .is_ok_and(|field| !field.is_nullable());
        if non_nullable && matches!(value, Literal::Null) {
            return Err(OmniError::manifest(format!(
                "cannot assign null to non-nullable property '{}' of {type_name}",
                assignment.property
            )));
        }
        resolved.insert(assignment.property.clone(), value);
    }
    Ok(resolved)
}

/// The id every write derives from the constants given for a node type's
/// `@key`.
pub(super) fn node_key_id(
    node_type: &omnigraph_compiler::catalog::NodeType,
    resolved: &HashMap<String, Literal>,
    verb: &str,
) -> Result<String> {
    let key_properties = node_type.key.as_deref().ok_or_else(|| {
        OmniError::manifest_internal(format!("node type '{}' has no @key", node_type.name))
    })?;
    let mut typed_keys = Vec::with_capacity(key_properties.len());
    for key_prop in key_properties {
        let key_literal = resolved.get(key_prop).ok_or_else(|| {
            OmniError::manifest(format!("{verb} missing @key property '{key_prop}'"))
        })?;
        let key_field = node_type
            .arrow_schema
            .field_with_name(key_prop)
            .map_err(|_| {
                OmniError::manifest_internal(format!(
                    "@key property '{}' is missing from node {} Arrow schema",
                    key_prop, node_type.name
                ))
            })?;
        typed_keys.push(literal_to_typed_array(
            key_literal,
            key_field.data_type(),
            1,
        )?);
    }
    crate::loader::canonical_key_id(&typed_keys, 0)?.ok_or_else(|| {
        let key_description = match key_properties {
            [key] => format!("@key property '{key}'"),
            _ => format!("@key properties ({})", key_properties.join(", ")),
        };
        OmniError::manifest(format!("{verb} {key_description} cannot contain null"))
    })
}

/// Record that `id` must be new to `table_key`, or refuse one this mutation
/// already holds. A committed row of that id is refused later, by the storage
/// adapter or by validation.
pub(super) fn claim_strict_key(
    staging: &mut MutationStaging,
    table_key: &str,
    id: &str,
    system: SystemColumns,
) -> Result<()> {
    // For pure inserts the set is the entire pending key space. Only a mixed
    // table can also contain a non-strict pending row.
    let claimed = staging
        .strict_keys
        .entry(table_key.to_string())
        .or_default()
        .insert(id.to_string());
    let held = staging
        .pending
        .get(table_key)
        .is_some_and(|pending| pending.mode == PendingMode::Upsert)
        && super::upsert::pending_row(staging.pending_batches(table_key), system.id, id)?.is_some();
    if !claimed || held {
        return Err(OmniError::key_conflict(table_key, id));
    }
    Ok(())
}

/// Create a single-element or N-element array from a Literal, matching the target DataType.
pub(super) fn literal_to_typed_array(
    lit: &Literal,
    data_type: &DataType,
    num_rows: usize,
) -> Result<ArrayRef> {
    Ok(match (lit, data_type) {
        (Literal::Null, _) => arrow_array::new_null_array(data_type, num_rows),
        (Literal::String(s), DataType::Utf8) => {
            Arc::new(StringArray::from(vec![s.as_str(); num_rows])) as ArrayRef
        }
        (Literal::Integer(n), DataType::Int32) => {
            let value = i32::try_from(*n).map_err(|_| {
                OmniError::manifest(format!("integer value {n} exceeds Int32 range"))
            })?;
            Arc::new(Int32Array::from(vec![value; num_rows]))
        }
        (Literal::Integer(n), DataType::Int64) => {
            let value = i64::try_from(*n).map_err(|_| {
                OmniError::manifest(format!("integer value {n} exceeds Int64 range"))
            })?;
            Arc::new(Int64Array::from(vec![value; num_rows]))
        }
        (Literal::Integer(n), DataType::UInt32) => {
            let value = u32::try_from(*n).map_err(|_| {
                OmniError::manifest(format!("integer value {n} exceeds UInt32 range"))
            })?;
            Arc::new(UInt32Array::from(vec![value; num_rows]))
        }
        (Literal::Integer(n), DataType::UInt64) => {
            let value = u64::try_from(*n).map_err(|_| {
                OmniError::manifest(format!("integer value {n} exceeds UInt64 range"))
            })?;
            Arc::new(UInt64Array::from(vec![value; num_rows]))
        }
        (Literal::Float(f), DataType::Float32) => {
            Arc::new(Float32Array::from(vec![
                checked_f32(*f, "float value")?;
                num_rows
            ]))
        }
        (Literal::Float(f), DataType::Float64) => {
            Arc::new(Float64Array::from(vec![
                checked_f64(*f, "float value")?;
                num_rows
            ]))
        }
        (Literal::Bool(b), DataType::Boolean) => Arc::new(BooleanArray::from(vec![*b; num_rows])),
        (Literal::Date(s), DataType::Date32) => {
            let days = crate::loader::parse_date32_literal(s)?;
            Arc::new(Date32Array::from(vec![days; num_rows]))
        }
        (Literal::DateTime(s), DataType::Date64) => Arc::new(Date64Array::from(vec![
            crate::loader::parse_date64_literal(s)?;
            num_rows
        ])),
        (Literal::List(items), DataType::List(field)) => {
            typed_list_literal_to_array(items, field.data_type(), num_rows)?
        }
        (Literal::List(items), DataType::FixedSizeList(field, dim))
            if field.data_type() == &DataType::Float32 =>
        {
            if items.len() != *dim as usize {
                return Err(OmniError::manifest(format!(
                    "vector property expects {} dimensions, got {}",
                    dim,
                    items.len()
                )));
            }
            let mut builder = FixedSizeListBuilder::with_capacity(
                Float32Builder::with_capacity(num_rows * (*dim as usize)),
                *dim,
                num_rows,
            )
            .with_field(field.clone());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::Integer(value) => builder
                            .values()
                            .append_value(checked_f32(*value as f64, "vector element")?),
                        Literal::Float(value) => builder
                            .values()
                            .append_value(checked_f32(*value, "vector element")?),
                        _ => {
                            return Err(OmniError::manifest(
                                "vector elements must be numeric".to_string(),
                            ));
                        }
                    }
                }
                builder.append(true);
            }
            Arc::new(builder.finish())
        }
        _ => {
            return Err(OmniError::manifest(format!(
                "cannot convert {:?} to {:?}",
                lit, data_type
            )));
        }
    })
}

fn checked_f32(value: f64, context: &str) -> Result<f32> {
    checked_f64(value, context)?;
    // Use the result of IEEE round-to-nearest as the range authority. This
    // accepts decimal round-trips at the finite boundary while still rejecting
    // every value whose Float32 result is infinite.
    let narrowed = value as f32;
    if !narrowed.is_finite() {
        return Err(OmniError::manifest(format!(
            "{context} {value} exceeds Float32 range"
        )));
    }
    Ok(narrowed)
}

fn checked_f64(value: f64, context: &str) -> Result<f64> {
    if !value.is_finite() {
        return Err(OmniError::manifest(format!(
            "{context} {value} must be finite"
        )));
    }
    Ok(value)
}

fn typed_list_literal_to_array(
    items: &[Literal],
    item_type: &DataType,
    num_rows: usize,
) -> Result<ArrayRef> {
    // A numeric parameter may have a different element type from its
    // destination. Only an actual null may become a null element.
    let wrong_item = || OmniError::manifest(format!("list element does not match {item_type:?}"));
    match item_type {
        DataType::Utf8 => {
            let mut builder = ListBuilder::new(StringBuilder::new());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::String(value) => builder.values().append_value(value),
                        Literal::Null => builder.values().append_null(),
                        _ => return Err(wrong_item()),
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Boolean => {
            let mut builder = ListBuilder::new(BooleanBuilder::new());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::Bool(value) => builder.values().append_value(*value),
                        Literal::Null => builder.values().append_null(),
                        _ => return Err(wrong_item()),
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Int32 => {
            let mut builder = ListBuilder::new(Int32Builder::new());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::Integer(value) => {
                            let value = i32::try_from(*value).map_err(|_| {
                                OmniError::manifest(format!(
                                    "list value {} exceeds Int32 range",
                                    value
                                ))
                            })?;
                            builder.values().append_value(value);
                        }
                        Literal::Null => builder.values().append_null(),
                        _ => return Err(wrong_item()),
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Int64 => {
            let mut builder = ListBuilder::new(Int64Builder::new());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::Integer(value) => {
                            let value = i64::try_from(*value).map_err(|_| {
                                OmniError::manifest(format!(
                                    "list value {} exceeds Int64 range",
                                    value
                                ))
                            })?;
                            builder.values().append_value(value);
                        }
                        Literal::Null => builder.values().append_null(),
                        _ => return Err(wrong_item()),
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::UInt32 => {
            let mut builder = ListBuilder::new(UInt32Builder::new());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::Integer(value) => {
                            let value = u32::try_from(*value).map_err(|_| {
                                OmniError::manifest(format!(
                                    "list value {} exceeds UInt32 range",
                                    value
                                ))
                            })?;
                            builder.values().append_value(value);
                        }
                        Literal::Null => builder.values().append_null(),
                        _ => return Err(wrong_item()),
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::UInt64 => {
            let mut builder = ListBuilder::new(UInt64Builder::new());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::Integer(value) => {
                            let value = u64::try_from(*value).map_err(|_| {
                                OmniError::manifest(format!(
                                    "list value {} exceeds UInt64 range",
                                    value
                                ))
                            })?;
                            builder.values().append_value(value);
                        }
                        Literal::Null => builder.values().append_null(),
                        _ => return Err(wrong_item()),
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Float32 => {
            let mut builder = ListBuilder::new(Float32Builder::new());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::Integer(value) => builder
                            .values()
                            .append_value(checked_f32(*value as f64, "list value")?),
                        Literal::Float(value) => builder
                            .values()
                            .append_value(checked_f32(*value, "list value")?),
                        Literal::Null => builder.values().append_null(),
                        _ => return Err(wrong_item()),
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Float64 => {
            let mut builder = ListBuilder::new(Float64Builder::new());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::Integer(value) => builder.values().append_value(*value as f64),
                        Literal::Float(value) => builder
                            .values()
                            .append_value(checked_f64(*value, "list value")?),
                        Literal::Null => builder.values().append_null(),
                        _ => return Err(wrong_item()),
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Date32 => {
            let mut builder = ListBuilder::new(Date32Builder::new());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::Date(value) => builder
                            .values()
                            .append_value(crate::loader::parse_date32_literal(value)?),
                        Literal::Null => builder.values().append_null(),
                        _ => return Err(wrong_item()),
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        DataType::Date64 => {
            let mut builder = ListBuilder::new(Date64Builder::new());
            for _ in 0..num_rows {
                for item in items {
                    match item {
                        Literal::DateTime(value) => builder
                            .values()
                            .append_value(crate::loader::parse_date64_literal(value)?),
                        Literal::Null => builder.values().append_null(),
                        _ => return Err(wrong_item()),
                    }
                }
                builder.append(true);
            }
            Ok(Arc::new(builder.finish()))
        }
        other => Err(OmniError::manifest(format!(
            "cannot convert list literal to {:?}",
            other
        ))),
    }
}

/// Build a single-element blob array from a URI or base64 value string.
fn build_blob_array_from_value(value: &str, write_budget: WriteBudget) -> Result<ArrayRef> {
    let mut builder = BlobArrayBuilder::new(1);
    append_blob_value(&mut builder, value, write_budget)?;
    builder.finish().map_err(OmniError::lance_internal)
}

pub(super) fn build_null_blob_array(num_rows: usize) -> Result<ArrayRef> {
    let mut builder = BlobArrayBuilder::new(num_rows);
    for _ in 0..num_rows {
        builder.push_null().map_err(OmniError::lance_internal)?;
    }
    builder.finish().map_err(OmniError::lance_internal)
}

fn preflight_blob_assignments(
    assignments: &HashMap<String, Literal>,
    blob_properties: &HashSet<String>,
    rows: usize,
    write_budget: WriteBudget,
) -> Result<()> {
    let mut bytes = 0_u64;
    for property in blob_properties {
        if let Some(Literal::String(value)) = assignments.get(property)
            && let Some(encoded) = value.strip_prefix("base64:")
        {
            bytes = bytes
                .checked_add(crate::loader::decoded_blob_bytes(encoded)?)
                .ok_or_else(|| {
                    OmniError::manifest_internal("Blob assignment byte count overflow")
                })?;
        }
    }
    let bytes =
        bytes
            .checked_mul(u64::try_from(rows).map_err(|_| {
                OmniError::manifest_internal("Blob assignment row count exceeds u64")
            })?)
            .ok_or_else(|| OmniError::manifest_internal("Blob assignment byte count overflow"))?;
    write_budget.check("decoded blob input bytes per operation", bytes)
}

/// Build a single-row RecordBatch from resolved assignments.
fn build_insert_batch(
    schema: &SchemaRef,
    id: &str,
    assignments: &HashMap<String, Literal>,
    blob_properties: &HashSet<String>,
    system_columns: SystemColumns,
    write_budget: WriteBudget,
) -> Result<RecordBatch> {
    preflight_blob_assignments(assignments, blob_properties, 1, write_budget)?;
    // A null FixedSizeList still allocates its full child array. Bound all
    // placeholders together before building any, including required vectors
    // temporarily made nullable for a sparse upsert.
    let mut vector_bytes = 0_u64;
    for field in schema.fields() {
        if field.is_nullable()
            && let Some(width) = crate::table_store::fixed_width_row_bytes(field.data_type())
            && matches!(assignments.get(field.name()), None | Some(Literal::Null))
        {
            vector_bytes = vector_bytes.checked_add(width).ok_or_else(|| {
                OmniError::manifest_internal("vector placeholder byte count overflow")
            })?;
        }
    }
    write_budget.check("vector placeholder bytes", vector_bytes)?;
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    for field in schema.fields() {
        if field.name() == system_columns.id {
            columns.push(Arc::new(StringArray::from(vec![id])));
        } else if blob_properties.contains(field.name()) {
            if let Some(Literal::String(uri)) = assignments.get(field.name()) {
                columns.push(build_blob_array_from_value(uri, write_budget)?);
            } else if field.is_nullable() {
                columns.push(build_null_blob_array(1)?);
            } else {
                return Err(OmniError::manifest(format!(
                    "missing required blob property '{}'",
                    field.name()
                )));
            }
        } else if field.name() == system_columns.src {
            let lit = assignments.get("from").ok_or_else(|| {
                OmniError::manifest("missing required edge endpoint 'from'".to_string())
            })?;
            columns.push(literal_to_typed_array(lit, field.data_type(), 1)?);
        } else if field.name() == system_columns.dst {
            let lit = assignments.get("to").ok_or_else(|| {
                OmniError::manifest("missing required edge endpoint 'to'".to_string())
            })?;
            columns.push(literal_to_typed_array(lit, field.data_type(), 1)?);
        } else if let Some(lit) = assignments.get(field.name()) {
            columns.push(literal_to_typed_array(lit, field.data_type(), 1)?);
        } else if field.is_nullable() {
            columns.push(arrow_array::new_null_array(field.data_type(), 1));
        } else {
            return Err(OmniError::manifest(format!(
                "missing required property '{}'",
                field.name()
            )));
        }
    }

    RecordBatch::try_new(schema.clone(), columns).map_err(OmniError::arrow_internal)
}

/// The mutation `where` as the typed DataFusion expression Lance evaluates,
/// through the lowering a read scan uses; the compiler already put every
/// property leaf on its physical column, and `schema` types the literals.
fn mutation_predicate_expr(predicate: &IRExpr, params: &ParamMap, schema: &Schema) -> Result<Expr> {
    if let Some(name) = first_unbound_param(predicate, params) {
        return Err(OmniError::manifest(format!(
            "parameter '{name}' not provided"
        )));
    }
    ir_expr_to_df_expr(predicate, params, Some(schema)).ok_or_else(|| {
        if exceeds_null_split_columns(predicate, params) {
            return OmniError::manifest(format!(
                "unsupported expression in mutation predicate: {predicate}: a mutation `where` \
                 may compare at most {MAX_NULL_SPLIT_COLUMNS} properties more than once each \
                 with `=`, `!=` or `in`"
            ));
        }
        OmniError::manifest(format!(
            "unsupported expression in mutation predicate: {predicate}"
        ))
    })
}

/// The first parameter of a mutation predicate, in written order, that
/// `params` does not bind: the lowering answers `None` for it, indistinguishable
/// from an inexpressible shape, so the name is checked before lowering.
fn first_unbound_param<'a>(expr: &'a IRExpr, params: &ParamMap) -> Option<&'a str> {
    match expr {
        IRExpr::Param(name, _) => (!params.contains_key(name)).then_some(name.as_str()),
        IRExpr::Binary { left, right, .. } => {
            first_unbound_param(left, params).or_else(|| first_unbound_param(right, params))
        }
        IRExpr::Not(inner, _) | IRExpr::Cast { expr: inner, .. } => {
            first_unbound_param(inner, params)
        }
        IRExpr::IsNull { expr, .. } => first_unbound_param(expr, params),
        IRExpr::PropAccess { .. }
        | IRExpr::Nearest { .. }
        | IRExpr::Search { .. }
        | IRExpr::Fuzzy { .. }
        | IRExpr::MatchText { .. }
        | IRExpr::Bm25 { .. }
        | IRExpr::Rrf { .. }
        | IRExpr::Variable(_, _)
        | IRExpr::Literal(_, _)
        | IRExpr::Aggregate { .. }
        | IRExpr::AliasRef(_, _) => None,
    }
}

/// How an `update` may stage a column patch (issue #1264): the columns it
/// leaves unread, what it returns for validation and what Lance writes.
struct ColumnPatchPlan {
    request: crate::table_store::UpdateMatchRequest,
    /// The node's schema without the omitted columns, catalog order.
    carried: SchemaRef,
    /// `id` and the assigned columns, catalog order.
    patch_columns: Vec<String>,
}

/// The column patch an update of `node_type` assigning `resolved` may stage,
/// or `None` when the update must write whole rows: it assigns nothing or a
/// Blob (Lance patches no Blob column), leaves no Blob or vector column
/// unassigned, or a key or uniqueness group names an omitted column, whose
/// values validation must read.
fn column_patch_plan(
    node_type: &omnigraph_compiler::catalog::NodeType,
    schema: &SchemaRef,
    resolved: &HashMap<String, Literal>,
    id_column: &str,
    rows_allowed: bool,
) -> Result<Option<ColumnPatchPlan>> {
    if resolved.is_empty()
        || resolved
            .keys()
            .any(|name| node_type.blob_properties.contains(name))
    {
        return Ok(None);
    }
    let omitted = schema
        .fields()
        .iter()
        .filter(|field| {
            !resolved.contains_key(field.name())
                && (node_type.blob_properties.contains(field.name())
                    || matches!(field.data_type(), DataType::FixedSizeList(_, _)))
        })
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    if omitted.is_empty()
        || node_type
            .key
            .iter()
            .chain(node_type.unique_constraints.iter())
            .flatten()
            .any(|column| omitted.contains(column))
    {
        return Ok(None);
    }
    let mut assigned = Vec::with_capacity(resolved.len());
    for field in schema.fields() {
        if let Some(value) = resolved.get(field.name()) {
            let one = literal_to_typed_array(value, field.data_type(), 1)?;
            let row_bytes = one.to_data().get_slice_memory_size().unwrap_or(0) as u64;
            assigned.push((field.name().clone(), row_bytes));
        }
    }
    let carried_indices = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| !omitted.contains(field.name()))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    let carried = Arc::new(
        schema
            .project(&carried_indices)
            .map_err(OmniError::arrow_internal)?,
    );
    let patch_columns = schema
        .fields()
        .iter()
        .filter(|field| field.name() == id_column || resolved.contains_key(field.name()))
        .map(|field| field.name().clone())
        .collect();
    Ok(Some(ColumnPatchPlan {
        request: crate::table_store::UpdateMatchRequest {
            id_column: id_column.to_string(),
            assigned,
            omitted,
            rows_allowed,
        },
        carried,
        patch_columns,
    }))
}

/// `batches` with their columns in `schema`'s order, matched by name.
fn rebind_by_name(schema: &SchemaRef, batches: Vec<RecordBatch>) -> Result<Vec<RecordBatch>> {
    batches
        .into_iter()
        .map(|batch| {
            let columns = schema
                .fields()
                .iter()
                .map(|field| {
                    batch.column_by_name(field.name()).cloned().ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "update scan lacks column '{}'",
                            field.name()
                        ))
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            RecordBatch::try_new(schema.clone(), columns).map_err(OmniError::arrow_internal)
        })
        .collect()
}

/// Rebuild a matched batch, which lacks the Blobs it assigns, on `full_schema`
/// with the assigned values, so every update batch shares one pending merge
/// stream with inserts and earlier updates.
fn apply_assignments(
    full_schema: &SchemaRef,
    batch: &RecordBatch,
    assignments: &HashMap<String, Literal>,
    blob_properties: &HashSet<String>,
    write_budget: WriteBudget,
) -> Result<RecordBatch> {
    preflight_blob_assignments(assignments, blob_properties, batch.num_rows(), write_budget)?;
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(full_schema.fields().len());
    for field in full_schema.fields().iter() {
        if blob_properties.contains(field.name()) {
            let column = match assignments.get(field.name()) {
                Some(Literal::String(uri)) => {
                    let mut builder = BlobArrayBuilder::new(batch.num_rows());
                    for _ in 0..batch.num_rows() {
                        append_blob_value(&mut builder, uri, write_budget)?;
                    }
                    builder.finish().map_err(OmniError::lance_internal)?
                }
                Some(Literal::Null) => build_null_blob_array(batch.num_rows())?,
                Some(other) => {
                    return Err(OmniError::manifest_internal(format!(
                        "Blob property '{}' assigned non-string constant {other:?}",
                        field.name()
                    )));
                }
                // Unassigned: the materializing scan must have normalized the
                // committed value (or pending value) to the logical blob
                // schema, so copying it preserves both bytes and full-schema
                // merge compatibility.
                None => batch
                    .column_by_name(field.name())
                    .ok_or_else(|| {
                        OmniError::manifest_internal(format!(
                            "blob column '{}' not found in full-schema mutation scan",
                            field.name()
                        ))
                    })?
                    .clone(),
            };
            columns.push(column);
        } else if let Some(lit) = assignments.get(field.name()) {
            columns.push(literal_to_typed_array(
                lit,
                field.data_type(),
                batch.num_rows(),
            )?);
        } else {
            let col = batch.column_by_name(field.name()).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "column '{}' not found in scan result",
                    field.name()
                ))
            })?;
            columns.push(col.clone());
        }
    }

    RecordBatch::try_new(full_schema.clone(), columns).map_err(OmniError::arrow_internal)
}

// ─── Mutation execution ──────────────────────────────────────────────────────

use super::staging::{MutationStaging, PendingMode};

/// Every table effect of a Mutation committed detached, with the gates and the
/// lineage intent its one publication needs.
pub(super) struct CommittedStagedMutation {
    pub(super) committed: super::staging::CommittedMutation,
    lineage_intent: crate::db::manifest::LineageIntent,
    /// The planner's document per validated table, for the receipt.
    pub(super) plans: Vec<omnigraph_planner::Explain>,
}

/// Where a declaration's write lands, resolved from the parsed declaration
/// before the policy gate and the write transaction (RFC "Unattached graph
/// branches": a child's recorded target is known before authorization).
enum WriteRoute {
    Publish,
    AsCommit,
    /// A root snapshot over the request branch's head.
    UnattachedRoot,
    /// A child over the Live snapshot it names, on the recorded target that
    /// snapshot's chain inherits.
    UnattachedChild(Box<crate::db::manifest::UnattachedCommit>),
}

impl WriteRoute {
    fn publication(&self, txn: &crate::db::WriteTxn) -> Result<crate::db::omnigraph::Publication> {
        use crate::db::manifest::UnattachedWriteBase;
        use crate::db::omnigraph::Publication;
        Ok(match self {
            Self::Publish => Publication::Publish,
            Self::AsCommit => Publication::Propose(None),
            Self::UnattachedRoot => Publication::Unattached(UnattachedWriteBase::Head),
            Self::UnattachedChild(_) => {
                let base = txn.unattached_base.as_ref().ok_or_else(|| {
                    OmniError::manifest_internal(
                        "a child unattached write carries no base in its transaction",
                    )
                })?;
                Publication::Unattached(base.write_base())
            }
        })
    }
}

/// The base id an `on` operand names: the literal as written, or the
/// `String` value of the named parameter.
fn unattached_base_id(
    base: &omnigraph_compiler::query::ast::UnattachedBase,
    params: &ParamMap,
) -> Result<String> {
    use omnigraph_compiler::query::ast::UnattachedBase;
    match base {
        UnattachedBase::Literal(id) => Ok(id.clone()),
        UnattachedBase::Param(name) => match params.get(name) {
            Some(Literal::String(id)) => Ok(id.clone()),
            Some(_) => Err(OmniError::manifest(format!(
                "parameter '${name}' names the base of an unattached branch and must be a String"
            ))),
            None => Err(OmniError::manifest(format!(
                "parameter '${name}' names the base of an unattached branch and is missing"
            ))),
        },
    }
}

pub(super) async fn open_table_for_mutation(
    db: &Omnigraph,
    staging: &mut MutationStaging,
    table_key: &str,
    txn: &crate::db::WriteTxn,
) -> Result<SnapshotHandle> {
    record_mutation_table_open();
    staging.open_table(db, txn, table_key).await
}

/// The rows earlier delete statements of this query already scheduled on
/// `table_key`: their row addresses, recorded at `version`, or `None` when no
/// statement has touched the table. A statement skips them when it counts its
/// `affected_*`, so overlapping statements count each row once and their
/// counts sum to the union the combined staged delete removes. Matching by
/// address rather than re-evaluating the earlier predicates puts no earlier
/// statement's test into this scan's filter: a cascade's predicate lists every
/// removed id (#1442), and a row an earlier predicate left null-valued was not
/// matched, so it has no address and is not skipped (#1277).
///
/// LOAD-BEARING on D₂: every statement of a delete-only query reads the same
/// committed snapshot, because `enforce_no_mixed_destructive_constructive`
/// leaves a delete-touched table no pending writes, so one address names one
/// row across statements. If D₂ is ever relaxed, this must be revisited.
/// Addresses recorded at another version would name other rows, an internal
/// contract failure as in `MutationStaging::record_deleted_row_addrs`.
pub(super) fn recorded_row_addrs<'a>(
    recorded: &'a HashMap<String, (u64, RowAddrTreeMap)>,
    table_key: &str,
    version: u64,
) -> Result<Option<&'a RowAddrTreeMap>> {
    match recorded.get(table_key) {
        None => Ok(None),
        Some((recorded_version, addrs)) if *recorded_version == version => Ok(Some(addrs)),
        Some((recorded_version, _)) => Err(OmniError::manifest_internal(format!(
            "delete row addresses for '{table_key}' captured at versions {recorded_version} and {version}"
        ))),
    }
}

/// D₂ parse-time check: a single mutation query is either insert/update-only
/// or delete-only. Mixed → reject before any I/O.
///
/// This is a deliberate semantic boundary, not temporary scaffolding. Inserts
/// and updates accumulate as pending in-memory batches and deletes accumulate
/// as predicates; both stage and commit at end-of-query. Keeping a single query
/// to one kind means read-your-writes stays unambiguous (a read never has to
/// reconcile pending inserts against same-query delete predicates) and each
/// touched table publishes one version per query. Compose mixed
/// operations by issuing separate atomic mutations (writes, then deletes), or a
/// branch + merge when one atomic commit is required. Allowing mixing would
/// instead demand an in-query delete view, pending pruning, and per-table
/// two-commit ordering in the hot mutation path — complexity this boundary
/// deliberately avoids.
fn enforce_no_mixed_destructive_constructive(ir: &MutationIR) -> Result<()> {
    let mut has_constructive = false;
    let mut has_delete = false;
    for statement in &ir.ops {
        match statement.op {
            MutationOpIR::Insert { .. }
            | MutationOpIR::Update { .. }
            | MutationOpIR::Link { .. }
            | MutationOpIR::Relink { .. } => {
                has_constructive = true;
            }
            MutationOpIR::Delete { .. } | MutationOpIR::Unlink { .. } => {
                has_delete = true;
            }
        }
    }
    if has_constructive && has_delete {
        return Err(OmniError::manifest(format!(
            "mutation '{}' mixes deletes with inserts, upserts, replacements or updates. \
             Each query must be constructive or destructive. Please split into separate mutations \
             and run deletes last. To publish them together, run both on a branch and merge it.",
            ir.name
        )));
    }
    Ok(())
}

decide_seam! {
    pub static MUTATION_DELETE_NODE_PRE_PRIMARY_DELETE = ("mutation.delete_node_pre_primary_delete", Mutation, [Fail]);
}

decide_seam! {
    pub static MUTATION_POST_FINALIZE_PRE_PUBLISHER = ("mutation.post_finalize_pre_publisher", Mutation, [Fail]);
}

decide_seam! {
    /// Deterministic OCC rendezvous after a mutation has validated and staged
    /// its complete attempt, but before the RFC-022 branch effect gate is
    /// acquired and the write authority token is revalidated. Tests park the
    /// first writer here, commit a conflicting second writer, then prove the
    /// first attempt is discarded and validation is rerun from a fresh token.
    pub static MUTATION_POST_STAGE_PRE_EFFECT_GATE = ("mutation.post_stage_pre_effect_gate", Mutation, [Fail]);
}

decide_seam! {
    /// After a mutation has executed and staged its rows in memory, before
    /// validation judges them. Tests park a conditional writer here so another
    /// writer publishes between its precondition check and its live `@card`
    /// count (#1424).
    pub static MUTATION_POST_EXECUTE_PRE_VALIDATE = ("mutation.post_execute_pre_validate", Mutation, [Fail]);
}

decide_seam! {
    /// After a conditional mutation has executed to a zero-effect result, but
    /// before it acquires the branch gate and revalidates the caller's graph
    /// head. This pins the linearization point for successful no-op CAS calls.
    pub static MUTATION_POST_NO_EFFECT_PRE_GATE = ("mutation.post_no_effect_pre_gate", Mutation, [Fail]);
}

decide_seam! {
    /// The branch a mutation created for itself is durable, before the
    /// mutation's first attempt on it. The write "never happened" yet its
    /// target branch exists.
    pub static MUTATION_POST_BRANCH_CREATE_PRE_STAGE = ("mutation.post_branch_create_pre_stage", Mutation, [Fail]);
}

/// The refusal of a base that is the branch it would create.
fn own_base(target: &str) -> OmniError {
    OmniError::manifest(format!(
        "branch '{target}' cannot be its own base; name the branch it starts from, or remove \
         the base"
    ))
}

/// What one statement did: the distinct rows it addressed directly, counted
/// before any assignment or cascade and whether or not they changed, which is
/// what its [`ExpectRows`] bounds, and the rows it changed.
pub(super) struct StatementEffect {
    pub(super) selected: u64,
    pub(super) result: MutationResult,
}

/// Check and lower a mutation declaration under `catalog`, D₂ included, so
/// what it touches is known before any I/O.
fn lower_declared_mutation(catalog: &Catalog, decl: &QueryDecl) -> Result<MutationIR> {
    let checked = match typecheck_query_decl(catalog, decl)? {
        CheckedQuery::Mutation(checked) => checked,
        CheckedQuery::Read(_) => return Err(read_at_a_mutation_entry_point()),
    };
    let ir = lower_mutation_query(catalog, &checked)?;
    enforce_no_mixed_destructive_constructive(&ir)?;
    Ok(ir)
}

fn read_at_a_mutation_entry_point() -> OmniError {
    OmniError::manifest("mutation execution called on a read query; use query instead")
}

/// Whether a create of `target` was refused because `target` itself is live,
/// so the branch the write needs exists.
fn lost_the_name_to_another_creator(error: &OmniError, target: &str) -> bool {
    error.branch_holding_name() == Some(target)
}

/// Whether `error` says the write stopped before any effect because `target`
/// does not exist.
fn missing_before_effect(error: &OmniError, target: &str) -> bool {
    error.missing_branch() == Some(target)
        && error.completion_evidence() == Some(crate::error::CompletionEvidence::BeforeEffect)
}

impl Session {
    pub async fn mutate(
        &self,
        branch: &str,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
    ) -> Result<MutationResult> {
        Ok(self
            .mutate_as_with_expected_head_receipt(
                branch,
                query_source,
                query_name,
                params,
                None,
                None,
            )
            .await?
            .result)
    }

    pub async fn mutate_with_receipt(
        &self,
        branch: &str,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
    ) -> Result<crate::MutationReceipt> {
        self.mutate_as_with_expected_head_receipt(
            branch,
            query_source,
            query_name,
            params,
            None,
            None,
        )
        .await
    }

    pub async fn mutate_as(
        &self,
        branch: &str,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
        actor_id: Option<&str>,
    ) -> Result<MutationResult> {
        Ok(self
            .mutate_as_with_expected_head_receipt(
                branch,
                query_source,
                query_name,
                params,
                actor_id,
                None,
            )
            .await?
            .result)
    }

    pub async fn mutate_as_with_receipt(
        &self,
        branch: &str,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
        actor_id: Option<&str>,
    ) -> Result<crate::MutationReceipt> {
        self.mutate_as_with_expected_head_receipt(
            branch,
            query_source,
            query_name,
            params,
            actor_id,
            None,
        )
        .await
    }

    /// [`Self::mutate_as`] with a caller-supplied compare-and-swap
    /// precondition on the branch head (the HTTP
    /// `Omnigraph-If-Graph-Commit` surface).
    ///
    /// When `expected_head` is `Some`, the mutation runs only if the branch's
    /// effective head commit id still equals it — i.e. nothing has committed
    /// to the branch since the caller read that id. The comparison uses the
    /// same pinned view the write executes against and is re-evaluated under
    /// the process-wide branch gate immediately before effects (or before a
    /// no-op is acknowledged). Within OmniGraph's supported
    /// single-writer-process topology, success therefore proves that no other
    /// write interleaved after the caller's read.
    ///
    /// # Errors
    ///
    /// Returns [`OmniError::PreconditionFailed`] — before any effect, never
    /// internally retried — when the local authoritative check observes a
    /// mismatch. This is not a distributed lease: an unsupported foreign
    /// writer that races after that check is rejected by the exact publisher,
    /// which leaves the graph unchanged. All other error behavior matches
    /// [`Self::mutate_as`].
    pub async fn mutate_as_with_expected_head(
        &self,
        branch: &str,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
        actor_id: Option<&str>,
        expected_head: Option<&str>,
    ) -> Result<MutationResult> {
        Ok(self
            .mutate_as_with_expected_head_receipt(
                branch,
                query_source,
                query_name,
                params,
                actor_id,
                expected_head,
            )
            .await?
            .result)
    }

    /// Receipt-returning form of [`Self::mutate_as_with_expected_head`].
    ///
    /// The optional commit is the exact [`crate::db::GraphCommit`] produced by the
    /// manifest publication. A successful no-op has no commit.
    pub async fn mutate_as_with_expected_head_receipt(
        &self,
        branch: &str,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
        actor_id: Option<&str>,
        expected_head: Option<&str>,
    ) -> Result<crate::MutationReceipt> {
        self.mutate_as_with_optional_branch_receipt(
            Some(branch),
            query_source,
            query_name,
            params,
            actor_id,
            expected_head,
        )
        .await
    }

    /// Executes a mutation with an optional branch selection. An omitted branch
    /// inherits an unattached child's recorded target and otherwise selects main.
    /// A supplied branch, including main, must match a child's recorded target.
    pub async fn mutate_as_with_optional_branch_receipt(
        &self,
        branch: Option<&str>,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
        actor_id: Option<&str>,
        expected_head: Option<&str>,
    ) -> Result<crate::MutationReceipt> {
        let decl = omnigraph_compiler::find_named_query(query_source, query_name)
            .map_err(query_lookup_error)?;
        self.mutate_declaration(branch, &decl, query_source, params, actor_id, expected_head)
            .await
    }

    /// Executes a mutation given as a declaration, for a caller that builds one
    /// without GQ text. Every rule of
    /// [`Self::mutate_as_with_optional_branch_receipt`] holds: the declaration
    /// is checked against the schema of the branch it writes, on each attempt.
    /// The session's settings apply, since a declaration carries none.
    ///
    /// A declaration can hold what no GQ statement spells: the
    /// [`ExpectRows`] of a statement, and the edge statements `Link`, `Unlink`
    /// and `Relink`.
    ///
    /// # Errors
    ///
    /// A statement that addresses a number of rows its `expect` does not admit
    /// refuses the whole mutation with
    /// [`ManifestConflictDetails::RowExpectationFailed`], and an edge statement
    /// that matches more than one edge with
    /// [`ManifestConflictDetails::AmbiguousEdge`]. Both publish nothing.
    ///
    /// [`ManifestConflictDetails::RowExpectationFailed`]: crate::error::ManifestConflictDetails::RowExpectationFailed
    /// [`ManifestConflictDetails::AmbiguousEdge`]: crate::error::ManifestConflictDetails::AmbiguousEdge
    pub async fn mutate_declaration_as_with_receipt(
        &self,
        branch: Option<&str>,
        decl: &QueryDecl,
        params: &ParamMap,
        actor_id: Option<&str>,
        expected_head: Option<&str>,
    ) -> Result<crate::MutationReceipt> {
        self.mutate_declaration(branch, decl, "", params, actor_id, expected_head)
            .await
    }

    /// `source` is the text whose settings prefix applies.
    async fn mutate_declaration(
        &self,
        branch: Option<&str>,
        decl: &QueryDecl,
        source: &str,
        params: &ParamMap,
        actor_id: Option<&str>,
        expected_head: Option<&str>,
    ) -> Result<crate::MutationReceipt> {
        let (route, branch) = self
            .resolve_write_route(&decl.write_mode, branch, params, actor_id)
            .await?;
        let settings = self.effective(source)?;
        self.mutate_with_current_actor(
            &branch,
            decl,
            params,
            actor_id,
            expected_head,
            settings.stage_write_concurrency(),
            HistoryReleaseBytes(settings.history_release_bytes()),
            WriteBudget::from_settings(&settings),
            &route,
        )
        .await
    }

    /// [`Self::mutate_as_with_optional_branch_receipt`] for a request that
    /// names `base`, the branch its target starts from. A target that does
    /// not exist is created from `base`, and the mutation then runs on it; a
    /// target that exists is written as it is and `base` is not read. Beside
    /// the target `main`, `base` is ignored. Its name is checked in every case.
    ///
    /// With `expected_head`, a missing target is created only while the head
    /// of `base` is that commit, and the write then applies under the same
    /// precondition on the new branch.
    ///
    /// The create and the write are two steps. The create runs at most once,
    /// between two attempts, and a failure after it leaves the branch and
    /// reports the earlier publication.
    ///
    /// # Errors
    ///
    /// Refused before any effect: a read declaration, a declaration that does
    /// not publish to its branch, a `base` equal to a target other than `main`,
    /// and a caller without `branch_create` from `base` to that target, whether
    /// or not it exists. A missing target adds every refusal of
    /// [`Omnigraph::branch_create_from_as`], and with `expected_head`
    /// [`OmniError::PreconditionFailed`] naming `base`.
    pub async fn mutate_as_with_base_receipt(
        &self,
        branch: Option<&str>,
        base: &str,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
        actor_id: Option<&str>,
        expected_head: Option<&str>,
    ) -> Result<crate::MutationReceipt> {
        let decl = omnigraph_compiler::find_named_query(query_source, query_name)
            .map_err(query_lookup_error)?;
        let (route, branch) = self
            .resolve_write_route(&decl.write_mode, branch, params, actor_id)
            .await?;
        if !matches!(route, WriteRoute::Publish) {
            return Err(OmniError::manifest(
                "a base branch applies only to a mutation that publishes to its branch; \
                 remove the base, or the `as commit` or `as unattached branch` clause",
            ));
        }
        if decl.mutations.is_empty() {
            return Err(read_at_a_mutation_entry_point());
        }
        let base = Omnigraph::normalize_branch_name(base)?.unwrap_or_else(|| "main".to_string());
        let target = Omnigraph::normalize_branch_name(&branch)?;
        let settings = self.effective(query_source)?;
        let attempts = || {
            self.mutate_with_current_actor(
                &branch,
                &decl,
                params,
                actor_id,
                expected_head,
                settings.stage_write_concurrency(),
                HistoryReleaseBytes(settings.history_release_bytes()),
                WriteBudget::from_settings(&settings),
                &route,
            )
        };
        let Some(target) = target else {
            let mut receipt = attempts().await?;
            receipt.base_branch = Some(base);
            return Ok(receipt);
        };
        if base == target {
            return Err(own_base(&target));
        }
        self.enforce_branch_create_from(&base, &target, actor_id)?;
        let mut branch_created = false;
        let outcome = match attempts().await {
            Err(error) if missing_before_effect(&error, &target) => {
                let created = match expected_head {
                    Some(expected) => {
                        self.branch_create_from_expected_head_as(&base, expected, &target, actor_id)
                            .await
                    }
                    None => {
                        self.branch_create_from_as(
                            crate::db::ReadTarget::branch(&base),
                            &target,
                            actor_id,
                        )
                        .await
                    }
                };
                match created {
                    Ok(_) => {
                        branch_created = true;
                        fail(&MUTATION_POST_BRANCH_CREATE_PRE_STAGE)
                            .map_err(OmniError::after_earlier_publication)?;
                    }
                    Err(error) if lost_the_name_to_another_creator(&error, &target) => {}
                    Err(error) => return Err(error),
                }
                attempts().await.map_err(|error| {
                    if branch_created {
                        error.after_earlier_publication()
                    } else {
                        error
                    }
                })
            }
            outcome => outcome,
        };
        let mut receipt = outcome?;
        receipt.base_branch = Some(base);
        receipt.branch_created = branch_created;
        Ok(receipt)
    }

    /// The route of a declaration's write and the branch it addresses, after
    /// the engine-layer `change` gate on that branch; a child unattached
    /// write addresses its base's recorded target, a denial masked as not found.
    async fn resolve_write_route(
        &self,
        mode: &omnigraph_compiler::query::ast::MutationWriteMode,
        branch: Option<&str>,
        params: &ParamMap,
        actor_id: Option<&str>,
    ) -> Result<(WriteRoute, String)> {
        use omnigraph_compiler::query::ast::MutationWriteMode;
        let base = match mode {
            MutationWriteMode::Publish => {
                let branch = branch.unwrap_or("main");
                self.enforce_change(branch, actor_id)?;
                return Ok((WriteRoute::Publish, branch.to_string()));
            }
            MutationWriteMode::AsCommit => {
                let branch = branch.unwrap_or("main");
                self.enforce_change(branch, actor_id)?;
                return Ok((WriteRoute::AsCommit, branch.to_string()));
            }
            MutationWriteMode::Unattached { base: None } => {
                let branch = branch.unwrap_or("main");
                self.enforce_change(branch, actor_id)?;
                return Ok((WriteRoute::UnattachedRoot, branch.to_string()));
            }
            MutationWriteMode::Unattached { base: Some(base) } => base,
        };
        let base_id = unattached_base_id(base, params)?;
        let addressed = self.addressed_commit(&base_id).await?;
        let target = addressed.target_branch().unwrap_or("main").to_string();
        match self.enforce_change(&target, actor_id) {
            Err(OmniError::Policy(_)) if actor_id.is_some() => {
                return Err(crate::db::graph_coordinator::commit_not_found(
                    &crate::db::SnapshotId::new(base_id),
                ));
            }
            decision => decision?,
        }
        let candidate = match addressed {
            crate::db::omnigraph::AddressedCommit::Unattached(candidate) => candidate,
            crate::db::omnigraph::AddressedCommit::Proposal(_)
            | crate::db::omnigraph::AddressedCommit::Published(_) => {
                return Err(OmniError::manifest(format!(
                    "commit '{base_id}' is not an unattached snapshot"
                )));
            }
        };
        candidate.require_extendable()?;
        if let Some(branch) = branch {
            let requested =
                Omnigraph::normalize_branch_name(branch)?.unwrap_or_else(|| "main".to_string());
            if requested != target {
                return Err(OmniError::manifest(format!(
                    "branch '{requested}' is not the recorded target '{target}' of unattached \
                     branch '{base_id}'; name that branch or omit the branch"
                )));
            }
        }
        Ok((WriteRoute::UnattachedChild(candidate), target))
    }

    fn enforce_change(&self, branch: &str, actor_id: Option<&str>) -> Result<()> {
        self.enforce(
            omnigraph_policy::PolicyAction::Change,
            &omnigraph_policy::ResourceScope::Branch(branch.to_string()),
            actor_id,
        )
    }
}

impl Omnigraph {
    /// Authorize a direct mutation that names `base` before its explicit
    /// writer claim can displace another writer, under the rules of
    /// [`Session::mutate_as_with_base_receipt`], and name the branch to
    /// claim: `main`, where a new branch's row is published, when the
    /// mutation will create `branch`, and `branch` otherwise. A missing
    /// `branch` with a `base` that does not exist is refused here, before the
    /// claim. A refusal the create itself makes (a name it cannot take, a
    /// named head its base does not hold) follows the claim, as a load's does.
    pub async fn mutation_claim_branch<'a>(
        &self,
        branch: &'a str,
        base: &str,
        actor: Option<&str>,
    ) -> Result<&'a str> {
        self.enforce(
            omnigraph_policy::PolicyAction::Change,
            &omnigraph_policy::ResourceScope::Branch(branch.to_string()),
            actor,
        )?;
        if branch == "main" {
            return Ok(branch);
        }
        if base == branch {
            return Err(own_base(branch));
        }
        self.enforce_branch_create_from(base, branch, actor)?;
        let branches = self.branch_list().await.map_err(OmniError::before_effect)?;
        if branches.iter().any(|name| name == branch) {
            return Ok(branch);
        }
        if !branches.iter().any(|name| name == base) {
            return Err(OmniError::BranchNotFound {
                branch: base.to_string(),
            }
            .before_effect());
        }
        Ok("main")
    }

    /// End-of-query validation of a mutation: every staged table planned as an
    /// upsert and every deleted-from table as a removal, judged against the
    /// pinned base and, for `@card` (#298), the live branch; documents for the receipt.
    async fn validate_staged_mutation(
        &self,
        staging: &MutationStaging,
        txn: &crate::db::WriteTxn,
    ) -> Result<Vec<omnigraph_planner::Explain>> {
        use crate::validate::load::{JudgedSide, RepeatRule, Report, WriteJudge};
        use crate::validate::plan::{WriteTable, judgment_rank, plan_write};
        use omnigraph_compiler::ir::{DeltaClass, WriteKind};
        use omnigraph_planner::CommittedSide;

        // A mixed table stages a single whole-row upsert. Its strict inserts
        // must still be absent from the base, even if a later update replaced
        // every one of their pending rows. Pure inserts already get this
        // batched probe in the storage adapter.
        for (table, keys) in &staging.strict_keys {
            if staging.pending[table].mode == PendingMode::Upsert {
                let keys: Vec<String> = keys
                    .iter()
                    .filter(|id| !staging.removes(table, id))
                    .cloned()
                    .collect();
                if keys.is_empty() {
                    continue;
                }
                let path = &staging.paths[table];
                let pinned = self
                    .open_pinned_for_write(&path.full_path, &path.entry)
                    .await?;
                if let Some(id) = self
                    .storage()
                    .first_existing_id(&pinned, &keys, txn.catalog.system_columns)
                    .await?
                {
                    return Err(OmniError::key_conflict(table, id));
                }
            }
        }
        let mut tables: Vec<WriteTable> = staging
            .pending
            .iter()
            .filter(|(_, pending)| !pending.batches.is_empty())
            .map(|(table, pending)| {
                Ok(WriteTable {
                    table: table.clone(),
                    delta: DeltaClass::Upsert,
                    rows: pending.batches.iter().map(|b| b.num_rows() as u64).sum(),
                    deleted_ids: staging.vacated_ids(table, txn.catalog.system_columns)?,
                })
            })
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .chain(
                staging
                    .deleted_ids
                    .iter()
                    .filter(|(table, ids)| {
                        !ids.is_empty() && staging.pending_batches(table).is_empty()
                    })
                    .map(|(table, ids)| WriteTable {
                        table: table.clone(),
                        delta: DeltaClass::Removal,
                        rows: 0,
                        deleted_ids: ids.clone(),
                    }),
            )
            .collect();
        if tables.is_empty() {
            return Ok(Vec::new());
        }
        tables.sort_by(|a, b| judgment_rank(&a.table).cmp(&judgment_rank(&b.table)));
        // The base pins exact table versions, which this write's own opens
        // (`open_pinned_for_write`) already read through the shared session
        // and the held-handle cache keyed by that pin; validation reads the
        // same versions through them too, instead of a zero-capacity
        // statement session, on which each validation's open of a table
        // rereads its manifest and every index lookup rereads the manifest's
        // index section.
        let mut base = txn.base.clone();
        base.set_read_caches(crate::db::manifest::SnapshotReadCaches {
            session: self.read_caches().session.clone(),
            handles: self.read_caches().handles.clone(),
            table_wrapper: None,
        });
        let write_budget = staging.write_budget();
        let batches: Vec<Vec<RecordBatch>> = tables
            .iter()
            .map(|table| staging.pending_batches(&table.table).to_vec())
            .collect();
        let (judged, plans): (Vec<_>, Vec<_>) = plan_write(
            &base,
            &txn.catalog,
            WriteKind::Mutation,
            CommittedSide::Live,
            tables,
            write_budget.bytes(),
        )
        .await?
        .into_iter()
        .unzip();
        let judge = WriteJudge {
            tables: judged,
            committed: JudgedSide::Live {
                base,
                branch: txn.branch.clone(),
                caller_head: txn.caller_expected_graph_head.clone(),
            },
            write_budget,
            catalog: Arc::clone(&txn.catalog),
            report: Report::First,
            repeat: RepeatRule::for_write(WriteKind::Mutation),
        };
        let mut deleted = DeletedIdBudget::new(write_budget);
        let mut admit_removed = |id: &str| deleted.retain(id);
        let mut admit_retained = |_: &RecordBatch| Ok(());
        judge
            .judge_batches(
                self,
                batches,
                &mut crate::validate::load::LoadAdmission {
                    phase: None,
                    bytes: None,
                    reuse: None,
                    removed: &mut admit_removed,
                    retained: &mut admit_retained,
                },
            )
            .await?;
        Ok(plans)
    }

    async fn mutate_with_current_actor(
        &self,
        branch: &str,
        decl: &QueryDecl,
        params: &ParamMap,
        actor_id: Option<&str>,
        expected_head: Option<&str>,
        stage_write_concurrency: usize,
        history_release_bytes: HistoryReleaseBytes,
        write_budget: WriteBudget,
        route: &WriteRoute,
    ) -> Result<crate::MutationReceipt> {
        // Resolve request-scoped values such as now() once so a safe
        // pre-effect retry does not change the logical input.
        let resolved_params = enrich_mutation_params(params)?;
        let mut reprepares =
            crate::db::reprepare::PreEffectReprepares::begin(self, Some(branch), "mutation");
        loop {
            let first_attempt = reprepares.is_first();
            let result = crate::db::write_queue::preparing(self.mutate_one_attempt(
                branch,
                decl,
                &resolved_params,
                actor_id,
                expected_head,
                stage_write_concurrency,
                history_release_bytes,
                first_attempt,
                write_budget,
                route,
                reprepares.attempt(),
            ))
            .await;
            match result {
                Err(err) if reprepares.may_prepare_again(&err) => {
                    reprepares.prepare_again().await?;
                }
                result => return result,
            }
        }
    }

    async fn mutate_one_attempt(
        &self,
        branch: &str,
        decl: &QueryDecl,
        params: &ParamMap,
        actor_id: Option<&str>,
        expected_head: Option<&str>,
        stage_write_concurrency: usize,
        history_release_bytes: HistoryReleaseBytes,
        first_attempt: bool,
        write_budget: WriteBudget,
        route: &WriteRoute,
        attempt: &mut crate::db::reprepare::WriteAttempt,
    ) -> Result<crate::MutationReceipt> {
        let requested = Self::normalize_branch_name(branch)?;
        let addressed = requested.as_deref().unwrap_or("main").to_string();
        // Capture one branch-wide write authority: native branch identity,
        // exact optional graph head, accepted schema identity/catalog, and the
        // base table snapshot. Execution, validation, staging, and publication
        // all use this immutable attempt. `commit_all` revalidates the complete
        // token under the root-shared schema → branch → sorted-table gates
        // before its first detached commit.
        let opened = match route {
            WriteRoute::UnattachedChild(base) => {
                self.open_write_txn_on_unattached(requested.as_deref(), base)
                    .await
            }
            WriteRoute::Publish | WriteRoute::AsCommit | WriteRoute::UnattachedRoot => {
                self.open_write_txn(requested.as_deref()).await
            }
        };
        let mut txn = opened.map_err(|error| {
            if first_attempt {
                error.before_effect()
            } else {
                error.without_pre_effect_evidence()
            }
        })?;
        // Caller CAS gate against the pinned view this attempt executes with —
        // a separate head lookup would reopen the race. Re-checked per
        // reprepare; not `ReadSetChanged`, so the retry loop never replays it.
        if let Some(expected) = expected_head {
            let actual = txn.effective_graph_head.as_deref();
            if actual != Some(expected) {
                return Err(OmniError::precondition_failed(
                    requested.as_deref().unwrap_or("main"),
                    expected,
                    actual.map(str::to_string),
                ));
            }
            txn.caller_expected_graph_head = Some(expected.to_string());
        }
        let mut resolved_params = params.clone();

        // Per-query staging accumulator. Inserts and updates push batches into
        // `pending`; deletes push predicates into `delete_predicates`. At the
        // boundary, `stage_all` prepares one exact transaction per touched table
        // and `commit_all` commits each as a detached version of its pinned
        // base (ADR 0067). The publisher then makes the complete result
        // graph-visible in one manifest CAS. Branch is threaded explicitly — no
        // coordinator swap.
        let mut staging = MutationStaging::new(write_budget);

        // Lower + validate up front so the touched-dataset set is known before
        // execution. A lowering/validation error returns exactly as it did
        // when this happened inside execute_named_mutation.
        // Sparse upserts, updates and deletes depend on the captured rows.
        // Only pure creates and replacements can cross an identity change. A query that no longer
        // lowers is judged as one that selects rows, so a schema changed under
        // a later attempt is reported as that change.
        let lowered = lower_declared_mutation(&txn.catalog, decl);
        let selects_rows = lowered.as_ref().map_or(true, |ir| {
            !ir.ops.iter().all(|statement| {
                matches!(
                    statement.op,
                    MutationOpIR::Insert {
                        mode: InsertMode::Insert | InsertMode::Replace,
                        ..
                    }
                )
            })
        });
        attempt.admit(&txn, selects_rows)?;
        let ir = lowered?;
        fill_declared_params(&mut resolved_params, &ir.params)?;
        validate_params(&resolved_params, &ir.params)?;

        let exec_result = self
            .execute_named_mutation(&ir, &resolved_params, &mut staging, &txn)
            .await;

        match exec_result {
            Err(e) => Err(e),
            Ok(total) if staging.is_empty() => {
                if !self.unpublished_view_is_current(&txn).await? {
                    return Err(OmniError::manifest_read_set_changed(
                        format!("manifest_version:{addressed}"),
                        Some(txn.manifest_probe.captured().version.to_string()),
                        None,
                    ));
                }
                if txn.caller_expected_graph_head.is_some() {
                    fail(&MUTATION_POST_NO_EFFECT_PRE_GATE)?;
                    // A no-op has no table transaction, so it never reaches
                    // `commit_all`. It still needs a linearization point for
                    // the caller's CAS promise: under the same schema -> branch
                    // ordering as effectful writes (shared permit — this pass
                    // only reads the accepted view), revalidate the complete
                    // authority and map a moved caller head to terminal 412.
                    let _gates = match attempt.admitted_gates()? {
                        Some(held) => held,
                        None => {
                            self.write_queue()
                                .acquire_branch_write_gates(requested.as_deref())
                                .await?
                        }
                    };
                    self.revalidate_write_txn(&txn).await?;
                }
                Ok(crate::MutationReceipt {
                    result: total,
                    commit: None,
                    branch: addressed,
                    plans: Vec::new(),
                    base_branch: None,
                    branch_created: false,
                })
            }
            Ok(total) => {
                fail(&MUTATION_POST_EXECUTE_PRE_VALIDATE)?;
                let mut committed = self
                    .commit_staged_mutation(
                        staging,
                        &txn,
                        actor_id,
                        stage_write_concurrency,
                        history_release_bytes,
                        attempt,
                    )
                    .await?;
                let plans = std::mem::take(&mut committed.plans);
                let publication = route.publication(&txn).map_err(OmniError::unpublished)?;
                let commit = self
                    .publish_committed_mutation(committed, &txn, actor_id, publication)
                    .await?;
                Ok(crate::MutationReceipt {
                    result: total,
                    commit: Some(commit),
                    branch: addressed,
                    plans,
                    base_branch: None,
                    branch_created: false,
                })
            }
        }
    }

    /// The first half of the Mutation protocol's tail, shared by `.gq`
    /// mutations and Blob cell writes: validate the staged change set, stage
    /// every touched table, and commit each effect detached. Nothing is
    /// graph-visible yet; the held gates and the lineage intent travel to
    /// [`Self::publish_committed_mutation`].
    pub(super) async fn commit_staged_mutation(
        &self,
        staging: MutationStaging,
        txn: &crate::db::WriteTxn,
        actor_id: Option<&str>,
        stage_write_concurrency: usize,
        history_release_bytes: HistoryReleaseBytes,
        attempt: &mut crate::db::reprepare::WriteAttempt,
    ) -> Result<CommittedStagedMutation> {
        let requested = txn.branch.as_deref();
        let plans = self.validate_staged_mutation(&staging, txn).await?;
        // From the first staged file to the publisher call, every durable
        // effect is a fresh file or a detached version no manifest names: a
        // failure here is definite (`Unpublished`), whatever its cause, and a
        // server must not treat it as an outcome it cannot establish.
        let (staged, early) = futures::join!(
            staging.stage_all_with_concurrency(self, stage_write_concurrency),
            self.early_revalidation(txn),
        );
        let staged = staged.map_err(OmniError::unpublished)?;
        fail(&MUTATION_POST_STAGE_PRE_EFFECT_GATE).map_err(OmniError::unpublished)?;
        let lineage_intent = self
            .new_lineage_intent_for_branch(requested, actor_id, history_release_bytes)
            .await
            .map_err(OmniError::unpublished)?;
        let committed = staged
            .commit_all(self, requested, txn, early, attempt)
            .await
            .map_err(OmniError::unpublished)?;
        Ok(CommittedStagedMutation {
            committed,
            lineage_intent,
            plans,
        })
    }

    /// Finish the Mutation protocol's tail through the selected publication
    /// mode. This is the protocol's one publisher call.
    pub(super) async fn publish_committed_mutation(
        &self,
        committed: CommittedStagedMutation,
        txn: &crate::db::WriteTxn,
        actor_id: Option<&str>,
        publication: crate::db::omnigraph::Publication,
    ) -> Result<crate::db::GraphCommit> {
        let CommittedStagedMutation {
            committed:
                super::staging::CommittedMutation {
                    updates,
                    expected_versions,
                    detached: _,
                    gates: _held_gates,
                    carried_txn,
                },
            lineage_intent,
            plans: _,
        } = committed;
        // A write carried over row-preserving publications publishes on the
        // head it was re-anchored on.
        let txn = carried_txn.as_ref().unwrap_or(txn);
        // `_held_gates` holds the shared schema permit, branch effect gate,
        // and sorted table gates acquired by `commit_all`. They remain held
        // through manifest publication, covering the complete same-process
        // effect lifetime. They are a local serialization aid; the exact
        // publisher precondition remains the correctness authority.
        //
        // Failpoint for the detached-effects → publisher boundary: every
        // table effect is committed detached but nothing is graph-visible. A
        // failure here leaves the graph unchanged and the detached versions as
        // reclaimable garbage. See
        // `tests/failpoints.rs::finalize_publisher_residual_does_not_drift_untouched_tables`.
        fail(&MUTATION_POST_FINALIZE_PRE_PUBLISHER).map_err(OmniError::unpublished)?;
        // ADR 0067: every effect is a detached commit of its pinned base, so a
        // publish failure leaves the graph unchanged; the error is returned as
        // is (a moved head is `ReadSetChanged`). The publisher alone decides
        // between a definite loss and an outcome it could not read back.
        self.commit_updates_on_branch_with_expected(
            txn.branch.as_deref(),
            &updates,
            &expected_versions,
            actor_id,
            txn,
            lineage_intent,
            publication,
        )
        .await
    }

    async fn execute_named_mutation(
        &self,
        ir: &MutationIR,
        params: &ParamMap,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
    ) -> Result<MutationResult> {
        let mut total = MutationResult::default();
        // The node tables exactly one statement of this mutation writes. Only
        // there may an `update` or `upsert` stage a column patch. Its batch omits
        // the unassigned Blob and vector columns, so no other write to the
        // table can join it in the one keyed write the table stages.
        let mut writes_per_node_type: HashMap<&str, usize> = HashMap::new();
        for Statement { op, .. } in &ir.ops {
            if let MutationOpIR::Insert {
                target: MutationTarget::Node { type_name },
                ..
            }
            | MutationOpIR::Update {
                target: MutationTarget::Node { type_name },
                ..
            }
            | MutationOpIR::Delete {
                target: MutationTarget::Node { type_name },
                ..
            } = op
            {
                *writes_per_node_type.entry(type_name.as_str()).or_default() += 1;
            }
        }
        for (index, Statement { op, expect }) in ir.ops.iter().enumerate() {
            let StatementEffect { selected, result } = match op {
                MutationOpIR::Insert {
                    mode,
                    target,
                    assignments,
                } => {
                    let sole_node_write = matches!(target,
                        MutationTarget::Node { type_name }
                            if writes_per_node_type.get(type_name.as_str()) == Some(&1));
                    let result = Box::pin(self.execute_insert(
                        *mode,
                        target,
                        assignments,
                        params,
                        staging,
                        txn,
                        sole_node_write,
                    ))
                    .await?;
                    StatementEffect {
                        selected: 1,
                        result,
                    }
                }
                MutationOpIR::Update {
                    target,
                    assignments,
                    predicate,
                } => {
                    let sole_write = matches!(
                        target,
                        MutationTarget::Node { type_name }
                            if writes_per_node_type.get(type_name.as_str()) == Some(&1)
                    );
                    // A mutation that writes no other table: only there is
                    // the update's own write budget not shared, so only there
                    // may a cheaper row rewrite carry payload a patch would not.
                    let only_write = ir.ops.len() == 1;
                    let result = self
                        .execute_update(
                            target,
                            assignments,
                            predicate,
                            params,
                            staging,
                            txn,
                            sole_write,
                            only_write,
                        )
                        .await?;
                    StatementEffect {
                        selected: result.affected_nodes as u64,
                        result,
                    }
                }
                MutationOpIR::Delete { target, predicate } => {
                    self.execute_delete(target, predicate, params, staging, txn)
                        .await?
                }
                MutationOpIR::Link {
                    type_name,
                    from,
                    to,
                    key,
                    on_create,
                } => {
                    let edge = EdgeStatement::new(txn, type_name, key, params)?
                        .between(Some(from), Some(to))?;
                    Box::pin(self.execute_link(&edge, key, on_create, staging)).await?
                }
                MutationOpIR::Unlink {
                    type_name,
                    from,
                    to,
                    key,
                } => {
                    let edge = EdgeStatement::new(txn, type_name, key, params)?
                        .between(Some(from), Some(to))?;
                    Box::pin(self.execute_unlink(&edge, staging)).await?
                }
                MutationOpIR::Relink {
                    type_name,
                    end,
                    anchor,
                    was,
                    now,
                    key,
                } => {
                    let edge = EdgeStatement::new(txn, type_name, key, params)?;
                    let now = edge.node_id(now)?;
                    let edge = match end {
                        EdgeEnd::From => edge.between(was.as_ref(), Some(anchor)),
                        EdgeEnd::To => edge.between(Some(anchor), was.as_ref()),
                    }?;
                    Box::pin(self.execute_relink(&edge, *end, now, staging)).await?
                }
            };
            if !expect.admits(selected) {
                return Err(OmniError::row_expectation_failed(
                    &ir.name, index, *expect, selected,
                ));
            }
            total.affected_nodes += result.affected_nodes;
            total.affected_edges += result.affected_edges;
        }
        Ok(total)
    }

    pub(super) async fn execute_insert(
        &self,
        mode: InsertMode,
        target: &MutationTarget,
        assignments: &[IRAssignment],
        params: &ParamMap,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
        sole_node_write: bool,
    ) -> Result<MutationResult> {
        let catalog = &txn.catalog;
        let verb = mode.as_str();
        let (table_key, schema, resolved, blob_props, id, keyed, result) = match target {
            MutationTarget::Node { type_name } => {
                let node_type = catalog.node_types.get(type_name).ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "checked mutation node type '{type_name}' is missing from catalog"
                    ))
                })?;
                let schema = node_type.arrow_schema.clone();
                let resolved = resolve_assignments(type_name, &schema, assignments, params)?;
                let blob_props = node_type.blob_properties.clone();
                let id = if node_type.key.is_some() {
                    node_key_id(node_type, &resolved, verb)?
                } else {
                    crate::dst_ids::new_ulid().to_string()
                };

                (
                    format!("node:{type_name}"),
                    schema,
                    resolved,
                    blob_props,
                    id,
                    node_type.key.is_some(),
                    MutationResult {
                        affected_nodes: 1,
                        affected_edges: 0,
                    },
                )
            }
            MutationTarget::Edge { type_name } => {
                let edge_type = catalog.edge_types.get(type_name).ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "checked mutation edge type '{type_name}' is missing from catalog"
                    ))
                })?;
                let schema = edge_type.arrow_schema.clone();
                let resolved = resolve_assignments(type_name, &schema, assignments, params)?;
                let blob_props = edge_type.blob_properties.clone();
                let id = if let Some(key_columns) = edge_type.key.as_ref() {
                    let system_columns = catalog.system_columns;
                    let mut typed_keys = Vec::with_capacity(key_columns.len());
                    for key_col in key_columns {
                        let (assignment, is_endpoint) = match key_col.as_str() {
                            column if column == system_columns.src => ("from", true),
                            column if column == system_columns.dst => ("to", true),
                            other => (other, false),
                        };
                        let key_literal = resolved.get(assignment).ok_or_else(|| {
                            if is_endpoint {
                                OmniError::manifest(format!(
                                    "missing required edge endpoint '{}'",
                                    assignment
                                ))
                            } else {
                                OmniError::manifest(format!(
                                    "{verb} missing @key property '{}'",
                                    assignment
                                ))
                            }
                        })?;
                        let key_field = schema.field_with_name(key_col).map_err(|_| {
                            OmniError::manifest_internal(format!(
                                "@key property '{}' is missing from edge {} Arrow schema",
                                key_col, edge_type.name
                            ))
                        })?;
                        typed_keys.push(literal_to_typed_array(
                            key_literal,
                            key_field.data_type(),
                            1,
                        )?);
                    }
                    crate::loader::canonical_key_id(&typed_keys, 0)?.ok_or_else(|| {
                        OmniError::manifest(format!(
                            "{verb} @key properties ({}) cannot contain null",
                            key_columns.join(", ")
                        ))
                    })?
                } else {
                    crate::dst_ids::new_ulid().to_string()
                };

                (
                    format!("edge:{type_name}"),
                    schema,
                    resolved,
                    blob_props,
                    id,
                    edge_type.key.is_some(),
                    MutationResult {
                        affected_nodes: 0,
                        affected_edges: 1,
                    },
                )
            }
        };
        let system = catalog.system_columns;
        let pending = match mode {
            InsertMode::Insert => PendingMode::StrictInsert,
            InsertMode::Upsert | InsertMode::Replace => PendingMode::Upsert,
        };
        record_mutation_table_open();
        staging.register_table(self, txn, &table_key)?;
        if keyed && mode == InsertMode::Insert {
            claim_strict_key(staging, &table_key, &id, system)?;
        }

        // A single statement against a matched node can use exactly the
        // column patch a targeted update uses. In particular a narrow write
        // need never fetch a carried Blob or rewrite a stored reference.
        if mode == InsertMode::Upsert
            && sole_node_write
            && let MutationTarget::Node { type_name } = target
            && let Some(plan) = column_patch_plan(
                &catalog.node_types[type_name],
                &schema,
                &resolved,
                system.id,
                false,
            )?
        {
            let path = &staging.paths[&table_key];
            let pinned = self
                .open_pinned_for_write(&path.full_path, &path.entry)
                .await?;
            let budget = PendingScanBudget::new(
                &table_key,
                staging.pending_resource_usage(&table_key)?,
                staging.write_budget(),
            );
            let matches = self
                .storage()
                .scan_update_matches(
                    &pinned,
                    &plan.request,
                    id_in_list_expr(std::slice::from_ref(&id), system.id),
                    budget,
                )
                .await?;
            if matches.batches.iter().any(|b| b.num_rows() != 0) {
                let patch = matches.mode == crate::table_store::UpdateWriteMode::ColumnPatch;
                let carried = if patch { &plan.carried } else { &schema };
                let matched = concat_match_batches_to_schema(
                    carried,
                    rebind_by_name(carried, matches.batches)?,
                )?;
                let updated = apply_assignments(
                    carried,
                    &matched,
                    &resolved,
                    &blob_props,
                    staging.write_budget(),
                )?;
                if patch {
                    staging.append_column_patch(&table_key, updated, plan.patch_columns)?;
                } else {
                    staging.upsert_statement_batch(&table_key, schema, pending, updated, system)?;
                }
                return Ok(result);
            }
            // A miss needs an ordinary complete insert, including required
            // checks. It never takes a second probe to resolve omissions.
            let batch = build_insert_batch(
                &schema,
                &id,
                &resolved,
                &blob_props,
                system,
                staging.write_budget(),
            )?;
            staging.upsert_statement_batch(&table_key, schema, pending, batch, system)?;
            return Ok(result);
        }

        let batch = if mode == InsertMode::Upsert {
            let supplied = schema
                .fields()
                .iter()
                .map(|field| {
                    let name = field.name();
                    let provided = name == system.id
                        || (matches!(target, MutationTarget::Edge { .. })
                            && (name == system.src || name == system.dst))
                        || resolved.contains_key(name);
                    BooleanArray::from(vec![provided])
                })
                .collect::<Vec<_>>();
            let fields = schema
                .fields()
                .iter()
                .zip(&supplied)
                .map(|(field, mask)| {
                    if mask.value(0) || field.is_nullable() {
                        field.clone()
                    } else {
                        Arc::new(field.as_ref().clone().with_nullable(true))
                    }
                })
                .collect::<Vec<_>>();
            let input = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
            let batch = build_insert_batch(
                &input,
                &id,
                &resolved,
                &blob_props,
                system,
                staging.write_budget(),
            )?;
            let filled = if supplied.iter().all(|mask| mask.value(0)) {
                batch
            } else if let Some(row) =
                super::upsert::pending_row(staging.pending_batches(&table_key), system.id, &id)?
            {
                super::upsert::overlay(batch, &supplied, system.id, &[row])?
            } else if staging.removes(&table_key, &id) {
                batch
            } else {
                let budget = PendingScanBudget::new(
                    &table_key,
                    staging.pending_resource_usage(&table_key)?,
                    staging.write_budget(),
                );
                super::upsert::fill_rows(self, txn, &table_key, batch, &supplied, budget).await?
            };
            for (field, column) in schema.fields().iter().zip(filled.columns()) {
                if !field.is_nullable() && column.null_count() != 0 {
                    return Err(OmniError::manifest(format!(
                        "missing required property '{}' on new {table_key}",
                        field.name()
                    )));
                }
            }
            RecordBatch::try_new(schema.clone(), filled.columns().to_vec())
                .map_err(OmniError::arrow_internal)?
        } else {
            build_insert_batch(
                &schema,
                &id,
                &resolved,
                &blob_props,
                system,
                staging.write_budget(),
            )?
        };
        staging.upsert_statement_batch(&table_key, schema, pending, batch, system)?;
        if matches!(target, MutationTarget::Edge { .. }) {
            self.invalidate_graph_index_for([table_key.as_str()]).await;
        }
        Ok(result)
    }

    async fn execute_update(
        &self,
        target: &MutationTarget,
        assignments: &[IRAssignment],
        predicate: &IRExpr,
        params: &ParamMap,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
        sole_write: bool,
        only_write: bool,
    ) -> Result<MutationResult> {
        let catalog = &txn.catalog;
        let type_name = match target {
            MutationTarget::Node { type_name } => type_name,
            MutationTarget::Edge { type_name } => {
                return Err(OmniError::manifest(format!(
                    "update is only supported for node types, not '{}'",
                    type_name
                )));
            }
        };
        let node_type = catalog.node_types.get(type_name).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "checked mutation node type '{type_name}' is missing from catalog"
            ))
        })?;

        // Reject updates to every @key component — physical identity is the
        // canonical typed tuple, so changing even a non-leading component
        // without changing `id` would make the row unreachable by its key.
        if let Some(key_properties) = node_type.key.as_ref() {
            if let Some(key_prop) = key_properties
                .iter()
                .find(|key_prop| assignments.iter().any(|a| a.property == key_prop.as_str()))
            {
                return Err(OmniError::manifest(format!(
                    "cannot update @key property '{}' — delete and re-insert instead",
                    key_prop
                )));
            }
        }

        let schema = node_type.arrow_schema.clone();
        let pred_expr = mutation_predicate_expr(predicate, params, &schema)?;
        // Resolved before the table is opened, so a null on a non-nullable
        // property is refused even when the predicate matches no row.
        let resolved = resolve_assignments(type_name, &schema, assignments, params)?;
        let blob_props = node_type.blob_properties.clone();
        preflight_blob_assignments(&resolved, &blob_props, 1, staging.write_budget())?;
        // Catalog order is kept: `concat_match_batches_to_schema` binds by position.
        let assigned_blobs = schema
            .fields()
            .iter()
            .filter(|field| {
                blob_props.contains(field.name()) && resolved.contains_key(field.name())
            })
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        let scan_schema: SchemaRef = if assigned_blobs.is_empty() {
            schema.clone()
        } else {
            let indices = schema
                .fields()
                .iter()
                .enumerate()
                .filter(|(_, field)| !assigned_blobs.contains(&field.name().as_str()))
                .map(|(index, _)| index)
                .collect::<Vec<_>>();
            Arc::new(
                schema
                    .project(&indices)
                    .map_err(OmniError::arrow_internal)?,
            )
        };

        let table_key = format!("node:{}", type_name);
        let ds = open_table_for_mutation(self, staging, &table_key, txn).await?;
        // As for a delete: a `<key> = v` conjunct also selects the derived
        // `id = v`, so with an id BTREE the match scan narrows through the
        // index instead of reading the key column of every fragment.
        let pred_expr = match key_id_conjunct(self, &ds, type_name, predicate, params, txn).await? {
            Some(id_conjunct) => pred_expr.and(id_conjunct),
            None => pred_expr,
        };

        if let Some(plan) = sole_write
            .then(|| {
                column_patch_plan(
                    node_type,
                    &schema,
                    &resolved,
                    catalog.system_columns.id,
                    only_write,
                )
            })
            .transpose()?
            .flatten()
        {
            if !staging.pending_batches(&table_key).is_empty() {
                return Err(OmniError::manifest_internal(format!(
                    "the sole update of '{table_key}' found pending rows"
                )));
            }
            let budget = PendingScanBudget::new(
                &table_key,
                staging.pending_resource_usage(&table_key)?,
                staging.write_budget(),
            );
            // Boxed: the scan's state would otherwise widen every mutation
            // future that holds an update.
            let matches =
                Box::pin(
                    self.storage()
                        .scan_update_matches(&ds, &plan.request, pred_expr, budget),
                )
                .await?;
            let affected_count = matches.batches.iter().map(RecordBatch::num_rows).sum();
            tracing::debug!(
                table = %table_key,
                mode = ?matches.mode,
                cost = ?matches.cost,
                patch_bytes = matches.cost.patch_bytes() as u64,
                rows_bytes = matches.cost.rows_bytes() as u64,
                "update write mode"
            );
            if affected_count == 0 {
                return Ok(MutationResult {
                    affected_nodes: 0,
                    affected_edges: 0,
                });
            }
            // The patch: the carried columns of `batches` (whole rows hold
            // them too) with the assigned values.
            let stage_patch =
                |staging: &mut MutationStaging, batches: Vec<RecordBatch>| -> Result<()> {
                    let matched = concat_match_batches_to_schema(
                        &plan.carried,
                        rebind_by_name(&plan.carried, batches)?,
                    )?;
                    let updated = apply_assignments(
                        &plan.carried,
                        &matched,
                        &resolved,
                        &blob_props,
                        staging.write_budget(),
                    )?;
                    staging.append_column_patch(&table_key, updated, plan.patch_columns.clone())
                };
            match matches.mode {
                crate::table_store::UpdateWriteMode::ColumnPatch => {
                    stage_patch(staging, matches.batches)?;
                }
                crate::table_store::UpdateWriteMode::Rows => {
                    let matched = concat_match_batches_to_schema(
                        &schema,
                        rebind_by_name(&schema, matches.batches)?,
                    )?;
                    let updated = apply_assignments(
                        &schema,
                        &matched,
                        &resolved,
                        &blob_props,
                        staging.write_budget(),
                    )?;
                    let updated_schema = updated.schema();
                    // A refused row rewrite takes the patch, so admission
                    // never depends on the mode (`append_batch` refuses before
                    // it stages anything). This is the one decision over the
                    // final batch, assignments applied: the scan's descriptor
                    // check and trial account only stop early, to skip payload
                    // reads and to bound the rows held while they are built,
                    // and both start from this staging's usage
                    // (`pending_resource_usage`) and charge the same
                    // `write_batch_bytes`. `UpdateRowsOverBudget` in the DST
                    // storage-cost golden pins this path's cost.
                    match staging.upsert_statement_batch(
                        &table_key,
                        updated_schema,
                        PendingMode::Upsert,
                        updated,
                        catalog.system_columns,
                    ) {
                        Err(OmniError::ResourceLimitExceeded { .. }) => {
                            stage_patch(staging, vec![matched])?;
                        }
                        result => result?,
                    }
                }
            }
            return Ok(MutationResult {
                affected_nodes: affected_count,
                affected_edges: 0,
            });
        }

        // Scan committed via Lance + apply the same predicate to pending
        // batches via DataFusion `MemTable` (read-your-writes for prior ops in
        // this query). The pending side may include rows from earlier
        // `insert` / `update` ops on the same table.
        let scan_budget = PendingScanBudget::new(
            &table_key,
            staging.pending_resource_usage(&table_key)?,
            staging.write_budget(),
        );
        let pending_batches = staging.pending_batches(&table_key);
        let pending_schema = staging.pending_schema(&table_key);
        // Use merge semantics on the union: a committed row whose `id`
        // also appears in pending has been logically updated by an
        // earlier op in this query and is shadowed from the scan,
        // otherwise the predicate runs against stale committed values
        // and a chained `update where <pred>` can match a row whose
        // pending value no longer satisfies <pred>.
        // A blob-v2 scan normally yields physical descriptor structs, which
        // cannot be fed back to the full-schema merge writer. Select matched
        // committed row ids without projecting blobs, then take and rebuild
        // only those payloads into the logical blob schema before unioning
        // pending rows. This keeps correctness independent of whether an id
        // index happens to steer Lance onto its legacy partial-column plan.
        let batches = if blob_props.is_empty() {
            self.storage()
                .scan_with_pending(
                    &ds,
                    pending_batches,
                    pending_schema,
                    None,
                    Some(pred_expr),
                    Some(catalog.system_columns.id),
                    scan_budget,
                )
                .await?
        } else {
            self.storage()
                .scan_with_pending_materialized_blobs(
                    &ds,
                    pending_batches,
                    pending_schema,
                    Some(pred_expr),
                    Some(catalog.system_columns.id),
                    crate::storage_layer::PendingProjection::ReplaceBlobs(&assigned_blobs),
                    scan_budget,
                )
                .await?
        };

        if batches.is_empty() || batches.iter().all(|b| b.num_rows() == 0) {
            return Ok(MutationResult {
                affected_nodes: 0,
                affected_edges: 0,
            });
        }

        let matched = concat_match_batches_to_schema(&scan_schema, batches)?;

        let affected_count = matched.num_rows();

        let updated = apply_assignments(
            &schema,
            &matched,
            &resolved,
            &blob_props,
            staging.write_budget(),
        )?;
        // Validation (value/enum/unique) runs end-of-query via the evaluator.

        // Accumulate the updated batch into the Merge-mode pending stream,
        // replacing the pending version of every id it rewrites, so the next
        // statement's scan sees one version per entity (issue #925).
        let updated_schema = updated.schema();
        staging.upsert_statement_batch(
            &table_key,
            updated_schema,
            PendingMode::Upsert,
            updated,
            catalog.system_columns,
        )?;

        Ok(MutationResult {
            affected_nodes: affected_count,
            affected_edges: 0,
        })
    }

    async fn execute_delete(
        &self,
        target: &MutationTarget,
        predicate: &IRExpr,
        params: &ParamMap,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
    ) -> Result<StatementEffect> {
        match target {
            MutationTarget::Node { type_name } => {
                self.execute_delete_node(type_name, predicate, params, staging, txn)
                    .await
            }
            MutationTarget::Edge { type_name } => {
                self.execute_delete_edge(type_name, predicate, params, staging, txn)
                    .await
            }
        }
    }

    async fn execute_delete_node(
        &self,
        type_name: &str,
        predicate: &IRExpr,
        params: &ParamMap,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
    ) -> Result<StatementEffect> {
        let node_type = txn.catalog.node_types.get(type_name).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "checked mutation node type '{type_name}' is missing from catalog"
            ))
        })?;
        let pred_expr = mutation_predicate_expr(predicate, params, &node_type.arrow_schema)?;

        let table_key = format!("node:{}", type_name);
        let ds = open_table_for_mutation(self, staging, &table_key, txn).await?;

        // A `<key> = v` conjunct on a single String key also selects the
        // derived `id = v`, so with an id BTREE the scan narrows through
        // the index instead of reading the key column of every fragment.
        // The recorded predicate stays the written one.
        let scan_predicate =
            match key_id_conjunct(self, &ds, type_name, predicate, params, txn).await? {
                Some(id_conjunct) => pred_expr.clone().and(id_conjunct),
                None => pred_expr.clone(),
            };
        // A row an earlier delete statement on this table already matched is
        // skipped by its recorded row address, so it is counted once.
        let mut deleted_ids = Vec::new();
        let mut deleted_addrs = RowAddrTreeMap::new();
        let selected = scan_deleted_ids(
            self,
            &ds,
            txn.catalog.system_columns.id,
            DeletedRowsRead::filtered(scan_predicate),
            recorded_row_addrs(&staging.deleted_row_addrs, &table_key, ds.version())?,
            &mut staging.deleted_id_budget,
            &mut deleted_ids,
            &mut deleted_addrs,
        )
        .await?;

        if deleted_ids.is_empty() {
            return Ok(StatementEffect {
                selected,
                result: MutationResult::default(),
            });
        }

        let affected_nodes = deleted_ids.len();

        fail(&MUTATION_DELETE_NODE_PRE_PRIMARY_DELETE)?;
        staging.record_delete(&table_key, pred_expr.clone());
        staging.record_deleted_row_addrs(&table_key, ds.version(), deleted_addrs)?;

        let mut affected_edges = 0usize;
        let mut cascaded_edge_tables: Vec<String> = Vec::new();

        let edge_info: Vec<(String, String, String)> = txn
            .catalog
            .edge_types
            .iter()
            .map(|(name, et)| (name.clone(), et.from_type.clone(), et.to_type.clone()))
            .collect();

        for (edge_name, from_type, to_type) in &edge_info {
            let mut endpoints = Vec::new();
            if from_type == type_name {
                endpoints.push(txn.catalog.system_columns.src);
            }
            if to_type == type_name {
                endpoints.push(txn.catalog.system_columns.dst);
            }
            if endpoints.is_empty() {
                continue;
            }
            let probed = |column: &str| -> &[String] {
                if endpoints.contains(&column) {
                    &deleted_ids
                } else {
                    &[]
                }
            };

            let edge_table_key = format!("edge:{}", edge_name);
            let edge_ds = open_table_for_mutation(self, staging, &edge_table_key, txn).await?;

            // `affected_edges` counts the committed edges the cascade removes;
            // the staged delete removes them at end-of-query. Exact under D₂
            // (no staged inserts can add matches mid-query). The removed node
            // ids are read through `RemovalEdgeReads`: pushed in bounded
            // chunks where an index answers them, matched in memory on the
            // fragments it leaves uncovered, never one filter over every id
            // copied per fragment (#1442). An edge that two reads find, or
            // that an earlier delete statement on this table (a prior cascade
            // or an explicit `delete <Edge>`) already scheduled, is skipped by
            // its row address, so it is counted once. Scan (not count) the
            // removed edge ids so validation recounts the OTHER endpoint's
            // @card after the cascade; `len()` is the affected count.
            let mut matched_ids = Vec::new();
            let mut matched_addrs = RowAddrTreeMap::new();
            let (src, dst) = (
                txn.catalog.system_columns.src,
                txn.catalog.system_columns.dst,
            );
            let reads = crate::validate::RemovalEdgeReads::plan(
                edge_ds.dataset(),
                (src, probed(src)),
                (dst, probed(dst)),
            )
            .await?;
            let scheduled = recorded_row_addrs(
                &staging.deleted_row_addrs,
                &edge_table_key,
                edge_ds.version(),
            )?;
            for filter in reads.probe_filters() {
                scan_deleted_ids(
                    self,
                    &edge_ds,
                    txn.catalog.system_columns.id,
                    DeletedRowsRead {
                        filter: Some(filter),
                        fragments: reads.probe_fragments(),
                        matcher: None,
                    },
                    scheduled,
                    &mut staging.deleted_id_budget,
                    &mut matched_ids,
                    &mut matched_addrs,
                )
                .await?;
            }
            if let Some((fragments, matcher)) = reads.matched() {
                scan_deleted_ids(
                    self,
                    &edge_ds,
                    txn.catalog.system_columns.id,
                    DeletedRowsRead {
                        filter: None,
                        fragments: Some(fragments),
                        matcher: Some(&matcher),
                    },
                    scheduled,
                    &mut staging.deleted_id_budget,
                    &mut matched_ids,
                    &mut matched_addrs,
                )
                .await?;
            }
            let matched = matched_ids.len();
            affected_edges += matched;

            if matched > 0 {
                // The staged delete removes exactly the recorded addresses;
                // the predicate is the transaction's recorded text.
                let cascade_filter = endpoints
                    .iter()
                    .map(|column| id_in_list_expr(&deleted_ids, column))
                    .reduce(Expr::or)
                    .expect("a cascade has at least one endpoint");
                cascaded_edge_tables.push(edge_table_key.clone());
                staging.record_deleted_ids(&edge_table_key, matched_ids);
                staging.record_delete(&edge_table_key, cascade_filter);
                staging.record_deleted_row_addrs(
                    &edge_table_key,
                    edge_ds.version(),
                    matched_addrs,
                )?;
            }
        }

        staging.record_deleted_ids(&table_key, deleted_ids);

        self.invalidate_graph_index_for(cascaded_edge_tables.iter().map(String::as_str))
            .await;

        Ok(StatementEffect {
            selected,
            result: MutationResult {
                affected_nodes,
                affected_edges,
            },
        })
    }

    async fn execute_delete_edge(
        &self,
        type_name: &str,
        predicate: &IRExpr,
        params: &ParamMap,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
    ) -> Result<StatementEffect> {
        let edge_type = txn.catalog.edge_types.get(type_name).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "checked mutation edge type '{type_name}' is missing from catalog"
            ))
        })?;
        let pred_expr = mutation_predicate_expr(predicate, params, &edge_type.arrow_schema)?;

        let table_key = format!("edge:{}", type_name);
        let ds = open_table_for_mutation(self, staging, &table_key, txn).await?;

        // Count matching committed edges now (the staged delete won't remove
        // them until end-of-query). Exact under D₂; exclude edges a prior delete
        // statement on this table (an earlier cascade or edge delete) already
        // scheduled, by its recorded row address, so overlapping statements
        // don't double-count. Record the ORIGINAL predicate below (the combined
        // staged delete removes the union); only record when something NEW
        // matches.
        //
        // Scan the matched edge ids (not just count): the ids feed validation so
        // a delete emptying a src below @card min is rejected; `len()` is the
        // affected count. One scan replaces the former count-here + resolve-at-
        // validation re-scan.
        let mut deleted_ids = Vec::new();
        let mut deleted_addrs = RowAddrTreeMap::new();
        let selected = scan_deleted_ids(
            self,
            &ds,
            txn.catalog.system_columns.id,
            DeletedRowsRead::filtered(pred_expr.clone()),
            recorded_row_addrs(&staging.deleted_row_addrs, &table_key, ds.version())?,
            &mut staging.deleted_id_budget,
            &mut deleted_ids,
            &mut deleted_addrs,
        )
        .await?;
        let affected = deleted_ids.len();

        if affected > 0 {
            staging.record_deleted_ids(&table_key, deleted_ids);
            staging.record_delete(&table_key, pred_expr.clone());
            staging.record_deleted_row_addrs(&table_key, ds.version(), deleted_addrs)?;
            self.invalidate_graph_index_for([table_key.as_str()]).await;
        }

        Ok(StatementEffect {
            selected,
            result: MutationResult {
                affected_nodes: 0,
                affected_edges: affected,
            },
        })
    }
}

/// The derived-id conjunct of a node update or delete whose predicate has a
/// top-level `<key> = <String literal or parameter>` conjunct on the type's
/// single String `@key`: every write derives a keyed node's id from its key
/// (`loader::canonical_key_id`), so `key = v` implies `id = derive(v)` and
/// adding the conjunct selects the same rows. The read planner narrows the
/// same shape (`scan_access::narrow_key`). Only when the pinned table has an
/// id BTREE: without one the extra column would only add bytes.
async fn key_id_conjunct(
    db: &Omnigraph,
    ds: &SnapshotHandle,
    type_name: &str,
    predicate: &IRExpr,
    params: &ParamMap,
    txn: &crate::db::WriteTxn,
) -> Result<Option<Expr>> {
    let type_key = format!("node:{type_name}");
    let Some(node) = txn.catalog.node_types.get(type_name) else {
        return Ok(None);
    };
    let Some([key]) = node.key.as_deref() else {
        return Ok(None);
    };
    let mut derived = None;
    for conjunct in predicate.clone().into_conjuncts() {
        let Some((left, omnigraph_compiler::query::ast::CompOp::Eq, right)) =
            conjunct.comparison_parts()
        else {
            continue;
        };
        for (property, value) in [(left, right), (right, left)] {
            let IRExpr::PropAccess { property, .. } = property else {
                continue;
            };
            if property != key {
                continue;
            }
            let literal = match value {
                IRExpr::Literal(literal, _) => Some(literal),
                IRExpr::Param(name, _) => params.get(name),
                _ => None,
            };
            let Some(literal) = literal else {
                continue;
            };
            if let Some(id) = crate::engine::plan_source::canonical_key_id_of(
                &txn.catalog,
                &type_key,
                literal,
                value.ty(),
            )? {
                derived = Some(id);
                break;
            }
        }
        if derived.is_some() {
            break;
        }
    }
    let Some(id) = derived else {
        return Ok(None);
    };
    let id_column = txn.catalog.system_columns.id;
    if !db.storage().has_btree_index(ds, id_column).await? {
        return Ok(None);
    }
    Ok(Some(
        datafusion::prelude::col(id_column).eq(datafusion::prelude::lit(id)),
    ))
}

/// The rows one scan of [`scan_deleted_ids`] reads: those `filter` selects on
/// `fragments` (`None`: the whole table), or, with `matcher`, every row of
/// `fragments` that it keeps (`crate::validate::RemovalEdgeReads`).
pub(super) struct DeletedRowsRead<'r, 'm> {
    filter: Option<Expr>,
    fragments: Option<Vec<lance_table::format::Fragment>>,
    matcher: Option<&'r crate::validate::EndpointMatch<'m>>,
}

impl DeletedRowsRead<'_, '_> {
    pub(super) fn filtered(filter: Expr) -> Self {
        Self {
            filter: Some(filter),
            fragments: None,
            matcher: None,
        }
    }
}

/// Walk the rows `read` selects a batch at a time, admitting each id against
/// `budget` before copying it, and keep each matched row's address so the
/// staged delete removes exactly these rows without scanning again. The ids
/// and addresses accumulate into `removed` and `addrs` across a statement's
/// reads; a row already in `addrs` (an earlier read of this statement) or in
/// `scheduled` (an earlier statement's rows) is skipped before it is charged.
/// Answers how many rows `read` selected, the skipped ones included.
pub(super) async fn scan_deleted_ids(
    db: &Omnigraph,
    snapshot: &SnapshotHandle,
    id_column: &str,
    read: DeletedRowsRead<'_, '_>,
    scheduled: Option<&RowAddrTreeMap>,
    budget: &mut DeletedIdBudget,
    removed: &mut Vec<String>,
    addrs: &mut RowAddrTreeMap,
) -> Result<u64> {
    // The id column first: the walk reads it as column 0.
    let projection: Vec<&str> = std::iter::once(id_column)
        .chain(read.matcher.iter().flat_map(|matcher| matcher.columns()))
        .collect();
    let mut stream = db
        .storage()
        .scan_filtered_row_addrs(snapshot, &projection, read.filter, read.fragments)
        .await?;
    let mut scanned = RowAddrTreeMap::new();
    let mut selected = 0;
    let mut found = Vec::new();
    while let Some(batch) = stream.try_next().await.map_err(OmniError::storage)? {
        let batch = match read.matcher {
            Some(matcher) => matcher.keep(&batch)?,
            None => batch,
        };
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| OmniError::manifest_internal("delete id scan did not return Utf8"))?;
        let row_addrs = batch
            .column_by_name(lance_core::ROW_ADDR)
            .and_then(|column| column.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(|| {
                OmniError::manifest_internal("delete id scan did not return UInt64 row addresses")
            })?;
        if row_addrs.len() != ids.len() || row_addrs.null_count() != 0 {
            return Err(OmniError::manifest_internal(
                "delete id scan returned an address column that does not match its ids",
            ));
        }
        for i in 0..ids.len() {
            let addr = row_addrs.value(i);
            if !scanned.insert(addr) {
                return Err(OmniError::manifest_internal(
                    "delete id scan returned one row address twice",
                ));
            }
            selected += 1;
            if addrs.contains(addr) || scheduled.is_some_and(|rows| rows.contains(addr)) {
                continue;
            }
            let id = ids.value(i);
            budget.retain(id)?;
            removed.push(id.to_owned());
            found.push(addr);
        }
    }
    for addr in found {
        addrs.insert(addr);
    }
    Ok(selected)
}

/// Concat the matched batches from `scan_with_pending` into a single batch.
/// `scan_with_pending` returns committed-side and pending-side batches in
/// order; both should share a schema if pending was produced through
/// `apply_assignments` with full-schema scan input. If schemas drift,
/// surface the internal contract failure at the mutation boundary.
pub(super) fn concat_match_batches_to_schema(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
) -> Result<RecordBatch> {
    if batches.len() == 1 {
        let batch = batches.into_iter().next().unwrap();
        return RecordBatch::try_new(schema.clone(), batch.columns().to_vec())
            .map_err(OmniError::arrow_internal);
    }
    arrow_select::concat::concat_batches(schema, &batches).map_err(|e| {
        OmniError::manifest_internal(format!(
            "mutation scan returned batches that violate the full logical schema \
             across the committed/pending boundary ({})",
            e
        ))
    })
}

fn enrich_mutation_params(params: &ParamMap) -> Result<ParamMap> {
    let mut resolved = params.clone();
    if resolved.contains_key(NOW_PARAM_NAME) {
        return Err(OmniError::manifest(format!(
            "param '{NOW_PARAM_NAME}': reserved for now() and cannot be bound"
        )));
    }
    let now = OffsetDateTime::from(crate::dst_clock::system_time_now())
        .truncate_to_millisecond()
        .format(&Rfc3339)
        .map_err(|e| OmniError::manifest(format!("failed to format now(): {}", e)))?;
    resolved.insert(NOW_PARAM_NAME.to_string(), Literal::DateTime(now));
    Ok(resolved)
}

#[cfg(test)]
mod literal_narrowing_tests {
    use super::*;

    #[test]
    fn scalar_narrowing_accepts_boundaries_and_rejects_wraparound() {
        let int = |value: i128| Literal::Integer(value);
        let int32_max = int(i32::MAX as i128);
        let int32_over = int(i32::MAX as i128 + 1);
        let uint32_max = int(u32::MAX as i128);
        let uint32_over = int(u32::MAX as i128 + 1);
        let uint64_max = int(u64::MAX as i128);
        let uint64_over = int(u64::MAX as i128 + 1);
        assert!(literal_to_typed_array(&int32_max, &DataType::Int32, 1).is_ok());
        assert!(literal_to_typed_array(&int32_over, &DataType::Int32, 1).is_err());
        assert!(literal_to_typed_array(&uint32_max, &DataType::UInt32, 1).is_ok());
        assert!(literal_to_typed_array(&uint32_over, &DataType::UInt32, 1).is_err());
        assert!(literal_to_typed_array(&uint64_max, &DataType::UInt64, 1).is_ok());
        assert!(literal_to_typed_array(&uint64_over, &DataType::UInt64, 1).is_err());
        assert!(literal_to_typed_array(&Literal::Integer(-1), &DataType::UInt32, 1).is_err());
        assert!(literal_to_typed_array(&Literal::Integer(-1), &DataType::UInt64, 1).is_err());
    }

    #[test]
    fn float32_narrowing_accepts_boundary_and_rejects_nonfinite_results() {
        assert!(
            literal_to_typed_array(&Literal::Float(f32::MAX as f64), &DataType::Float32, 1,)
                .is_ok()
        );
        assert!(
            literal_to_typed_array(
                &Literal::Float(f32::MAX as f64 * (1.0 + f64::EPSILON)),
                &DataType::Float32,
                1,
            )
            .is_ok()
        );
        assert!(
            literal_to_typed_array(
                &Literal::Float(f32::MAX as f64 * (1.0 + f32::EPSILON as f64)),
                &DataType::Float32,
                1,
            )
            .is_err()
        );
        assert!(literal_to_typed_array(&Literal::Float(f64::MAX), &DataType::Float32, 1).is_err());
        assert!(
            literal_to_typed_array(&Literal::Float(f64::INFINITY), &DataType::Float32, 1).is_err()
        );
        assert!(
            literal_to_typed_array(&Literal::Float(f64::NEG_INFINITY), &DataType::Float64, 1,)
                .is_err()
        );
        assert!(literal_to_typed_array(&Literal::Float(f64::NAN), &DataType::Float64, 1).is_err());
    }
}

#[cfg(test)]
mod target_tests {
    use super::*;
    use crate::loader::LoadMode;
    use omnigraph_compiler::ir::coerce;
    use omnigraph_compiler::ir::{IRAssignment, IRExpr, MutationIR};
    use omnigraph_compiler::query::ast::{BinaryOp, CompOp, Literal};
    use omnigraph_compiler::settings::SessionSettings;
    use omnigraph_compiler::types::{ExprType, PropType, ScalarType};

    #[tokio::test]
    async fn retained_edge_target_selects_edge_staging() {
        let dir = tempfile::tempdir().unwrap();
        let db = Session::from_defaults(
            Arc::new(
                Omnigraph::init(
                    dir.path().to_str().unwrap(),
                    r#"
node Endpoint { name: String @key }
node Shared { label: String }
edge Shared: Endpoint -> Endpoint { label: String }
"#,
                )
                .await
                .unwrap(),
            ),
            SessionSettings::default(),
        );
        db.load_jsonl(
            r#"{"type":"Endpoint","data":{"name":"a"}}
{"type":"Endpoint","data":{"name":"b"}}
{"type":"Shared","id":"node-existing","data":{"label":"existing"}}
{"edge":"Shared","id":"edge-existing","from":"a","to":"b","data":{"label":"existing"}}"#,
            LoadMode::Overwrite,
        )
        .await
        .unwrap();

        let txn = db.open_write_txn(None).await.unwrap();
        assert!(txn.catalog.node_types.contains_key("Shared"));
        assert!(txn.catalog.edge_types.contains_key("Shared"));
        let target = MutationTarget::Edge {
            type_name: "Shared".into(),
        };
        let string_type = || ExprType::from_prop(&PropType::scalar(ScalarType::String, false));
        let string = |text: &str| IRExpr::Literal(Literal::String(text.into()), string_type());
        let assignment = |property: &str, text: &str| IRAssignment {
            property: property.into(),
            value: string(text),
        };
        let label_is = |text: &str| {
            coerce::binary(
                IRExpr::PropAccess {
                    variable: "Shared".into(),
                    property: "label".into(),
                    ty: string_type(),
                },
                BinaryOp::Compare(CompOp::Eq),
                string(text),
            )
            .unwrap()
        };
        let mutation = |op: MutationOpIR| MutationIR {
            name: "q".into(),
            params: Vec::new(),
            ops: vec![op.into()],
            write_mode: omnigraph_compiler::query::ast::MutationWriteMode::Publish,
        };
        for (ir, is_insert) in [
            (
                mutation(MutationOpIR::Insert {
                    mode: InsertMode::Insert,
                    target: target.clone(),
                    assignments: vec![
                        assignment("from", "a"),
                        assignment("to", "b"),
                        assignment("label", "new"),
                    ],
                }),
                true,
            ),
            (
                mutation(MutationOpIR::Delete {
                    target: target.clone(),
                    predicate: label_is("existing"),
                }),
                false,
            ),
        ] {
            let retained = match &ir.ops[0].op {
                MutationOpIR::Insert { target, .. } | MutationOpIR::Delete { target, .. } => target,
                other => panic!("unexpected operation: {other:?}"),
            };
            assert_eq!(retained, &target);
            let mut staging = MutationStaging::default();
            let result = db
                .execute_named_mutation(&ir, &ParamMap::new(), &mut staging, &txn)
                .await
                .unwrap();
            assert_eq!((result.affected_nodes, result.affected_edges), (0, 1));
            assert_eq!(staging.paths.len(), 1);
            assert!(staging.paths.contains_key("edge:Shared"));
            if is_insert {
                assert_eq!(
                    staging
                        .pending_batches("edge:Shared")
                        .iter()
                        .map(RecordBatch::num_rows)
                        .sum::<usize>(),
                    1
                );
                assert!(staging.pending_batches("node:Shared").is_empty());
                assert!(staging.deleted_ids.is_empty());
            } else {
                assert!(staging.pending.is_empty());
                assert_eq!(staging.deleted_ids.len(), 1);
                assert_eq!(staging.deleted_ids["edge:Shared"], ["edge-existing"]);
            }
        }

        let ir = mutation(MutationOpIR::Update {
            target: target.clone(),
            assignments: vec![assignment("label", "changed")],
            predicate: label_is("existing"),
        });
        let MutationOpIR::Update {
            target: retained, ..
        } = &ir.ops[0].op
        else {
            panic!("expected update");
        };
        assert_eq!(retained, &target);
        let mut staging = MutationStaging::default();
        let error = db
            .execute_named_mutation(&ir, &ParamMap::new(), &mut staging, &txn)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("update is only supported for node types"),
            "{error}"
        );
        assert!(staging.is_empty());
        assert!(staging.paths.is_empty());
        assert!(staging.deleted_ids.is_empty());
    }
}
