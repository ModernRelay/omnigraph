use super::*;

use crate::db::manifest::HistoryReleaseBytes;
use crate::engine::{
    MAX_NULL_SPLIT_COLUMNS, bind_params, evaluate_constant, exceeds_null_split_columns,
    id_in_list_expr, ir_expr_to_df_expr, literal_at,
};
use crate::exec::write_plan::{InsertRows, RowSource, SelectedRows, Selection};
use crate::instrumentation::record_mutation_table_open;
use crate::loader::append_blob_value;
use crate::seams::{decide_seam, fail};
use crate::session::Session;
use crate::storage_layer::{DeletedIdBudget, PendingScanBudget, SnapshotHandle, WriteBudget};
use crate::validate::PROBE_CHUNK_KEYS;
use datafusion::prelude::Expr;
use futures::TryStreamExt;
use lance_select::mask::{RowAddrTreeMap, RowSetOps};
use omnigraph_compiler::query::syntax::InsertMode;
use omnigraph_compiler::query::value::{BinaryOp, CompOp};
use omnigraph_compiler::settings::SessionSettings;
use omnigraph_compiler::types::{ExprType, ScalarType};

// ─── Mutation helpers ────────────────────────────────────────────────────────

/// The assignments evaluated per attempt over the invocation's fixed parameter
/// map (`now()` bound before the retry loop, so every attempt gets one value); a
/// null result on a non-nullable property, `Blob` included, is refused before any batch.
fn resolve_assignments(
    type_name: &str,
    schema: &Schema,
    assignments: &[Assignment],
    params: &ParamMap,
) -> Result<HashMap<String, Literal>> {
    let mut resolved = HashMap::with_capacity(assignments.len());
    for assignment in assignments {
        let value = evaluate_constant(&assignment.value, params)?;
        refuse_null(type_name, schema, &assignment.property, &value)?;
        resolved.insert(assignment.property.clone(), value);
    }
    Ok(resolved)
}

/// The constant assignments evaluated over the invocation's parameters.
fn evaluate_assignments(
    assignments: &[Assignment],
    params: &ParamMap,
) -> Result<HashMap<String, Literal>> {
    assignments
        .iter()
        .map(|assignment| {
            Ok((
                assignment.property.clone(),
                evaluate_constant(&assignment.value, params)?,
            ))
        })
        .collect()
}

/// Refuse a null value for a non-nullable property of `type_name`, a `Blob`
/// included.
fn refuse_null(type_name: &str, schema: &Schema, property: &str, value: &Literal) -> Result<()> {
    let non_nullable = schema
        .field_with_name(property)
        .is_ok_and(|field| !field.is_nullable());
    if non_nullable && matches!(value, Literal::Null) {
        return Err(OmniError::manifest(format!(
            "cannot assign null to non-nullable property '{property}' of {type_name}"
        )));
    }
    Ok(())
}

/// [`refuse_null`] over every value, in the schema's column order.
fn refuse_null_on_required(
    type_name: &str,
    schema: &Schema,
    values: &HashMap<String, Literal>,
) -> Result<()> {
    for field in schema.fields() {
        if let Some(value) = values.get(field.name()) {
            refuse_null(type_name, schema, field.name(), value)?;
        }
    }
    Ok(())
}

/// Create a single-element or N-element array from a Literal, matching the target DataType.
fn literal_to_typed_array(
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

/// Build a null blob array with `num_rows` elements.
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

/// The id an inserted node row takes: the canonical id of its `@key`
/// tuple, or a fresh ULID for a type without a key.
fn node_insert_id(
    catalog: &Catalog,
    type_name: &str,
    resolved: &HashMap<String, Literal>,
) -> Result<String> {
    let node_type = catalog.node_types.get(type_name).ok_or_else(|| {
        OmniError::manifest_internal(format!(
            "checked mutation node type '{type_name}' is missing from catalog"
        ))
    })?;
    let Some(key_properties) = node_type.key.as_ref() else {
        return Ok(crate::dst_ids::new_ulid().to_string());
    };
    let schema = &node_type.arrow_schema;
    let mut typed_keys = Vec::with_capacity(key_properties.len());
    for key_prop in key_properties {
        let key_literal = resolved.get(key_prop).ok_or_else(|| {
            OmniError::manifest(format!("insert missing @key property '{}'", key_prop))
        })?;
        let key_field = schema.field_with_name(key_prop).map_err(|_| {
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
        let key_description = match key_properties.as_slice() {
            [key] => format!("@key property '{key}'"),
            _ => format!("@key properties ({})", key_properties.join(", ")),
        };
        OmniError::manifest(format!("insert {key_description} cannot contain null"))
    })
}

/// The id an inserted edge row takes: the canonical id of its `@key` tuple,
/// whose endpoint columns read the `from` and `to` assignments, or a fresh
/// ULID for a type without a key.
fn edge_insert_id(
    catalog: &Catalog,
    type_name: &str,
    resolved: &HashMap<String, Literal>,
) -> Result<String> {
    let edge_type = catalog.edge_types.get(type_name).ok_or_else(|| {
        OmniError::manifest_internal(format!(
            "checked mutation edge type '{type_name}' is missing from catalog"
        ))
    })?;
    let Some(key_columns) = edge_type.key.as_ref() else {
        return Ok(crate::dst_ids::new_ulid().to_string());
    };
    let schema = &edge_type.arrow_schema;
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
                OmniError::manifest(format!("missing required edge endpoint '{}'", assignment))
            } else {
                OmniError::manifest(format!("insert missing @key property '{}'", assignment))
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
            "insert @key properties ({}) cannot contain null",
            key_columns.join(", ")
        ))
    })
}

/// Rows an `upsert` run fills at a time: the stored rows of a run's keys
/// are read in one scan.
const KEEP_OMITTED_RUN_ROWS: usize = 1024;

/// The properties an `upsert` row leaves unnamed: every property column but
/// the identity and endpoint columns that it does not assign.
fn insert_omitted_cells(
    schema: &SchemaRef,
    assignments: &HashMap<String, Literal>,
    system_columns: SystemColumns,
) -> HashSet<String> {
    let mut omitted = HashSet::<String>::default();
    for field in schema.fields() {
        let name = field.name().as_str();
        if name == system_columns.id || name == system_columns.src || name == system_columns.dst {
            continue;
        }
        if !assignments.contains_key(name) {
            omitted.insert(name.to_owned());
        }
    }
    omitted
}

/// Build a single-row RecordBatch from resolved assignments. With
/// `omitted`, an `upsert` row on a schema permitting omitted fields: a
/// property the statement does not name is a null placeholder the fill
/// replaces from the stored row, or refuses when the key is new and the
/// property required; without it, the row on `schema`, a missing required
/// property refused here.
fn build_insert_batch(
    schema: &SchemaRef,
    id: &str,
    assignments: &HashMap<String, Literal>,
    blob_properties: &HashSet<String>,
    system_columns: SystemColumns,
    write_budget: WriteBudget,
    omitted: Option<&HashSet<String>>,
) -> Result<RecordBatch> {
    preflight_blob_assignments(assignments, blob_properties, 1, write_budget)?;
    let schema = &match omitted {
        Some(omitted) => {
            let fields = schema
                .fields()
                .iter()
                .map(|field| {
                    if omitted.contains(field.name()) && !field.is_nullable() {
                        Arc::new(field.as_ref().clone().with_nullable(true))
                    } else {
                        field.clone()
                    }
                })
                .collect::<Vec<_>>();
            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
        }
        None => schema.clone(),
    };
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

/// A write's selection test as the typed DataFusion expression Lance evaluates,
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
                "unsupported expression in mutation predicate: {predicate}: a write's selection \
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
        IRExpr::Not(inner, _)
        | IRExpr::Cast { expr: inner, .. }
        | IRExpr::Neg { expr: inner, .. } => first_unbound_param(inner, params),
        IRExpr::Call { args, .. } => args.iter().find_map(|arg| first_unbound_param(arg, params)),
        IRExpr::IsNull { expr, .. } => first_unbound_param(expr, params),
        IRExpr::PropAccess { .. }
        | IRExpr::Nearest { .. }
        | IRExpr::Variable(_, _)
        | IRExpr::Literal(_, _)
        | IRExpr::Aggregate { .. }
        | IRExpr::AliasRef(_, _) => None,
    }
}

/// The node or edge type an `update` writes: what its whole-row and
/// column-patch paths read of the type, the same for either kind.
struct UpdatedType<'a> {
    key: &'a Option<Vec<String>>,
    unique_constraints: &'a Vec<Vec<String>>,
    blob_properties: &'a HashSet<String>,
    arrow_schema: &'a SchemaRef,
    table_key: String,
}

impl<'a> UpdatedType<'a> {
    fn of(
        catalog: &'a omnigraph_compiler::catalog::Catalog,
        target: &MutationTarget,
    ) -> Result<Self> {
        match target {
            MutationTarget::Node { type_name } => {
                let node = catalog.node_types.get(type_name).ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "checked mutation node type '{type_name}' is missing from catalog"
                    ))
                })?;
                Ok(Self {
                    key: &node.key,
                    unique_constraints: &node.unique_constraints,
                    blob_properties: &node.blob_properties,
                    arrow_schema: &node.arrow_schema,
                    table_key: format!("node:{type_name}"),
                })
            }
            MutationTarget::Edge { type_name } => {
                let edge = catalog.edge_types.get(type_name).ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "checked mutation edge type '{type_name}' is missing from catalog"
                    ))
                })?;
                Ok(Self {
                    key: &edge.key,
                    unique_constraints: &edge.unique_constraints,
                    blob_properties: &edge.blob_properties,
                    arrow_schema: &edge.arrow_schema,
                    table_key: format!("edge:{type_name}"),
                })
            }
        }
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
    node_type: &UpdatedType<'_>,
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
    row_values: Option<&RowValues>,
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
                // Assigned per row: left out of the scan, a placeholder the
                // row values replace (`apply_row_values`).
                None if row_values.is_some_and(|values| values.assigns(field.name())) => {
                    build_null_blob_array(batch.num_rows())?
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

// ─── Selection reads ─────────────────────────────────────────────────────────

/// What a write's selection reads run with beside the write's transaction:
/// the handle whose runtime cache serves the traversal index, and the
/// session settings a read of the same source plans under.
pub(crate) struct SelectionReader<'a> {
    pub(crate) handle: &'a Arc<Omnigraph>,
    pub(crate) settings: &'a SessionSettings,
}

/// The rows of selection read `read`, run on first use against the
/// snapshot and catalog the write captured (invariant 3: one accepted view
/// per attempt) and kept for the group's later statements, so a group's
/// selection is evaluated once. The kept rows stay charged to the read's
/// pool, as does every map a statement builds from them.
async fn selection_rows<'s>(
    ir: &super::write_plan::WritePlan,
    read: usize,
    selected: &'s mut Option<(usize, crate::engine::SelectionRead)>,
    params: &ParamMap,
    txn: &crate::db::WriteTxn,
    reader: &SelectionReader<'_>,
) -> Result<&'s crate::engine::SelectionRead> {
    if selected.as_ref().is_none_or(|(index, _)| *index != read) {
        *selected = None;
        let query = ir.selections.get(read).ok_or_else(|| {
            OmniError::manifest_internal(format!("write '{}' has no selection {read}", ir.name))
        })?;
        // The write bound `now()` once before its first attempt; the
        // selection reads that instant through the read's own binding.
        let now = params.get(NOW_PARAM_NAME).cloned().ok_or_else(|| {
            OmniError::manifest_internal("a write's parameters carry no bound now()")
        })?;
        let mut read_params = params.clone();
        read_params.remove(NOW_PARAM_NAME);
        let graph_index = if query.ir.pipeline.iter().any(traverses) {
            crate::engine::GraphIndexHandle::cached(
                Arc::clone(reader.handle),
                txn.base.clone(),
                crate::engine::referenced_edge_types(&query.ir.pipeline, &txn.catalog),
                txn.catalog.system_columns,
            )
        } else {
            crate::engine::GraphIndexHandle::none()
        };
        let result = crate::engine::execute_selection(
            query,
            &read_params,
            &now,
            &txn.base,
            graph_index,
            &txn.catalog,
            &crate::engine::EmbeddingResolver::new(
                reader.handle.embedding_cell(),
                reader.handle.embedding_config_ref(),
            ),
            reader.settings,
        )
        .await?;
        *selected = Some((read, result));
    }
    Ok(&selected.as_ref().expect("the selection was just read").1)
}

fn traverses(step: &omnigraph_planner::PatternStep) -> bool {
    matches!(
        step,
        omnigraph_planner::PatternStep::Expand { .. }
            | omnigraph_planner::PatternStep::AntiJoin { .. }
            | omnigraph_planner::PatternStep::Optional { .. }
            | omnigraph_planner::PatternStep::Union { .. }
            | omnigraph_planner::PatternStep::Correlate { .. }
            | omnigraph_planner::PatternStep::Fuse { .. }
    )
}

/// The values the assignments of an `update` that read the row give each
/// selected entity: `properties` in assignment order, and per entity id one
/// value for each.
pub(super) struct RowValues {
    properties: Vec<String>,
    by_id: HashMap<String, Vec<Literal>>,
}

impl RowValues {
    fn assigns(&self, property: &str) -> bool {
        self.properties.iter().any(|p| p == property)
    }

    /// Refuse a null value for a non-nullable property, as for a constant.
    fn refuse_null_on_required(&self, type_name: &str, schema: &Schema) -> Result<()> {
        let mut ids: Vec<&String> = self.by_id.keys().collect();
        ids.sort();
        for (p, property) in self.properties.iter().enumerate() {
            for id in &ids {
                refuse_null(type_name, schema, property, &self.by_id[*id][p])?;
            }
        }
        Ok(())
    }

    /// `constants` with each per-row property at the value whose one-row
    /// array is widest: what a column patch plans its bytes from. A Blob
    /// property is planned at null: Lance patches no Blob column, so its
    /// presence alone takes the update off the patch path.
    fn widest(
        &self,
        schema: &Schema,
        constants: &HashMap<String, Literal>,
        blob_properties: &HashSet<String>,
    ) -> Result<HashMap<String, Literal>> {
        let mut planned = constants.clone();
        for (p, property) in self.properties.iter().enumerate() {
            if blob_properties.contains(property) {
                planned.insert(property.clone(), Literal::Null);
                continue;
            }
            let field = schema.field_with_name(property).map_err(|_| {
                OmniError::manifest_internal(format!("update assigns unknown column '{property}'"))
            })?;
            let mut widest: Option<(usize, &Literal)> = None;
            for values in self.by_id.values() {
                let value = &values[p];
                let bytes = literal_to_typed_array(value, field.data_type(), 1)?
                    .to_data()
                    .get_slice_memory_size()
                    .unwrap_or(0);
                if widest.is_none_or(|(most, _)| bytes > most) {
                    widest = Some((bytes, value));
                }
            }
            if let Some((_, value)) = widest {
                planned.insert(property.clone(), value.clone());
            }
        }
        Ok(planned)
    }
}

/// The rows of `updated` that change a stored value: those where an assigned
/// column (`resolved`, or a per-row property of `values`) holds a value other
/// than the `matched` row's, under the fixed value order (a null equals a
/// null, `-0.0` differs from `0.0`). An update stages only these, so a write
/// whose updates change nothing stages nothing and publishes no commit. A row
/// whose assigned column the match did not read is kept: an assigned Blob is
/// left out of the match scan, and proving it unchanged would read its stored
/// bytes, which the update does not otherwise do.
fn rows_that_change(
    matched: &RecordBatch,
    updated: RecordBatch,
    resolved: &HashMap<String, Literal>,
    values: Option<&RowValues>,
) -> Result<RecordBatch> {
    if matched.num_rows() != updated.num_rows() || updated.num_rows() == 0 {
        return Ok(updated);
    }
    let mut comparators = Vec::new();
    for field in updated.schema().fields() {
        let name = field.name();
        if !(resolved.contains_key(name) || values.is_some_and(|v| v.assigns(name))) {
            continue;
        }
        let (Some(before), Some(after)) =
            (matched.column_by_name(name), updated.column_by_name(name))
        else {
            return Ok(updated);
        };
        match arrow_ord::ord::make_comparator(
            before.as_ref(),
            after.as_ref(),
            arrow_schema::SortOptions::default(),
        ) {
            Ok(comparator) => comparators.push(comparator),
            Err(_) => return Ok(updated),
        }
    }
    let changed: arrow_array::BooleanArray = (0..updated.num_rows())
        .map(|row| {
            Some(
                comparators
                    .iter()
                    .any(|compare| compare(row, row) != std::cmp::Ordering::Equal),
            )
        })
        .collect();
    if changed.true_count() == updated.num_rows() {
        return Ok(updated);
    }
    arrow_select::filter::filter_record_batch(&updated, &changed).map_err(OmniError::arrow_internal)
}

/// `batch` with each per-row property of `values` set, row by row, to the
/// value its entity takes; `batch` itself when the update has none.
fn apply_row_values(
    batch: RecordBatch,
    values: Option<&RowValues>,
    id_column: &str,
    blob_properties: &HashSet<String>,
    write_budget: WriteBudget,
) -> Result<RecordBatch> {
    let Some(values) = values else {
        return Ok(batch);
    };
    let ids = batch
        .column_by_name(id_column)
        .and_then(|ids| ids.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| {
            OmniError::manifest_internal(format!("update batch lacks its '{id_column}' column"))
        })?;
    let schema = batch.schema();
    let mut columns = batch.columns().to_vec();
    for (p, property) in values.properties.iter().enumerate() {
        let (index, field) = schema.column_with_name(property).ok_or_else(|| {
            OmniError::manifest_internal(format!("update batch lacks column '{property}'"))
        })?;
        let value_at = |row: usize| {
            values
                .by_id
                .get(ids.value(row))
                .map(|entity| &entity[p])
                .ok_or_else(|| {
                    OmniError::manifest_internal(format!(
                        "update matched '{}', which its selection did not select",
                        ids.value(row)
                    ))
                })
        };
        // A Blob value is the Blob's input spelling, built by the Blob
        // write path as a constant's is.
        if blob_properties.contains(property) {
            let mut builder = BlobArrayBuilder::new(batch.num_rows());
            for row in 0..batch.num_rows() {
                match value_at(row)? {
                    Literal::String(value) => append_blob_value(&mut builder, value, write_budget)?,
                    Literal::Null => builder.push_null().map_err(OmniError::lance_internal)?,
                    other => {
                        return Err(OmniError::manifest_internal(format!(
                            "Blob property '{property}' assigned non-string value {other:?}"
                        )));
                    }
                }
            }
            columns[index] = builder.finish().map_err(OmniError::lance_internal)?;
            continue;
        }
        let rows = (0..batch.num_rows())
            .map(|row| literal_to_typed_array(value_at(row)?, field.data_type(), 1))
            .collect::<Result<Vec<_>>>()?;
        let rows: Vec<&dyn Array> = rows.iter().map(|row| row.as_ref()).collect();
        columns[index] = if rows.is_empty() {
            arrow_array::new_empty_array(field.data_type())
        } else {
            arrow_select::concat::concat(&rows).map_err(OmniError::arrow_internal)?
        };
    }
    RecordBatch::try_new(schema, columns).map_err(OmniError::arrow_internal)
}

/// The entities an `update` or `delete` reaches through its group's rows:
/// the distinct identities in first-row order, and the values the row-read
/// assignments give each, both charged to the selection read's pool for as
/// long as the statement holds them.
struct SelectedEntities {
    ids: Vec<String>,
    values: RowValues,
    _charge: crate::engine::PoolCharge,
}

/// What an `update` statement runs over.
#[derive(Clone, Copy)]
enum UpdateSelection<'a> {
    /// The rows its own predicate matches.
    Predicate(&'a IRExpr),
    /// The entities its group's selection read selected, with the values
    /// its row-read assignments give each.
    Entities(&'a SelectedEntities),
}

/// `id in [ids]` as the typed membership expression a staged statement
/// evaluates over `ids`, a selection's entities or a chunk of them.
fn id_membership(ids: &[String], id_column: &str) -> IRExpr {
    crate::instrumentation::record_selection_membership(ids.len());
    let string = |list: bool| ExprType::Value {
        scalar: ScalarType::String,
        list,
        nullable: false,
    };
    IRExpr::Binary {
        left: Box::new(IRExpr::Literal(
            Literal::List(ids.iter().cloned().map(Literal::String).collect()),
            string(true),
        )),
        op: BinaryOp::Compare(CompOp::Contains),
        right: Box::new(IRExpr::PropAccess {
            variable: String::new(),
            property: id_column.to_string(),
            ty: string(false),
        }),
        ty: ExprType::Value {
            scalar: ScalarType::Bool,
            list: false,
            nullable: false,
        },
    }
}

/// The value at `row` of each row-read assignment of `rows`: a column's
/// value, or a Blob's from `blobs` ([`super::blob_copy::BlobCopy::values`]),
/// taken from it.
fn row_literals(
    batch: &RecordBatch,
    rows: &SelectedRows,
    row: usize,
    blobs: &mut [Option<Vec<Literal>>],
) -> Result<Vec<Literal>> {
    rows.values
        .iter()
        .zip(blobs.iter_mut())
        .map(|(value, blob)| match (&value.value, blob) {
            (RowSource::Column(column), _) => literal_at(batch.column(*column), row),
            (RowSource::Blob(_), Some(values)) => Ok(std::mem::replace(
                values.get_mut(row).ok_or_else(|| {
                    OmniError::manifest_internal("a copied Blob value is missing its row")
                })?,
                Literal::Null,
            )),
            (RowSource::Blob(_), None) => Err(OmniError::manifest_internal(
                "a Blob row value was not read",
            )),
        })
        .collect()
}

/// Two values one statement's rows give one entity's property: `E4`, since
/// physical row order would otherwise decide which one lands. The message
/// names the two in text order, which row order does not decide either.
fn two_values(
    name: &str,
    rows: &SelectedRows,
    entity: &str,
    property: &str,
    one: &Literal,
    other: &Literal,
    blob: bool,
) -> OmniError {
    // A Blob is shown by neither its bytes nor its URI, so two Blob values
    // are named only as different.
    let values = if blob {
        format!("two different Blob values for `{property}`")
    } else {
        let (one, other) = (one.to_string(), other.to_string());
        let (first, second) = if one <= other {
            (one, other)
        } else {
            (other, one)
        };
        format!("two values for `{property}`, {first} and {second}")
    };
    OmniError::Compiler(omnigraph_compiler::error::CompilerError::query(
        omnigraph_compiler::query::diagnostic::QueryDiagnostic::execution(
            omnigraph_compiler::query::codes::E4,
            format!(
                "`{name}`: the rows of {} give {entity} {values}; the rows of one statement \
                 must agree on each entity's value",
                rows.statement
            ),
        ),
    ))
}

/// The heap bytes `literal` holds, inline size included: what one copy of
/// it costs a map that keeps it.
fn literal_bytes(literal: &Literal) -> usize {
    std::mem::size_of::<Literal>()
        + match literal {
            Literal::String(text) | Literal::Date(text) | Literal::DateTime(text) => text.len(),
            Literal::List(items) => items.iter().map(literal_bytes).sum(),
            Literal::Null | Literal::Integer(_) | Literal::Float(_) | Literal::Bool(_) => 0,
        }
}

async fn selected_entities(
    name: &str,
    target: &MutationTarget,
    rows: &SelectedRows,
    read: &crate::engine::SelectionRead,
    copy: &mut super::blob_copy::BlobCopy<'_>,
) -> Result<SelectedEntities> {
    let identity = rows.identity.ok_or_else(|| {
        OmniError::manifest_internal("an update or delete selection names no identity column")
    })?;
    // The identities and values are charged a batch at a time, before the
    // next batch adds to them: each id twice (the order and the map's key),
    // each value once, and the entries of both collections.
    let charge = read.charge("write selection entities")?;
    let mut ids = Vec::new();
    let mut by_id: HashMap<String, Vec<Literal>> = HashMap::new();
    for batch in read.result().batches() {
        charge.work(batch.num_rows() as u64)?;
        let (mut added, mut bytes) = (0usize, 0usize);
        let column = batch.column(identity);
        let id_values = column
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "a selection's identity column is {}, not Utf8",
                    column.data_type()
                ))
            })?;
        let mut blobs = copy.values(rows, batch).await?;
        for row in 0..batch.num_rows() {
            // A row whose variable is unbound names no entity.
            if id_values.is_null(row) {
                continue;
            }
            let id = id_values.value(row);
            let values = row_literals(batch, rows, row, &mut blobs)?;
            match by_id.get(id) {
                None => {
                    added += 1;
                    bytes += 2 * id.len() + values.iter().map(literal_bytes).sum::<usize>();
                    ids.push(id.to_string());
                    by_id.insert(id.to_string(), values);
                }
                Some(earlier) => {
                    if let Some(p) = (0..values.len()).find(|&p| earlier[p] != values[p]) {
                        return Err(two_values(
                            name,
                            rows,
                            &format!("{} `{id}`", target.type_name()),
                            &rows.values[p].property,
                            &earlier[p],
                            &values[p],
                            matches!(rows.values[p].value, RowSource::Blob(_)),
                        ));
                    }
                }
            }
        }
        charge.entries::<String>(added)?;
        charge.entries::<(String, Vec<Literal>)>(added)?;
        charge.grow(bytes as u64)?;
    }
    Ok(SelectedEntities {
        ids,
        values: RowValues {
            properties: rows.values.iter().map(|v| v.property.clone()).collect(),
            by_id,
        },
        _charge: charge,
    })
}

/// The value maps an `insert` stages, one per row of its group: the
/// constant assignments, evaluated once, with each row-read value beside
/// them. A keyed insert writes the entity its key names, so rows that name
/// one key with equal values write it once, and with different values are
/// `E4`; an unkeyed insert writes one entity per row. The maps, and the key
/// index of a keyed insert, are charged to the selection read's pool through
/// the returned charge, which the caller holds as long as the maps.
#[allow(clippy::too_many_arguments)]
async fn inserted_entities(
    name: &str,
    catalog: &Catalog,
    target: &MutationTarget,
    assignments: &[Assignment],
    rows: &SelectedRows,
    read: &crate::engine::SelectionRead,
    params: &ParamMap,
    copy: &mut super::blob_copy::BlobCopy<'_>,
) -> Result<(Vec<HashMap<String, Literal>>, crate::engine::PoolCharge)> {
    let charge = read.charge("write selection inserts")?;
    let read = read.result();
    if read.num_rows() == 0 {
        return Ok((Vec::new(), charge));
    }
    let constants = evaluate_assignments(assignments, params)?;
    let system = catalog.system_columns;
    let key: Option<Vec<String>> = match target {
        MutationTarget::Node { type_name } => catalog
            .node_types
            .get(type_name)
            .and_then(|node| node.key.clone()),
        MutationTarget::Edge { type_name } => catalog.edge_types.get(type_name).and_then(|edge| {
            edge.key.as_ref().map(|columns| {
                columns
                    .iter()
                    .map(|column| match column.as_str() {
                        c if c == system.src => "from".to_string(),
                        c if c == system.dst => "to".to_string(),
                        other => other.to_string(),
                    })
                    .collect()
            })
        }),
    };
    // Each kept map is charged a batch at a time: its entries, each
    // property name and value, and a keyed insert's key tuple in its index.
    let map_bytes = |values: &HashMap<String, Literal>| -> usize {
        values
            .iter()
            .map(|(property, value)| property.len() + literal_bytes(value))
            .sum::<usize>()
    };
    let mut out: Vec<HashMap<String, Literal>> = Vec::new();
    let mut keyed: HashMap<Vec<Literal>, usize> = HashMap::new();
    let blob_properties = UpdatedType::of(catalog, target)?.blob_properties;
    for batch in read.batches() {
        charge.work(batch.num_rows() as u64)?;
        let (mut kept, mut entries, mut bytes) = (0usize, 0usize, 0usize);
        let mut blobs = copy.values(rows, batch).await?;
        for row in 0..batch.num_rows() {
            let mut values = constants.clone();
            for (value, literal) in rows
                .values
                .iter()
                .zip(row_literals(batch, rows, row, &mut blobs)?)
            {
                values.insert(value.property.clone(), literal);
            }
            let Some(key) = &key else {
                kept += 1;
                entries += values.len();
                bytes += map_bytes(&values);
                out.push(values);
                continue;
            };
            let tuple: Vec<Literal> = key
                .iter()
                .map(|p| values.get(p).cloned().unwrap_or(Literal::Null))
                .collect();
            match keyed.get(&tuple) {
                None => {
                    kept += 1;
                    entries += values.len();
                    bytes += map_bytes(&values) + tuple.iter().map(literal_bytes).sum::<usize>();
                    keyed.insert(tuple, out.len());
                    out.push(values);
                }
                Some(&earlier) => {
                    let earlier = &out[earlier];
                    let mut properties: Vec<&String> = values.keys().collect();
                    properties.sort();
                    if let Some(property) = properties
                        .into_iter()
                        .find(|p| earlier.get(*p) != values.get(*p))
                    {
                        let entity = tuple
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join(", ");
                        return Err(two_values(
                            name,
                            rows,
                            &format!("{} ({entity})", target.type_name()),
                            property,
                            earlier.get(property).unwrap_or(&Literal::Null),
                            &values[property],
                            blob_properties.contains(property.as_str()),
                        ));
                    }
                }
            }
        }
        charge.entries::<HashMap<String, Literal>>(kept)?;
        charge.entries::<(String, Literal)>(entries)?;
        if key.is_some() {
            charge.entries::<(Vec<Literal>, usize)>(kept)?;
        }
        charge.grow(bytes as u64)?;
    }
    Ok((out, charge))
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
    /// Whether lowering, which parses the declaration again, read the mode
    /// the route was resolved from.
    fn agrees_with(&self, mode: &omnigraph_compiler::query::file::MutationWriteMode) -> bool {
        use omnigraph_compiler::query::file::MutationWriteMode;
        matches!(
            (self, mode),
            (Self::Publish, MutationWriteMode::Publish)
                | (Self::AsCommit, MutationWriteMode::AsCommit)
                | (
                    Self::UnattachedRoot,
                    MutationWriteMode::Unattached { base: None }
                )
                | (
                    Self::UnattachedChild(_),
                    MutationWriteMode::Unattached { base: Some(_) }
                )
        )
    }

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
    base: &omnigraph_compiler::query::file::UnattachedBase,
    params: &ParamMap,
) -> Result<String> {
    use omnigraph_compiler::query::file::UnattachedBase;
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

/// Open a sub-table dataset for read or staged write within the current
/// mutation query, capturing pre-write metadata in `staging` on first touch.
/// The captured table version is the physical staging baseline. The publisher's
/// logical CAS fence is the enclosing `WriteTxn` authority: native branch
/// identity, exact optional graph head, and accepted schema identity.
///
/// On first touch, resolves the table from the transaction's pinned base.
/// Strict read-modify-write operations open that exact version and retain the
/// early HEAD-vs-pin drift guard; Insert/Merge may skip the physical open and
/// carry only a reclaimable stage plan. Neither path substitutes for the final
/// branch-wide token check under the effect gates.
///
/// On subsequent touches *within the same query*, Lance HEAD has not moved
/// since first touch — inserts, updates AND deletes all stage their work and
/// defer every HEAD advance to the end-of-query commit, so no op inline-commits
/// between touches. A fresh `open_for_mutation_on_branch` therefore still
/// matches the manifest pinned version; we go through it again and `ensure_path`
/// is a no-op (idempotent on the captured `expected_version`). This holds for a
/// delete cascade or multiple delete statements hitting the same table: each
/// touch records another predicate (`record_delete`), and `stage_all` combines
/// them into one staged delete — there is no post-inline-commit reopen to
/// special-case anymore.
pub(super) async fn open_table_for_mutation(
    db: &Omnigraph,
    staging: &mut MutationStaging,
    branch: Option<&str>,
    table_key: &str,
    op_kind: crate::db::MutationOpKind,
    txn: Option<&crate::db::WriteTxn>,
) -> Result<(Option<SnapshotHandle>, String, Option<String>)> {
    record_mutation_table_open();
    // `open_for_mutation_on_branch` returns the expected version even when it
    // skips the open (collapse #1, the non-strict insert/merge path): the version
    // is the pinned base's, identical to the opened handle's `.version()`. Use it
    // directly for `ensure_path` so the no-open path retains its exact physical
    // staging baseline; the branch-wide WriteTxn is the publisher CAS fence.
    let opened = db
        .open_for_mutation_on_branch(branch, table_key, op_kind, txn)
        .await?;
    // Pin the open-skip contract (collapse #1): a missing handle is legal ONLY on
    // the non-strict `txn` path. A future change that returns `None` elsewhere
    // (e.g. a new strict arm) trips this in debug builds rather than silently
    // handing a `None` to a `require_handle` consumer.
    debug_assert!(
        opened.handle.is_some() || (txn.is_some() && !op_kind.strict_pre_stage_version_check()),
        "open_for_mutation_on_branch returned no handle outside the non-strict txn open-skip path",
    );
    staging.ensure_path(
        table_key,
        opened.identity,
        opened.full_path.clone(),
        opened.table_branch.clone(),
        opened.pinned_native_ref.clone(),
        opened.entry.clone(),
        opened.expected_version,
        op_kind,
    )?;
    Ok((opened.handle, opened.full_path, opened.table_branch))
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
fn recorded_row_addrs<'a>(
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
/// touched table commits at most one version per query. Compose mixed
/// operations by issuing separate atomic mutations (writes, then deletes), or a
/// branch + merge when one atomic commit is required. Allowing mixing would
/// instead demand an in-query delete view, pending pruning, and per-table
/// two-commit ordering in the hot mutation path — complexity this boundary
/// deliberately avoids.
fn enforce_no_mixed_destructive_constructive(ir: &super::write_plan::WritePlan) -> Result<()> {
    let mut has_constructive = false;
    let mut has_delete = false;
    for op in &ir.ops {
        match op {
            WriteOp::Insert { .. } | WriteOp::Update { .. } => {
                has_constructive = true;
            }
            WriteOp::Delete { .. } => {
                has_delete = true;
            }
        }
    }
    if has_constructive && has_delete {
        return Err(OmniError::manifest(format!(
            "mutation '{}' on the same query mixes inserts/updates and deletes; \
             split into separate mutations: (1) inserts and updates, then (2) deletes. \
             A query is deliberately constructive or destructive, not both, so its \
             read-your-writes stays unambiguous; run the two on a branch and merge \
             if you need them in one atomic commit.",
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
        let settings = self.effective(query_source)?;
        // A declared plan budget above the session's ceiling is refused
        // (`T89`) before anything is resolved or compiled.
        omnigraph_compiler::query::check::admit_plan_budget(&decl, settings.plan_budget_limit())
            .map_err(omnigraph_compiler::error::CompilerError::query)?;
        let (route, branch) = self
            .resolve_write_route(&decl.write_mode, branch, params, actor_id)
            .await?;
        let reader = SelectionReader {
            handle: self,
            settings: &settings,
        };
        self.mutate_with_current_actor(
            &branch,
            query_source,
            query_name,
            params,
            actor_id,
            expected_head,
            settings.stage_write_concurrency(),
            HistoryReleaseBytes(settings.history_release_bytes()),
            WriteBudget::from_settings(&settings),
            &route,
            &reader,
        )
        .await
    }

    /// The route of a declaration's write and the branch it addresses, after
    /// the engine-layer `change` gate on that branch; a child unattached
    /// write addresses its base's recorded target, a denial masked as not found.
    async fn resolve_write_route(
        &self,
        mode: &omnigraph_compiler::query::file::MutationWriteMode,
        branch: Option<&str>,
        params: &ParamMap,
        actor_id: Option<&str>,
    ) -> Result<(WriteRoute, String)> {
        use omnigraph_compiler::query::file::MutationWriteMode;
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

        let mut tables: Vec<WriteTable> = staging
            .pending
            .iter()
            .filter(|(_, pending)| !pending.batches.is_empty())
            .map(|(table, pending)| WriteTable {
                table: table.clone(),
                delta: DeltaClass::Upsert,
                rows: pending.batches.iter().map(|b| b.num_rows() as u64).sum(),
                deleted_ids: Vec::new(),
            })
            .chain(
                staging
                    .deleted_ids
                    .iter()
                    .filter(|(_, ids)| !ids.is_empty())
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

    /// The `read` gate of a write with a `match`, on the branch it writes.
    fn enforce_read_for_selection(&self, branch: &str, actor_id: Option<&str>) -> Result<()> {
        self.enforce(
            omnigraph_policy::PolicyAction::Read,
            &omnigraph_policy::ResourceScope::Branch(branch.to_string()),
            actor_id,
        )
        .map_err(|error| match error {
            OmniError::Policy(message) => OmniError::Policy(format!(
                "{message}; a write with a `match` reads branch '{branch}' to select its rows, \
                 so it needs `read` there as well as `change`"
            )),
            other => other,
        })
    }

    async fn mutate_with_current_actor(
        &self,
        branch: &str,
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
        actor_id: Option<&str>,
        expected_head: Option<&str>,
        stage_write_concurrency: usize,
        history_release_bytes: HistoryReleaseBytes,
        write_budget: WriteBudget,
        route: &WriteRoute,
        reader: &SelectionReader<'_>,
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
                query_source,
                query_name,
                &resolved_params,
                actor_id,
                expected_head,
                stage_write_concurrency,
                history_release_bytes,
                first_attempt,
                write_budget,
                route,
                reader,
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
        query_source: &str,
        query_name: &str,
        params: &ParamMap,
        actor_id: Option<&str>,
        expected_head: Option<&str>,
        stage_write_concurrency: usize,
        history_release_bytes: HistoryReleaseBytes,
        first_attempt: bool,
        write_budget: WriteBudget,
        route: &WriteRoute,
        reader: &SelectionReader<'_>,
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
        // Per-query staging accumulator. Inserts and updates push batches into
        // `pending`; deletes push predicates into `delete_predicates`. At the
        // boundary, `stage_all` prepares one exact transaction per touched table
        // and `commit_all` commits each as a detached version of its pinned
        // base (RFC 0067). The publisher then makes the complete result
        // graph-visible in one manifest CAS. Branch is threaded explicitly — no
        // coordinator swap.
        let mut staging = MutationStaging::new(write_budget);

        // Lower + validate up front so the touched-dataset set is known before
        // execution. A lowering/validation error returns exactly as it did
        // when this happened inside execute_named_mutation.
        // Updates, deletes and upserts depend on the stored rows. Only
        // unconditional inserts and whole-row replacements can proceed
        // across a new branch incarnation or schema (WriteAttempt::admit).
        // Treat a lowering failure conservatively so a changed schema on
        // a retry is reported as such.
        let lowered = self.lower_named_mutation(&txn.catalog, query_source, query_name);
        // An insert per row of a selection read selects rows too.
        let selects_rows = lowered.as_ref().map_or(true, |ir| {
            !ir.ops.iter().all(|op| {
                matches!(
                    op,
                    WriteOp::Insert {
                        mode: InsertMode::Insert | InsertMode::Replace,
                        ..
                    }
                ) && !op.reads_a_selection()
            })
        });
        // A write with a `match` reads the branch to select its rows, so it
        // needs `read` there as well as the `change` its route checked,
        // before any effect.
        if let Ok(ir) = &lowered
            && ir.selects_stored_rows
        {
            self.enforce_read_for_selection(&addressed, actor_id)?;
        }
        attempt.admit(&txn, selects_rows)?;
        let ir = lowered?;
        debug_assert!(
            route.agrees_with(&ir.write_mode),
            "the lowered write mode {:?} disagrees with the pre-parsed route",
            ir.write_mode
        );
        // The write sampled `now()` once before its first attempt; binding
        // reads that instant.
        let mut supplied = params.clone();
        let now = supplied.remove(NOW_PARAM_NAME).ok_or_else(|| {
            OmniError::manifest_internal("a write's parameters carry no bound now()")
        })?;
        let resolved_params = bind_params(&ir.params, &supplied, now)?;

        let exec_result = self
            .execute_named_mutation(
                &ir,
                &resolved_params,
                requested.as_deref(),
                &mut staging,
                &txn,
                reader,
            )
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
            staging.stage_all_with_concurrency(self, requested, stage_write_concurrency),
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
        // RFC 0067: every effect is a detached commit of its pinned base, so a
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

    /// Lower + validate a named mutation query into its IR.
    ///
    /// Hoisted out of [`Self::execute_named_mutation`] so the caller can
    /// inspect the IR before execution — specifically to compute the
    /// touched-dataset set (see [`Self::touched_table_keys`]) for up-front
    /// write-queue acquisition. Performs the same find → typecheck → lower
    /// → D₂ checks that execution previously did inline, so error behavior
    /// is unchanged.
    fn lower_named_mutation(
        &self,
        catalog: &omnigraph_compiler::catalog::Catalog,
        query_source: &str,
        query_name: &str,
    ) -> Result<super::write_plan::WritePlan> {
        let query_decl = omnigraph_compiler::find_named_query(query_source, query_name)
            .map_err(query_lookup_error)?;

        let ir = match omnigraph_compiler::query::check::check_query_decl(catalog, &query_decl)? {
            omnigraph_compiler::ir::core::CoreDecl::Write(write) => {
                super::write_plan::WritePlan::of(&write, catalog)?
            }
            omnigraph_compiler::ir::core::CoreDecl::Read(_) => {
                return Err(OmniError::manifest(
                    "mutation execution called on a read query; use query instead".to_string(),
                ));
            }
        };
        // D₂: reject mixed insert/update + delete before any I/O.
        enforce_no_mixed_destructive_constructive(&ir)?;
        Ok(ir)
    }

    async fn execute_named_mutation(
        &self,
        ir: &super::write_plan::WritePlan,
        params: &ParamMap,
        branch: Option<&str>,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
        reader: &SelectionReader<'_>,
    ) -> Result<MutationResult> {
        let mut total = MutationResult::default();
        // The node tables exactly one statement of this mutation writes. Only
        // there may an `update` stage a column patch: its pending batch omits
        // the unassigned Blob and vector columns, so no other write to the
        // table can join it in the one keyed write the table stages.
        let mut writes_per_node_type: HashMap<&str, usize> = HashMap::new();
        for op in &ir.ops {
            if let WriteOp::Insert {
                target: MutationTarget::Node { type_name },
                ..
            }
            | WriteOp::Update {
                target: MutationTarget::Node { type_name },
                ..
            }
            | WriteOp::Delete {
                target: MutationTarget::Node { type_name },
                ..
            } = op
            {
                *writes_per_node_type.entry(type_name.as_str()).or_default() += 1;
            }
        }
        // Statements of a group are contiguous and share one snapshot read.
        let mut selected = None;
        // A staged update or delete counts matching rows, including
        // unchanged ones. Only its group's constant keyed inserts use this.
        let mut matched = false;
        for op in &ir.ops {
            let result = match op {
                WriteOp::Insert {
                    mode,
                    target,
                    assignments,
                    rows,
                } => {
                    // A selected insert's maps stay charged until its rows
                    // are staged.
                    let (rows, _charge) = match rows {
                        InsertRows::IfMatched if !matched => continue,
                        InsertRows::IfMatched | InsertRows::Once => {
                            (vec![evaluate_assignments(assignments, params)?], None)
                        }
                        InsertRows::Selected(rows) => {
                            let read =
                                selection_rows(ir, rows.read, &mut selected, params, txn, reader)
                                    .await?;
                            let mut copy = super::blob_copy::BlobCopy::new(
                                &txn.base,
                                &txn.catalog,
                                params,
                                &ir.name,
                                staging.write_budget(),
                            );
                            let (rows, charge) = inserted_entities(
                                &ir.name,
                                &txn.catalog,
                                target,
                                assignments,
                                rows,
                                read,
                                params,
                                &mut copy,
                            )
                            .await?;
                            (rows, Some(charge))
                        }
                    };
                    let sole_node_write = matches!(
                        target,
                        MutationTarget::Node { type_name }
                            if writes_per_node_type.get(type_name.as_str()) == Some(&1)
                    ) && rows.len() == 1;
                    self.execute_insert(*mode, target, rows, branch, staging, txn, sole_node_write)
                        .await?
                }
                WriteOp::Update {
                    target,
                    assignments,
                    selection,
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
                    match selection {
                        Selection::Predicate(predicate) => {
                            self.execute_update(
                                target,
                                assignments,
                                UpdateSelection::Predicate(predicate),
                                params,
                                branch,
                                staging,
                                txn,
                                sole_write,
                                only_write,
                            )
                            .await?
                        }
                        Selection::Rows(rows) => {
                            let read =
                                selection_rows(ir, rows.read, &mut selected, params, txn, reader)
                                    .await?;
                            let mut copy = super::blob_copy::BlobCopy::new(
                                &txn.base,
                                &txn.catalog,
                                params,
                                &ir.name,
                                staging.write_budget(),
                            );
                            let entities =
                                selected_entities(&ir.name, target, rows, read, &mut copy).await?;
                            self.execute_update(
                                target,
                                assignments,
                                UpdateSelection::Entities(&entities),
                                params,
                                branch,
                                staging,
                                txn,
                                sole_write,
                                only_write,
                            )
                            .await?
                        }
                    }
                }
                WriteOp::Delete { target, selection } => match selection {
                    Selection::Predicate(predicate) => {
                        self.execute_delete(target, predicate, params, branch, staging, txn)
                            .await?
                    }
                    Selection::Rows(rows) => {
                        let read =
                            selection_rows(ir, rows.read, &mut selected, params, txn, reader)
                                .await?;
                        let mut copy = super::blob_copy::BlobCopy::new(
                            &txn.base,
                            &txn.catalog,
                            params,
                            &ir.name,
                            staging.write_budget(),
                        );
                        let entities =
                            selected_entities(&ir.name, target, rows, read, &mut copy).await?;
                        // A chunk of ids at a time, so no predicate the delete
                        // evaluates grows with the selection. The chunks are
                        // disjoint, and each statement's scan leaves out the
                        // rows an earlier one scheduled by their addresses,
                        // so the counts sum to the statement's own.
                        let mut result = MutationResult::default();
                        for chunk in entities.ids.chunks(PROBE_CHUNK_KEYS) {
                            let predicate = id_membership(chunk, txn.catalog.system_columns.id);
                            let one = self
                                .execute_delete(target, &predicate, params, branch, staging, txn)
                                .await?;
                            result.affected_nodes += one.affected_nodes;
                            result.affected_edges += one.affected_edges;
                        }
                        result
                    }
                },
            };
            if !matches!(op, WriteOp::Insert { .. }) {
                matched = result.affected_nodes != 0 || result.affected_edges != 0;
            }
            total.affected_nodes += result.affected_nodes;
            total.affected_edges += result.affected_edges;
        }
        Ok(total)
    }

    /// Stage one `insert`, `upsert` or `replace` statement's rows: each
    /// row's values become a one-row batch with its id (the canonical key id
    /// of a keyed type, a fresh ULID otherwise), and the statement opens its
    /// table once, after its first row is built, however many rows its group
    /// gave it. Each row is admitted to the staging as it is built, so the
    /// write budget stops the statement at the row that passes it rather than
    /// after every row's decoded Blob payload is held.
    ///
    /// On a keyed type the mode decides what an existing key does. `insert`
    /// refuses it with `KeyConflict`: a key an earlier statement of the write
    /// staged is refused here, and a committed one by the strict insert's
    /// preflight when the table stages, or by the probe of the table's strict
    /// ids when another statement made it an upsert. `replace` stages the
    /// whole row, an omitted nullable property null. `upsert` stages the row
    /// with the properties it omits filled from the row its key replaces
    /// ([`super::upsert`]). A type with no key only creates.
    #[allow(clippy::too_many_arguments)]
    async fn execute_insert(
        &self,
        insert_mode: InsertMode,
        target: &MutationTarget,
        rows: Vec<HashMap<String, Literal>>,
        branch: Option<&str>,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
        sole_node_write: bool,
    ) -> Result<MutationResult> {
        let catalog = &txn.catalog;
        let updated_type = UpdatedType::of(catalog, target)?;
        let schema = updated_type.arrow_schema.clone();
        let blob_props = updated_type.blob_properties;
        let has_key = updated_type.key.is_some();
        let table_key = updated_type.table_key.clone();
        // The type checker refuses `upsert` and `replace` on a type with no
        // key, so a keyless statement is an `insert` and only creates.
        let keyed_mode = has_key.then_some(insert_mode);
        let (insert_kind, mode) = match keyed_mode {
            Some(InsertMode::Upsert | InsertMode::Replace) => {
                (crate::db::MutationOpKind::Merge, PendingMode::Upsert)
            }
            Some(InsertMode::Insert) | None => {
                (crate::db::MutationOpKind::Insert, PendingMode::StrictInsert)
            }
        };
        let system_columns = catalog.system_columns;
        let mut staged = 0usize;
        // `upsert` rows that omit a property wait here, a bounded run at a
        // time, so the stored rows they keep values from are read once per
        // run.
        let mut keeping: Vec<RecordBatch> = Vec::new();
        let mut keeping_ids: HashSet<String> = HashSet::new();
        let mut keeping_omitted = HashSet::<String>::default();
        for resolved in rows {
            refuse_null_on_required(target.type_name(), &schema, &resolved)?;
            let id = match target {
                MutationTarget::Node { type_name } => {
                    node_insert_id(catalog, type_name, &resolved)?
                }
                MutationTarget::Edge { type_name } => {
                    edge_insert_id(catalog, type_name, &resolved)?
                }
            };
            if keyed_mode == Some(InsertMode::Insert)
                && staging.pending_holds_id(&table_key, system_columns.id, &id)?
            {
                return Err(OmniError::key_conflict(&table_key, id));
            }
            // Every row of one statement names the same properties, so the
            // rows of an `upsert` share one relaxed shape.
            let omitted = (keyed_mode == Some(InsertMode::Upsert))
                .then(|| insert_omitted_cells(&schema, &resolved, system_columns))
                .filter(|omitted| !omitted.is_empty());
            if staged == 0 {
                let (_handle, _full_path, _table_branch) = open_table_for_mutation(
                    self,
                    staging,
                    branch,
                    &table_key,
                    insert_kind,
                    Some(txn),
                )
                .await?;
            }
            // A single node can patch its supplied columns on a hit. A miss
            // creates a complete row, without a second lookup for omissions.
            let mut omitted = omitted;
            if sole_node_write
                && omitted.is_some()
                && let Some(plan) =
                    column_patch_plan(&updated_type, &schema, &resolved, system_columns.id, false)?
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
                let matches = Box::pin(self.storage().scan_update_matches(
                    &pinned,
                    &plan.request,
                    id_in_list_expr(std::slice::from_ref(&id), system_columns.id),
                    budget,
                ))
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
                        blob_props,
                        staging.write_budget(),
                        None,
                    )?;
                    if patch {
                        staging.append_column_patch(&table_key, updated, plan.patch_columns)?;
                    } else {
                        staging.append_successors(
                            &table_key,
                            schema.clone(),
                            updated,
                            system_columns.id,
                        )?;
                    }
                    staged += 1;
                    continue;
                }
                omitted = None;
            }
            let batch = build_insert_batch(
                &schema,
                &id,
                &resolved,
                blob_props,
                system_columns,
                staging.write_budget(),
                omitted.as_ref(),
            )?;
            staged += 1;
            if let Some(omitted) = omitted {
                // A run ends before a second row of one key, which must see
                // the first, and after a row holding Blob bytes, so a run
                // never holds more than one row's decoded payload.
                if keeping_ids.contains(&id) {
                    self.stage_keeping_omitted(
                        target,
                        &schema,
                        &table_key,
                        std::mem::take(&mut keeping),
                        &keeping_omitted,
                        txn,
                        staging,
                    )
                    .await?;
                    keeping_ids.clear();
                }
                let holds_payload = crate::table_store::write_batch_bytes(&batch)?.payload > 0;
                keeping_omitted = omitted;
                keeping.push(batch);
                keeping_ids.insert(id);
                if holds_payload || keeping.len() >= KEEP_OMITTED_RUN_ROWS {
                    self.stage_keeping_omitted(
                        target,
                        &schema,
                        &table_key,
                        std::mem::take(&mut keeping),
                        &keeping_omitted,
                        txn,
                        staging,
                    )
                    .await?;
                    keeping_ids.clear();
                }
                continue;
            }
            match keyed_mode {
                Some(InsertMode::Upsert | InsertMode::Replace) => staging.append_successors(
                    &table_key,
                    schema.clone(),
                    batch,
                    system_columns.id,
                )?,
                Some(InsertMode::Insert) => {
                    staging.append_strict_keyed(&table_key, schema.clone(), batch, id)?
                }
                None => staging.append_batch(&table_key, schema.clone(), mode, batch)?,
            }
        }
        if !keeping.is_empty() {
            self.stage_keeping_omitted(
                target,
                &schema,
                &table_key,
                keeping,
                &keeping_omitted,
                txn,
                staging,
            )
            .await?;
        }
        Ok(match target {
            MutationTarget::Node { .. } => MutationResult {
                affected_nodes: staged,
                affected_edges: 0,
            },
            MutationTarget::Edge { .. } => {
                if staged > 0 {
                    self.invalidate_graph_index_for([table_key.as_str()]).await;
                }
                MutationResult {
                    affected_nodes: 0,
                    affected_edges: staged,
                }
            }
        })
    }

    /// Fill a run of `upsert` rows that omit properties from the rows their
    /// keys replace and stage each as its key's next version.
    #[allow(clippy::too_many_arguments)]
    async fn stage_keeping_omitted(
        &self,
        target: &MutationTarget,
        schema: &SchemaRef,
        table_key: &str,
        rows: Vec<RecordBatch>,
        omitted: &HashSet<String>,
        txn: &crate::db::WriteTxn,
        staging: &mut MutationStaging,
    ) -> Result<()> {
        let Some(first) = rows.first() else {
            return Ok(());
        };
        let run = arrow_select::concat::concat_batches(&first.schema(), &rows)
            .map_err(OmniError::arrow_internal)?;
        drop(rows);
        let id_column = txn.catalog.system_columns.id;
        let supplied = schema
            .fields()
            .iter()
            .map(|field| {
                arrow_array::BooleanArray::from(vec![
                    !omitted.contains(field.name());
                    run.num_rows()
                ])
            })
            .collect::<Vec<_>>();
        let budget = PendingScanBudget::new(
            table_key,
            staging.pending_resource_usage(table_key)?,
            staging.write_budget(),
        );
        let filled = super::upsert::fill_rows(
            self,
            txn,
            table_key,
            run,
            &supplied,
            budget,
            staging.pending_batches(table_key),
        )
        .await?;
        for (field, column) in schema.fields().iter().zip(filled.columns()) {
            if !field.is_nullable() && column.null_count() > 0 {
                return Err(OmniError::manifest(format!(
                    "missing required property '{}': `upsert` creates a new {}",
                    field.name(),
                    target.type_name()
                )));
            }
        }
        let filled = RecordBatch::try_new(schema.clone(), filled.columns().to_vec())
            .map_err(OmniError::arrow_internal)?;
        staging.append_successors(table_key, schema.clone(), filled, id_column)
    }

    /// The counts an `update` of `affected` rows reports, on the side its
    /// target's kind names; an edge update also drops the graph index its
    /// table feeds, as an edge insert does.
    async fn updated(
        &self,
        target: &MutationTarget,
        table_key: &str,
        affected: usize,
    ) -> MutationResult {
        match target {
            MutationTarget::Node { .. } => MutationResult {
                affected_nodes: affected,
                affected_edges: 0,
            },
            MutationTarget::Edge { .. } => {
                if affected > 0 {
                    self.invalidate_graph_index_for([table_key]).await;
                }
                MutationResult {
                    affected_nodes: 0,
                    affected_edges: affected,
                }
            }
        }
    }

    async fn execute_update(
        &self,
        target: &MutationTarget,
        assignments: &[Assignment],
        selection: UpdateSelection<'_>,
        params: &ParamMap,
        branch: Option<&str>,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
        sole_write: bool,
        only_write: bool,
    ) -> Result<MutationResult> {
        let catalog = &txn.catalog;
        let type_name = target.type_name();
        let node_type = UpdatedType::of(catalog, target)?;
        let row_values = match selection {
            UpdateSelection::Predicate(_) => None,
            UpdateSelection::Entities(entities) => Some(&entities.values),
        };

        // Reject updates to every @key component — physical identity is the
        // canonical typed tuple, so changing even a non-leading component
        // without changing `id` would make the row unreachable by its key.
        if let Some(key_properties) = node_type.key.as_ref() {
            if let Some(key_prop) = key_properties.iter().find(|key_prop| {
                assignments.iter().any(|a| a.property == key_prop.as_str())
                    || row_values.is_some_and(|values| values.assigns(key_prop))
            }) {
                return Err(OmniError::manifest(format!(
                    "cannot update @key property '{}' — delete and re-insert instead",
                    key_prop
                )));
            }
        }

        let schema = node_type.arrow_schema.clone();
        let own_pred_expr = match selection {
            UpdateSelection::Predicate(predicate) => {
                Some(mutation_predicate_expr(predicate, params, &schema)?)
            }
            UpdateSelection::Entities(_) => None,
        };
        // Resolved before the table is opened, so a null on a non-nullable
        // property is refused even when the predicate matches no row.
        let resolved = resolve_assignments(type_name, &schema, assignments, params)?;
        if let Some(values) = row_values {
            values.refuse_null_on_required(type_name, &schema)?;
        }
        let blob_props = node_type.blob_properties.clone();
        preflight_blob_assignments(&resolved, &blob_props, 1, staging.write_budget())?;
        if matches!(selection, UpdateSelection::Entities(entities) if entities.ids.is_empty()) {
            return Ok(MutationResult::default());
        }
        // Catalog order is kept: `concat_match_batches_to_schema` binds by
        // position. A Blob a row value assigns is left out as a constant's
        // is: its old cell is never read.
        let assigned_blobs = schema
            .fields()
            .iter()
            .filter(|field| {
                blob_props.contains(field.name())
                    && (resolved.contains_key(field.name())
                        || row_values.is_some_and(|values| values.assigns(field.name())))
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

        let table_key = node_type.table_key.clone();
        let membership;
        let (predicate, pred_expr) = match (selection, own_pred_expr) {
            (UpdateSelection::Predicate(predicate), Some(pred_expr)) => (predicate, pred_expr),
            (UpdateSelection::Entities(entities), _) => {
                // Every selected entity is a row of the pinned snapshot, so
                // the update stages at least one row per id, and one table
                // stages at most `KEYED_WRITE_MAX_ROWS`: a larger selection
                // is refused here, before the predicate of its ids is built
                // or scanned, as its staging would refuse it afterwards. So
                // the predicate carries at most that many ids.
                staging.admit_keyed_rows(&table_key, entities.ids.len())?;
                membership = id_membership(&entities.ids, catalog.system_columns.id);
                let pred_expr = mutation_predicate_expr(&membership, params, &schema)?;
                (&membership, pred_expr)
            }
            (UpdateSelection::Predicate(_), None) => {
                return Err(OmniError::manifest_internal(
                    "an update's own predicate was not converted",
                ));
            }
        };
        let (handle, _full_path, _table_branch) = open_table_for_mutation(
            self,
            staging,
            branch,
            &table_key,
            crate::db::MutationOpKind::Update,
            Some(txn),
        )
        .await?;
        // Update is a STRICT op, so collapse #1 never skips its open — the
        // handle is always `Some` (and it's needed for the committed scan below).
        let ds = handle.expect("strict Update op always opens its dataset");
        // As for a delete: a `<key> = v` conjunct also selects the derived
        // `id = v`, so with an id BTREE the match scan narrows through the
        // index instead of reading the key column of every fragment.
        let pred_expr = match key_id_conjunct(self, &ds, type_name, predicate, params, txn).await? {
            Some(id_conjunct) => pred_expr.and(id_conjunct),
            None => pred_expr,
        };

        // The plan reads the assigned columns and the widest value each one
        // takes, a per-row value at its widest.
        let planned = match row_values {
            Some(values) => values.widest(&schema, &resolved, node_type.blob_properties)?,
            None => resolved.clone(),
        };
        let id_column = catalog.system_columns.id;
        if let Some(plan) = sole_write
            .then(|| column_patch_plan(&node_type, &schema, &planned, id_column, only_write))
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
                        row_values,
                    )?;
                    let updated = apply_row_values(
                        updated,
                        row_values,
                        id_column,
                        &blob_props,
                        staging.write_budget(),
                    )?;
                    let updated = rows_that_change(&matched, updated, &resolved, row_values)?;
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
                        row_values,
                    )?;
                    let updated = apply_row_values(
                        updated,
                        row_values,
                        id_column,
                        &blob_props,
                        staging.write_budget(),
                    )?;
                    let updated = rows_that_change(&matched, updated, &resolved, row_values)?;
                    let updated_schema = updated.schema();
                    // A refused row rewrite takes the patch, so admission
                    // never depends on the mode (`append_successors` refuses
                    // before it stages anything). This is the one decision over the
                    // final batch, assignments applied: the scan's descriptor
                    // check and trial account only stop early, to skip payload
                    // reads and to bound the rows held while they are built,
                    // and both start from this staging's usage
                    // (`pending_resource_usage`) and charge the same
                    // `write_batch_bytes`. `UpdateRowsOverBudget` in the DST
                    // storage-cost golden pins this path's cost.
                    match staging.append_successors(&table_key, updated_schema, updated, id_column)
                    {
                        Err(OmniError::ResourceLimitExceeded { .. }) => {
                            stage_patch(staging, vec![matched])?;
                        }
                        result => result?,
                    }
                }
            }
            return Ok(self.updated(target, &table_key, affected_count).await);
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
            row_values,
        )?;
        let updated = apply_row_values(
            updated,
            row_values,
            id_column,
            &blob_props,
            staging.write_budget(),
        )?;
        let updated = rows_that_change(&matched, updated, &resolved, row_values)?;
        // Validation (value/enum/unique) runs end-of-query via the evaluator.

        // The updated rows replace their ids' earlier pending versions, so
        // the pending table stays one current version per id: the next
        // statement's read, whole-write validation and staging see that.
        let updated_schema = updated.schema();
        staging.append_successors(&table_key, updated_schema, updated, id_column)?;

        Ok(self.updated(target, &table_key, affected_count).await)
    }

    async fn execute_delete(
        &self,
        target: &MutationTarget,
        predicate: &IRExpr,
        params: &ParamMap,
        branch: Option<&str>,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
    ) -> Result<MutationResult> {
        match target {
            MutationTarget::Node { type_name } => {
                self.execute_delete_node(type_name, predicate, params, branch, staging, txn)
                    .await
            }
            MutationTarget::Edge { type_name } => {
                self.execute_delete_edge(type_name, predicate, params, branch, staging, txn)
                    .await
            }
        }
    }

    async fn execute_delete_node(
        &self,
        type_name: &str,
        predicate: &IRExpr,
        params: &ParamMap,
        branch: Option<&str>,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
    ) -> Result<MutationResult> {
        let node_type = txn.catalog.node_types.get(type_name).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "checked mutation node type '{type_name}' is missing from catalog"
            ))
        })?;
        let pred_expr = mutation_predicate_expr(predicate, params, &node_type.arrow_schema)?;

        let table_key = format!("node:{}", type_name);
        let (handle, _full_path, _table_branch) = open_table_for_mutation(
            self,
            staging,
            branch,
            &table_key,
            crate::db::MutationOpKind::Delete,
            Some(txn),
        )
        .await?;
        // Delete is a STRICT op, so collapse #1 never skips its open.
        let ds = handle.expect("strict Delete op always opens its dataset");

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
        scan_deleted_ids(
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
            return Ok(MutationResult {
                affected_nodes: 0,
                affected_edges: 0,
            });
        }

        let affected_nodes = deleted_ids.len();

        // Record the node delete as a staged predicate. D₂ keeps inserts and
        // deletes from coexisting in one query, so this table carries no
        // pending write batches; `stage_all` turns the predicate into one
        // `stage_delete` (a deletion-vector transaction) that advances Lance
        // HEAD only at the unified end-of-query commit — no inline residual.
        // `open_table_for_mutation` above already captured the table's
        // path/version/op-kind via `ensure_path`.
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
            let (edge_handle, _edge_full_path, _edge_table_branch) = open_table_for_mutation(
                self,
                staging,
                branch,
                &edge_table_key,
                crate::db::MutationOpKind::Delete,
                Some(txn),
            )
            .await?;
            // Delete is a STRICT op, so collapse #1 never skips its open.
            let edge_ds = edge_handle.expect("strict Delete op always opens its dataset");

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

        Ok(MutationResult {
            affected_nodes,
            affected_edges,
        })
    }

    async fn execute_delete_edge(
        &self,
        type_name: &str,
        predicate: &IRExpr,
        params: &ParamMap,
        branch: Option<&str>,
        staging: &mut MutationStaging,
        txn: &crate::db::WriteTxn,
    ) -> Result<MutationResult> {
        let edge_type = txn.catalog.edge_types.get(type_name).ok_or_else(|| {
            OmniError::manifest_internal(format!(
                "checked mutation edge type '{type_name}' is missing from catalog"
            ))
        })?;
        let pred_expr = mutation_predicate_expr(predicate, params, &edge_type.arrow_schema)?;

        let table_key = format!("edge:{}", type_name);
        let (handle, _full_path, _table_branch) = open_table_for_mutation(
            self,
            staging,
            branch,
            &table_key,
            crate::db::MutationOpKind::Delete,
            Some(txn),
        )
        .await?;
        // Delete is a STRICT op, so collapse #1 never skips its open.
        let ds = handle.expect("strict Delete op always opens its dataset");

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
        scan_deleted_ids(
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

        Ok(MutationResult {
            affected_nodes: 0,
            affected_edges: affected,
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
        let Some((left, omnigraph_compiler::query::value::CompOp::Eq, right)) =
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
struct DeletedRowsRead<'r, 'm> {
    filter: Option<Expr>,
    fragments: Option<Vec<lance_table::format::Fragment>>,
    matcher: Option<&'r crate::validate::EndpointMatch<'m>>,
}

impl DeletedRowsRead<'_, '_> {
    fn filtered(filter: Expr) -> Self {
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
async fn scan_deleted_ids(
    db: &Omnigraph,
    snapshot: &SnapshotHandle,
    id_column: &str,
    read: DeletedRowsRead<'_, '_>,
    scheduled: Option<&RowAddrTreeMap>,
    budget: &mut DeletedIdBudget,
    removed: &mut Vec<String>,
    addrs: &mut RowAddrTreeMap,
) -> Result<()> {
    // An identity equality alone reaches Lance; the rest of the filter is
    // rechecked on the row it returns (`split_identity_probe`).
    let (filter, recheck) = match read.filter {
        Some(filter) => match crate::table_store::split_identity_probe(&filter, id_column) {
            Some((probe, recheck)) => (Some(probe), Some(recheck)),
            None => (Some(filter), None),
        },
        None => (None, None),
    };
    let recheck_columns: Vec<String> = recheck
        .iter()
        .flat_map(|recheck| recheck.column_refs())
        .map(|column| column.name.clone())
        .collect();
    // The id column first: the walk reads it as column 0.
    let mut projection: Vec<&str> = std::iter::once(id_column)
        .chain(read.matcher.iter().flat_map(|matcher| matcher.columns()))
        .collect();
    for column in &recheck_columns {
        if !projection.contains(&column.as_str()) {
            projection.push(column);
        }
    }
    let mut stream = db
        .storage()
        .scan_filtered_row_addrs(snapshot, &projection, filter, read.fragments)
        .await?;
    let mut scanned = RowAddrTreeMap::new();
    let mut found = Vec::new();
    while let Some(batch) = stream.try_next().await.map_err(OmniError::storage)? {
        let batch = match &recheck {
            Some(recheck) => crate::table_store::recheck_batch(batch, recheck)?,
            None => batch,
        };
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
    Ok(())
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
    use crate::exec::write_plan::{Assignment, WritePlan};
    use crate::loader::LoadMode;
    use omnigraph_compiler::ir::IRExpr;
    use omnigraph_compiler::ir::coerce;
    use omnigraph_compiler::query::value::{BinaryOp, CompOp, Literal};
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
        let assignment = |property: &str, text: &str| Assignment {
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
        let mutation = |op: WriteOp| WritePlan {
            name: "q".into(),
            params: Vec::new(),
            ops: vec![op],
            write_mode: omnigraph_compiler::query::file::MutationWriteMode::Publish,
            selections: Vec::new(),
            selects_stored_rows: false,
        };
        let settings = SessionSettings::default();
        let reader = SelectionReader {
            handle: &db,
            settings: &settings,
        };
        for (ir, is_insert) in [
            (
                mutation(WriteOp::Insert {
                    mode: omnigraph_compiler::query::syntax::InsertMode::Replace,
                    target: target.clone(),
                    assignments: vec![
                        assignment("from", "a"),
                        assignment("to", "b"),
                        assignment("label", "new"),
                    ],
                    rows: InsertRows::Once,
                }),
                true,
            ),
            (
                mutation(WriteOp::Delete {
                    target: target.clone(),
                    selection: Selection::Predicate(label_is("existing")),
                }),
                false,
            ),
        ] {
            let retained = match &ir.ops[0] {
                WriteOp::Insert { target, .. } | WriteOp::Delete { target, .. } => target,
                other => panic!("unexpected operation: {other:?}"),
            };
            assert_eq!(retained, &target);
            let mut staging = MutationStaging::default();
            let result = db
                .execute_named_mutation(&ir, &ParamMap::new(), None, &mut staging, &txn, &reader)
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

        let ir = mutation(WriteOp::Update {
            target: target.clone(),
            assignments: vec![assignment("label", "changed")],
            selection: Selection::Predicate(label_is("existing")),
        });
        let WriteOp::Update {
            target: retained, ..
        } = &ir.ops[0]
        else {
            panic!("expected update");
        };
        assert_eq!(retained, &target);
        // An update takes the edge type too, and writes only its table.
        let mut staging = MutationStaging::default();
        let result = db
            .execute_named_mutation(&ir, &ParamMap::new(), None, &mut staging, &txn, &reader)
            .await
            .unwrap();
        assert_eq!((result.affected_nodes, result.affected_edges), (0, 1));
        assert_eq!(staging.paths.len(), 1);
        assert!(staging.paths.contains_key("edge:Shared"));
        assert!(staging.pending_batches("node:Shared").is_empty());
        assert!(staging.deleted_ids.is_empty());
    }
}
