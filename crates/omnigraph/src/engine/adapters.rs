//! GQ return expressions as DataFusion `PhysicalExpr`s over the wide batch.
//! Two adapters are equal when they print the same GQ text and belong to the
//! same lowering.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use arrow_schema::{Field, FieldRef, Schema};
use datafusion::common::Result as DfResult;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::ColumnarValue;
use omnigraph_compiler::ir::{IRExpr, ParamMap};
use omnigraph_compiler::types::ExprType;

use super::expr::{ProjectionContext, evaluate_projection, identity_column};
use super::operators::external;
use crate::error::Result;

static NEXT_LOWERING: AtomicU64 = AtomicU64::new(0);

/// The id a lowering stamps on every adapter it builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct LoweringId(u64);

impl LoweringId {
    pub(super) fn next() -> Self {
        Self(NEXT_LOWERING.fetch_add(1, Ordering::Relaxed))
    }
}

/// What a return expression projects: the expression itself, or the
/// binding's identity column for `count($v)`.
#[derive(Debug, Clone)]
pub(super) enum Projected {
    Expression(IRExpr, ExprType),
    Identity(String),
}

impl Projected {
    fn text(&self) -> String {
        match self {
            Self::Identity(variable) => format!("count(${variable})"),
            Self::Expression(expr, _) => expr.to_string(),
        }
    }
}

/// A GQ return expression as a `PhysicalExpr` over the wide batch.
pub(super) struct GqProjectionExpr {
    projected: Projected,
    params: Arc<ParamMap>,
    ctx: Arc<ProjectionContext>,
    text: String,
    lowering: LoweringId,
}

impl GqProjectionExpr {
    pub(super) fn new(
        projected: Projected,
        params: Arc<ParamMap>,
        ctx: Arc<ProjectionContext>,
        lowering: LoweringId,
    ) -> Self {
        let text = projected.text();
        Self {
            projected,
            params,
            ctx,
            text,
            lowering,
        }
    }

    fn project(&self, batch: &RecordBatch) -> Result<(String, arrow_array::ArrayRef)> {
        match &self.projected {
            Projected::Identity(variable) => identity_column(batch, variable, &self.ctx),
            Projected::Expression(expr, _) => {
                evaluate_projection(batch, expr, &self.params, &self.ctx)
            }
        }
    }
}

impl fmt::Debug for GqProjectionExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GqProjectionExpr({})", self.text)
    }
}

impl fmt::Display for GqProjectionExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl PartialEq for GqProjectionExpr {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text && self.lowering == other.lowering
    }
}

impl Eq for GqProjectionExpr {}

impl Hash for GqProjectionExpr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.text.hash(state);
        self.lowering.hash(state);
    }
}

impl PhysicalExpr for GqProjectionExpr {
    /// The compiler's stored projection type, independent of bound values and
    /// of whether the input happens to contain any rows.
    fn return_field(&self, input_schema: &Schema) -> DfResult<FieldRef> {
        let field = match &self.projected {
            // Null on a row an `optional` kept without a match, which
            // `count($v)` does not count.
            Projected::Identity(variable) => {
                Field::new(variable, arrow_schema::DataType::Utf8, true)
            }
            Projected::Expression(_, ty) => {
                self.ctx.declared_field(&self.text, ty).map_err(external)?
            }
        };
        if let Projected::Expression(
            IRExpr::PropAccess {
                variable,
                property,
                ty: _,
            },
            _,
        ) = &self.projected
        {
            let name = format!("{variable}.{property}");
            let actual = input_schema
                .field_with_name(&name)
                .map_err(|error| external(crate::error::OmniError::arrow_internal(error)))?;
            if actual.data_type() != field.data_type() {
                return Err(external(crate::error::OmniError::manifest_internal(
                    format!("property {name} disagrees with its input field"),
                )));
            }
        }
        Ok(Arc::new(field))
    }

    fn evaluate(&self, batch: &RecordBatch) -> DfResult<ColumnarValue> {
        let (_, array) = self.project(batch).map_err(external)?;
        let expected = self.return_field(batch.schema().as_ref())?;
        if array.data_type() != expected.data_type()
            || !expected.is_nullable() && array.null_count() != 0
        {
            return Err(external(crate::error::OmniError::manifest_internal(
                format!(
                    "projection {} violates declared field {expected:?}",
                    self.text
                ),
            )));
        }
        Ok(ColumnarValue::Array(array))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> DfResult<Arc<dyn PhysicalExpr>> {
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

/// A value under the identity grouping, `distinct` and `count(distinct)`
/// read (the reference interpreter's `identical`): two floats are one value
/// only when they are one bit pattern, so `-0.0` and `0.0` stay apart where a
/// comparison finds them equal. DataFusion's grouping folds `-0.0` into `0.0`
/// (and stores the folded group as `0.0`), so a group key whose type holds a
/// float groups by this key instead, every `F32` and `F64` leaf (inside
/// lists too) replaced by its bits as `I32` or `I64`, and the key is mapped
/// back above the aggregate (`IdentityKeyAggregateExec`). `value_type` is
/// the type of the value side.
#[derive(Debug, Clone)]
pub(super) struct FloatIdentityKey {
    child: Arc<dyn PhysicalExpr>,
    value_type: arrow_schema::DataType,
}

impl FloatIdentityKey {
    pub(super) fn new(child: Arc<dyn PhysicalExpr>, value_type: arrow_schema::DataType) -> Self {
        Self { child, value_type }
    }

    /// The identity key type of `value_type`, the same type when it holds no
    /// float.
    pub(super) fn key_type(value_type: &arrow_schema::DataType) -> arrow_schema::DataType {
        use arrow_schema::DataType;
        match value_type {
            DataType::Float32 => DataType::Int32,
            DataType::Float64 => DataType::Int64,
            DataType::List(item) => DataType::List(Self::key_field(item)),
            DataType::LargeList(item) => DataType::LargeList(Self::key_field(item)),
            DataType::FixedSizeList(item, size) => {
                DataType::FixedSizeList(Self::key_field(item), *size)
            }
            other => other.clone(),
        }
    }

    fn key_field(item: &FieldRef) -> FieldRef {
        Arc::new(
            item.as_ref()
                .clone()
                .with_data_type(Self::key_type(item.data_type())),
        )
    }

    /// `array` mapped between `from` and `to`, two types `key_type` relates.
    pub(super) fn map(
        array: &arrow_array::ArrayRef,
        to: &arrow_schema::DataType,
    ) -> std::result::Result<arrow_array::ArrayRef, arrow_schema::ArrowError> {
        use arrow_array::cast::AsArray;
        use arrow_array::types::{Float32Type, Float64Type, Int32Type, Int64Type};
        use arrow_array::{
            Array, FixedSizeListArray, Float32Array, Float64Array, Int32Array, Int64Array,
            LargeListArray, ListArray,
        };
        use arrow_schema::DataType;
        let nulls = array.nulls().cloned();
        Ok(match (array.data_type(), to) {
            (DataType::Float32, DataType::Int32) => Arc::new(Int32Array::new(
                array
                    .as_primitive::<Float32Type>()
                    .values()
                    .iter()
                    .map(|value| value.to_bits() as i32)
                    .collect(),
                nulls,
            )),
            (DataType::Float64, DataType::Int64) => Arc::new(Int64Array::new(
                array
                    .as_primitive::<Float64Type>()
                    .values()
                    .iter()
                    .map(|value| value.to_bits() as i64)
                    .collect(),
                nulls,
            )),
            (DataType::Int32, DataType::Float32) => Arc::new(Float32Array::new(
                array
                    .as_primitive::<Int32Type>()
                    .values()
                    .iter()
                    .map(|bits| f32::from_bits(*bits as u32))
                    .collect(),
                nulls,
            )),
            (DataType::Int64, DataType::Float64) => Arc::new(Float64Array::new(
                array
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .map(|bits| f64::from_bits(*bits as u64))
                    .collect(),
                nulls,
            )),
            (DataType::List(_), DataType::List(item)) => {
                let list = array.as_list::<i32>();
                Arc::new(ListArray::try_new(
                    Arc::clone(item),
                    list.offsets().clone(),
                    Self::map(list.values(), item.data_type())?,
                    nulls,
                )?)
            }
            (DataType::LargeList(_), DataType::LargeList(item)) => {
                let list = array.as_list::<i64>();
                Arc::new(LargeListArray::try_new(
                    Arc::clone(item),
                    list.offsets().clone(),
                    Self::map(list.values(), item.data_type())?,
                    nulls,
                )?)
            }
            (DataType::FixedSizeList(_, _), DataType::FixedSizeList(item, size)) => {
                let list = array.as_fixed_size_list();
                Arc::new(FixedSizeListArray::try_new(
                    Arc::clone(item),
                    *size,
                    Self::map(list.values(), item.data_type())?,
                    nulls,
                )?)
            }
            (from, to) if from == to => Arc::clone(array),
            (from, to) => {
                return Err(arrow_schema::ArrowError::InvalidArgumentError(format!(
                    "no identity key maps {from} to {to}"
                )));
            }
        })
    }

    fn output_type(&self) -> arrow_schema::DataType {
        Self::key_type(&self.value_type)
    }
}

impl PartialEq for FloatIdentityKey {
    fn eq(&self, other: &Self) -> bool {
        self.child.as_ref() == other.child.as_ref() && self.value_type == other.value_type
    }
}

impl Eq for FloatIdentityKey {}

impl Hash for FloatIdentityKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.child.as_ref().hash(state);
        self.value_type.hash(state);
    }
}

impl fmt::Display for FloatIdentityKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "identity_key({})", self.child)
    }
}

impl PhysicalExpr for FloatIdentityKey {
    fn return_field(&self, input_schema: &Schema) -> DfResult<FieldRef> {
        let child = self.child.return_field(input_schema)?;
        Ok(Arc::new(
            child.as_ref().clone().with_data_type(self.output_type()),
        ))
    }

    fn evaluate(&self, batch: &RecordBatch) -> DfResult<ColumnarValue> {
        let array = self.child.evaluate(batch)?.into_array(batch.num_rows())?;
        Ok(ColumnarValue::Array(Self::map(
            &array,
            &self.output_type(),
        )?))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.child]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> DfResult<Arc<dyn PhysicalExpr>> {
        let child = children.pop().ok_or_else(|| {
            datafusion::error::DataFusionError::Internal(
                "an identity key has one child".to_string(),
            )
        })?;
        Ok(Arc::new(Self {
            child,
            value_type: self.value_type.clone(),
        }))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[cfg(test)]
mod identity_key_tests {
    use super::*;
    use arrow_array::builder::{Float64Builder, ListBuilder};
    use arrow_array::{Array, ArrayRef, Float32Array, Float64Array};
    use arrow_schema::DataType;

    /// A key keeps `-0.0` and `0.0` apart and maps back to the same bits,
    /// nulls included, for floats alone and inside a list.
    #[test]
    fn identity_keys_round_trip_and_keep_signed_zeros_apart() {
        let floats: ArrayRef = Arc::new(Float64Array::from(vec![Some(-0.0), Some(0.0), None]));
        let key = FloatIdentityKey::map(&floats, &DataType::Int64).unwrap();
        let bits = key
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_ne!(bits.value(0), bits.value(1));
        assert!(bits.is_null(2));
        let back = FloatIdentityKey::map(&key, &DataType::Float64).unwrap();
        let back = back.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(back.value(0).to_bits(), (-0.0f64).to_bits());
        assert_eq!(back.value(1).to_bits(), 0.0f64.to_bits());
        assert!(back.is_null(2));

        let singles: ArrayRef = Arc::new(Float32Array::from(vec![-0.0f32, 0.0]));
        let key_type = FloatIdentityKey::key_type(singles.data_type());
        assert_eq!(key_type, DataType::Int32);
        let back = FloatIdentityKey::map(
            &FloatIdentityKey::map(&singles, &key_type).unwrap(),
            &DataType::Float32,
        )
        .unwrap();
        let back = back.as_any().downcast_ref::<Float32Array>().unwrap();
        assert_eq!(back.value(0).to_bits(), (-0.0f32).to_bits());

        let mut lists = ListBuilder::new(Float64Builder::new());
        lists.values().append_value(-0.0);
        lists.append(true);
        lists.values().append_value(0.0);
        lists.append(true);
        lists.append(false);
        let lists: ArrayRef = Arc::new(lists.finish());
        let key_type = FloatIdentityKey::key_type(lists.data_type());
        let key = FloatIdentityKey::map(&lists, &key_type).unwrap();
        assert_eq!(key.data_type(), &key_type);
        assert!(key.is_null(2));
        let back = FloatIdentityKey::map(&key, lists.data_type()).unwrap();
        assert_eq!(back.to_data(), lists.to_data());
    }
}
