//! `FloatOrderAggregateExec`: an `AggregateExec` whose float group keys and
//! float extrema follow GQ's order. DataFusion's grouping folds `-0.0` into
//! `0.0`, and its grouped `min` and `max` compare the two as equal and keep
//! whichever came first, while `=` and `order` place `-0.0` below `0.0`. The
//! aggregate therefore runs over each such value's place in the total order,
//! an integer ([`FloatOrderKey`]), and this operator maps the integers back as
//! the batches leave. It is the `Aggregate` node's one operator: its child is
//! the aggregate's input and its metrics are the aggregate's.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int32Type, Int64Type};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, FieldRef, Schema, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    ColumnarValue, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    SendableRecordBatchStream, replace_children_if_necessary,
};
use futures::StreamExt;

/// A float's bits as a signed integer to its place in IEEE 754's `totalOrder`,
/// and back: the map keeps the sign bit, so it is its own inverse.
fn place_32(bits: i32) -> i32 {
    bits ^ (((bits >> 31) as u32) >> 1) as i32
}

/// [`place_32`] for `F64`.
fn place_64(bits: i64) -> i64 {
    bits ^ (((bits >> 63) as u64) >> 1) as i64
}

/// The places of a float column, as an integer column of its width.
fn places(values: &ArrayRef) -> DfResult<ArrayRef> {
    Ok(match values.data_type() {
        DataType::Float32 => {
            let values = values.as_primitive::<Float32Type>();
            Arc::new(values.unary::<_, Int32Type>(|value| place_32(value.to_bits() as i32)))
        }
        DataType::Float64 => {
            let values = values.as_primitive::<Float64Type>();
            Arc::new(values.unary::<_, Int64Type>(|value| place_64(value.to_bits() as i64)))
        }
        other => return Err(no_place(other)),
    })
}

/// The floats at a column of places.
fn floats(places: &ArrayRef) -> DfResult<ArrayRef> {
    Ok(match places.data_type() {
        DataType::Int32 => {
            let places = places.as_primitive::<Int32Type>();
            Arc::new(places.unary::<_, Float32Type>(|place| f32::from_bits(place_32(place) as u32)))
        }
        DataType::Int64 => {
            let places = places.as_primitive::<Int64Type>();
            Arc::new(places.unary::<_, Float64Type>(|place| f64::from_bits(place_64(place) as u64)))
        }
        other => return Err(no_place(other)),
    })
}

fn no_place(data_type: &DataType) -> DataFusionError {
    DataFusionError::Internal(format!("{data_type} has no float order"))
}

/// The integer type of `data_type`'s places, `None` for a type DataFusion
/// already groups and compares in GQ's order. A list's floats need no key:
/// DataFusion compares a nested group key by its row encoding, which is the
/// total order, and replaces `-0.0` in a top-level float column only. The
/// list-only steps of `signed_zero_groups_and_extrema.gqt` fail if that
/// changes.
fn place_type(data_type: &DataType) -> Option<DataType> {
    match data_type {
        DataType::Float32 => Some(DataType::Int32),
        DataType::Float64 => Some(DataType::Int64),
        _ => None,
    }
}

/// A float expression's place in the total order: equal exactly when `=` finds
/// the floats equal, and ordered as `order` sorts them.
#[derive(Debug)]
pub(crate) struct FloatOrderKey {
    value: Arc<dyn PhysicalExpr>,
    place_type: DataType,
}

impl FloatOrderKey {
    /// The key of `value`, whose type under the aggregate's input is
    /// `data_type`; `None` when the value needs none.
    pub(crate) fn of(value: &Arc<dyn PhysicalExpr>, data_type: &DataType) -> Option<Self> {
        Some(Self {
            value: Arc::clone(value),
            place_type: place_type(data_type)?,
        })
    }

    pub(crate) fn place_type(&self) -> &DataType {
        &self.place_type
    }
}

// Written out because the derives do not accept an `Arc<dyn PhysicalExpr>`
// field (rust-lang/rust#78808).
impl PartialEq for FloatOrderKey {
    fn eq(&self, other: &Self) -> bool {
        self.value.eq(&other.value) && self.place_type == other.place_type
    }
}

impl Eq for FloatOrderKey {}

impl Hash for FloatOrderKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.value.hash(state);
        self.place_type.hash(state);
    }
}

impl fmt::Display for FloatOrderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "float_order({})", self.value)
    }
}

impl PhysicalExpr for FloatOrderKey {
    fn return_field(&self, input_schema: &Schema) -> DfResult<FieldRef> {
        let value = self.value.return_field(input_schema)?;
        Ok(Arc::new(
            value
                .as_ref()
                .clone()
                .with_data_type(self.place_type.clone()),
        ))
    }

    fn evaluate(&self, batch: &RecordBatch) -> DfResult<ColumnarValue> {
        let values = self.value.evaluate(batch)?.into_array(batch.num_rows())?;
        Ok(ColumnarValue::Array(places(&values)?))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.value]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> DfResult<Arc<dyn PhysicalExpr>> {
        assert_eq!(children.len(), 1, "FloatOrderKey has one child");
        Ok(Arc::new(Self {
            value: children.pop().expect("one child"),
            place_type: self.place_type.clone(),
        }))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

pub(crate) struct FloatOrderAggregateExec {
    aggregate: Arc<dyn ExecutionPlan>,
    /// Per output column of the aggregate, whether it holds places.
    keyed: Vec<bool>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl FloatOrderAggregateExec {
    /// Over `aggregate`, whose output columns `keyed` marks, one entry each,
    /// were computed over a [`FloatOrderKey`].
    pub(crate) fn try_new(aggregate: Arc<dyn ExecutionPlan>, keyed: Vec<bool>) -> DfResult<Self> {
        let inner = aggregate.schema();
        let fields = inner
            .fields()
            .iter()
            .zip(&keyed)
            .map(|(field, keyed)| {
                Ok(match (keyed, field.data_type()) {
                    (false, _) => Arc::clone(field),
                    (true, DataType::Int32) => {
                        Arc::new(field.as_ref().clone().with_data_type(DataType::Float32))
                    }
                    (true, DataType::Int64) => {
                        Arc::new(field.as_ref().clone().with_data_type(DataType::Float64))
                    }
                    (true, other) => return Err(no_place(other)),
                })
            })
            .collect::<DfResult<Vec<FieldRef>>>()?;
        let schema: SchemaRef =
            Arc::new(Schema::new_with_metadata(fields, inner.metadata().clone()));
        let declared = aggregate.properties();
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            declared.partitioning.clone(),
            declared.emission_type,
            declared.boundedness,
        ));
        Ok(Self {
            aggregate,
            keyed,
            schema,
            properties,
        })
    }
}

impl fmt::Debug for FloatOrderAggregateExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FloatOrderAggregateExec")
            .field("keyed", &self.keyed)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for FloatOrderAggregateExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("FloatOrderAggregateExec: ")?;
        self.aggregate.fmt_as(t, f)
    }
}

impl ExecutionPlan for FloatOrderAggregateExec {
    fn name(&self) -> &str {
        "FloatOrderAggregateExec"
    }

    fn apply_expressions(
        &self,
        visit: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DfResult<TreeNodeRecursion>,
    ) -> DfResult<TreeNodeRecursion> {
        self.aggregate.apply_expressions(visit)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        self.aggregate.metrics()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.aggregate.children()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::try_new(
            replace_children_if_necessary(Arc::clone(&self.aggregate), children)?,
            self.keyed.clone(),
        )?))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let schema = Arc::clone(&self.schema);
        let keyed = self.keyed.clone();
        let restored = self.aggregate.execute(partition, ctx)?.map(move |batch| {
            let batch = batch?;
            let columns = batch
                .columns()
                .iter()
                .zip(&keyed)
                .map(|(column, keyed)| {
                    if *keyed {
                        floats(column)
                    } else {
                        Ok(Arc::clone(column))
                    }
                })
                .collect::<DfResult<Vec<_>>>()?;
            Ok(RecordBatch::try_new(Arc::clone(&schema), columns)?)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            restored,
        )))
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{Array, Float32Array, Float64Array};

    use super::*;

    /// The non-finite floats and subnormals have no `.gqt` seed.
    #[test]
    fn places_order_as_the_total_order_and_map_back() {
        let values = [
            f64::from_bits(0xfff8_0000_0000_0001),
            f64::NEG_INFINITY,
            f64::MIN,
            -1.5,
            -f64::from_bits(1),
            -0.0,
            0.0,
            f64::from_bits(1),
            1.5,
            f64::MAX,
            f64::INFINITY,
            f64::NAN,
        ];
        let narrow: ArrayRef = Arc::new(Float32Array::from_iter_values(
            values.iter().map(|value| *value as f32),
        ));
        let wide: ArrayRef = Arc::new(Float64Array::from_iter_values(values));
        for column in [narrow, wide] {
            let keys = places(&column).unwrap();
            assert_eq!(floats(&keys).unwrap().to_data(), column.to_data());
            let floats = arrow_ord::ord::make_comparator(&column, &column, Default::default());
            let places = arrow_ord::ord::make_comparator(&keys, &keys, Default::default());
            let (floats, places) = (floats.unwrap(), places.unwrap());
            for (a, b) in (0..column.len()).flat_map(|a| (0..column.len()).map(move |b| (a, b))) {
                assert_eq!(places(a, b), floats(a, b), "{a} and {b} of {column:?}");
            }
        }
    }
}
