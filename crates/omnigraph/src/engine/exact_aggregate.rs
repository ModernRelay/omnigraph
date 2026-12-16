use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray};
use arrow_schema::{DataType, Field, FieldRef};
use datafusion::common::{Result, ScalarValue};
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};

use omnigraph_compiler::exact_sum::ExactSum;

pub(super) const EXACT_CARRIER: DataType =
    omnigraph_compiler::types::ExprType::exact_integer_arrow();

#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct ExactIntegerUdaf {
    inner: Arc<AggregateUDF>,
    signature: Signature,
    result: DataType,
}

impl ExactIntegerUdaf {
    pub(super) fn new(result: DataType) -> Self {
        Self {
            inner: sum_udaf(),
            signature: Signature::exact(vec![EXACT_CARRIER], Volatility::Immutable),
            result,
        }
    }
}

fn carrier_field(field: &Field) -> FieldRef {
    Arc::new(field.clone().with_data_type(EXACT_CARRIER))
}

impl AggregateUDFImpl for ExactIntegerUdaf {
    fn name(&self) -> &str {
        "exact_integer_sum"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.result.clone())
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        self.inner.state_fields(StateFieldsArgs {
            return_field: carrier_field(&args.return_field),
            ..args
        })
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let inner = self.inner.accumulator(AccumulatorArgs {
            return_field: carrier_field(&args.return_field),
            ..args
        })?;
        Ok(Box::new(ExactAccumulator {
            inner,
            result: self.result.clone(),
        }))
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.inner.groups_accumulator_supported(AccumulatorArgs {
            return_field: carrier_field(&args.return_field),
            ..args
        })
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        let inner = self.inner.create_groups_accumulator(AccumulatorArgs {
            return_field: carrier_field(&args.return_field),
            ..args
        })?;
        Ok(Box::new(ExactGroupsAccumulator {
            inner,
            result: self.result.clone(),
        }))
    }
}

#[derive(Debug)]
struct ExactAccumulator {
    inner: Box<dyn Accumulator>,
    result: DataType,
}

impl Accumulator for ExactAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.inner.update_batch(values)
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.inner.evaluate()?.cast_to(&self.result)
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>() + self.inner.size()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.inner.state()
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.inner.merge_batch(states)
    }
}

struct ExactGroupsAccumulator {
    inner: Box<dyn GroupsAccumulator>,
    result: DataType,
}

impl GroupsAccumulator for ExactGroupsAccumulator {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        groups: &[usize],
        filter: Option<&BooleanArray>,
        total: usize,
    ) -> Result<()> {
        self.inner.update_batch(values, groups, filter, total)
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        Ok(arrow_cast::cast(
            &self.inner.evaluate(emit_to)?,
            &self.result,
        )?)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        self.inner.state(emit_to)
    }

    fn merge_batch(&mut self, values: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        self.inner.merge_batch(values, groups, total)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        self.inner.convert_to_state(values, filter)
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>() + self.inner.size()
    }
}

/// `avg` over an integer argument: an exact total in the carrier and a row
/// count, divided once when the group is emitted. Accumulating in `F64` made
/// the mean depend on the order rows were summed in; this total does not.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct ExactIntegerAvgUdaf {
    signature: Signature,
    result: DataType,
}

impl ExactIntegerAvgUdaf {
    pub(super) fn new(result: DataType) -> Self {
        Self {
            signature: Signature::exact(vec![EXACT_CARRIER], Volatility::Immutable),
            result,
        }
    }
}

impl AggregateUDFImpl for ExactIntegerAvgUdaf {
    fn name(&self) -> &str {
        "exact_integer_avg"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.result.clone())
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![
            Arc::new(Field::new(
                format!("{}[sum]", args.name),
                EXACT_CARRIER,
                true,
            )),
            Arc::new(Field::new(
                format!("{}[count]", args.name),
                DataType::UInt64,
                true,
            )),
        ])
    }

    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(ExactAvgAccumulator {
            sum: 0,
            count: 0,
            result: self.result.clone(),
        }))
    }
}

#[derive(Debug)]
struct ExactAvgAccumulator {
    sum: i128,
    count: u64,
    result: DataType,
}

impl ExactAvgAccumulator {
    fn add(&mut self, sum: i128, count: u64) -> Result<()> {
        self.sum = self.sum.checked_add(sum).ok_or_else(|| {
            datafusion::error::DataFusionError::Execution(
                "`avg` total overflowed its exact integer carrier".into(),
            )
        })?;
        self.count += count;
        Ok(())
    }
}

fn decimals(array: &ArrayRef) -> Result<&arrow_array::Decimal128Array> {
    array
        .as_any()
        .downcast_ref::<arrow_array::Decimal128Array>()
        .ok_or_else(|| {
            datafusion::error::DataFusionError::Internal(
                "`avg` over an integer reads its exact carrier".into(),
            )
        })
}

impl Accumulator for ExactAvgAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        for value in decimals(&values[0])?.iter().flatten() {
            self.add(value, 1)?;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        // The exact total divided by the count, rounded once.
        let mut total = ExactSum::new();
        total.add_integer(self.sum);
        let mean = if self.count == 0 {
            None
        } else {
            total.ratio(self.count).map_err(|_| not_finite("avg"))?
        };
        ScalarValue::Float64(mean).cast_to(&self.result)
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Decimal128(Some(self.sum), 38, 0),
            ScalarValue::UInt64(Some(self.count)),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let sums = decimals(&states[0])?;
        let counts = states[1]
            .as_any()
            .downcast_ref::<arrow_array::UInt64Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "`avg` state holds its row count".into(),
                )
            })?;
        for (sum, count) in sums.iter().zip(counts.iter()) {
            if let (Some(sum), Some(count)) = (sum, count) {
                self.add(sum, count)?;
            }
        }
        Ok(())
    }
}

/// A float total that is not a finite `F64` (`E3`).
pub(super) fn not_finite(function: &str) -> datafusion::error::DataFusionError {
    datafusion::error::DataFusionError::External(Box::new(crate::error::OmniError::Compiler(
        omnigraph_compiler::error::CompilerError::query(
            omnigraph_compiler::query::diagnostic::QueryDiagnostic::execution(
                omnigraph_compiler::query::codes::E3,
                format!("`{function}` over floats is not finite"),
            ),
        ),
    )))
}

/// `sum` or `avg` over a float argument: the exact sum of the group's
/// values ([`ExactSum`]), rounded once to `F64`, the mean that sum divided
/// by the count. The partial state is the accumulator's bytes, merged
/// exactly, so the answer does not depend on the order rows arrive in, the
/// batches they arrive in or how partial states merge.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct ExactFloatUdaf {
    mean: bool,
    signature: Signature,
    result: DataType,
}

impl ExactFloatUdaf {
    pub(super) fn new(mean: bool, result: DataType) -> Self {
        Self {
            mean,
            signature: Signature::exact(vec![DataType::Float64], Volatility::Immutable),
            result,
        }
    }
}

impl AggregateUDFImpl for ExactFloatUdaf {
    fn name(&self) -> &str {
        if self.mean {
            "exact_float_avg"
        } else {
            "exact_float_sum"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.result.clone())
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        Ok(vec![Arc::new(Field::new(
            format!("{}[total]", args.name),
            DataType::Binary,
            true,
        ))])
    }

    fn accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        Ok(Box::new(ExactFloatAccumulator {
            total: ExactSum::new(),
            mean: self.mean,
            result: self.result.clone(),
        }))
    }

    fn groups_accumulator_supported(&self, _: AccumulatorArgs) -> bool {
        true
    }

    fn create_groups_accumulator(&self, _: AccumulatorArgs) -> Result<Box<dyn GroupsAccumulator>> {
        Ok(Box::new(ExactFloatGroups {
            totals: Vec::new(),
            heap: 0,
            mean: self.mean,
            result: self.result.clone(),
        }))
    }
}

/// One exact total per group, the grouped form of [`ExactFloatAccumulator`]
/// that DataFusion's hash aggregation drives by group index: the same
/// accumulator, so a group's answer is the one the ungrouped path gives.
struct ExactFloatGroups {
    totals: Vec<ExactSum>,
    /// The heap the promoted totals hold, kept as they promote and are
    /// emitted, so `size` never walks the groups.
    heap: usize,
    mean: bool,
    result: DataType,
}

impl ExactFloatGroups {
    /// The rows of a batch that count: those the filter keeps, if any.
    fn kept(filter: Option<&BooleanArray>, row: usize) -> bool {
        filter.is_none_or(|filter| filter.is_valid(row) && filter.value(row))
    }

    /// Fold `add` into group `group`, counting its promotion's heap.
    fn fold(&mut self, group: usize, add: impl FnOnce(&mut ExactSum)) {
        let total = &mut self.totals[group];
        let before = total.heap_bytes();
        add(total);
        self.heap += total.heap_bytes() - before;
    }

    /// The groups `emit_to` names, removed, their heap uncounted.
    fn take(&mut self, emit_to: EmitTo) -> Vec<ExactSum> {
        let taken = emit_to.take_needed(&mut self.totals);
        self.heap -= taken.iter().map(ExactSum::heap_bytes).sum::<usize>();
        taken
    }

    fn grow(&mut self, total_num_groups: usize) {
        if self.totals.len() < total_num_groups {
            self.totals.resize_with(total_num_groups, ExactSum::new);
        }
    }
}

impl GroupsAccumulator for ExactFloatGroups {
    fn update_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        filter: Option<&BooleanArray>,
        total_num_groups: usize,
    ) -> Result<()> {
        let values = values[0]
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "a float `sum` or `avg` reads `F64`".into(),
                )
            })?;
        self.grow(total_num_groups);
        for (row, &group) in group_indices.iter().enumerate() {
            if values.is_valid(row) && Self::kept(filter, row) {
                let value = values.value(row);
                self.fold(group, |total| total.add(value));
            }
        }
        Ok(())
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let function = if self.mean { "avg" } else { "sum" };
        let values = self
            .take(emit_to)
            .iter()
            .map(|total| if self.mean { total.mean() } else { total.sum() })
            .collect::<std::result::Result<arrow_array::Float64Array, _>>()
            .map_err(|_| not_finite(function))?;
        Ok(arrow_cast::cast(&values, &self.result)?)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let states: arrow_array::BinaryArray = self
            .take(emit_to)
            .iter()
            .map(|total| Some(total.to_bytes()))
            .collect();
        Ok(vec![Arc::new(states)])
    }

    fn merge_batch(
        &mut self,
        values: &[ArrayRef],
        group_indices: &[usize],
        total_num_groups: usize,
    ) -> Result<()> {
        let states = values[0]
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "a float total's state is its bytes".into(),
                )
            })?;
        self.grow(total_num_groups);
        for (row, &group) in group_indices.iter().enumerate() {
            if states.is_valid(row) {
                let partial = ExactSum::from_bytes(states.value(row)).ok_or_else(|| {
                    datafusion::error::DataFusionError::Internal(
                        "a float total's state is not an exact total".into(),
                    )
                })?;
                self.fold(group, |total| total.merge(&partial));
            }
        }
        Ok(())
    }

    /// Each row as its own group's partial state: the exact total of its
    /// one value, or a null state where the row is null or filtered out,
    /// which `merge_batch` skips as `update_batch` skips that row.
    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let values = values[0]
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "a float `sum` or `avg` reads `F64`".into(),
                )
            })?;
        let states: arrow_array::BinaryArray = (0..values.len())
            .map(|row| {
                (values.is_valid(row) && Self::kept(filter, row)).then(|| {
                    let mut total = ExactSum::new();
                    total.add(values.value(row));
                    total.to_bytes()
                })
            })
            .collect();
        Ok(vec![Arc::new(states)])
    }

    /// Every group's total is inline in the vector while it is a window,
    /// and a promoted one also holds its long accumulator.
    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.totals.capacity() * std::mem::size_of::<ExactSum>()
            + self.heap
    }
}

#[derive(Debug)]
struct ExactFloatAccumulator {
    total: ExactSum,
    mean: bool,
    result: DataType,
}

impl Accumulator for ExactFloatAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let values = values[0]
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "a float `sum` or `avg` reads `F64`".into(),
                )
            })?;
        if values.null_count() == 0 {
            self.total.add_all(values.values());
        } else {
            for value in values.iter().flatten() {
                self.total.add(value);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let (value, function) = if self.mean {
            (self.total.mean(), "avg")
        } else {
            (self.total.sum(), "sum")
        };
        let value = value.map_err(|_| not_finite(function))?;
        ScalarValue::Float64(value).cast_to(&self.result)
    }

    /// The accumulator and, once its total is promoted, the long
    /// accumulator it holds.
    fn size(&self) -> usize {
        std::mem::size_of_val(self) + self.total.heap_bytes()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![ScalarValue::Binary(Some(self.total.to_bytes()))])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let states = states[0]
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "a float total's state is its bytes".into(),
                )
            })?;
        for bytes in states.iter().flatten() {
            let partial = ExactSum::from_bytes(bytes).ok_or_else(|| {
                datafusion::error::DataFusionError::Internal(
                    "a float total's state is not an exact total".into(),
                )
            })?;
            self.total.merge(&partial);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Decimal128Array, Float64Array};
    use arrow_schema::Schema;
    use datafusion::physical_expr::{PhysicalExpr, expressions::Column};

    fn values(values: Vec<Option<i128>>) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(38, 0)
                .unwrap(),
        )
    }

    #[test]
    fn partial_states_preserve_exact_totals_and_null_groups() {
        let udaf = ExactIntegerUdaf::new(DataType::Float64);
        let input = Arc::new(Field::new("amount", EXACT_CARRIER, true));
        let result = Arc::new(Field::new("total", DataType::Float64, true));
        let schema = Schema::new(vec![input.clone()]);
        let exprs: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("amount", 0))];
        let fields = [input];
        let args = || AccumulatorArgs {
            return_field: result.clone(),
            schema: &schema,
            ignore_nulls: false,
            order_bys: &[],
            is_reversed: false,
            name: "total",
            is_distinct: false,
            exprs: &exprs,
            expr_fields: &fields,
        };
        let states = udaf
            .state_fields(StateFieldsArgs {
                name: "total",
                input_fields: &fields,
                return_field: result.clone(),
                ordering_fields: &[],
                is_distinct: false,
            })
            .unwrap();
        assert_eq!(states.len(), 1);
        assert_eq!(states[0].data_type(), &EXACT_CARRIER);

        let mut partial = udaf.accumulator(args()).unwrap();
        partial
            .update_batch(&[values(vec![Some(9007199254740993)])])
            .unwrap();
        let state = partial.state().unwrap();
        assert_eq!(
            state,
            vec![ScalarValue::Decimal128(Some(9007199254740993), 38, 0)]
        );
        let mut merged = udaf.accumulator(args()).unwrap();
        merged
            .merge_batch(&[state[0].to_array_of_size(1).unwrap()])
            .unwrap();
        merged
            .update_batch(&[values(vec![Some(-9007199254740992)])])
            .unwrap();
        assert_eq!(merged.evaluate().unwrap(), ScalarValue::Float64(Some(1.0)));

        assert!(udaf.groups_accumulator_supported(args()));
        let mut partial = udaf.create_groups_accumulator(args()).unwrap();
        partial
            .update_batch(
                &[values(vec![Some(9007199254740993), None])],
                &[0, 1],
                None,
                2,
            )
            .unwrap();
        let state = partial.state(EmitTo::All).unwrap();
        assert_eq!(state[0].data_type(), &EXACT_CARRIER);
        let mut merged = udaf.create_groups_accumulator(args()).unwrap();
        merged.merge_batch(&state, &[0, 1], 2).unwrap();
        merged
            .update_batch(&[values(vec![Some(-9007199254740992)])], &[0], None, 2)
            .unwrap();
        let result = merged.evaluate(EmitTo::All).unwrap();
        let result = result.as_any().downcast_ref::<Float64Array>().unwrap();
        assert_eq!(result.value(0), 1.0);
        assert!(result.is_null(1));
    }

    /// A float `sum` and `avg` keep the exact total in their partial state:
    /// whichever rows each partition reads, in whichever order, the merged
    /// answer is the exact one rounded once. Summed in `F64`, a partition
    /// holding `1e16` and `1.0` alone would round the `1.0` away.
    #[test]
    fn float_partial_states_merge_to_the_exact_total() {
        let input = Arc::new(Field::new("x", DataType::Float64, true));
        let result = Arc::new(Field::new("total", DataType::Float64, true));
        let schema = Schema::new(vec![input.clone()]);
        let exprs: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("x", 0))];
        let fields = [input];
        let args = || AccumulatorArgs {
            return_field: result.clone(),
            schema: &schema,
            ignore_nulls: false,
            order_bys: &[],
            is_reversed: false,
            name: "total",
            is_distinct: false,
            exprs: &exprs,
            expr_fields: &fields,
        };
        let floats =
            |values: &[Option<f64>]| -> ArrayRef { Arc::new(Float64Array::from(values.to_vec())) };
        let rows = [
            Some(1e16),
            Some(1.0),
            None,
            Some(-1e16),
            Some(0.1),
            Some(0.2),
        ];
        // Exact: 1 plus the doubles nearest 0.1 and 0.2, rounded once, is
        // 1.3, where adding them in `F64` gives 1.3000000000000003.
        for (mean, exact) in [(false, 1.3), (true, 0.26)] {
            let udaf = ExactFloatUdaf::new(mean, DataType::Float64);
            for split in 0..=rows.len() {
                let (left, right) = rows.split_at(split);
                let mut first = udaf.accumulator(args()).unwrap();
                first.update_batch(&[floats(left)]).unwrap();
                let mut reversed = right.to_vec();
                reversed.reverse();
                let mut second = udaf.accumulator(args()).unwrap();
                second.update_batch(&[floats(&reversed)]).unwrap();
                let mut merged = udaf.accumulator(args()).unwrap();
                for partial in [&mut second, &mut first] {
                    let state = partial.state().unwrap();
                    merged
                        .merge_batch(&[state[0].to_array_of_size(1).unwrap()])
                        .unwrap();
                }
                assert_eq!(
                    merged.evaluate().unwrap(),
                    ScalarValue::Float64(Some(exact)),
                    "mean={mean}, split at {split}"
                );
            }
        }
        // The grouped path: rows of three groups split across two partial
        // accumulators, their states merged, emitted first one group and
        // then the rest; group 2 sees no value and is null.
        for (mean, exact) in [(false, [1.3, 5.0]), (true, [0.26, 2.5])] {
            let udaf = ExactFloatUdaf::new(mean, DataType::Float64);
            assert!(udaf.groups_accumulator_supported(args()));
            let rows: Vec<(usize, Option<f64>)> = vec![
                (0, Some(1e16)),
                (1, Some(2.0)),
                (0, Some(1.0)),
                (0, None),
                (2, None),
                (0, Some(-1e16)),
                (1, Some(3.0)),
                (0, Some(0.1)),
                (0, Some(0.2)),
            ];
            let mut merged = udaf.create_groups_accumulator(args()).unwrap();
            for part in rows.chunks(4) {
                let mut partial = udaf.create_groups_accumulator(args()).unwrap();
                let groups: Vec<usize> = part.iter().map(|(g, _)| *g).collect();
                let values: Vec<Option<f64>> = part.iter().map(|(_, v)| *v).collect();
                partial
                    .update_batch(&[floats(&values)], &groups, None, 3)
                    .unwrap();
                let state = partial.state(EmitTo::All).unwrap();
                merged
                    .merge_batch(&state, &[0, 1, 2][..state[0].len()], 3)
                    .unwrap();
            }
            let first = merged.evaluate(EmitTo::First(1)).unwrap();
            let first = first.as_any().downcast_ref::<Float64Array>().unwrap();
            assert_eq!(first.value(0), exact[0], "mean={mean}");
            let rest = merged.evaluate(EmitTo::All).unwrap();
            let rest = rest.as_any().downcast_ref::<Float64Array>().unwrap();
            assert_eq!(rest.value(0), exact[1], "mean={mean}");
            assert!(rest.is_null(1), "mean={mean}");

            // Skipped partial aggregation: each row converted to its own
            // state and merged gives the same totals, a filtered-out row and
            // a null adding nothing.
            let mut converted = udaf.create_groups_accumulator(args()).unwrap();
            let mut groups: Vec<usize> = rows.iter().map(|(g, _)| *g).collect();
            let mut values: Vec<Option<f64>> = rows.iter().map(|(_, v)| *v).collect();
            groups.push(1);
            values.push(Some(1e300));
            let mut keep = vec![true; rows.len()];
            keep.push(false);
            let state = converted
                .convert_to_state(&[floats(&values)], Some(&BooleanArray::from(keep)))
                .unwrap();
            converted.merge_batch(&state, &groups, 3).unwrap();
            let all = converted.evaluate(EmitTo::All).unwrap();
            let all = all.as_any().downcast_ref::<Float64Array>().unwrap();
            assert_eq!(all.value(0), exact[0], "mean={mean}");
            assert_eq!(all.value(1), exact[1], "mean={mean}");
            assert!(all.is_null(2), "mean={mean}");
        }

        // A group's total is inline while it is a window; one that promotes
        // adds its long accumulator to the size, and emitting it removes it.
        let udaf = ExactFloatUdaf::new(false, DataType::Float64);
        let mut groups = udaf.create_groups_accumulator(args()).unwrap();
        groups
            .update_batch(&[floats(&[Some(1.0), Some(2.0)])], &[0, 1], None, 2)
            .unwrap();
        let inline = groups.size();
        groups
            .update_batch(&[floats(&[Some(1e300), Some(1e-300)])], &[1, 1], None, 2)
            .unwrap();
        let promoted = groups.size() - inline;
        assert!((560..1_000).contains(&promoted), "{promoted}");
        groups.evaluate(EmitTo::All).unwrap();
        assert!(groups.size() < inline, "{}", groups.size());

        let mut empty = udaf.accumulator(args()).unwrap();
        empty.update_batch(&[floats(&[None])]).unwrap();
        assert_eq!(empty.evaluate().unwrap(), ScalarValue::Float64(None));
        let mut huge = udaf.accumulator(args()).unwrap();
        huge.update_batch(&[floats(&[Some(f64::MAX), Some(f64::MAX)])])
            .unwrap();
        let refused = huge.evaluate().unwrap_err();
        let refused = crate::error::OmniError::datafusion(refused);
        assert!(refused.to_string().contains("E3"), "{refused}");
    }
}
