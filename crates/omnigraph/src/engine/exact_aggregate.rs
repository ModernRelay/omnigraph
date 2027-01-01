use std::num::NonZeroU64;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array};
use arrow_schema::{DataType, Field, FieldRef};
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::functions_aggregate::count::count_udaf;
use datafusion::functions_aggregate::sum::sum_udaf;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, EmitTo, GroupsAccumulator, Signature, Volatility,
};

pub(super) const EXACT_CARRIER: DataType =
    omnigraph_compiler::types::ExprType::exact_integer_arrow();

/// `total / count` rounded once to the nearest `F64`, ties to even.
///
/// Converting the total and dividing in `F64` rounds twice: three rows of
/// `6004799503160662` total `2^54 + 2`, which rounds to `2^54`, and a third
/// of that is one below the value every row holds. The quotient is computed
/// in integers instead and only its conversion rounds.
pub(super) fn exact_mean(total: i128, count: NonZeroU64) -> f64 {
    /// Quotient bits kept: the 53 of an `F64`, the bit that decides the
    /// rounding, and one that records whether anything lies below it.
    const KEPT: u32 = 55;
    let bits = |value: u128| u128::BITS - value.leading_zeros();
    let magnitude = total.unsigned_abs();
    if magnitude == 0 {
        return 0.0;
    }
    let divisor = u128::from(count.get());
    // Scaled so the quotient has at least `KEPT` bits. A shift is needed
    // only below `KEPT + 64` bits, so the scaled total stays in 128.
    let shift = (KEPT + bits(divisor)).saturating_sub(bits(magnitude));
    let scaled = magnitude << shift;
    let quotient = scaled / divisor;
    let excess = bits(quotient) - KEPT;
    let below = !scaled.is_multiple_of(divisor) || quotient.trailing_zeros() < excess;
    // A point halfway between two `F64` has the lowest of these 55 bits
    // clear, so setting it for a nonzero remainder crosses no such point.
    let kept = (quotient >> excess) as u64 | u64::from(below);
    // The mean lies between 2^-64 and 2^127: scaling by the power of two is
    // exact, and the integer conversion is the one rounding.
    let scale = f64::from_bits(((1023 + excess as i32 - shift as i32) as u64) << 52);
    let mean = kept as f64 * scale;
    if total < 0 { -mean } else { mean }
}

/// The mean of a group whose total is `total` over `count` non-null values.
/// The count decides whether there is one: DataFusion's `sum` tracks no
/// nulls while no batch holds one, and then reports a zero total, not a
/// null one, for a group it was given no value of.
fn mean(total: Option<i128>, count: i64) -> Result<Option<f64>> {
    match (total, u64::try_from(count).map(NonZeroU64::new)) {
        (Some(total), Ok(Some(count))) => Ok(Some(exact_mean(total, count))),
        (None | Some(0), Ok(None)) => Ok(None),
        (Some(_), Ok(None)) | (None, Ok(Some(_))) | (_, Err(_)) => Err(DataFusionError::Internal(
            "exact integer total and its count disagree".into(),
        )),
    }
}

/// The exact total of an integer argument in the carrier, emitted as that
/// total (`sum`) or divided by the count of its values (`avg`), and rounded
/// once to the declared result either way.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(super) struct ExactIntegerUdaf {
    total: Arc<AggregateUDF>,
    /// Counts the values the total holds, when the result is their mean.
    count: Option<Arc<AggregateUDF>>,
    signature: Signature,
    result: DataType,
}

impl ExactIntegerUdaf {
    pub(super) fn sum(result: DataType) -> Self {
        Self::new(None, result)
    }

    pub(super) fn mean(result: DataType) -> Self {
        Self::new(Some(count_udaf()), result)
    }

    fn new(count: Option<Arc<AggregateUDF>>, result: DataType) -> Self {
        Self {
            total: sum_udaf(),
            count,
            signature: Signature::exact(vec![EXACT_CARRIER], Volatility::Immutable),
            result,
        }
    }
}

fn carrier_field(field: &Field) -> FieldRef {
    Arc::new(field.clone().with_data_type(EXACT_CARRIER))
}

fn count_field(field: &Field) -> FieldRef {
    Arc::new(field.clone().with_data_type(DataType::Int64))
}

/// A count's state is its one trailing column; the total's precede it.
fn split_states(states: &[ArrayRef]) -> Result<(&[ArrayRef], &[ArrayRef])> {
    states
        .len()
        .checked_sub(1)
        .map(|totals| states.split_at(totals))
        .ok_or_else(|| DataFusionError::Internal("exact integer mean state is empty".into()))
}

impl AggregateUDFImpl for ExactIntegerUdaf {
    fn name(&self) -> &str {
        if self.count.is_some() {
            "exact_integer_avg"
        } else {
            "exact_integer_sum"
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(self.result.clone())
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        let state = |udaf: &AggregateUDF, return_field| {
            udaf.state_fields(StateFieldsArgs {
                name: args.name,
                input_fields: args.input_fields,
                return_field,
                ordering_fields: args.ordering_fields,
                is_distinct: args.is_distinct,
            })
        };
        let mut fields = state(&self.total, carrier_field(&args.return_field))?;
        if let Some(count) = &self.count {
            fields.extend(state(count, count_field(&args.return_field))?);
        }
        Ok(fields)
    }

    fn accumulator(&self, args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let total = self.total.accumulator(AccumulatorArgs {
            return_field: carrier_field(&args.return_field),
            ..args.clone()
        })?;
        let count = self
            .count
            .as_ref()
            .map(|count| {
                count.accumulator(AccumulatorArgs {
                    return_field: count_field(&args.return_field),
                    ..args
                })
            })
            .transpose()?;
        Ok(Box::new(ExactAccumulator {
            total,
            count,
            result: self.result.clone(),
        }))
    }

    fn groups_accumulator_supported(&self, args: AccumulatorArgs) -> bool {
        self.total.groups_accumulator_supported(AccumulatorArgs {
            return_field: carrier_field(&args.return_field),
            ..args.clone()
        }) && self.count.as_ref().is_none_or(|count| {
            count.groups_accumulator_supported(AccumulatorArgs {
                return_field: count_field(&args.return_field),
                ..args
            })
        })
    }

    fn create_groups_accumulator(
        &self,
        args: AccumulatorArgs,
    ) -> Result<Box<dyn GroupsAccumulator>> {
        let total = self.total.create_groups_accumulator(AccumulatorArgs {
            return_field: carrier_field(&args.return_field),
            ..args.clone()
        })?;
        let count = self
            .count
            .as_ref()
            .map(|count| {
                count.create_groups_accumulator(AccumulatorArgs {
                    return_field: count_field(&args.return_field),
                    ..args
                })
            })
            .transpose()?;
        Ok(Box::new(ExactGroupsAccumulator {
            total,
            count,
            result: self.result.clone(),
        }))
    }
}

#[derive(Debug)]
struct ExactAccumulator {
    total: Box<dyn Accumulator>,
    count: Option<Box<dyn Accumulator>>,
    result: DataType,
}

impl Accumulator for ExactAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        self.total.update_batch(values)?;
        match &mut self.count {
            Some(count) => count.update_batch(values),
            None => Ok(()),
        }
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let total = self.total.evaluate()?;
        let Some(count) = &mut self.count else {
            return total.cast_to(&self.result);
        };
        let mean = match (total, count.evaluate()?) {
            (ScalarValue::Decimal128(total, _, _), ScalarValue::Int64(Some(count))) => {
                mean(total, count)?
            }
            (total, count) => {
                return Err(DataFusionError::Internal(format!(
                    "exact integer mean reads a carrier total and a count, got {total:?} and {count:?}"
                )));
            }
        };
        ScalarValue::Float64(mean).cast_to(&self.result)
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.total.size()
            + self.count.as_ref().map_or(0, |count| count.size())
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        let mut state = self.total.state()?;
        if let Some(count) = &mut self.count {
            state.extend(count.state()?);
        }
        Ok(state)
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let Some(count) = &mut self.count else {
            return self.total.merge_batch(states);
        };
        let (totals, counts) = split_states(states)?;
        self.total.merge_batch(totals)?;
        count.merge_batch(counts)
    }
}

struct ExactGroupsAccumulator {
    total: Box<dyn GroupsAccumulator>,
    count: Option<Box<dyn GroupsAccumulator>>,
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
        self.total.update_batch(values, groups, filter, total)?;
        match &mut self.count {
            Some(count) => count.update_batch(values, groups, filter, total),
            None => Ok(()),
        }
    }

    fn evaluate(&mut self, emit_to: EmitTo) -> Result<ArrayRef> {
        let totals = self.total.evaluate(emit_to)?;
        let Some(count) = &mut self.count else {
            return Ok(arrow_cast::cast(&totals, &self.result)?);
        };
        let counts = count.evaluate(emit_to)?;
        let (Some(totals), Some(counts)) = (
            totals.as_any().downcast_ref::<Decimal128Array>(),
            counts.as_any().downcast_ref::<Int64Array>(),
        ) else {
            return Err(DataFusionError::Internal(
                "exact integer mean reads carrier totals and counts".into(),
            ));
        };
        if totals.len() != counts.len() || counts.null_count() != 0 {
            return Err(DataFusionError::Internal(
                "exact integer totals and their counts disagree".into(),
            ));
        }
        let means = totals
            .iter()
            .zip(counts.values())
            .map(|(total, count)| mean(total, *count))
            .collect::<Result<Float64Array>>()?;
        Ok(arrow_cast::cast(&means, &self.result)?)
    }

    fn state(&mut self, emit_to: EmitTo) -> Result<Vec<ArrayRef>> {
        let mut state = self.total.state(emit_to)?;
        if let Some(count) = &mut self.count {
            state.extend(count.state(emit_to)?);
        }
        Ok(state)
    }

    fn merge_batch(&mut self, values: &[ArrayRef], groups: &[usize], total: usize) -> Result<()> {
        let Some(count) = &mut self.count else {
            return self.total.merge_batch(values, groups, total);
        };
        let (totals, counts) = split_states(values)?;
        self.total.merge_batch(totals, groups, total)?;
        count.merge_batch(counts, groups, total)
    }

    fn convert_to_state(
        &self,
        values: &[ArrayRef],
        filter: Option<&BooleanArray>,
    ) -> Result<Vec<ArrayRef>> {
        let mut state = self.total.convert_to_state(values, filter)?;
        if let Some(count) = &self.count {
            state.extend(count.convert_to_state(values, filter)?);
        }
        Ok(state)
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.total.size()
            + self.count.as_ref().map_or(0, |count| count.size())
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::*;
    use arrow_array::{Array, Decimal128Array, Float64Array};
    use arrow_schema::Schema;
    use datafusion::arrow::datatypes::i256;
    use datafusion::physical_expr::{PhysicalExpr, expressions::Column};

    fn values(values: Vec<Option<i128>>) -> ArrayRef {
        Arc::new(
            Decimal128Array::from(values)
                .with_precision_and_scale(38, 0)
                .unwrap(),
        )
    }

    fn mean_of(total: i128, count: u64) -> f64 {
        exact_mean(total, NonZeroU64::new(count).unwrap())
    }

    /// `(total, count, bits of the mean)`, from
    /// `Fraction(total, count)` rounded half-even in exact integer
    /// arithmetic, outside this crate.
    const RATIONAL_ORACLE: &[(i128, u64, u64)] = &[
        (1, 2, 0x3fe0000000000000),
        (-1, 2, 0xbfe0000000000000),
        (1, 3, 0x3fd5555555555555),
        (2, 3, 0x3fe5555555555555),
        (-2, 3, 0xbfe5555555555555),
        (7, 2, 0x400c000000000000),
        // Three rows of 6004799503160662: the mean is that value.
        (18014398509481986, 3, 0x4335555555555556),
        // Halfway between two `F64`: 2^53 + 1 and 2^53 + 3, either sign.
        (18014398509481986, 2, 0x4340000000000000),
        (18014398509481990, 2, 0x4340000000000002),
        (-18014398509481986, 2, 0xc340000000000000),
        (-18014398509481990, 2, 0xc340000000000002),
        (9007199254740994, 3, 0x4325555555555557),
        // Either side of the halfway point 2^53 + 1, one third at a time.
        (27021597764222977, 3, 0x4340000000000000),
        (27021597764222978, 3, 0x4340000000000000),
        (27021597764222979, 3, 0x4340000000000000),
        (27021597764222980, 3, 0x4340000000000001),
        (27021597764222982, 3, 0x4340000000000001),
        // `U64` totals above the `I64` range.
        (18446744073709555714, 2, 0x43e0000000000001),
        (36893488147419103231, 3, 0x43e5555555555555),
        (55340232221128654845, 3, 0x43f0000000000000),
        (18446744073709551615, 1, 0x43f0000000000000),
        (-9223372036854775808, 1, 0xc3e0000000000000),
        (1267650600228229401496703205377, 3, 0x4615555555555555),
        (1267650600228229542234191560704, 1, 0x4630000000000000),
        (1267650600228229542234191560705, 1, 0x4630000000000001),
        (1267650600228229823709168271360, 1, 0x4630000000000002),
        // The carrier's ends, over the least and the greatest count.
        (i128::MAX, 1, 0x47e0000000000000),
        (i128::MIN, 1, 0xc7e0000000000000),
        (i128::MAX, u64::MAX, 0x43e0000000000000),
        (i128::MIN, u64::MAX, 0xc3e0000000000000),
        (1, u64::MAX, 0x3bf0000000000000),
        (-1, u64::MAX, 0xbbf0000000000000),
        (18446744073709551615, u64::MAX, 0x3ff0000000000000),
        (18446744073709551614, u64::MAX, 0x3ff0000000000000),
        (i128::MAX, 3, 0x47c5555555555555),
        (
            100000000000000000000000000000000000000,
            7,
            0x47a57ea83019dd5d,
        ),
        (9007199254740993, 1, 0x4340000000000000),
        (9007199254740995, 1, 0x4340000000000002),
    ];

    /// A finite `F64` as `mantissa * 2^exponent`, exactly.
    fn dyadic(value: f64) -> (i256, i32) {
        let bits = value.to_bits();
        let exponent = ((bits >> 52) & 0x7ff) as i32;
        let fraction = (bits & ((1 << 52) - 1)) as i128;
        let (mantissa, exponent) = if exponent == 0 {
            (fraction, -1074)
        } else {
            (fraction | (1 << 52), exponent - 1075)
        };
        let mantissa = if value < 0.0 { -mantissa } else { mantissa };
        (i256::from_i128(mantissa), exponent)
    }

    fn times_power_of_two(value: i256, power: i32) -> i256 {
        let power = u8::try_from(power).expect("a power of two inside 256 bits");
        value
            .checked_mul(i256::from_i128(1) << power)
            .expect("the comparison stays inside 256 bits")
    }

    /// `total / count` against the point halfway between `low` and `high`,
    /// as an exact comparison of rationals.
    fn mean_against_halfway(total: i128, count: u64, low: f64, high: f64) -> Ordering {
        let ((low, low_exponent), (high, high_exponent)) = (dyadic(low), dyadic(high));
        let exponent = low_exponent.min(high_exponent);
        // `low + high` is `sum * 2^exponent`, so the mean compares to the
        // halfway point as `2 * total` does to `sum * count * 2^exponent`.
        let sum = times_power_of_two(low, low_exponent - exponent)
            .checked_add(times_power_of_two(high, high_exponent - exponent))
            .unwrap();
        let left = times_power_of_two(i256::from_i128(total), 1);
        let right = sum.checked_mul(i256::from_i128(count.into())).unwrap();
        if exponent >= 0 {
            left.cmp(&times_power_of_two(right, exponent))
        } else {
            times_power_of_two(left, -exponent).cmp(&right)
        }
    }

    /// The rational oracle, independent of how the mean was computed: no
    /// `F64` is nearer `total / count`, and a mean halfway between two
    /// takes the one whose last bit is zero.
    fn assert_nearest(total: i128, count: u64) {
        let mean = mean_of(total, count);
        if total == 0 {
            assert_eq!(mean.to_bits(), 0.0_f64.to_bits(), "0 / {count}");
            return;
        }
        assert!(
            mean.is_finite() && mean != 0.0,
            "{total} / {count} = {mean}"
        );
        let even = mean.to_bits() & 1 == 0;
        let below = mean_against_halfway(total, count, mean.next_down(), mean);
        let above = mean_against_halfway(total, count, mean, mean.next_up());
        assert!(
            below == Ordering::Greater || (below == Ordering::Equal && even),
            "{total} / {count} = {mean:e} lies {below:?} the halfway point below it"
        );
        assert!(
            above == Ordering::Less || (above == Ordering::Equal && even),
            "{total} / {count} = {mean:e} lies {above:?} the halfway point above it"
        );
    }

    /// SplitMix64: a fixed sequence, so a failure names its case.
    struct Sequence(u64);

    impl Sequence {
        fn next(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        /// A value of exactly `bits` bits, the top one set.
        fn of_bits(&mut self, bits: u32) -> u128 {
            let value = u128::from(self.next()) << 64 | u128::from(self.next());
            (value | 1 << 127) >> (128 - bits)
        }
    }

    #[test]
    fn mean_matches_the_rational_oracle() {
        for &(total, count, bits) in RATIONAL_ORACLE {
            assert_eq!(
                mean_of(total, count).to_bits(),
                bits,
                "{total} / {count} = {:e}",
                mean_of(total, count)
            );
            assert_nearest(total, count);
        }
        // Dividing the rounded total rounds twice and misses this one.
        assert_ne!(
            mean_of(18014398509481986, 3),
            18014398509481986_i128 as f64 / 3.0
        );
    }

    #[test]
    fn mean_is_the_nearest_f64_at_every_width() {
        let mut sequence = Sequence(858);
        for total_bits in 1..=127 {
            for count_bits in 1..=64 {
                for _ in 0..4 {
                    let total = sequence.of_bits(total_bits) as i128;
                    let count = sequence.of_bits(count_bits) as u64;
                    assert_nearest(total, count);
                    assert_nearest(-total, count);
                }
            }
        }
        assert_nearest(0, 1);
        assert_nearest(0, u64::MAX);
    }

    /// A mean exactly halfway between two `F64`, and one unit of the total
    /// to either side: the cases a second rounding or a lost remainder
    /// gets wrong.
    #[test]
    fn mean_at_and_beside_every_halfway_point_is_the_nearest_f64() {
        let mut sequence = Sequence(53);
        for scale in 0..=40 {
            for count_bits in 1..=32 {
                let count = sequence.of_bits(count_bits) as u64;
                let mantissa = sequence.of_bits(53);
                // Halfway between `mantissa` and its successor, at `scale`.
                let halfway = (2 * mantissa + 1) << scale;
                let total = (halfway * u128::from(count)) as i128;
                for total in [total - 1, total, total + 1] {
                    assert_nearest(total, count);
                    assert_nearest(-total, count);
                }
                let mean = mean_of(total, count);
                assert_eq!(
                    mean.to_bits() & 1,
                    0,
                    "{total} / {count} takes the even side"
                );
                assert!(mean_of(total - 1, count) <= mean && mean <= mean_of(total + 1, count));
            }
        }
    }

    /// How the partial state and the final value of one function read.
    struct Emits {
        udaf: ExactIntegerUdaf,
        /// The state after one partial update of `9007199254740993`.
        state: Vec<ScalarValue>,
        /// That value and `-9007199254740992` together.
        both: f64,
    }

    fn emits() -> [Emits; 2] {
        let total = ScalarValue::Decimal128(Some(9007199254740993), 38, 0);
        [
            Emits {
                udaf: ExactIntegerUdaf::sum(DataType::Float64),
                state: vec![total.clone()],
                both: 1.0,
            },
            Emits {
                udaf: ExactIntegerUdaf::mean(DataType::Float64),
                state: vec![total, ScalarValue::Int64(Some(1))],
                both: 0.5,
            },
        ]
    }

    #[test]
    fn partial_states_preserve_exact_totals_and_null_groups() {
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
        for Emits { udaf, state, both } in emits() {
            let name = udaf.name().to_string();
            let states = udaf
                .state_fields(StateFieldsArgs {
                    name: "total",
                    input_fields: &fields,
                    return_field: result.clone(),
                    ordering_fields: &[],
                    is_distinct: false,
                })
                .unwrap();
            assert_eq!(
                states
                    .iter()
                    .map(|f| f.data_type().clone())
                    .collect::<Vec<_>>(),
                state.iter().map(ScalarValue::data_type).collect::<Vec<_>>(),
                "{name}"
            );

            let mut partial = udaf.accumulator(args()).unwrap();
            assert_eq!(
                partial.evaluate().unwrap(),
                ScalarValue::Float64(None),
                "{name} of no values"
            );
            partial
                .update_batch(&[values(vec![Some(9007199254740993), None])])
                .unwrap();
            assert_eq!(partial.state().unwrap(), state, "{name}");
            let state_arrays = state
                .iter()
                .map(|value| value.to_array_of_size(1).unwrap())
                .collect::<Vec<_>>();
            let mut merged = udaf.accumulator(args()).unwrap();
            merged.merge_batch(&state_arrays).unwrap();
            merged
                .update_batch(&[values(vec![Some(-9007199254740992)])])
                .unwrap();
            assert_eq!(
                merged.evaluate().unwrap(),
                ScalarValue::Float64(Some(both)),
                "{name}"
            );

            assert!(udaf.groups_accumulator_supported(args()), "{name}");
            let mut partial = udaf.create_groups_accumulator(args()).unwrap();
            partial
                .update_batch(
                    &[values(vec![Some(9007199254740993), None])],
                    &[0, 1],
                    None,
                    2,
                )
                .unwrap();
            let group_state = partial.state(EmitTo::All).unwrap();
            assert_eq!(
                group_state
                    .iter()
                    .map(|a| a.data_type().clone())
                    .collect::<Vec<_>>(),
                state.iter().map(ScalarValue::data_type).collect::<Vec<_>>(),
                "{name}"
            );
            let mut merged = udaf.create_groups_accumulator(args()).unwrap();
            merged.merge_batch(&group_state, &[0, 1], 2).unwrap();
            merged
                .update_batch(&[values(vec![Some(-9007199254740992)])], &[0], None, 2)
                .unwrap();
            let result = merged.evaluate(EmitTo::All).unwrap();
            let result = result.as_any().downcast_ref::<Float64Array>().unwrap();
            assert_eq!(result.value(0), both, "{name}");
            assert!(result.is_null(1), "{name}");
        }
    }

    /// One group's mean is a function of its values: every order of the
    /// rows, every split into batches and partial states, and emitting the
    /// groups in two steps give the same bits.
    #[test]
    fn mean_ignores_row_order_batches_and_partial_states() {
        let input = Arc::new(Field::new("amount", EXACT_CARRIER, true));
        let result = Arc::new(Field::new("mean", DataType::Float64, true));
        let schema = Schema::new(vec![input.clone()]);
        let exprs: Vec<Arc<dyn PhysicalExpr>> = vec![Arc::new(Column::new("amount", 0))];
        let fields = [input];
        let args = || AccumulatorArgs {
            return_field: result.clone(),
            schema: &schema,
            ignore_nulls: false,
            order_bys: &[],
            is_reversed: false,
            name: "mean",
            is_distinct: false,
            exprs: &exprs,
            expr_fields: &fields,
        };
        let udaf = ExactIntegerUdaf::mean(DataType::Float64);
        // Summed in `F64`, large-first loses both ones, and the cancelling
        // pair leaves no one for the zero to share: either mean differs.
        let bags: [([Option<i128>; 4], f64); 2] = [
            (
                [Some(1), Some(1), Some(9007199254740992), None],
                3002399751580331.5,
            ),
            (
                [
                    Some(9007199254740993),
                    Some(-9007199254740992),
                    Some(0),
                    None,
                ],
                1.0 / 3.0,
            ),
        ];
        assert_eq!(mean_of(9007199254740994, 3), 3002399751580331.5);
        assert_eq!(mean_of(1, 3).to_bits(), 0x3fd5555555555555);
        let permutations = [[0, 1, 2, 3], [2, 0, 1, 3], [1, 3, 0, 2], [3, 2, 1, 0]];
        let orders = bags.iter().flat_map(|(bag, expected)| {
            permutations.map(|permutation| (permutation.map(|at| bag[at]), *expected))
        });
        for (order, expected) in orders {
            for split in 0..=order.len() {
                let (first, rest) = order.split_at(split);
                let mut partial = udaf.accumulator(args()).unwrap();
                partial.update_batch(&[values(first.to_vec())]).unwrap();
                let state = partial
                    .state()
                    .unwrap()
                    .iter()
                    .map(|value| value.to_array_of_size(1).unwrap())
                    .collect::<Vec<_>>();
                let mut merged = udaf.accumulator(args()).unwrap();
                merged.update_batch(&[values(rest.to_vec())]).unwrap();
                merged.merge_batch(&state).unwrap();
                assert_eq!(
                    merged.evaluate().unwrap(),
                    ScalarValue::Float64(Some(expected)),
                    "{order:?} split at {split}"
                );

                // Group 0 holds the values, group 2 one value, and group 1
                // none: `sum` then reports a zero total for it, not a null.
                let mut partial = udaf.create_groups_accumulator(args()).unwrap();
                partial
                    .update_batch(&[values(first.to_vec())], &vec![0; first.len()], None, 3)
                    .unwrap();
                let state = partial.state(EmitTo::All).unwrap();
                let mut merged = udaf.create_groups_accumulator(args()).unwrap();
                let mut rows = rest.to_vec();
                rows.push(Some(-7));
                let mut groups = vec![0; rest.len()];
                groups.push(2);
                merged
                    .update_batch(&[values(rows)], &groups, None, 3)
                    .unwrap();
                merged.merge_batch(&state, &[0, 1, 2], 3).unwrap();
                let head = merged.evaluate(EmitTo::First(1)).unwrap();
                let head = head.as_any().downcast_ref::<Float64Array>().unwrap();
                assert_eq!(head.len(), 1);
                assert_eq!(head.value(0), expected, "{order:?} split at {split}");
                let tail = merged.evaluate(EmitTo::All).unwrap();
                let tail = tail.as_any().downcast_ref::<Float64Array>().unwrap();
                assert_eq!(tail.len(), 2);
                assert!(tail.is_null(0), "{order:?} split at {split}");
                assert_eq!(tail.value(1), -7.0, "{order:?} split at {split}");
            }
        }
    }

    #[test]
    fn a_total_and_a_count_that_disagree_are_refused() {
        assert_eq!(mean(None, 0).unwrap(), None);
        assert_eq!(mean(Some(0), 0).unwrap(), None);
        assert_eq!(mean(Some(0), 2).unwrap(), Some(0.0));
        assert_eq!(mean(Some(1), 2).unwrap(), Some(0.5));
        for (total, count) in [(Some(1), 0), (None, 1), (Some(1), -1), (None, -1)] {
            assert!(
                mean(total, count)
                    .unwrap_err()
                    .to_string()
                    .contains("disagree"),
                "{total:?} over {count}"
            );
        }
    }
}
