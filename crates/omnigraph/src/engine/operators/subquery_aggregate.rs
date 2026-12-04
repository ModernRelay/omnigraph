//! The decorrelated evaluation of a typed block predicate. Tagged inner rows
//! feed the stored aggregate implementation; finalization and explicit casts
//! precede the same-domain comparison used by ordinary expressions.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array, UInt32Array,
};
use arrow_schema::DataType;
use datafusion::common::ScalarValue;
use omnigraph_compiler::exact_sum::ExactSum;
use omnigraph_compiler::ir::{BlockAggregateExpr, ParamMap, SubqueryPredicate};
use omnigraph_compiler::query::value::{AggFunc, CompOp};
use omnigraph_compiler::types::{AggSignature, ExprType};
use omnigraph_planner::{Accumulator, AggregateSpec, plan_block_aggregate};

use crate::engine::constant::evaluate_constant_array;
use crate::engine::expr::compare_arrays;
use crate::engine::operators::memory::WorkMemory;
use crate::engine::typed_value::{cast_block_array, check_array_type};
use crate::error::{OmniError, Result};

/// An implementation selected by the planner, never by a batch's values:
/// an exact integer total, or the exact total of floats ([`ExactSum`]),
/// each rounded once when read.
#[derive(Debug, Clone)]
pub(super) enum Number {
    Exact(i128),
    Float(ExactSum),
}

/// A float total that is not a finite `F64` (`E3`).
fn not_finite(function: &str) -> OmniError {
    OmniError::Compiler(omnigraph_compiler::error::CompilerError::query(
        omnigraph_compiler::query::diagnostic::QueryDiagnostic::execution(
            omnigraph_compiler::query::codes::E3,
            format!("block `{function}` over floats is not finite"),
        ),
    ))
}

impl Number {
    fn add(&mut self, other: Self) -> Result<()> {
        match (self, other) {
            (Self::Exact(total), Self::Exact(value)) => {
                *total = total.checked_add(value).ok_or_else(|| {
                    OmniError::manifest("block integer sum exceeds the exact i128 range")
                })?;
            }
            (Self::Float(total), Self::Float(value)) => total.merge(&value),
            (Self::Exact(_), Self::Float(_)) | (Self::Float(_), Self::Exact(_)) => {
                return Err(OmniError::manifest_internal(
                    "block accumulator input differs from its specification",
                ));
            }
        }
        Ok(())
    }

    fn add_float(&mut self, value: f64) -> Result<()> {
        match self {
            Self::Float(total) => {
                total.add(value);
                Ok(())
            }
            Self::Exact(_) => Err(OmniError::manifest_internal(
                "block accumulator input differs from its specification",
            )),
        }
    }

    /// The total divided by `divisor`, rounded once to `F64`.
    fn finalize(&self, function: &str, divisor: u64) -> Result<ScalarValue> {
        let total = match self {
            Self::Exact(value) => {
                let mut total = ExactSum::new();
                total.add_integer(*value);
                total
            }
            Self::Float(total) => total.clone(),
        };
        Ok(ScalarValue::Float64(
            total.ratio(divisor).map_err(|_| not_finite(function))?,
        ))
    }
}

/// The memory a block aggregate charges for the state it holds: the
/// operator's work memory. The aggregate charges itself, from what each
/// accumulator holds, heap included, so a caller never charges a size it
/// cannot see.
pub(crate) trait StateMemory {
    fn charge(&self, bytes: usize) -> Result<()>;
}

impl StateMemory for WorkMemory {
    fn charge(&self, bytes: usize) -> Result<()> {
        // Classified as every work-memory refusal is: a pool refusal is
        // the typed `query_memory_bytes` limit.
        self.grow(bytes).map_err(|error| self.error(error))
    }
}

/// One outer row's running value; `count` needs only the separate count.
#[derive(Debug, Clone)]
pub(super) enum ValueAccumulator {
    Sum(Number),
    Min(Option<ScalarValue>),
    Max(Option<ScalarValue>),
}

impl ValueAccumulator {
    /// What this accumulator holds: its entry, charged as every collection
    /// entry is ([`WorkMemory::entry_bytes`]), and its heap.
    fn bytes(&self) -> usize {
        WorkMemory::entry_bytes::<Self>().saturating_add(self.heap_bytes())
    }

    /// The bytes this accumulator holds outside its entry: an exact float
    /// total's limbs, an extremum's string or list.
    fn heap_bytes(&self) -> usize {
        match self {
            Self::Sum(Number::Exact(_)) => 0,
            Self::Sum(Number::Float(total)) => total.heap_bytes(),
            Self::Min(value) | Self::Max(value) => value.as_ref().map_or(0, |value| {
                value
                    .size()
                    .saturating_sub(std::mem::size_of::<ScalarValue>())
            }),
        }
    }

    fn for_spec(func: AggFunc, spec: AggregateSpec) -> Result<Option<Self>> {
        Ok(match (func, spec.accumulator) {
            (AggFunc::Count, Accumulator::Count) => None,
            (AggFunc::Sum | AggFunc::Avg, Accumulator::ExactInteger) => {
                Some(Self::Sum(Number::Exact(0)))
            }
            (AggFunc::Sum | AggFunc::Avg, Accumulator::Float64) => {
                Some(Self::Sum(Number::Float(ExactSum::new())))
            }
            (AggFunc::Min, Accumulator::Extremum) => Some(Self::Min(None)),
            (AggFunc::Max, Accumulator::Extremum) => Some(Self::Max(None)),
            (
                AggFunc::Count,
                Accumulator::ExactInteger | Accumulator::Float64 | Accumulator::Extremum,
            )
            | (AggFunc::Sum, Accumulator::Count | Accumulator::Extremum)
            | (AggFunc::Avg, Accumulator::Count | Accumulator::Extremum)
            | (
                AggFunc::Min | AggFunc::Max,
                Accumulator::Count | Accumulator::ExactInteger | Accumulator::Float64,
            )
            | (
                AggFunc::Count | AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max,
                Accumulator::List,
            ) => {
                return Err(OmniError::manifest_internal(
                    "block function differs from its aggregate specification",
                ));
            }
            // A block that holds its group's values (`collect`, `stddev`,
            // `percentile`) is read as a value, through the plan's
            // aggregate, never folded by a semi-join.
            (AggFunc::Collect | AggFunc::Stddev | AggFunc::Percentile, _) => {
                return Err(OmniError::manifest_internal(format!(
                    "a {func} block reached a semi-join comparison"
                )));
            }
        })
    }

    fn fold(&mut self, column: &Column, row: usize) -> Result<()> {
        match (self, column) {
            (Self::Sum(total), Column::Exact(values)) => {
                total.add(Number::Exact(values.value(row)))?
            }
            (Self::Sum(total), Column::Float(values)) => total.add_float(values.value(row))?,
            (Self::Min(extremum), Column::Scalar(values)) => {
                fold_extremum(extremum, values, row, Ordering::Greater)?;
            }
            (Self::Max(extremum), Column::Scalar(values)) => {
                fold_extremum(extremum, values, row, Ordering::Less)?;
            }
            (Self::Sum(_), Column::Scalar(_))
            | (Self::Min(_) | Self::Max(_), Column::Exact(_) | Column::Float(_)) => {
                return Err(OmniError::manifest_internal(
                    "block column differs from its accumulator",
                ));
            }
        }
        Ok(())
    }
}

fn fold_extremum(
    extremum: &mut Option<ScalarValue>,
    values: &ArrayRef,
    row: usize,
    replace: Ordering,
) -> Result<()> {
    let value = ScalarValue::try_from_array(values, row).map_err(OmniError::datafusion)?;
    // Floats compare in the fixed value order, IEEE 754's `totalOrder`, as
    // the plan's `min` and `max` and the sort do: `-0.0` before `0.0`. A
    // block column holds one type, so every pair compares; one that does
    // not is a defect, never a value to skip.
    let ordering = extremum
        .as_ref()
        .map(|current| {
            match (current, &value) {
                (ScalarValue::Float32(Some(a)), ScalarValue::Float32(Some(b))) => {
                    Some(a.total_cmp(b))
                }
                (ScalarValue::Float64(Some(a)), ScalarValue::Float64(Some(b))) => {
                    Some(a.total_cmp(b))
                }
                _ => current.partial_cmp(&value),
            }
            .ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "a block extremum compared {current:?} with {value:?}, of two types"
                ))
            })
        })
        .transpose()?;
    if extremum.is_none() || ordering == Some(replace) {
        *extremum = Some(value);
    }
    Ok(())
}

/// Whether the right side is a constant, evaluated once before any outer
/// row. A right side that reads no column but can fail (a negation, an
/// arithmetic term, a call) is evaluated over the outer rows like one that
/// reads them, so it fails only where an outer row reaches it (A3).
fn right_is_constant(predicate: &SubqueryPredicate) -> bool {
    predicate.right.columns_empty() && crate::engine::constant::is_constant(&predicate.right)
}

/// Bound once, retaining the left recipe and the right Arrow scalar domain:
/// a constant right side evaluated once, or one reading an outer row's
/// columns evaluated over the outer rows by the caller.
struct BoundComparison {
    left: BlockAggregateExpr,
    op: CompOp,
    right: Option<ArrayRef>,
}

impl BoundComparison {
    fn new(predicate: &SubqueryPredicate, params: &ParamMap) -> Result<Self> {
        predicate.check_types()?;
        Ok(Self {
            left: predicate.left.clone(),
            op: predicate.op,
            right: if right_is_constant(predicate) {
                Some(evaluate_constant_array(&predicate.right, params)?)
            } else {
                None
            },
        })
    }

    /// Whether the predicate holds for each of `values`, the block
    /// aggregate's results in the leaf's declared type: one cast chain and
    /// one comparison over the whole column, a null verdict reading `false`.
    /// `rows` is the right side for each value when it reads the outer
    /// row's columns.
    fn holds_all(&self, values: &ArrayRef, rows: Option<&ArrayRef>) -> Result<BooleanArray> {
        let value = cast_left(&self.left, values)?;
        let right = match (&self.right, rows) {
            (_, Some(rows)) if rows.len() == value.len() => Arc::clone(rows),
            (Some(constant), None) => arrow_select::take::take(
                constant.as_ref(),
                &UInt32Array::from(vec![0u32; value.len()]),
                None,
            )
            .map_err(OmniError::arrow_internal)?,
            _ => {
                return Err(OmniError::manifest_internal(
                    "a block's right side reads the outer row and was given none",
                ));
            }
        };
        let mask = compare_arrays(&value, self.op, &right)?;
        Ok(if mask.null_count() == 0 {
            mask
        } else {
            arrow_select::filter::prep_null_mask_filter(&mask)
        })
    }
}

/// `counts` as the `I64` column a block's row count is compared in.
fn count_values(counts: &[u64]) -> Result<ArrayRef> {
    let counts = counts
        .iter()
        .map(|&count| {
            i64::try_from(count)
                .map_err(|_| OmniError::manifest("block count exceeds the I64 range"))
        })
        .collect::<Result<Vec<i64>>>()?;
    Ok(Arc::new(Int64Array::from(counts)))
}

fn cast_left(expr: &BlockAggregateExpr, value: &ArrayRef) -> Result<ArrayRef> {
    let mut current = expr;
    let mut casts = Vec::new();
    while let BlockAggregateExpr::Cast { expr, ty } = current {
        casts.push((expr.ty(), ty));
        current = expr;
    }
    match current {
        BlockAggregateExpr::CountRows { .. } | BlockAggregateExpr::Aggregate { .. } => {
            check_array_type(value, current.ty(), "block aggregate result")?;
        }
        BlockAggregateExpr::Cast { .. } => {
            return Err(OmniError::manifest_internal(
                "block aggregate leaf is still a cast",
            ));
        }
    }
    let mut value = Arc::clone(value);
    for (source, target) in casts.into_iter().rev() {
        value = cast_block_array(&value, source, target)?;
    }
    Ok(value)
}

fn count_value(count: u64) -> Result<ScalarValue> {
    let count = i64::try_from(count)
        .map_err(|_| OmniError::manifest("block count exceeds the I64 range"))?;
    Ok(ScalarValue::Int64(Some(count)))
}

/// The bulk CSR degree path executes the same bound predicate as tagged rows.
pub(crate) struct RowCountPredicate {
    comparison: BoundComparison,
    existence_only: bool,
}

impl RowCountPredicate {
    pub(crate) fn resolve(
        predicate: &SubqueryPredicate,
        params: &ParamMap,
    ) -> Result<Option<Self>> {
        // A right side read from the outer row takes the tagged path.
        if !predicate.is_row_count() || !right_is_constant(predicate) {
            return Ok(None);
        }
        Ok(Some(Self {
            comparison: BoundComparison::new(predicate, params)?,
            existence_only: predicate.is_existence_test(),
        }))
    }

    pub(crate) fn existence_only(&self) -> bool {
        self.existence_only
    }

    /// The verdict of every outer row from its neighbour count.
    pub(crate) fn holds_all(&self, counts: &[u64]) -> Result<BooleanArray> {
        self.comparison.holds_all(&count_values(counts)?, None)
    }

    #[cfg(test)]
    pub(crate) fn holds(&self, count: u64) -> Result<bool> {
        Ok(self.holds_all(&[count])?.value(0))
    }
}

/// One stored implementation and running aggregate per outer row.
pub(crate) struct SubqueryAggregate {
    comparison: BoundComparison,
    spec: Option<AggregateSpec>,
    counts: Vec<u64>,
    values: Option<Vec<ValueAccumulator>>,
}

impl SubqueryAggregate {
    /// The aggregate of `outer_rows` outer rows (or groups), its counts and
    /// accumulators charged to `memory` before they are allocated.
    pub(crate) fn new(
        predicate: &SubqueryPredicate,
        spec: Option<AggregateSpec>,
        params: &ParamMap,
        outer_rows: usize,
        memory: &dyn StateMemory,
    ) -> Result<Self> {
        let expected = plan_block_aggregate(&predicate.left)
            .map_err(|error| OmniError::manifest_internal(error.to_string()))?;
        if spec != expected {
            return Err(OmniError::manifest_internal(
                "block aggregate specification differs from its signature",
            ));
        }
        let accumulator = match (predicate.left.leaf(), spec) {
            (BlockAggregateExpr::CountRows { .. }, None) => None,
            (BlockAggregateExpr::Aggregate { func, .. }, Some(spec)) => {
                ValueAccumulator::for_spec(*func, spec)?
            }
            (BlockAggregateExpr::CountRows { .. }, Some(_))
            | (BlockAggregateExpr::Aggregate { .. }, None)
            | (BlockAggregateExpr::Cast { .. }, _) => {
                return Err(OmniError::manifest_internal(
                    "invalid block aggregate leaf or specification",
                ));
            }
        };
        let per_row = WorkMemory::entry_bytes::<u64>()
            .saturating_add(accumulator.as_ref().map_or(0, ValueAccumulator::bytes));
        memory.charge(outer_rows.saturating_mul(per_row))?;
        Ok(Self {
            comparison: BoundComparison::new(predicate, params)?,
            spec,
            counts: vec![0; outer_rows],
            values: accumulator.map(|accumulator| vec![accumulator; outer_rows]),
        })
    }

    /// Null arguments do not contribute. Every nonnull argument is interpreted
    /// only in its signature's type and the planner's selected accumulator.
    /// An accumulator whose heap grows as it folds (an extremum's longer
    /// string) charges the growth to `memory`.
    pub(crate) fn absorb(
        &mut self,
        tags: &UInt32Array,
        values: Option<&ArrayRef>,
        memory: &dyn StateMemory,
    ) -> Result<()> {
        let column = match (self.comparison.left.leaf(), self.spec, values) {
            (BlockAggregateExpr::CountRows { .. }, None, None) => None,
            (BlockAggregateExpr::Aggregate { signature, .. }, Some(spec), Some(values)) => {
                if values.len() != tags.len() {
                    return Err(OmniError::manifest_internal(
                        "block argument and tag lengths differ",
                    ));
                }
                check_array_type(values, &signature.arg, "block aggregate argument")?;
                if spec.accumulator == Accumulator::Count {
                    None
                } else {
                    Some(Column::for_spec(values, signature, spec)?)
                }
            }
            (BlockAggregateExpr::CountRows { .. }, _, _)
            | (BlockAggregateExpr::Aggregate { .. }, _, _)
            | (BlockAggregateExpr::Cast { .. }, _, _) => {
                return Err(OmniError::manifest_internal(
                    "block argument differs from its stored producer",
                ));
            }
        };
        let outer_rows = self.counts.len();
        for row in 0..tags.len() {
            if tags.is_null(row) {
                return Err(OmniError::manifest_internal(
                    "block correlation tag is null",
                ));
            }
            let tag = tags.value(row) as usize;
            let count = self.counts.get_mut(tag).ok_or_else(|| {
                OmniError::manifest_internal(format!(
                    "subquery inner row carries tag {tag} beyond the {outer_rows} outer rows"
                ))
            })?;
            if values.is_some_and(|values| values.is_null(row)) {
                continue;
            }
            *count = count
                .checked_add(1)
                .ok_or_else(|| OmniError::manifest("block row counter overflow"))?;
            if let (Some(column), Some(accumulators)) = (&column, &mut self.values) {
                let accumulator = &mut accumulators[tag];
                let before = accumulator.heap_bytes();
                accumulator.fold(column, row)?;
                let after = accumulator.heap_bytes();
                if after > before {
                    memory.charge(after - before)?;
                }
            }
        }
        Ok(())
    }

    /// Finalize in the leaf's declared result before any comparison cast.
    fn aggregate(&self, row: usize) -> Result<ScalarValue> {
        let leaf = self.comparison.left.leaf();
        let count = self.counts[row];
        let accumulator = self.values.as_ref().map(|values| &values[row]);
        let null =
            || {
                ScalarValue::try_from(&leaf.ty().to_arrow().ok_or_else(|| {
                    OmniError::manifest_internal("block result has no Arrow type")
                })?)
                .map_err(OmniError::datafusion)
            };
        let value = match (leaf, accumulator) {
            (BlockAggregateExpr::CountRows { .. }, None)
            | (
                BlockAggregateExpr::Aggregate {
                    func: AggFunc::Count,
                    ..
                },
                None,
            ) => count_value(count)?,
            (
                BlockAggregateExpr::Aggregate {
                    func: AggFunc::Sum, ..
                },
                Some(ValueAccumulator::Sum(sum)),
            ) => {
                if count == 0 {
                    null()?
                } else {
                    sum.finalize("sum", 1)?
                }
            }
            // A mean: the exact total divided by the count once.
            (
                BlockAggregateExpr::Aggregate {
                    func: AggFunc::Avg, ..
                },
                Some(ValueAccumulator::Sum(sum)),
            ) => {
                if count == 0 {
                    null()?
                } else {
                    sum.finalize("avg", count)?
                }
            }
            (
                BlockAggregateExpr::Aggregate {
                    func: AggFunc::Min, ..
                },
                Some(ValueAccumulator::Min(value)),
            )
            | (
                BlockAggregateExpr::Aggregate {
                    func: AggFunc::Max, ..
                },
                Some(ValueAccumulator::Max(value)),
            ) => match value {
                Some(value) => value.clone(),
                None => null()?,
            },
            (BlockAggregateExpr::CountRows { .. }, Some(_))
            | (BlockAggregateExpr::Aggregate { .. }, _)
            | (BlockAggregateExpr::Cast { .. }, _) => {
                return Err(OmniError::manifest_internal(
                    "block aggregate state differs from its stored producer",
                ));
            }
        };
        Ok(value)
    }

    /// Every outer row's verdict: the row counts as one `I64` column when
    /// the block counts rows, else each row's finalized aggregate gathered
    /// into one column, then one comparison.
    pub(crate) fn keep_mask(&self) -> Result<BooleanArray> {
        self.comparison.holds_all(&self.values()?, None)
    }

    /// Whether the right side reads the outer row's columns.
    pub(crate) fn reads_outer_row(&self) -> bool {
        self.comparison.right.is_none()
    }

    /// Each group's verdict against `right`, the right side evaluated for
    /// the outer row each group stands for.
    pub(crate) fn keep_mask_against(&self, right: &ArrayRef) -> Result<BooleanArray> {
        self.comparison.holds_all(&self.values()?, Some(right))
    }

    /// The verdict of each outer row against `right`, evaluated over the
    /// outer rows, its aggregate the one of the group `groups` names for it.
    pub(crate) fn keep_rows_against(
        &self,
        groups: &UInt32Array,
        right: &ArrayRef,
    ) -> Result<BooleanArray> {
        let values = arrow_select::take::take(self.values()?.as_ref(), groups, None)
            .map_err(OmniError::arrow_internal)?;
        self.comparison.holds_all(&values, Some(right))
    }

    /// Every group's finalized aggregate as one column: the row counts as
    /// `I64` when the block counts rows.
    fn values(&self) -> Result<ArrayRef> {
        let leaf = self.comparison.left.leaf();
        let values = match (leaf, &self.values) {
            (BlockAggregateExpr::CountRows { .. }, None)
            | (
                BlockAggregateExpr::Aggregate {
                    func: AggFunc::Count,
                    ..
                },
                None,
            ) => count_values(&self.counts)?,
            _ => {
                let values = (0..self.counts.len())
                    .map(|row| self.aggregate(row))
                    .collect::<Result<Vec<_>>>()?;
                ScalarValue::iter_to_array(values).map_err(OmniError::datafusion)?
            }
        };
        Ok(values)
    }
}

/// Convert toward the stored accumulator, retaining original typed extrema.
enum Column {
    Exact(Decimal128Array),
    Float(Float64Array),
    Scalar(ArrayRef),
}

impl Column {
    fn for_spec(values: &ArrayRef, signature: &AggSignature, spec: AggregateSpec) -> Result<Self> {
        check_array_type(values, &signature.arg, "block accumulator argument")?;
        let target = match spec.accumulator {
            Accumulator::ExactInteger => ExprType::exact_integer_arrow(),
            Accumulator::Float64 => DataType::Float64,
            Accumulator::Extremum => return Ok(Self::Scalar(Arc::clone(values))),
            Accumulator::Count => {
                return Err(OmniError::manifest_internal(
                    "count needs no value accumulator",
                ));
            }
            Accumulator::List => {
                return Err(OmniError::manifest_internal(
                    "a collect block reached a semi-join comparison",
                ));
            }
        };
        let converted = arrow_cast::cast::cast_with_options(
            values,
            &target,
            &arrow_cast::cast::CastOptions {
                safe: false,
                ..Default::default()
            },
        )
        .map_err(OmniError::arrow_internal)?;
        match spec.accumulator {
            Accumulator::ExactInteger => converted
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .cloned()
                .map(Self::Exact)
                .ok_or_else(|| OmniError::manifest_internal("exact block input is not Decimal128")),
            Accumulator::Float64 => converted
                .as_any()
                .downcast_ref::<Float64Array>()
                .cloned()
                .map(Self::Float)
                .ok_or_else(|| OmniError::manifest_internal("floating block input is not Float64")),
            Accumulator::Count | Accumulator::Extremum | Accumulator::List => Err(
                OmniError::manifest_internal("unexpected block accumulator conversion"),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Float32Array, Int64Array, UInt64Array};
    use omnigraph_compiler::ir::IRExpr;
    use omnigraph_compiler::query::value::Literal;
    use omnigraph_compiler::types::{PropType, ScalarType};

    /// Memory with no limit, for tests of what an aggregate computes.
    struct Unbounded;

    impl StateMemory for Unbounded {
        fn charge(&self, _: usize) -> Result<()> {
            Ok(())
        }
    }

    /// Memory that admits `limit` bytes in all, recording what it was asked.
    struct Capped {
        limit: usize,
        charged: std::cell::Cell<usize>,
    }

    impl StateMemory for Capped {
        fn charge(&self, bytes: usize) -> Result<()> {
            let total = self.charged.get().saturating_add(bytes);
            if total > self.limit {
                return Err(OmniError::manifest("over the test's memory limit"));
            }
            self.charged.set(total);
            Ok(())
        }
    }

    /// An aggregate charges what its accumulators hold, heap included: a
    /// float total is inline while it is a window, and its promotion to the
    /// long accumulator, which is on the heap, is charged when it happens.
    /// An extremum charges a longer string as it replaces a shorter one.
    #[test]
    fn an_aggregate_charges_its_accumulators_heap() {
        let rows = 1_000;
        let entries = rows
            * (WorkMemory::entry_bytes::<u64>() + WorkMemory::entry_bytes::<ValueAccumulator>());
        let float = column_predicate(
            AggFunc::Sum,
            ScalarType::F64,
            IRExpr::Literal(Literal::Float(0.0), scalar(ScalarType::F64, false)),
        );
        let spec = plan_block_aggregate(&float.left).unwrap();
        let memory = Capped {
            limit: usize::MAX,
            charged: Default::default(),
        };
        let mut sum =
            SubqueryAggregate::new(&float, spec, &ParamMap::new(), rows, &memory).unwrap();
        assert_eq!(memory.charged.get(), entries, "a window is inline");
        let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0, 2.5, 1e300, 1e-300]));
        sum.absorb(&UInt32Array::from(vec![0, 0, 1, 1]), Some(&values), &memory)
            .unwrap();
        assert_eq!(
            memory.charged.get() - entries,
            match &sum.values.as_ref().unwrap()[1] {
                ValueAccumulator::Sum(Number::Float(total)) => total.heap_bytes(),
                _ => unreachable!(),
            },
            "only the promoted total is charged its limbs"
        );
        assert!(memory.charged.get() - entries >= 560);

        let longest = column_predicate(
            AggFunc::Max,
            ScalarType::String,
            IRExpr::Literal(
                Literal::String(String::new()),
                scalar(ScalarType::String, false),
            ),
        );
        let spec = plan_block_aggregate(&longest.left).unwrap();
        let memory = Capped {
            limit: usize::MAX,
            charged: Default::default(),
        };
        let mut max = SubqueryAggregate::new(&longest, spec, &ParamMap::new(), 1, &memory).unwrap();
        let initial = memory.charged.get();
        let values: ArrayRef =
            Arc::new(arrow_array::StringArray::from(vec!["a", &"z".repeat(4096)]));
        max.absorb(&UInt32Array::from(vec![0, 0]), Some(&values), &memory)
            .unwrap();
        assert!(
            memory.charged.get() - initial >= 4096,
            "{}",
            memory.charged.get()
        );
    }

    fn scalar(kind: ScalarType, nullable: bool) -> ExprType {
        ExprType::from_prop(&PropType::scalar(kind, nullable))
    }

    fn column_predicate(func: AggFunc, kind: ScalarType, right: IRExpr) -> SubqueryPredicate {
        let arg = scalar(kind, true);
        let result = func.result_type(&arg).unwrap();
        SubqueryPredicate {
            left: BlockAggregateExpr::Aggregate {
                func,
                arg: Box::new(IRExpr::PropAccess {
                    variable: "m".into(),
                    property: "value".into(),
                    ty: arg.clone(),
                }),
                signature: AggSignature { arg, result },
            },
            op: CompOp::Eq,
            right,
        }
    }

    fn aggregate(predicate: &SubqueryPredicate, rows: usize) -> SubqueryAggregate {
        SubqueryAggregate::new(
            predicate,
            plan_block_aggregate(&predicate.left).unwrap(),
            &ParamMap::new(),
            rows,
            &Unbounded,
        )
        .unwrap()
    }

    /// GQT cannot reach internal i128 overflow or inspect the exact subtotal.
    #[test]
    fn exact_accumulator_checks_overflow_and_finalizes_once() {
        let mut total = Number::Exact(i128::MAX);
        assert!(
            total
                .add(Number::Exact(1))
                .unwrap_err()
                .to_string()
                .contains("i128 range")
        );
        let predicate = column_predicate(
            AggFunc::Sum,
            ScalarType::I64,
            IRExpr::Literal(Literal::Float(1.0), scalar(ScalarType::F64, false)),
        );
        for values in [
            vec![9_007_199_254_740_993, -9_007_199_254_740_992],
            vec![-9_007_199_254_740_992, 9_007_199_254_740_993],
        ] {
            let mut aggregate = aggregate(&predicate, 2);
            let values: ArrayRef = Arc::new(Int64Array::from(values));
            aggregate
                .absorb(&UInt32Array::from(vec![0, 0]), Some(&values), &Unbounded)
                .unwrap();
            assert_eq!(
                aggregate.aggregate(0).unwrap(),
                ScalarValue::Float64(Some(1.0))
            );
            assert_eq!(aggregate.aggregate(1).unwrap(), ScalarValue::Float64(None));
            assert_eq!(
                aggregate.keep_mask().unwrap(),
                BooleanArray::from(vec![true, false])
            );
        }
        let mut total = aggregate(&predicate, 1);
        let values: ArrayRef = Arc::new(Int64Array::from(vec![9_007_199_254_740_993]));
        total
            .absorb(&UInt32Array::from(vec![0]), Some(&values), &Unbounded)
            .unwrap();
        assert_eq!(
            total.aggregate(0).unwrap(),
            ScalarValue::Float64(Some(9_007_199_254_740_992.0))
        );
    }

    /// GQT cannot inspect the intermediate extremum Arrow type.
    #[test]
    fn extrema_keep_u64_and_f32_arrow_types() {
        let predicate = column_predicate(
            AggFunc::Max,
            ScalarType::U64,
            IRExpr::Literal(Literal::Integer(0), scalar(ScalarType::U64, false)),
        );
        let mut wide = aggregate(&predicate, 1);
        let values: ArrayRef = Arc::new(UInt64Array::from(vec![u64::MAX - 1, u64::MAX]));
        wide.absorb(&UInt32Array::from(vec![0, 0]), Some(&values), &Unbounded)
            .unwrap();
        assert_eq!(
            wide.aggregate(0).unwrap(),
            ScalarValue::UInt64(Some(u64::MAX))
        );
        let exact_predicate = omnigraph_compiler::ir::coerce::block(
            predicate.left.clone(),
            CompOp::Gt,
            IRExpr::Param("bound".into(), scalar(ScalarType::I64, false)),
        )
        .unwrap();
        assert!(matches!(
            exact_predicate.left.ty(),
            ExprType::ExactInteger { .. }
        ));
        let mut exact = SubqueryAggregate::new(
            &exact_predicate,
            plan_block_aggregate(&exact_predicate.left).unwrap(),
            &ParamMap::from([("bound".into(), Literal::Integer(i128::from(i64::MAX)))]),
            1,
            &Unbounded,
        )
        .unwrap();
        exact
            .absorb(&UInt32Array::from(vec![0, 0]), Some(&values), &Unbounded)
            .unwrap();
        assert_eq!(exact.keep_mask().unwrap(), BooleanArray::from(vec![true]));

        let predicate = column_predicate(
            AggFunc::Min,
            ScalarType::F32,
            IRExpr::Literal(Literal::Float(0.1), scalar(ScalarType::F32, false)),
        );
        let mut narrow = aggregate(&predicate, 1);
        let values: ArrayRef = Arc::new(Float32Array::from(vec![f32::NAN, 0.2, 0.1]));
        narrow
            .absorb(&UInt32Array::from(vec![0, 0, 0]), Some(&values), &Unbounded)
            .unwrap();
        assert_eq!(
            narrow.aggregate(0).unwrap(),
            ScalarValue::Float32(Some(0.1))
        );
        assert_eq!(narrow.keep_mask().unwrap(), BooleanArray::from(vec![true]));
    }

    /// A block's `min` and `max` take the least and greatest value in the
    /// fixed value order, IEEE 754's `totalOrder`, as the plan's aggregate
    /// does: `-0.0` before `0.0` whichever arrives first, and a NaN, which no
    /// stored value or expression produces, where that order places it, a
    /// negative one below every number and a positive one above. GQT cannot
    /// seed non-finite values, and a block predicate's comparison treats the
    /// two zeros as equal, so only the accumulator shows the sign.
    #[test]
    fn extrema_follow_the_fixed_value_order() {
        let negative_nan = -f32::NAN;
        let values: ArrayRef = Arc::new(Float32Array::from(vec![
            -0.0,
            0.0,
            0.0,
            -0.0,
            f32::NAN,
            1.0,
            negative_nan,
        ]));
        let groups = UInt32Array::from(vec![0, 0, 1, 1, 2, 2, 2]);
        for (func, expected) in [
            (AggFunc::Min, [-0.0_f32, -0.0, negative_nan]),
            (AggFunc::Max, [0.0, 0.0, f32::NAN]),
        ] {
            let predicate = column_predicate(
                func,
                ScalarType::F32,
                IRExpr::Literal(Literal::Float(0.0), scalar(ScalarType::F32, false)),
            );
            let mut aggregate = aggregate(&predicate, 4);
            aggregate
                .absorb(&groups, Some(&values), &Unbounded)
                .unwrap();
            for (group, expected) in expected.into_iter().enumerate() {
                let ScalarValue::Float32(Some(value)) = aggregate.aggregate(group).unwrap() else {
                    panic!("extremum must preserve its F32 type");
                };
                assert_eq!(
                    value.to_bits(),
                    expected.to_bits(),
                    "{func} of group {group}"
                );
            }
            assert_eq!(aggregate.aggregate(3).unwrap(), ScalarValue::Float32(None));
        }
    }

    /// Synthetic degrees reach count overflow without constructing an impossible graph.
    #[test]
    fn bulk_and_tagged_counts_share_typed_casts_nulls_and_checked_range() {
        let count = BlockAggregateExpr::CountRows {
            ty: scalar(ScalarType::I64, false),
        };
        for (left, right, bound) in [
            (
                count.clone(),
                IRExpr::Param("bound".into(), scalar(ScalarType::I64, true)),
                Literal::Integer(1),
            ),
            (
                BlockAggregateExpr::Cast {
                    expr: Box::new(count.clone()),
                    ty: scalar(ScalarType::F64, false),
                },
                IRExpr::Param("bound".into(), scalar(ScalarType::F64, true)),
                Literal::Float(1.0),
            ),
            (
                BlockAggregateExpr::Cast {
                    expr: Box::new(count.clone()),
                    ty: ExprType::ExactInteger {
                        list: false,
                        nullable: false,
                    },
                },
                IRExpr::Cast {
                    expr: Box::new(IRExpr::Param("bound".into(), scalar(ScalarType::U64, true))),
                    ty: ExprType::ExactInteger {
                        list: false,
                        nullable: true,
                    },
                },
                Literal::Integer(1),
            ),
        ] {
            let predicate = SubqueryPredicate {
                left,
                op: CompOp::Ge,
                right,
            };
            for bound in [bound, Literal::Null] {
                let params = ParamMap::from([("bound".into(), bound)]);
                let bulk = RowCountPredicate::resolve(&predicate, &params)
                    .unwrap()
                    .unwrap();
                assert!(!bulk.existence_only());
                let mut tagged =
                    SubqueryAggregate::new(&predicate, None, &params, 1, &Unbounded).unwrap();
                for count in [0, 1, 2, i64::MAX as u64] {
                    tagged.counts[0] = count;
                    assert_eq!(
                        bulk.holds(count).unwrap(),
                        tagged.keep_mask().unwrap().value(0)
                    );
                }
                assert!(
                    bulk.holds(i64::MAX as u64 + 1)
                        .unwrap_err()
                        .to_string()
                        .contains("I64 range")
                );
                tagged.counts[0] = i64::MAX as u64 + 1;
                assert!(
                    tagged
                        .keep_mask()
                        .unwrap_err()
                        .to_string()
                        .contains("I64 range")
                );
            }
        }
    }

    #[test]
    fn bare_count_shortcuts_are_conservative_and_specs_are_required() {
        for (op, bound) in [(CompOp::Eq, 0), (CompOp::Gt, 0), (CompOp::Lt, 1)] {
            let predicate = SubqueryPredicate {
                left: BlockAggregateExpr::CountRows {
                    ty: scalar(ScalarType::I64, false),
                },
                op,
                right: IRExpr::Literal(Literal::Integer(bound), scalar(ScalarType::I64, false)),
            };
            assert!(
                RowCountPredicate::resolve(&predicate, &ParamMap::new())
                    .unwrap()
                    .unwrap()
                    .existence_only()
            );
        }
        let predicate = column_predicate(
            AggFunc::Sum,
            ScalarType::I64,
            IRExpr::Literal(Literal::Float(0.0), scalar(ScalarType::F64, false)),
        );
        assert!(SubqueryAggregate::new(&predicate, None, &ParamMap::new(), 0, &Unbounded).is_err());
        let mut aggregate = aggregate(&predicate, 1);
        let values: ArrayRef = Arc::new(Float64Array::from(vec![1.0]));
        assert!(
            aggregate
                .absorb(&UInt32Array::from(vec![0]), Some(&values), &Unbounded)
                .unwrap_err()
                .to_string()
                .contains("violates compiler type")
        );
    }
}
