//! Trino-compatible aggregate UDAFs.
//!
//! Currently:
//!
//! - `max_by(x, y)` / `arg_max(x, y)` — returns x for the row where y is
//!   maximum across the group. Trino spec.
//! - `min_by(x, y)` / `arg_min(x, y)` — returns x for the row where y is
//!   minimum across the group. Trino spec.
//!
//! Both share a single `ArgExtremumAccumulator` that holds the best (x, y)
//! pair seen so far. The accumulator is type-flexible: x can be any
//! `DataType`, y must be a type whose `ScalarValue::partial_cmp` returns
//! a usable ordering (numeric, string, date, timestamp, etc.).
//!
//! State for partial aggregation is `(best_x, best_y)`. Multi-phase
//! aggregation works because `merge_batch` processes each partial's
//! `(best_x, best_y)` exactly the way `update_batch` processes each row's
//! `(x, y)` — pick the larger / smaller y, carry the matching x.
//!
//! Earlier SQE versions registered scalar stubs for `max_by` and `min_by`
//! that returned the first argument. The stubs prevented parse errors
//! but produced wrong results in any aggregation context. This module
//! replaces them.

use std::cmp::Ordering;
use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{Result as DFResult, ScalarValue};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::utils::format_state_name;
use datafusion::logical_expr::{
    Accumulator, AggregateUDF, AggregateUDFImpl, Signature, TypeSignature, Volatility,
};

use crate::agg_fns::TopN;

/// Direction of the arg-extremum aggregate. `Max` keeps the largest y;
/// `Min` keeps the smallest y. Both store (best_x, best_y) and return x.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Direction {
    Max,
    Min,
}

impl Direction {
    fn primary_name(self) -> &'static str {
        match self {
            Self::Max => "max_by",
            Self::Min => "min_by",
        }
    }

    /// Aliases registered alongside the primary name. `arg_max` / `arg_min`
    /// are the names DuckDB and ClickHouse use for the same semantics.
    fn aliases(self) -> Vec<String> {
        match self {
            Self::Max => vec!["arg_max".to_string()],
            Self::Min => vec!["arg_min".to_string()],
        }
    }
}

/// A `max_by` or `min_by` aggregate. Single struct, two registered names
/// (one per `Direction`).
///
/// `AggregateUDFImpl` requires `Debug + DynEq + DynHash`, which in turn
/// require `Eq + Hash`. We compare by direction only: two `ArgExtremum`
/// instances with the same direction are semantically identical (both
/// hold the same fixed-shape signature and the alias list is derived
/// from direction).
#[derive(Debug)]
pub(crate) struct ArgExtremum {
    direction: Direction,
    aliases: Vec<String>,
    signature: Signature,
}

impl PartialEq for ArgExtremum {
    fn eq(&self, other: &Self) -> bool {
        self.direction == other.direction
    }
}

impl Eq for ArgExtremum {}

impl std::hash::Hash for ArgExtremum {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.direction.hash(state);
    }
}

impl ArgExtremum {
    fn new(direction: Direction) -> Self {
        Self {
            direction,
            aliases: direction.aliases(),
            // Two arguments, any types (Trino's signature is also wide:
            // x can be any column type, y must be Comparable; we catch
            // unorderable y at runtime in the accumulator), or three with a
            // constant n, which returns the n best x as an array.
            signature: Signature::one_of(
                vec![TypeSignature::Any(2), TypeSignature::Any(3)],
                Volatility::Immutable,
            ),
        }
    }

    pub(crate) fn max_by_udaf() -> AggregateUDF {
        AggregateUDF::from(Self::new(Direction::Max))
    }

    pub(crate) fn min_by_udaf() -> AggregateUDF {
        AggregateUDF::from(Self::new(Direction::Min))
    }
}

impl AggregateUDFImpl for ArgExtremum {
    fn name(&self) -> &str {
        self.direction.primary_name()
    }

    fn aliases(&self) -> &[String] {
        &self.aliases
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> DFResult<DataType> {
        // The type of x (the first argument), or array(x) for the n form.
        match args.len() {
            2 => Ok(args[0].clone()),
            3 => Ok(TopN::return_type(&args[0])),
            n => Err(DataFusionError::Plan(format!(
                "{}(x, y) takes 2 arguments, or 3 with a count, got {n}",
                self.direction.primary_name(),
            ))),
        }
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> DFResult<Box<dyn Accumulator>> {
        if acc_args.exprs.len() == 3 {
            let descending = self.direction == Direction::Max;
            return Ok(Box::new(TopN::from_args(
                descending,
                &acc_args,
                2,
                self.direction.primary_name(),
            )?));
        }
        let x_type = acc_args.expr_fields[0].data_type().clone();
        let y_type = acc_args.expr_fields[1].data_type().clone();
        Ok(Box::new(ArgExtremumAccumulator::try_new(
            self.direction,
            x_type,
            y_type,
        )?))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DFResult<Vec<FieldRef>> {
        if args.input_fields.len() == 3 {
            return Ok(TopN::state_fields(&args, true));
        }
        let x_type = args.input_fields[0].data_type().clone();
        let y_type = args.input_fields[1].data_type().clone();
        Ok(vec![
            Arc::new(Field::new(
                format_state_name(args.name, "best_x"),
                x_type,
                true,
            )),
            Arc::new(Field::new(
                format_state_name(args.name, "best_y"),
                y_type,
                true,
            )),
        ])
    }
}

/// State + update logic shared by `max_by` and `min_by`.
#[derive(Debug)]
struct ArgExtremumAccumulator {
    direction: Direction,
    /// `Some(x)` once any non-null y has been observed. The matching y
    /// is parked in `best_y`. We keep these as `ScalarValue` so any
    /// column type round-trips through serialization unchanged.
    best_x: Option<ScalarValue>,
    best_y: Option<ScalarValue>,
    /// Cached types so `evaluate()` and `state()` produce typed nulls
    /// when the group had no non-null y.
    x_type: DataType,
    y_type: DataType,
}

impl ArgExtremumAccumulator {
    fn try_new(direction: Direction, x_type: DataType, y_type: DataType) -> DFResult<Self> {
        Ok(Self {
            direction,
            best_x: None,
            best_y: None,
            x_type,
            y_type,
        })
    }

    /// Decide whether `y` is a new winner against the parked `best_y`.
    /// `None` for `best_y` means we have not seen any non-null y yet.
    fn is_better(&self, y: &ScalarValue) -> bool {
        let Some(current) = &self.best_y else {
            return true;
        };
        let cmp = y.partial_cmp(current);
        matches!(
            (self.direction, cmp),
            (Direction::Max, Some(Ordering::Greater)) | (Direction::Min, Some(Ordering::Less))
        )
    }

    /// Walk a (x_array, y_array) pair and update the parked best.
    /// Used both by `update_batch` (raw row inputs) and `merge_batch`
    /// (partial-state inputs). They are structurally identical: each
    /// row of the merge input is itself a (best_x, best_y) pair from a
    /// partial accumulator.
    fn update_from_pair(&mut self, x_arr: &ArrayRef, y_arr: &ArrayRef) -> DFResult<()> {
        let n = x_arr.len();
        for i in 0..n {
            let y = ScalarValue::try_from_array(y_arr, i)?;
            if y.is_null() {
                continue;
            }
            if self.is_better(&y) {
                self.best_x = Some(ScalarValue::try_from_array(x_arr, i)?);
                self.best_y = Some(y);
            }
        }
        Ok(())
    }
}

impl Accumulator for ArgExtremumAccumulator {
    fn update_batch(&mut self, args: &[ArrayRef]) -> DFResult<()> {
        if args.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "ArgExtremumAccumulator::update_batch expected 2 arrays, got {}",
                args.len()
            )));
        }
        self.update_from_pair(&args[0], &args[1])
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        match &self.best_x {
            Some(v) => Ok(v.clone()),
            None => ScalarValue::try_from(&self.x_type),
        }
    }

    fn size(&self) -> usize {
        std::mem::size_of_val(self)
            + self.best_x.as_ref().map(ScalarValue::size).unwrap_or(0)
            + self.best_y.as_ref().map(ScalarValue::size).unwrap_or(0)
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        let x = match &self.best_x {
            Some(v) => v.clone(),
            None => ScalarValue::try_from(&self.x_type)?,
        };
        let y = match &self.best_y {
            Some(v) => v.clone(),
            None => ScalarValue::try_from(&self.y_type)?,
        };
        Ok(vec![x, y])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        if states.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "ArgExtremumAccumulator::merge_batch expected 2 state arrays, got {}",
                states.len()
            )));
        }
        self.update_from_pair(&states[0], &states[1])
    }
}

// ─── geometric_mean(x) ───────────────────────────────────────────────────────

/// Trino `geometric_mean(double) -> double`: `exp(avg(ln(x)))`. NULL inputs
/// are skipped and an empty group gives NULL. A negative input gives NaN and a
/// zero input gives 0, as `ln` does in Trino. The real-input variant (which
/// returns real) is not implemented: real input is widened to double.
#[derive(Debug)]
pub(crate) struct GeometricMean {
    signature: Signature,
}

impl GeometricMean {
    pub(crate) fn udaf() -> AggregateUDF {
        AggregateUDF::from(Self {
            signature: Signature::exact(vec![DataType::Float64], Volatility::Immutable),
        })
    }
}

impl PartialEq for GeometricMean {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for GeometricMean {}

impl std::hash::Hash for GeometricMean {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        "geometric_mean".hash(state);
    }
}

impl AggregateUDFImpl for GeometricMean {
    fn name(&self) -> &str {
        "geometric_mean"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _args: &[DataType]) -> DFResult<DataType> {
        Ok(DataType::Float64)
    }

    fn accumulator(&self, _acc_args: AccumulatorArgs) -> DFResult<Box<dyn Accumulator>> {
        Ok(Box::new(GeometricMeanAccumulator::default()))
    }

    fn state_fields(&self, args: StateFieldsArgs) -> DFResult<Vec<FieldRef>> {
        Ok(vec![
            Arc::new(Field::new(
                format_state_name(args.name, "log_sum"),
                DataType::Float64,
                true,
            )),
            Arc::new(Field::new(
                format_state_name(args.name, "count"),
                DataType::Int64,
                true,
            )),
        ])
    }
}

#[derive(Debug, Default)]
struct GeometricMeanAccumulator {
    log_sum: f64,
    count: i64,
}

impl Accumulator for GeometricMeanAccumulator {
    fn update_batch(&mut self, args: &[ArrayRef]) -> DFResult<()> {
        use arrow::array::AsArray;
        let arr = args[0]
            .as_primitive_opt::<arrow::datatypes::Float64Type>()
            .ok_or_else(|| {
                DataFusionError::Plan("geometric_mean expected a Float64 input".to_string())
            })?;
        for value in arr.iter().flatten() {
            self.log_sum += value.ln();
            self.count += 1;
        }
        Ok(())
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> DFResult<()> {
        use arrow::array::{Array, AsArray};
        let sums = states[0].as_primitive_opt::<arrow::datatypes::Float64Type>();
        let counts = states[1].as_primitive_opt::<arrow::datatypes::Int64Type>();
        let (Some(sums), Some(counts)) = (sums, counts) else {
            return Err(DataFusionError::Plan(
                "geometric_mean state has the wrong types".to_string(),
            ));
        };
        for i in 0..sums.len() {
            if sums.is_valid(i) && counts.is_valid(i) {
                self.log_sum += sums.value(i);
                self.count += counts.value(i);
            }
        }
        Ok(())
    }

    fn state(&mut self) -> DFResult<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Float64(Some(self.log_sum)),
            ScalarValue::Int64(Some(self.count)),
        ])
    }

    fn evaluate(&mut self) -> DFResult<ScalarValue> {
        Ok(ScalarValue::Float64(
            (self.count > 0).then(|| (self.log_sum / self.count as f64).exp()),
        ))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Float64Array, Int64Array, StringArray};

    fn make_acc(direction: Direction) -> ArgExtremumAccumulator {
        ArgExtremumAccumulator::try_new(direction, DataType::Utf8, DataType::Float64).unwrap()
    }

    #[test]
    fn max_min_by_cases() {
        // (label, direction, x, y, expected)
        type Case = (
            &'static str,
            Direction,
            Vec<Option<&'static str>>,
            Vec<Option<f64>>,
            Option<&'static str>,
        );
        let cases: Vec<Case> = vec![
            (
                "max_by_picks_x_at_max_y",
                Direction::Max,
                vec![Some("a"), Some("b"), Some("c")],
                vec![Some(1.0), Some(3.0), Some(2.0)],
                Some("b"),
            ),
            (
                "min_by_picks_x_at_min_y",
                Direction::Min,
                vec![Some("a"), Some("b"), Some("c")],
                vec![Some(1.0), Some(3.0), Some(2.0)],
                Some("a"),
            ),
            // The NULL y at index 1 should be skipped; max y is 2.0 -> x = "c".
            (
                "null_ys_are_skipped",
                Direction::Max,
                vec![Some("a"), Some("b"), Some("c")],
                vec![Some(1.0), None, Some(2.0)],
                Some("c"),
            ),
            // All NULL y -> nothing observed -> typed NULL of x's type.
            (
                "empty_group_returns_typed_null",
                Direction::Max,
                vec![None],
                vec![None],
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, direction, x, y, want) in cases {
            let mut acc = make_acc(direction);
            let x: ArrayRef = Arc::new(StringArray::from(x));
            let y: ArrayRef = Arc::new(Float64Array::from(y));
            acc.update_batch(&[x, y]).unwrap();
            let got = acc.evaluate().unwrap();
            let want = ScalarValue::Utf8(want.map(str::to_string));
            if got != want {
                failures.push(format!("{label}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn merge_batch_combines_partials() {
        // Simulate two partial accumulators producing partial states,
        // then merge their states into a final accumulator. Multi-phase
        // aggregation must produce the same answer as a single-phase walk.
        let mut p1 = make_acc(Direction::Max);
        p1.update_batch(&[
            Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            Arc::new(Float64Array::from(vec![1.0, 5.0])) as ArrayRef,
        ])
        .unwrap();
        let s1 = p1.state().unwrap();

        let mut p2 = make_acc(Direction::Max);
        p2.update_batch(&[
            Arc::new(StringArray::from(vec!["c", "d"])) as ArrayRef,
            Arc::new(Float64Array::from(vec![3.0, 4.0])) as ArrayRef,
        ])
        .unwrap();
        let s2 = p2.state().unwrap();

        // Build a single state-array pair from both partials.
        let merged_x: ArrayRef = Arc::new(StringArray::from(vec![
            s1[0].to_string(),
            s2[0].to_string(),
        ]));
        let merged_y: ArrayRef = Arc::new(Float64Array::from(vec![
            match &s1[1] {
                ScalarValue::Float64(Some(v)) => *v,
                _ => panic!("expected Float64 in state"),
            },
            match &s2[1] {
                ScalarValue::Float64(Some(v)) => *v,
                _ => panic!("expected Float64 in state"),
            },
        ]));

        let mut final_acc = make_acc(Direction::Max);
        final_acc.merge_batch(&[merged_x, merged_y]).unwrap();
        // Best y across both partials is 5.0 -> x = "b".
        assert_eq!(
            final_acc.evaluate().unwrap(),
            ScalarValue::Utf8(Some("b".to_string()))
        );
    }

    #[test]
    fn integer_value_type_works() {
        // Integer y is the common dbt case (max_by(name, last_seen_at)).
        let mut acc =
            ArgExtremumAccumulator::try_new(Direction::Max, DataType::Utf8, DataType::Int64)
                .unwrap();
        let x: ArrayRef = Arc::new(StringArray::from(vec!["alice", "bob", "carol"]));
        let y: ArrayRef = Arc::new(Int64Array::from(vec![100, 300, 200]));
        acc.update_batch(&[x, y]).unwrap();
        assert_eq!(
            acc.evaluate().unwrap(),
            ScalarValue::Utf8(Some("bob".to_string()))
        );
    }
}
