//! A naive timestamp column compared with a UTC timestamp, without a cast on
//! the column.
//!
//! Since DataFusion 56, `ts > TIMESTAMP '...' WITH TIME ZONE` on a naive `ts`
//! is coerced to `CAST(ts AS Timestamp(u, "+00:00")) > <zoned literal>`: the
//! naive value is read as wall-clock time in the zone, as Trino reads it in the
//! session zone. `unwrap_cast_in_comparison` keeps that cast, because for a
//! general zone the shift is not unit arithmetic. A column under a cast does
//! not prune files or row groups.
//!
//! When the zone is UTC the cast changes no stored value: a naive `t` read in
//! UTC is the instant `t`. [`UtcTimestampComparisonRule`] therefore drops the
//! zone from both sides, `CAST(ts AS Timestamp(u, None)) > <naive literal>`,
//! and DataFusion's own simplifier unwraps what is left (the cast itself when
//! the units match, a unit change otherwise). SQE's session zone is always
//! UTC, so every zoned literal a query writes takes this path.

use datafusion::arrow::datatypes::{DataType, TimeUnit};
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::expr::{Cast, TryCast};
use datafusion::logical_expr::logical_plan::{Filter, TableScan};
use datafusion::logical_expr::{BinaryExpr, Expr, ExprSchemable, LogicalPlan, Operator};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

/// Drops a UTC zone from both sides of a comparison between a cast naive
/// timestamp and a zoned literal. See the module docs.
#[derive(Debug, Default)]
pub struct UtcTimestampComparisonRule;

impl OptimizerRule for UtcTimestampComparisonRule {
    fn name(&self) -> &str {
        "sqe_utc_timestamp_comparison"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // A filter, and the filters pushed into a scan: the places a
        // comparison can prune. The inner type of a cast is read from the
        // node's input.
        match plan {
            LogicalPlan::Filter(filter) => {
                let schema = filter.input.schema().as_ref().clone();
                let rewritten = rewrite_expr(filter.predicate.clone(), &schema)?;
                if !rewritten.transformed {
                    return Ok(Transformed::no(LogicalPlan::Filter(filter)));
                }
                Ok(Transformed::yes(LogicalPlan::Filter(Filter::try_new(
                    rewritten.data,
                    filter.input,
                )?)))
            }
            LogicalPlan::TableScan(scan) => {
                let schema = DFSchema::try_from_qualified_schema(
                    scan.table_name.clone(),
                    &scan.source.schema(),
                )?;
                let mut changed = false;
                let mut filters = Vec::with_capacity(scan.filters.len());
                for f in &scan.filters {
                    let r = rewrite_expr(f.clone(), &schema)?;
                    changed |= r.transformed;
                    filters.push(r.data);
                }
                if !changed {
                    return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
                }
                Ok(Transformed::yes(LogicalPlan::TableScan(TableScan {
                    filters,
                    ..scan
                })))
            }
            other => Ok(Transformed::no(other)),
        }
    }
}

fn rewrite_expr(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    expr.transform_up(|e| rewrite_comparison(e, schema))
}

fn is_utc(tz: &str) -> bool {
    matches!(tz, "+00:00" | "UTC" | "Z")
}

fn rewrite_comparison(expr: Expr, schema: &DFSchema) -> Result<Transformed<Expr>> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = expr else {
        return Ok(Transformed::no(expr));
    };
    let comparison = matches!(
        op,
        Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq
            | Operator::IsDistinctFrom
            | Operator::IsNotDistinctFrom
    );
    if comparison {
        if let Some((l, r)) = naive_pair(&left, &right, schema) {
            return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(l),
                op,
                Box::new(r),
            ))));
        }
        if let Some((r, l)) = naive_pair(&right, &left, schema) {
            return Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(l),
                op,
                Box::new(r),
            ))));
        }
    }
    Ok(Transformed::no(Expr::BinaryExpr(BinaryExpr {
        left,
        op,
        right,
    })))
}

/// `(CAST(col AS Timestamp(u, None)), naive literal)` when `cast` is a cast of
/// a naive timestamp to `Timestamp(u, UTC)` and `literal` a timestamp literal
/// in the same zone and unit.
fn naive_pair(cast: &Expr, literal: &Expr, schema: &DFSchema) -> Option<(Expr, Expr)> {
    let (inner, target, try_cast) = match cast {
        Expr::Cast(Cast { expr, field }) => (expr, field.data_type(), false),
        Expr::TryCast(TryCast { expr, field }) => (expr, field.data_type(), true),
        _ => return None,
    };
    let DataType::Timestamp(unit, Some(tz)) = target else {
        return None;
    };
    if !is_utc(tz) {
        return None;
    }
    let Expr::Literal(value, metadata) = literal else {
        return None;
    };
    let naive_literal = naive(value, unit)?;
    // Only a naive source: a zoned one in another zone would shift when its
    // zone is dropped, and a string or a date is parsed by the cast.
    if !matches!(inner.get_type(schema).ok()?, DataType::Timestamp(_, None)) {
        return None;
    }
    let naive_target = DataType::Timestamp(*unit, None);
    let new_cast = if try_cast {
        Expr::TryCast(TryCast::new(inner.clone(), naive_target))
    } else {
        Expr::Cast(Cast::new(inner.clone(), naive_target))
    };
    Some((new_cast, Expr::Literal(naive_literal, metadata.clone())))
}

/// The literal with its zone dropped, when it is a UTC timestamp in `unit`.
fn naive(value: &ScalarValue, unit: &TimeUnit) -> Option<ScalarValue> {
    let (v, tz, u) = match value {
        ScalarValue::TimestampSecond(v, tz) => (*v, tz, TimeUnit::Second),
        ScalarValue::TimestampMillisecond(v, tz) => (*v, tz, TimeUnit::Millisecond),
        ScalarValue::TimestampMicrosecond(v, tz) => (*v, tz, TimeUnit::Microsecond),
        ScalarValue::TimestampNanosecond(v, tz) => (*v, tz, TimeUnit::Nanosecond),
        _ => return None,
    };
    if u != *unit || !tz.as_deref().is_some_and(is_utc) {
        return None;
    }
    Some(match u {
        TimeUnit::Second => ScalarValue::TimestampSecond(v, None),
        TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(v, None),
        TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(v, None),
        TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(v, None),
    })
}
