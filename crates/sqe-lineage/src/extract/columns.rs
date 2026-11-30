//! Column-level lineage extraction from a DataFusion LogicalPlan.
//!
//! See `docs/superpowers/specs/2026-05-08-openlineage-emitter-design.md` §5.
//!
//! Each node in the plan tree maps a `ColumnTrace`: for output column ordinal i,
//! the list of leaf-column dependencies. Tasks E4-E12 wire up per-node rules.

use crate::event::Transformation;
use datafusion::common::Column;
use datafusion::logical_expr::{
    Aggregate, Expr, Join, LogicalPlan, Projection, Sort, TableScan, Union, Unnest, Window,
};
use std::collections::HashSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnDep {
    pub catalog: String,
    pub schema: String,
    pub table: String,
    pub field: String,
    pub transformation: Transformation,
}

/// `Trace[i]` is the list of leaf-column dependencies of the i-th output
/// column of a plan node.
pub type ColumnTrace = Vec<Vec<ColumnDep>>;

// ---------------------------------------------------------------------------
// Transformation factories
//
// OL TransformationType taxonomy (spec §5.2 + §5.3):
//   DIRECT   - data flows through the column (IDENTITY, TRANSFORMATION, AGGREGATION,
//              WINDOW, MERGE_INSERT, MERGE_UPDATE, MASKED)
//   INDIRECT - used in filter/join/group-by/sort but doesn't produce data values
//              (FILTER, JOIN, GROUP_BY, SORT, WINDOW, CONDITIONAL)
// ---------------------------------------------------------------------------

pub fn direct_identity() -> Transformation {
    make("DIRECT", "IDENTITY", false)
}
pub fn direct_transformation() -> Transformation {
    make("DIRECT", "TRANSFORMATION", false)
}
pub fn direct_aggregation() -> Transformation {
    make("DIRECT", "AGGREGATION", false)
}
pub fn direct_window() -> Transformation {
    make("DIRECT", "WINDOW", false)
}
pub fn indirect_filter() -> Transformation {
    make("INDIRECT", "FILTER", false)
}
pub fn indirect_join() -> Transformation {
    make("INDIRECT", "JOIN", false)
}
pub fn indirect_groupby() -> Transformation {
    make("INDIRECT", "GROUP_BY", false)
}
pub fn indirect_sort() -> Transformation {
    make("INDIRECT", "SORT", false)
}
pub fn indirect_window() -> Transformation {
    make("INDIRECT", "WINDOW", false)
}
pub fn masked() -> Transformation {
    make("DIRECT", "MASKED", true)
}

fn make(kind: &str, subtype: &str, masking: bool) -> Transformation {
    Transformation {
        kind: kind.into(),
        subtype: subtype.into(),
        description: String::new(),
        masking,
    }
}

// ---------------------------------------------------------------------------
// Per-node trace rules. `trace_plan` walks the plan bottom-up and dispatches
// by node kind. Unknown nodes return an empty trace (conservative for v1).
// ---------------------------------------------------------------------------

/// Parse a (possibly quoted) qualified table name into (catalog, schema, table).
///
/// A part the name does not spell is left EMPTY: the tracer has no session
/// scope, so `s.t` traces as `("", "s", "t")` and `t` as `("", "", "t")`.
/// [`resolve_scope`] fills them from the statement's scope afterwards, the way
/// `extract::datasets::parse_table_ref` does for the dataset list.
pub(crate) fn parse_table_ref(name: &str) -> (String, String, String) {
    let parts: Vec<String> = name
        .split('.')
        .map(|s| s.trim_matches('"').to_string())
        .collect();
    match parts.len() {
        3 => (parts[0].clone(), parts[1].clone(), parts[2].clone()),
        2 => (String::new(), parts[0].clone(), parts[1].clone()),
        1 => (String::new(), String::new(), parts[0].clone()),
        _ => (String::new(), String::new(), name.to_string()),
    }
}

/// Fill every dependency's empty catalog / schema (a part its scan's table
/// name did not spell) from the statement's session scope.
pub fn resolve_scope(trace: &mut ColumnTrace, scope: &crate::observer::LineageScope) {
    for dep in trace.iter_mut().flat_map(|deps| deps.iter_mut()) {
        if dep.catalog.is_empty() {
            dep.catalog = scope.catalog.clone();
        }
        if dep.schema.is_empty() {
            dep.schema = scope.schema.clone();
        }
    }
}

/// TableScan column trace rule (E4): each scan column emits one
/// `ColumnDep` with `direct_identity()`. Terminal node, no recursion.
///
/// The trace follows the scan's OUTPUT columns (`projected_schema`), not the
/// provider's full schema: an optimized plan carries a pushed-down
/// projection, and a view's body is optimized before it is inlined, so
/// tracing the full schema shifts every column above the first one dropped.
fn trace_table_scan(ts: &TableScan) -> ColumnTrace {
    let (catalog, schema, table) = parse_table_ref(&ts.table_name.to_string());
    ts.projected_schema
        .fields()
        .iter()
        .map(|f| {
            vec![ColumnDep {
                catalog: catalog.clone(),
                schema: schema.clone(),
                table: table.clone(),
                field: f.name().clone(),
                transformation: direct_identity(),
            }]
        })
        .collect()
}

/// Strip an outer `Expr::Alias` to inspect the underlying expression shape.
fn unwrap_alias(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(a) => unwrap_alias(&a.expr),
        other => other,
    }
}

/// Look up the index of a `Column` ref inside an input plan's schema.
fn column_index(plan: &LogicalPlan, col: &Column) -> Option<usize> {
    plan.schema().maybe_index_of_column(col)
}

/// Whether a dep says which rows reach an output (`INDIRECT`) rather than
/// what flows into its value.
fn is_indirect(dep: &ColumnDep) -> bool {
    dep.transformation.kind == "INDIRECT"
}

/// A child's deps seen through a new step: each `DIRECT` dep takes
/// `transformation`, each `INDIRECT` dep stays as it is. A join or group key
/// that decided which rows an input column carried still only decided rows
/// once that column is summed or computed on; re-tagging it would make the
/// key a `DIRECT` input of the value.
fn retag(deps: &[ColumnDep], transformation: &Transformation, out: &mut Vec<ColumnDep>) {
    for dep in deps {
        let mut dep = dep.clone();
        if !is_indirect(&dep) {
            dep.transformation = transformation.clone();
        }
        if !out.contains(&dep) {
            out.push(dep);
        }
    }
}

/// Collect all column-ref deps for an expression by mapping each `&Column`
/// referenced in the expression through the child trace.
fn deps_for_refs(
    refs: &HashSet<&Column>,
    input: &LogicalPlan,
    child_trace: &ColumnTrace,
    transformation: &Transformation,
) -> Vec<ColumnDep> {
    let mut out = Vec::new();
    for c in refs {
        let Some(idx) = column_index(input, c) else {
            continue;
        };
        let Some(child_deps) = child_trace.get(idx) else {
            continue;
        };
        retag(child_deps, transformation, &mut out);
    }
    out
}

/// Projection column trace rule (E5).
///
/// Bare column refs (`Expr::Column` after stripping aliases) preserve the
/// upstream transformation (typically IDENTITY). Any other shape is treated
/// as a real computation and gets `direct_transformation()`.
fn trace_projection(p: &Projection, child_trace: ColumnTrace) -> ColumnTrace {
    p.expr
        .iter()
        .map(|e| {
            let bare = unwrap_alias(e);
            if let Expr::Column(c) = bare {
                // Pure passthrough: copy the child trace at the column's index
                if let Some(idx) = column_index(p.input.as_ref(), c) {
                    if let Some(deps) = child_trace.get(idx) {
                        return deps.clone();
                    }
                }
                Vec::new()
            } else {
                let refs = e.column_refs();
                deps_for_refs(
                    &refs,
                    p.input.as_ref(),
                    &child_trace,
                    &direct_transformation(),
                )
            }
        })
        .collect()
}

/// Append the deps of `expr`'s column refs (mapped through the input plan)
/// to every output column in `child_trace`, tagged with `transformation`.
fn attach_indirect(
    child_trace: &mut ColumnTrace,
    input: &LogicalPlan,
    expr: &Expr,
    transformation: Transformation,
) {
    let refs = expr.column_refs();
    let extras = deps_for_refs(&refs, input, child_trace, &transformation);
    if extras.is_empty() {
        return;
    }
    for out in child_trace.iter_mut() {
        out.extend(extras.iter().cloned());
    }
}

/// Aggregate column trace rule (E7).
///
/// Output schema is `group_expr` columns followed by `aggr_expr` columns.
/// - Group-by column: bare ref preserves IDENTITY; computed expr -> TRANSFORMATION.
/// - Aggregate column: AGGREGATION on its argument columns plus INDIRECT/GROUP_BY
///   for every group-by column referenced.
fn trace_aggregate(a: &Aggregate, child_trace: ColumnTrace) -> ColumnTrace {
    let input = a.input.as_ref();

    // 1. Trace each group-by column.
    let group_traces: Vec<Vec<ColumnDep>> = a
        .group_expr
        .iter()
        .map(|e| {
            let bare = unwrap_alias(e);
            if let Expr::Column(c) = bare {
                if let Some(idx) = column_index(input, c) {
                    if let Some(deps) = child_trace.get(idx) {
                        return deps.clone();
                    }
                }
                Vec::new()
            } else {
                let refs = e.column_refs();
                deps_for_refs(&refs, input, &child_trace, &direct_transformation())
            }
        })
        .collect();

    // 2. Build the INDIRECT/GROUP_BY deps to attach to every aggregated column.
    let mut group_indirect: Vec<ColumnDep> = Vec::new();
    for e in &a.group_expr {
        let refs = e.column_refs();
        group_indirect.extend(deps_for_refs(
            &refs,
            input,
            &child_trace,
            &indirect_groupby(),
        ));
    }

    // 3. Trace each aggregate column: AGGREGATION on argument columns + GROUP_BY indirect.
    let agg_traces: Vec<Vec<ColumnDep>> = a
        .aggr_expr
        .iter()
        .map(|e| {
            let refs = e.column_refs();
            let mut deps = deps_for_refs(&refs, input, &child_trace, &direct_aggregation());
            deps.extend(group_indirect.iter().cloned());
            deps
        })
        .collect();

    let mut out: ColumnTrace = group_traces;
    out.extend(agg_traces);
    out
}

/// Join column trace rule (E8).
///
/// Output schema is left's columns followed by right's. Each output passes
/// through its source side's lineage. Every column referenced by the join
/// predicate (`on` pairs and optional `filter`) adds an INDIRECT/JOIN dep
/// to all output columns.
fn trace_join(j: &Join) -> ColumnTrace {
    let left_trace = trace_plan(j.left.as_ref());
    let right_trace = trace_plan(j.right.as_ref());

    let mut out: ColumnTrace = left_trace.clone();
    out.extend(right_trace.clone());

    // Collect deps from every column referenced in the join predicate (both
    // left and right sides), classified by which child plan owns the column.
    let mut indirect: Vec<ColumnDep> = Vec::new();
    let join_t = indirect_join();

    let mut add_from_expr = |e: &Expr| {
        let refs = e.column_refs();
        for c in &refs {
            if let Some(idx) = column_index(j.left.as_ref(), c) {
                if let Some(deps) = left_trace.get(idx) {
                    retag(deps, &join_t, &mut indirect);
                }
            } else if let Some(idx) = column_index(j.right.as_ref(), c) {
                if let Some(deps) = right_trace.get(idx) {
                    retag(deps, &join_t, &mut indirect);
                }
            }
        }
    };

    for (l, r) in &j.on {
        add_from_expr(l);
        add_from_expr(r);
    }
    if let Some(f) = &j.filter {
        add_from_expr(f);
    }

    if !indirect.is_empty() {
        for col_trace in out.iter_mut() {
            col_trace.extend(indirect.iter().cloned());
        }
    }

    out
}

/// Union column trace rule (E9).
///
/// Output column i merges deps from each input child's column at position i.
fn trace_union(u: &Union) -> ColumnTrace {
    let child_traces: Vec<ColumnTrace> = u.inputs.iter().map(|child| trace_plan(child)).collect();
    let width = child_traces.iter().map(|t| t.len()).max().unwrap_or(0);

    (0..width)
        .map(|i| {
            let mut merged: Vec<ColumnDep> = Vec::new();
            for ct in &child_traces {
                if let Some(deps) = ct.get(i) {
                    merged.extend(deps.iter().cloned());
                }
            }
            merged
        })
        .collect()
}

/// Sort column trace rule (E9): passthrough on outputs; every column
/// referenced by a sort key adds an INDIRECT/SORT dep to all outputs.
fn trace_sort(s: &Sort, mut child_trace: ColumnTrace) -> ColumnTrace {
    for sort_expr in &s.expr {
        attach_indirect(
            &mut child_trace,
            s.input.as_ref(),
            &sort_expr.expr,
            indirect_sort(),
        );
    }
    child_trace
}

/// Window column trace rule (E10).
///
/// Output schema = input columns followed by window_expr columns. Each window
/// output column gets DIRECT/WINDOW deps on its `args` columns and
/// INDIRECT/WINDOW deps on partition_by + order_by columns. The same
/// INDIRECT/WINDOW deps are also attached to every input column (consistent
/// with Filter/Sort/Join rules: indirect deps reach all outputs).
fn trace_window(w: &Window, mut child_trace: ColumnTrace) -> ColumnTrace {
    let input = w.input.as_ref();

    // Collect INDIRECT/WINDOW deps from every window expr's partition_by/order_by.
    // Window expressions are typically aliased (`<fn>(...) OVER (...) AS name`),
    // so strip the outer alias before matching the window-function shape.
    let mut indirect_deps: Vec<ColumnDep> = Vec::new();
    let indirect_t = indirect_window();
    for expr in &w.window_expr {
        if let Expr::WindowFunction(boxed) = unwrap_alias(expr) {
            let params = &boxed.params;
            for pb in &params.partition_by {
                let refs = pb.column_refs();
                indirect_deps.extend(deps_for_refs(&refs, input, &child_trace, &indirect_t));
            }
            for ob in &params.order_by {
                let refs = ob.expr.column_refs();
                indirect_deps.extend(deps_for_refs(&refs, input, &child_trace, &indirect_t));
            }
        }
    }

    // For each window expression, build its own output trace: DIRECT/WINDOW on
    // arg columns + the same INDIRECT/WINDOW deps from partition_by/order_by.
    // Compute these BEFORE mutating `child_trace` so the DIRECT/WINDOW deps don't
    // pick up the INDIRECT/WINDOW entries we are about to append.
    let mut win_traces: ColumnTrace = Vec::with_capacity(w.window_expr.len());
    let direct_t = direct_window();
    for expr in &w.window_expr {
        let mut deps: Vec<ColumnDep> = Vec::new();
        if let Expr::WindowFunction(boxed) = unwrap_alias(expr) {
            for arg in &boxed.params.args {
                let refs = arg.column_refs();
                deps.extend(deps_for_refs(&refs, input, &child_trace, &direct_t));
            }
        }
        deps.extend(indirect_deps.iter().cloned());
        win_traces.push(deps);
    }

    // Attach INDIRECT/WINDOW deps to every existing (input) output column.
    if !indirect_deps.is_empty() {
        for col_trace in child_trace.iter_mut() {
            col_trace.extend(indirect_deps.iter().cloned());
        }
    }

    let mut out: ColumnTrace = child_trace;
    out.extend(win_traces);
    out
}

/// Unnest column trace rule.
///
/// Output column i comes from input column `dependency_indices[i]`. A
/// column the node unnests (a list or struct column) yields elements or
/// fields of the input value: its `DIRECT` deps become TRANSFORMATION. Every
/// other column is repeated per element and passes through unchanged.
fn trace_unnest(u: &Unnest, child_trace: ColumnTrace) -> ColumnTrace {
    let unnested: HashSet<usize> = u
        .list_type_columns
        .iter()
        .map(|(idx, _)| *idx)
        .chain(u.struct_type_columns.iter().copied())
        .collect();
    let transformed = direct_transformation();
    u.dependency_indices
        .iter()
        .map(|&idx| {
            let Some(deps) = child_trace.get(idx) else {
                return Vec::new();
            };
            if unnested.contains(&idx) {
                let mut out = Vec::new();
                retag(deps, &transformed, &mut out);
                out
            } else {
                deps.clone()
            }
        })
        .collect()
}

/// Extension column trace rule (E11).
///
/// Generic passthrough: walk into the (single) child plan and forward its
/// trace unchanged. Most SQE policy-mask extensions wrap a Projection that
/// already encodes the mask shape, so the surrounding Extension behaves like
/// a no-op for column lineage. Multi-input extensions return an empty trace.
///
// v1: passthrough; SQE policy-mask annotation in v2 (spec §5.2 row "Extension")
// TODO(spec §5.2): when a SQE policy-mask extension wraps a Projection that
// replaces a Column ref with a non-Column expression, mark those output deps
// with `masked()`. Deferred until we have a concrete policy node to dispatch
// on without coupling `sqe-lineage` to `sqe-policy`.
fn trace_extension(e: &datafusion::logical_expr::Extension) -> ColumnTrace {
    let inputs = e.node.inputs();
    if inputs.len() == 1 {
        return trace_plan(inputs[0]);
    }
    record_untraced(format!("Extension({})", e.node.name()));
    no_deps(e.node.schema().fields().len())
}

thread_local! {
    /// Node kinds the current `trace_plan_reporting` walk gave up on. A
    /// thread-local rather than a parameter threaded through every rule: the
    /// walk is synchronous and single-threaded, and the rules call each other
    /// through `trace_plan` in a dozen places. `None` outside a reporting walk
    /// (plain `trace_plan` callers, tests) so recording is a no-op there.
    static UNTRACED: std::cell::RefCell<Option<Vec<String>>> = const { std::cell::RefCell::new(None) };
}

fn record_untraced(kind: String) {
    UNTRACED.with(|u| {
        if let Some(list) = u.borrow_mut().as_mut() {
            if !list.contains(&kind) {
                list.push(kind);
            }
        }
    });
}

/// The variant name of a plan node this extractor has no rule for.
fn untraced_kind(plan: &LogicalPlan) -> String {
    use LogicalPlan::*;
    match plan {
        RecursiveQuery(_) => "RecursiveQuery",
        Values(_) => "Values",
        EmptyRelation(_) => "EmptyRelation",
        Subquery(_) => "Subquery",
        Repartition(_) => "Repartition",
        Statement(_) => "Statement",
        Explain(_) => "Explain",
        Analyze(_) => "Analyze",
        Dml(_) => "Dml",
        Ddl(_) => "Ddl",
        Copy(_) => "Copy",
        Show(_) => "Show",
        other => return format!("{}", other.display()),
    }
    .to_string()
}

/// [`trace_plan`] plus the list of node kinds it could not trace (architecture
/// review 610). An output column that depends on such a node is absent from
/// the trace rather than wrong; the caller turns a non-empty list into the
/// `sqe_lineageQuality` run facet so a consumer can tell the two apart.
pub fn trace_plan_reporting(plan: &LogicalPlan) -> (ColumnTrace, Vec<String>) {
    UNTRACED.with(|u| *u.borrow_mut() = Some(Vec::new()));
    let trace = trace_plan(plan);
    let untraced = UNTRACED.with(|u| u.borrow_mut().take().unwrap_or_default());
    (trace, untraced)
}

/// Walk a `LogicalPlan` bottom-up and emit per-output-column lineage
/// (`ColumnTrace[i]` lists leaf-column deps for output column i).
pub fn trace_plan(plan: &LogicalPlan) -> ColumnTrace {
    match plan {
        LogicalPlan::TableScan(ts) => trace_table_scan(ts),
        LogicalPlan::Projection(p) => {
            let child = trace_plan(p.input.as_ref());
            trace_projection(p, child)
        }
        LogicalPlan::Filter(f) => {
            let mut t = trace_plan(f.input.as_ref());
            attach_indirect(&mut t, f.input.as_ref(), &f.predicate, indirect_filter());
            t
        }
        LogicalPlan::Aggregate(a) => {
            let child = trace_plan(a.input.as_ref());
            trace_aggregate(a, child)
        }
        LogicalPlan::Join(j) => trace_join(j),
        LogicalPlan::Union(u) => trace_union(u),
        LogicalPlan::Sort(s) => {
            let child = trace_plan(s.input.as_ref());
            trace_sort(s, child)
        }
        LogicalPlan::Limit(l) => trace_plan(l.input.as_ref()),
        LogicalPlan::Distinct(d) => trace_plan(d.input().as_ref()),
        LogicalPlan::SubqueryAlias(s) => trace_plan(s.input.as_ref()),
        LogicalPlan::Window(w) => {
            let child = trace_plan(w.input.as_ref());
            trace_window(w, child)
        }
        LogicalPlan::Unnest(u) => {
            let child = trace_plan(u.input.as_ref());
            trace_unnest(u, child)
        }
        LogicalPlan::Extension(e) => trace_extension(e),
        // No rule for this node kind: no deps, and the kind is recorded
        // for the `sqe_lineageQuality` facet (review 610) so the consumer
        // sees "untraced", not "no source".
        other => {
            record_untraced(untraced_kind(other));
            no_deps(other.schema().fields().len())
        }
    }
}

/// A trace of `width` columns with no deps. An untraced node keeps its
/// width: a join or union lines its children's traces up by position, so a
/// shorter one would hand its columns' places to the next child's.
fn no_deps(width: usize) -> ColumnTrace {
    vec![Vec::new(); width]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn factories_produce_expected_taxonomy() {
        let t = direct_identity();
        assert_eq!(t.kind, "DIRECT");
        assert_eq!(t.subtype, "IDENTITY");
        assert!(!t.masking);

        let m = masked();
        assert_eq!(m.kind, "DIRECT");
        assert_eq!(m.subtype, "MASKED");
        assert!(m.masking);

        let f = indirect_filter();
        assert_eq!(f.kind, "INDIRECT");
        assert_eq!(f.subtype, "FILTER");
    }
}
