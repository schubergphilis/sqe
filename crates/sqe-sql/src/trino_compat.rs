//! Trino-compat AST rewrites that don't fit cleanly into a UDF.
//!
//! These rewrites operate on the parsed sqlparser AST before SQL is
//! handed to DataFusion. Each rewrite is a small, well-scoped fix for a
//! Trino syntax that DataFusion does not natively recognize.
//!
//! Currently:
//!
//! - `CAST(v AS JSON)` -> `to_json(v)`. Trino's JSON cast serializes a
//!   value to a JSON-formatted string; SQE already has a `to_json(v)` UDF
//!   that does exactly that. DataFusion's SQL planner does not recognize
//!   `JSON` as a target type for CAST, so without this rewrite users get
//!   `Error: Unsupported SQL type JSON` at planning time. A cast of a
//!   JSON-returning function (`json_parse`, `json_extract`, ...) is dropped
//!   instead, since `to_json` would re-encode its text as a JSON string.
//!
//! - `SELECT * FROM "ns.t$snapshots"` -> `SELECT * FROM table_snapshots('ns', 't')`.
//!   Trino exposes Iceberg metadata tables as virtual tables with a `$`
//!   suffix on the table name (`$snapshots`, `$manifests`, `$history`,
//!   `$partitions`, `$files`, `$refs`). SQE already exposes the same data
//!   through TVF calls registered in `sqe-catalog::iceberg_metadata_tvf`;
//!   this rewriter translates the Trino-spelled FROM clause to the TVF
//!   call so `dbt-trino` macros that hard-code `$snapshots` work without
//!   modification.
//!
//! `CAST(json_col AS T)` (the inverse direction) is intentionally NOT
//! rewritten here. SQE represents JSON columns as `Utf8`, and DataFusion's
//! built-in `Utf8 -> T` coercion already parses numeric / boolean strings
//! into the target type. Users who need typed JSONPath extraction should
//! call `json_get_int(col, '$')`, `json_get_str(col, '$')`, etc. directly.
//!
//! The rewrite preserves the SQL string when no rewrite-eligible pattern
//! is present, so the cost is one parse + one serialize for every query
//! that hits a rewriter. Errors during parse fall through silently (the
//! rewriter returns the original SQL); DataFusion will surface the same
//! parse error itself.

use std::ops::ControlFlow;

use sqlparser::ast::{
    AccessExpr, BinaryOperator, CastKind, DataType as SqlDataType, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArgumentClause, FunctionArgumentList, FunctionArguments, Ident,
    LimitClause, ObjectName, OrderByKind, Query, Select, SelectItem, SetExpr, Statement, Subscript,
    TableAlias, TableFactor, TableFunctionArgs, Value, Visit, VisitMut, Visitor, VisitorMut,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

/// Maximum nesting depth permitted in any expression tree of attacker-supplied
/// SQL. sqlparser's infix-parse loop builds a depth-N left-leaning tree for a
/// flat chain like `a OR a OR ... OR a` WITHOUT consuming its recursion counter
/// (default 50), so a few thousand terms produce a tree deep enough that the
/// derived recursive `VisitMut` walk overflows the coordinator's stack — an
/// uncatchable OS-level abort that kills every concurrent query. 256 is far
/// above any genuine query and far below the ~16k-32k overflow threshold.
const MAX_EXPRESSION_DEPTH: usize = 256;

/// Visitor that tracks the live expression-nesting depth and bails the instant
/// it exceeds [`MAX_EXPRESSION_DEPTH`]. Because `pre_visit_expr` runs top-down
/// BEFORE the visitor descends into an expression's children, returning
/// `Break` here stops the recursive walk before it can go any deeper than the
/// cap — so this guard itself never recurses past the limit (plus the
/// parser-bounded query-nesting overhead), and detects the deep tree without
/// triggering the very overflow it prevents.
#[derive(Default)]
struct DepthGuard {
    current: usize,
    max_seen: usize,
}

impl Visitor for DepthGuard {
    type Break = ();

    fn pre_visit_expr(&mut self, _expr: &Expr) -> ControlFlow<Self::Break> {
        self.current += 1;
        if self.current > self.max_seen {
            self.max_seen = self.current;
        }
        if self.current > MAX_EXPRESSION_DEPTH {
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, _expr: &Expr) -> ControlFlow<Self::Break> {
        self.current = self.current.saturating_sub(1);
        ControlFlow::Continue(())
    }
}

/// Reject SQL whose expression trees are nested deeper than
/// [`MAX_EXPRESSION_DEPTH`]. Run this BEFORE any recursive visitor (the
/// Trino-compat rewrite, and later DataFusion's analyzer) walks the AST, so a
/// crafted deep-chain query is turned into a clean error instead of a
/// stack-overflow process abort. Returns `Err` with a short message on
/// rejection.
pub fn check_expression_depth(statements: &[Statement]) -> Result<(), String> {
    let mut guard = DepthGuard::default();
    // sqlparser implements `Visit` for `Statement` (derived) but not for a
    // bare slice, so drive each statement individually. `guard.current` is
    // reset to a clean baseline between statements by the post-visit
    // decrements, so per-statement state does not leak.
    for stmt in statements {
        if let ControlFlow::Break(()) = stmt.visit(&mut guard) {
            return Err(format!(
                "expression nesting exceeds the maximum depth of {MAX_EXPRESSION_DEPTH}"
            ));
        }
    }
    Ok(())
}

/// Iceberg metadata-table suffixes Trino exposes via the `$<kind>` syntax
/// on a table name. Each maps to an SQE TVF registered in
/// `sqe-catalog::iceberg_metadata_tvf`. Listed lowercase; the rewriter
/// matches case-insensitively.
const METADATA_SUFFIXES: &[(&str, &str)] = &[
    ("snapshots", "table_snapshots"),
    ("manifests", "table_manifests"),
    ("history", "table_history"),
    ("partitions", "table_partitions"),
    ("files", "table_files"),
    ("refs", "table_refs"),
];

/// Unity Catalog's `information_schema` tag views and the table function that
/// answers them (`sqe_catalog::tag_views::TAG_VIEW_FUNCTION`). DataFusion
/// answers every `information_schema.*` name itself, so the views are
/// rewritten into the function call; see
/// [`rewrite_information_schema_tag_view`].
const TAG_VIEWS: &[&str] = &["catalog_tags", "schema_tags", "table_tags", "column_tags"];
const TAG_VIEW_FUNCTION: &str = "sqe_information_schema_tags";

/// Rewrite Trino-compat AST patterns in `sql` that DataFusion does not
/// natively recognize. Returns the rewritten SQL as a new string. If the
/// input does not parse, returns the original string unchanged so the
/// downstream planner produces its own error message.
pub fn rewrite_trino_compat(sql: &str) -> String {
    let dialect = GenericDialect {};
    let mut statements = match Parser::parse_sql(&dialect, sql) {
        Ok(s) => s,
        Err(_) => return sql.to_string(),
    };
    if !apply_trino_compat(&mut statements, sql) {
        // Parsed cleanly but no rewrite fired. Avoid the round-trip
        // through Display: some SQL constructs do not round-trip exactly,
        // so leaving the original string alone preserves user formatting.
        return sql.to_string();
    }
    // Re-serialize each statement and join with `; `. sqlparser's Display
    // impl emits semicolon-separated statements without a trailing
    // semicolon, matching what `ctx.sql()` accepts.
    statements
        .iter()
        .map(Statement::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

/// AST-level entry point of [`rewrite_trino_compat`]: rewrite `statements`
/// in place and return whether anything changed. `source` is the SQL the
/// statements were parsed from; it only feeds the substring fast path that
/// skips the AST walk when no rewriter trigger word is present. Used by the
/// SQL front door so the statement is parsed once.
pub fn apply_trino_compat(statements: &mut Vec<Statement>, source: &str) -> bool {
    let sql = source;
    // Cheap fast path: if the lowercased text contains none of the
    // rewriter triggers, no rewriter can fire. Skip the AST walk and the
    // re-serialization, which together cost more than the substring check
    // on the typical SQL string. Trigger words for each rewriter:
    //   `as json`              -> rewrite_cast_as_json
    //   `$`                    -> rewrite_metadata_dollar_table
    let lower = sql.to_ascii_lowercase();
    let has_json_cast = lower.contains("as json");
    let has_dollar = lower.contains('$');
    // `current_schema` (bare keyword) -> rewrite_bare_current_schema. sqlparser
    // parses bare `current_schema` as a column identifier, so we rewrite it to
    // the `current_schema()` call form the session UDF answers.
    let has_current_schema = lower.contains("current_schema");
    // `current_catalog` (bare keyword) -> rewrite_bare_current_catalog. Under
    // the Generic dialect sqlparser treats bare `current_catalog` as a
    // reserved no-arg function, but under the DuckDB dialect (which the
    // coordinator's session context sets, see session_context.rs) it parses as
    // a plain column identifier, reaching the planner as "No field named
    // current_catalog". Rewrite it to the call form for the same reason as
    // `current_schema` above.
    let has_current_catalog = lower.contains("current_catalog");
    // `current_user` (bare keyword) -> rewrite_bare_current_user. The Trino
    // JDBC driver's `getUserName()` runs `SELECT current_user`.
    let has_current_user = lower.contains("current_user");
    // `as uuid` / `as ipaddress` -> rewrite_cast_custom_to_varchar. Trino's
    // UUID and IPADDRESS types have no DataFusion equivalent (CAST -> a
    // NOT_SUPPORTED error); both are string-representable, so on the read path
    // we rewrite the cast to VARCHAR.
    let has_custom_cast = lower.contains("as uuid") || lower.contains("as ipaddress");
    // `json '...'` / `uuid '...'` -> rewrite_utf8_typed_string: Trino typed-string
    // literals DataFusion rejects; rewritten to a plain string / json_parse
    // call (SQE stores both JSON and UUID as Utf8). See #326 for UUID.
    // `decimal '...'` (also numeric / dec, with or without a precision) ->
    // rewrite_decimal_typed_string: typed from the literal's digits.
    let has_utf8_literal = lower.contains("json '")
        || lower.contains("uuid '")
        || ["decimal '", "numeric '", "dec '"]
            .iter()
            .any(|t| lower.contains(t))
        || (["decimal(", "numeric(", "dec("]
            .iter()
            .any(|t| lower.contains(t))
            && lower.contains(") '"));
    // `row(` -> the `CAST(ROW(...) AS ROW(...))` named-row cast, which becomes
    // `named_struct(...)`. A bare ROW(...) is DataFusion's own row(). A false
    // positive (e.g. a column literally named `arrow`) is harmless: it only
    // forces the AST walk, which rewrites nothing it should not.
    let has_row = lower.contains("row(");
    // `fetch` -> rewrite_fetch_clause: `FETCH FIRST n ROW[S] ONLY` becomes
    // `LIMIT n`, and `... WITH TIES` becomes a `RANK() <= n` subquery, because
    // DataFusion rejects any `query.fetch` (it plans only LIMIT). See #319.
    let has_fetch = lower.contains("fetch");
    // `as varbinary` / `as binary` -> rewrite_cast_binary_to_bytea: Trino's
    // VARBINARY has no DataFusion CAST target (the planner errors "Unsupported
    // SQL type VARBINARY"). DataFusion accepts BYTEA, which lowers to Arrow
    // Binary and serializes over the Trino wire as a base64 `varbinary` value,
    // byte-identical to Trino. See #339.
    let has_binary_cast = lower.contains("as varbinary") || lower.contains("as binary");
    // `within group` -> rewrite_listagg_within_group: Trino's
    // `listagg(x, sep) WITHIN GROUP (ORDER BY ...)` reaches DataFusion, which
    // rejects WITHIN GROUP for string aggregates. Rewritten to
    // `string_agg(x, sep ORDER BY ...)`, which produces identical output. Only
    // `listagg` is touched; percentile_cont/percentile_disc keep WITHIN GROUP.
    // See #340.
    let has_within_group = lower.contains("within group");
    // `max(` / `min(` -> rewrite_max_min_n: Trino's `max(x, n)` / `min(x, n)`
    // (the n largest / smallest values as an array) are separate UDAFs named
    // `max_n` / `min_n`, so DataFusion's one-argument max/min keep their
    // planner rules. A query without either call skips the walk.
    let has_max_min = lower.contains("max(") || lower.contains("min(");
    // `try(` -> rewrite_try_function: Trino's error-suppression wrapper is
    // lowered to TRY_CAST / NULLIF-guarded division. `try_cast(` does not
    // contain `try(`, so the control that already works skips the walk. See
    // #347.
    let has_try = lower.contains("try(") || lower.contains("try (");
    // `ordinality` -> rewrite_unnest_with_ordinality: the uncorrelated
    // `UNNEST(..) WITH ORDINALITY AS t(x, n)` becomes a row_number() derived
    // table. See #341.
    let has_ordinality = lower.contains("ordinality");
    // `u&'` -> rewrite_unicode_string_literal: Trino's serialization of any
    // literal holding a non-ASCII character, which DataFusion's planner
    // rejects as a Value variant it does not know.
    let has_unicode_literal = lower.contains("u&'");
    // `(select` -> rewrite_correlated_scalar_subquery_to_max: Trino's
    // non-aggregated correlated scalar subquery, which DataFusion refuses at
    // plan time and Athena views use as a lookup in the select list.
    let has_scalar_subquery = lower.contains("(select");
    // `1e0` -> rewrite_exponent_literal_to_double: a digit, `e`, then a digit
    // or sign. An identifier such as `t1e2` only forces the walk.
    let has_exponent = lower.as_bytes().windows(3).any(|w| {
        (w[0].is_ascii_digit() || w[0] == b'.')
            && w[1] == b'e'
            && (w[2].is_ascii_digit() || w[2] == b'+' || w[2] == b'-')
    });
    // `].` / `).` -> rewrite_dot_after_subscript: `l[1].b` and `(s).a`,
    // which DataFusion cannot plan.
    let has_late_dot = lower.contains("].") || lower.contains(").");
    // `explode` -> rewrite_spark_explode: Spark's `explode(a)` and
    // `posexplode(a)` select-list generators become `unnest`. See #877.
    let has_explode = lower.contains("explode");
    // `timestamp` -> rewrite_timestamp_precision: the typed literal and the
    // cast target take Trino's precision (see that function).
    let has_timestamp = lower.contains("timestamp");
    // `_tags` -> rewrite_information_schema_tag_view:
    // `information_schema.column_tags` and its siblings.
    let has_tag_view = lower.contains("_tags");
    if !has_json_cast
        && !has_tag_view
        && !has_timestamp
        && !has_explode
        && !has_late_dot
        && !has_exponent
        && !has_unicode_literal
        && !has_scalar_subquery
        && !has_dollar
        && !has_current_schema
        && !has_current_catalog
        && !has_current_user
        && !has_custom_cast
        && !has_utf8_literal
        && !has_row
        && !has_fetch
        && !has_binary_cast
        && !has_within_group
        && !has_max_min
        && !has_try
        && !has_ordinality
    {
        return false;
    }

    // Guard against a wire-crafted deep expression tree BEFORE the recursive
    // VisitMut walk below: a flat `a OR a OR ... OR a` chain parses into a
    // depth-N tree that overflows the stack inside `statements.visit(...)`.
    // The guard rides the (non-recursive-past-the-cap) visitor and bails
    // before the dangerous depth is reached. On rejection we skip the rewrite
    // and return the SQL untouched so the engine surfaces a normal error
    // rather than aborting the process; `parse_and_classify` rejects the same
    // input up front with a clean parse error.
    if check_expression_depth(statements).is_err() {
        return false;
    }

    let mut visitor = TrinoCompatVisitor::default();
    // Fully-qualified: `Visit` and `VisitMut` both expose a `visit` method, and
    // with both traits in scope (DepthGuard needs `Visit`) a bare
    // `statements.visit(..)` resolves to the `&self` `Visit::visit`, whose
    // `Visitor` bound `TrinoCompatVisitor` (a `VisitorMut`) does not satisfy.
    let _ = VisitMut::visit(statements, &mut visitor);

    visitor.rewrites > 0
}

/// Give each unaliased expression column in the top-level projection Trino's
/// positional `_colN` name (N = 0-based position in the SELECT list).
///
/// Trino names an anonymous output column `_col0`, `_col1`, ... by its absolute
/// position in the select list (so `SELECT a, count(*)` yields `a`, `_col1`).
/// DataFusion instead names such a column after its expression text (e.g.
/// `Int64(1) + Int64(1)`), which BI clients display verbatim. This rewrite adds
/// the explicit alias so DataFusion emits the Trino-style name.
///
/// Scope and limits, all deliberate:
/// - Only the outermost query's output projection is rewritten. Anonymous
///   columns inside subqueries / CTEs never surface as output names, so they
///   keep DataFusion's naming. For a set operation (`UNION`, etc.) the output
///   names come from the leftmost SELECT, which is the one rewritten.
/// - Plain column references (`c`, `t.c`) and already-aliased items keep their
///   natural name; only genuine expressions are renamed.
/// - If the projection contains a `*` / `t.*` wildcard the rewrite is skipped
///   entirely: a wildcard's column count is unknown before planning, so the
///   absolute positions of any following expressions cannot be computed at the
///   AST level. A wrong `_colN` is worse than DataFusion's fallback name.
///
/// Historically this ran on the Trino wire path only. The SQL front door
/// ([`crate::front_door::SqlFrontDoor`]) applies it to every protocol, so
/// Flight SQL and the embedded CLI see the same column names as Trino HTTP
/// for the same query (finding 700). Returns the rewritten SQL, or the input
/// unchanged when nothing was renamed or the input does not parse.
pub fn alias_anonymous_select_columns(sql: &str) -> String {
    let dialect = GenericDialect {};
    let mut statements = match Parser::parse_sql(&dialect, sql) {
        Ok(s) => s,
        Err(_) => return sql.to_string(),
    };

    if !apply_anonymous_column_aliases(&mut statements) {
        // Preserve the user's exact text when no rename fired; the Display
        // round-trip does not reproduce every input verbatim.
        return sql.to_string();
    }

    statements
        .iter()
        .map(Statement::to_string)
        .collect::<Vec<_>>()
        .join("; ")
}

/// The function a Trino client's `element_at` resolves to.
pub use sqe_core::TRINO_ELEMENT_AT;

/// Point every `element_at(..)` call at [`TRINO_ELEMENT_AT`] and return
/// whether anything changed. Trino HTTP only (`WireDialect::Trino`).
///
/// On a map, Trino's `element_at` returns the value, NULL for an absent key.
/// DataFusion's returns a list (`[]` for an absent key, `[v]` otherwise), and
/// the other protocols keep that. Arrays index from 1 on both. Runs after
/// the `_colN` aliasing so output column names do not depend on the rename.
pub fn apply_trino_element_at(statements: &mut [Statement], source: &str) -> bool {
    if !source.to_ascii_lowercase().contains("element_at") {
        return false;
    }
    if check_expression_depth(statements).is_err() {
        return false;
    }
    struct Rename(usize);
    impl VisitorMut for Rename {
        type Break = ();
        fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<()> {
            if let Expr::Function(Function { name, .. }) = expr {
                if let [part] = name.0.as_mut_slice() {
                    let is_element_at = part
                        .as_ident()
                        .is_some_and(|i| i.value.eq_ignore_ascii_case("element_at"));
                    if is_element_at {
                        *part = sqlparser::ast::ObjectNamePart::Identifier(Ident::new(
                            TRINO_ELEMENT_AT,
                        ));
                        self.0 += 1;
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
    let mut rename = Rename(0);
    for stmt in statements.iter_mut() {
        let _ = VisitMut::visit(stmt, &mut rename);
    }
    rename.0 > 0
}

/// AST-level entry point of [`alias_anonymous_select_columns`]: alias the
/// anonymous output columns of each top-level query in place and return
/// whether anything changed.
pub fn apply_anonymous_column_aliases(statements: &mut [Statement]) -> bool {
    let mut changed = false;
    for stmt in statements.iter_mut() {
        // An INSERT source is matched to the target by position, so naming
        // its columns changes nothing but lets `SELECT 15, 15` plan: two
        // unnamed `15`s collide ("Projections require unique expression
        // names").
        let query = match stmt {
            Statement::Query(query) => query,
            Statement::Insert(insert) => match insert.source.as_mut() {
                Some(query) => query,
                None => continue,
            },
            _ => continue,
        };
        if let Some(select) = leftmost_select_mut(query.body.as_mut()) {
            if alias_select_projection(select) {
                changed = true;
            }
        }
    }
    changed
}

/// Follow a set-expression tree to the leftmost `Select`, whose projection
/// determines the output column names (Trino, like SQL, takes set-operation
/// result names from the first branch). Returns `None` for bodies that have no
/// SELECT projection (`VALUES`, `INSERT`, ...).
fn leftmost_select_mut(body: &mut SetExpr) -> Option<&mut Select> {
    match body {
        SetExpr::Select(s) => Some(s.as_mut()),
        SetExpr::SetOperation { left, .. } => leftmost_select_mut(left.as_mut()),
        SetExpr::Query(q) => leftmost_select_mut(q.body.as_mut()),
        _ => None,
    }
}

/// Rewrite `select`'s projection in place, aliasing each unaliased expression
/// column to `_col<position>`. Returns true if any item was renamed. Skips the
/// whole projection when it contains a wildcard (see
/// [`alias_anonymous_select_columns`]).
fn alias_select_projection(select: &mut Select) -> bool {
    let has_wildcard = select.projection.iter().any(|item| {
        matches!(
            item,
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
        )
    });
    if has_wildcard {
        return false;
    }

    let mut changed = false;
    for (i, item) in select.projection.iter_mut().enumerate() {
        let SelectItem::UnnamedExpr(expr) = item else {
            // ExprWithAlias(es) already carry a name; wildcards are excluded above.
            continue;
        };
        // A bare column reference already has a usable name in both engines.
        if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            continue;
        }
        let taken = std::mem::replace(expr, Expr::Identifier(Ident::new("__sqe_colN_tmp")));
        *item = SelectItem::ExprWithAlias {
            expr: taken,
            alias: Ident::new(format!("_col{i}")),
        };
        changed = true;
    }
    changed
}

/// Combined visitor that runs every Trino-compat rewriter. One walk over
/// the AST, rewrites accumulate into the `rewrites` counter so the caller
/// knows whether to re-serialize.
#[derive(Default)]
struct TrinoCompatVisitor {
    rewrites: usize,
}

impl VisitorMut for TrinoCompatVisitor {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        if rewrite_cast_custom_to_varchar(expr) {
            self.rewrites += 1;
        }
        if rewrite_cast_as_json(expr) {
            self.rewrites += 1;
        }
        if rewrite_bare_current_schema(expr) {
            self.rewrites += 1;
        }
        if rewrite_bare_current_catalog(expr) {
            self.rewrites += 1;
        }
        if rewrite_bare_current_user(expr) {
            self.rewrites += 1;
        }
        if rewrite_utf8_typed_string(expr) {
            self.rewrites += 1;
        }
        if rewrite_timestamp_precision(expr) {
            self.rewrites += 1;
        }
        if rewrite_exponent_literal_to_double(expr) {
            self.rewrites += 1;
        }
        if rewrite_unicode_string_literal(expr) {
            self.rewrites += 1;
        }
        if rewrite_correlated_scalar_subquery_to_max(expr) {
            self.rewrites += 1;
        }
        // A bare ROW(...) is DataFusion's own row() (a positional struct);
        // only the named-row cast needs rewriting. It accepts an inner ROW(...)
        // or struct(...) constructor.
        if rewrite_cast_as_row(expr) {
            self.rewrites += 1;
        }
        if rewrite_cast_binary_to_bytea(expr) {
            self.rewrites += 1;
        }
        if rewrite_listagg_within_group(expr) {
            self.rewrites += 1;
        }
        if rewrite_max_min_n(expr) {
            self.rewrites += 1;
        }
        if rewrite_try_function(expr) {
            self.rewrites += 1;
        }
        if rewrite_dot_after_subscript(expr) {
            self.rewrites += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<Self::Break> {
        if rewrite_metadata_dollar_table(factor) {
            self.rewrites += 1;
        }
        if rewrite_information_schema_tag_view(factor) {
            self.rewrites += 1;
        }
        if rewrite_unnest_with_ordinality(factor) {
            self.rewrites += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        // Translate a FETCH clause DataFusion can't plan. See #319.
        if rewrite_fetch_clause(query) {
            self.rewrites += 1;
        }
        // Spark select-list generators. See #877.
        if rewrite_spark_explode(query.body.as_mut()) {
            self.rewrites += 1;
        }
        ControlFlow::Continue(())
    }
}

/// Rewrite `CAST(x AS UUID)` / `CAST(x AS IPADDRESS)` to `CAST(x AS VARCHAR)`.
///
/// Trino's UUID and IPADDRESS types have no DataFusion equivalent, so the cast
/// would surface as a NOT_SUPPORTED error. Both are string-representable, so on
/// the read path (BI clients over generic datasets) we map them to VARCHAR.
/// This is a display-level compatibility shim: it does not validate the UUID /
/// IP-address format the way Trino's native cast would. `ROW(...)` casts are
/// deliberately not handled here (named-field struct casts are out of scope).
/// Returns true if the rewrite fired.
fn rewrite_cast_custom_to_varchar(expr: &mut Expr) -> bool {
    let Expr::Cast { data_type, .. } = expr else {
        return false;
    };
    // sqlparser models UUID as a dedicated variant; IPADDRESS is unknown to it
    // and lands as a single-part Custom type.
    let is_target = match &*data_type {
        SqlDataType::Uuid => true,
        SqlDataType::Custom(name, _modifiers) => {
            name.0.len() == 1
                && name.0[0]
                    .as_ident()
                    .map(|i| i.value.eq_ignore_ascii_case("ipaddress"))
                    .unwrap_or(false)
        }
        _ => false,
    };
    if is_target {
        *data_type = SqlDataType::Varchar(None);
        true
    } else {
        false
    }
}

/// Rewrite `CAST(x AS VARBINARY)` / `CAST(x AS BINARY)` to `CAST(x AS BYTEA)`.
///
/// Trino's `VARBINARY` has no DataFusion CAST target: the planner rejects both
/// `VARBINARY` and `BINARY` with "Unsupported SQL type". DataFusion accepts
/// PostgreSQL's `BYTEA`, which lowers to Arrow `Binary`. SQE already serializes
/// an Arrow `Binary` column over the Trino wire as the `varbinary` type with a
/// base64-encoded value, byte-identical to Trino's own `VARBINARY` output.
/// Returns true if the rewrite fired. See #339.
fn rewrite_cast_binary_to_bytea(expr: &mut Expr) -> bool {
    let Expr::Cast { data_type, .. } = expr else {
        return false;
    };
    if matches!(
        &*data_type,
        SqlDataType::Varbinary(_) | SqlDataType::Binary(_)
    ) {
        *data_type = SqlDataType::Bytea;
        true
    } else {
        false
    }
}

/// Rewrite `listagg(x, sep) WITHIN GROUP (ORDER BY ...)` to
/// `string_agg(x, sep ORDER BY ...)`.
///
/// Rewrite the uncorrelated `UNNEST(...) WITH ORDINALITY AS t(x, .., n)`
/// table factor DataFusion rejects with NotImplemented. See #341.
///
/// The ordinality column is Trino's 1-based element position, which for a
/// single-partition unnest equals `row_number() OVER ()` in emission order,
/// so the factor becomes a derived table:
///
/// `(SELECT x, .., row_number() OVER () AS n FROM UNNEST(...) AS __sqe_unnest(x, ..)) AS t`
///
/// Scope, all deliberate:
/// - Only fires when the array expressions contain NO column references. A
///   correlated `FROM tbl, UNNEST(tbl.arr) WITH ORDINALITY` would need a
///   LATERAL derived table (which DataFusion cannot plan either) and a
///   per-row ordinal, so it keeps DataFusion's NotImplemented error rather
///   than silently computing a global row number.
/// - Requires an explicit alias column list naming every unnested column
///   plus the ordinality column (Trino's common spelling); without it the
///   generated projection cannot name its columns.
fn rewrite_unnest_with_ordinality(factor: &mut TableFactor) -> bool {
    let TableFactor::UNNEST {
        alias: Some(alias),
        array_exprs,
        with_offset: false,
        with_offset_alias: None,
        with_ordinality: true,
    } = factor
    else {
        return false;
    };
    if array_exprs.is_empty() || alias.columns.len() != array_exprs.len() + 1 {
        return false;
    }
    // Bail on any column reference inside the array expressions: the factor
    // would be correlated and the global row number would be wrong.
    struct HasColumnRef(bool);
    impl Visitor for HasColumnRef {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<Self::Break> {
            if matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
                self.0 = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut has_ref = HasColumnRef(false);
    for e in array_exprs.iter() {
        let _ = e.visit(&mut has_ref);
        if has_ref.0 {
            return false;
        }
    }

    let value_cols: Vec<String> = alias.columns[..array_exprs.len()]
        .iter()
        .map(|c| c.name.to_string())
        .collect();
    let ord_col = alias.columns[array_exprs.len()].name.to_string();
    let arrays = array_exprs
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let derived = format!(
        "(SELECT {vals}, row_number() OVER () AS {ord_col} FROM UNNEST({arrays}) \
         AS __sqe_unnest({vals})) AS {name}",
        vals = value_cols.join(", "),
        name = alias.name,
    );
    // Round-trip through the parser to build the derived table factor; the
    // input is generated from already-parsed AST pieces, so a parse failure
    // only means we leave the factor (and DataFusion's error) untouched.
    let Ok(stmts) = Parser::parse_sql(&GenericDialect {}, &format!("SELECT * FROM {derived}"))
    else {
        return false;
    };
    let Some(Statement::Query(query)) = stmts.into_iter().next() else {
        return false;
    };
    let SetExpr::Select(select) = *query.body else {
        return false;
    };
    let Some(table_with_joins) = select.from.into_iter().next() else {
        return false;
    };
    *factor = table_with_joins.relation;
    true
}

/// Rewrite Trino's `try(expr)` error-suppression wrapper. See #347.
///
/// DataFusion has no mechanism to catch runtime evaluation errors of an
/// arbitrary expression, so `try` is lowered statically: the wrapper is
/// removed and the error sources named by Trino's contract that have a
/// NULL-safe spelling are rewritten inside the argument:
///
/// - every `CAST` becomes `TRY_CAST` (invalid cast yields NULL)
/// - every `/` and `%` divisor is wrapped in `NULLIF(d, 0)`
///   (divide-by-zero yields NULL, since `x / NULL` is NULL)
///
/// A runtime error with no static NULL-safe form (e.g. numeric overflow)
/// still surfaces as an error; `try` of an error-free expression passes
/// through unchanged, matching Trino. Returns true if the rewrite fired.
fn rewrite_try_function(expr: &mut Expr) -> bool {
    let Expr::Function(func) = expr else {
        return false;
    };
    if !function_name_is(func, "try") {
        return false;
    }
    let FunctionArguments::List(arg_list) = &mut func.args else {
        return false;
    };
    if arg_list.args.len() != 1 || !arg_list.clauses.is_empty() {
        return false;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(inner)) = &mut arg_list.args[0] else {
        return false;
    };
    let mut inner = std::mem::replace(inner, Expr::Identifier(Ident::new("__sqe_try_tmp")));
    let _ = VisitMut::visit(&mut inner, &mut TryNullSafeVisitor);
    *expr = inner;
    true
}

/// Makes the argument of `try(...)` NULL-safe for the error classes that
/// can be expressed statically; see [`rewrite_try_function`].
struct TryNullSafeVisitor;

impl VisitorMut for TryNullSafeVisitor {
    type Break = ();

    fn post_visit_expr(&mut self, expr: &mut Expr) -> ControlFlow<Self::Break> {
        match expr {
            Expr::Cast { kind, .. } if matches!(kind, CastKind::Cast) => {
                *kind = CastKind::TryCast;
            }
            Expr::BinaryOp {
                op: BinaryOperator::Divide | BinaryOperator::Modulo,
                right,
                ..
            } => {
                let divisor = std::mem::replace(
                    right.as_mut(),
                    Expr::Identifier(Ident::new("__sqe_try_tmp")),
                );
                *right.as_mut() = Expr::Function(Function {
                    name: ObjectName::from(vec![Ident::new("nullif")]),
                    uses_odbc_syntax: false,
                    parameters: FunctionArguments::None,
                    args: FunctionArguments::List(FunctionArgumentList {
                        duplicate_treatment: None,
                        args: vec![
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(divisor)),
                            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::value(
                                Value::Number("0".to_string(), false),
                            ))),
                        ],
                        clauses: vec![],
                    }),
                    filter: None,
                    null_treatment: None,
                    over: None,
                    within_group: vec![],
                });
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }
}

/// Trino spells the ordered string aggregate `listagg(...) WITHIN GROUP (...)`.
/// DataFusion has no `listagg`; SQE aliases it to `string_agg`, but `string_agg`
/// takes its ordering as an inline `ORDER BY` inside the argument list, not as a
/// trailing `WITHIN GROUP` clause (which DataFusion rejects for string
/// aggregates). This moves the WITHIN GROUP ordering into the argument list and
/// renames the call. Only `listagg` is matched, so genuine ordered-set
/// aggregates (`percentile_cont` / `percentile_disc`) keep their native WITHIN
/// GROUP handling. Returns true if the rewrite fired. See #340.
fn rewrite_listagg_within_group(expr: &mut Expr) -> bool {
    let Expr::Function(func) = expr else {
        return false;
    };
    if !function_name_is(func, "listagg") || func.within_group.is_empty() {
        return false;
    }
    let FunctionArguments::List(arg_list) = &mut func.args else {
        return false;
    };
    // Move the WITHIN GROUP ordering into the argument list as an inline
    // ORDER BY, the form string_agg expects, then rename the call.
    let order_by = std::mem::take(&mut func.within_group);
    arg_list
        .clauses
        .push(FunctionArgumentClause::OrderBy(order_by));
    func.name = ObjectName::from(vec![Ident::new("string_agg")]);
    true
}

/// Trino's `max(x, n)` / `min(x, n)` return the n largest / smallest values as
/// an array. DataFusion's `max` / `min` take one argument, and planner rules
/// (`single_distinct_to_groupby`, `is_reaggregatable`) re-aggregate anything
/// named max/min by name, so the n-form lives in separate UDAFs `max_n` /
/// `min_n`. This renames a call with exactly two unnamed arguments, no DISTINCT
/// and no OVER clause. One-argument calls and window uses are left alone.
/// Returns true if the rewrite fired.
fn rewrite_max_min_n(expr: &mut Expr) -> bool {
    let Expr::Function(func) = expr else {
        return false;
    };
    let new_name = if function_name_is(func, "max") {
        "max_n"
    } else if function_name_is(func, "min") {
        "min_n"
    } else {
        return false;
    };
    if func.over.is_some() {
        return false;
    }
    let FunctionArguments::List(arg_list) = &func.args else {
        return false;
    };
    let two_plain = arg_list.args.len() == 2
        && arg_list
            .args
            .iter()
            .all(|a| matches!(a, FunctionArg::Unnamed(FunctionArgExpr::Expr(_))));
    if !two_plain || arg_list.duplicate_treatment.is_some() {
        return false;
    }
    func.name = ObjectName::from(vec![Ident::new(new_name)]);
    true
}

/// Rewrite a Trino typed-string literal whose type SQE represents as Utf8:
/// `JSON '<text>'` (#7) and `UUID '<text>'` (#326). DataFusion's planner
/// rejects both typed strings ("Unsupported SQL type JSON" / "Unsupported SQL
/// type UUID"); SQE stores JSON and UUID columns as Utf8 (see
/// `sql_type_to_arrow`). A UUID becomes the plain string literal. A JSON
/// literal becomes `json_parse('<text>')`, since Trino canonicalizes the text
/// (compact, keys sorted): `JSON '{"b": 1, "a": 2}'` is `{"a":2,"b":1}`. This
/// is the literal counterpart to `rewrite_cast_custom_to_varchar`, which
/// already maps `CAST(.. AS UUID)` to VARCHAR. Returns true if the rewrite
/// fired.
/// Rewrite a numeric literal with an exponent (`1e0`, `2.5E-3`) to
/// `CAST('<text>' AS DOUBLE)`.
///
/// Trino types such a literal as `double` and `1.5` as `decimal(2,1)`. SQE
/// parses literals with `parse_float_as_decimal`, which gets `1.5` right but
/// makes `1e0` a `decimal(1,0)`, and `1e300` fails as a decimal. Casting the
/// text, not the number, parses it as a double directly. Returns true if the
/// rewrite fired.
fn rewrite_exponent_literal_to_double(expr: &mut Expr) -> bool {
    let Expr::Value(value) = expr else {
        return false;
    };
    let Value::Number(text, _) = &value.value else {
        return false;
    };
    if !text.contains(['e', 'E']) {
        return false;
    }
    *expr = Expr::Cast {
        kind: sqlparser::ast::CastKind::Cast,
        expr: Box::new(Expr::Value(Value::SingleQuotedString(text.clone()).into())),
        data_type: SqlDataType::Double(sqlparser::ast::ExactNumberInfo::None),
        format: None,
    };
    true
}

fn rewrite_utf8_typed_string(expr: &mut Expr) -> bool {
    if let Expr::TypedString(ts) = expr {
        match ts.data_type {
            SqlDataType::Uuid => *expr = Expr::Value(ts.value.clone()),
            SqlDataType::JSON => *expr = call("json_parse", Expr::Value(ts.value.clone())),
            SqlDataType::Decimal(info) | SqlDataType::Numeric(info) | SqlDataType::Dec(info) => {
                return rewrite_decimal_typed_string(expr, info)
            }
            _ => return false,
        }
        return true;
    }
    false
}

/// Trino's precision for timestamp literals and casts. Arrow has four units
/// (second, millisecond, microsecond, nanosecond), so a precision `p` maps to
/// the next of 0, 3, 6, 9; the unit is the precision `typeof` reports.
///
/// - `TIMESTAMP '<text>'` becomes `CAST('<text>' AS TIMESTAMP(p))`, `p` the
///   literal's fraction digits rounded up (DataFusion plans the typed string
///   as nanoseconds whatever the text says). A literal with a zone, or written
///   `TIMESTAMP WITH TIME ZONE '...'`, is `TIMESTAMP(p) WITH TIME ZONE`.
/// - `CAST(x AS TIMESTAMP)` / `TRY_CAST` with no precision is
///   `TIMESTAMP(3)`, Trino's default. DDL column types are not touched:
///   `CREATE TABLE t (ts timestamp)` stays microseconds, which is what
///   Iceberg stores.
/// - `TIMESTAMP(p)` with `p` outside 0/3/6/9 takes the next of those;
///   DataFusion refuses 1, 2, 4, 5, 7, 8 (known DIFF: the label then reads
///   the rounded-up precision).
fn rewrite_timestamp_precision(expr: &mut Expr) -> bool {
    use sqlparser::ast::TimezoneInfo;
    match expr {
        Expr::TypedString(ts) => {
            let SqlDataType::Timestamp(precision, tz_info) = &ts.data_type else {
                return false;
            };
            let Value::SingleQuotedString(text) = &ts.value.value else {
                return false;
            };
            let Some(shape) = timestamp_literal_shape(text) else {
                return false;
            };
            let digits = precision.unwrap_or(shape.fraction_digits as u64);
            let precision = round_timestamp_precision(digits);
            let zoned = shape.zone.is_some()
                || !matches!(tz_info, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone);
            let data_type = SqlDataType::Timestamp(
                Some(precision),
                if zoned {
                    TimezoneInfo::WithTimeZone
                } else {
                    TimezoneInfo::None
                },
            );
            let cast = Expr::Cast {
                kind: CastKind::Cast,
                expr: Box::new(Expr::Value(Value::SingleQuotedString(text.clone()).into())),
                data_type,
                format: None,
            };
            // DataFusion's WITH TIME ZONE takes the engine zone and drops the
            // literal's; `arrow_cast` relabels the same instant and
            // constant-folds, so the zone survives into the plan. A zone name
            // that is not a plain identifier is never spliced into a type
            // string: the cast stays on the engine zone.
            let zone = zoned
                .then(|| trino_zone_name(shape.zone.as_deref().unwrap_or("UTC")))
                .flatten();
            *expr = match zone {
                Some(zone) => {
                    let unit = match precision {
                        0 => "Second",
                        3 => "Millisecond",
                        6 => "Microsecond",
                        _ => "Nanosecond",
                    };
                    let target = format!("Timestamp({unit}, Some(\"{zone}\"))");
                    call2(
                        "arrow_cast",
                        cast,
                        Expr::Value(Value::SingleQuotedString(target).into()),
                    )
                }
                None => cast,
            };
            true
        }
        Expr::Cast {
            kind: CastKind::Cast | CastKind::TryCast,
            data_type: SqlDataType::Timestamp(precision, _),
            ..
        } => {
            let wanted = match precision {
                None => 3,
                Some(p) => round_timestamp_precision(*p),
            };
            if *precision == Some(wanted) {
                return false;
            }
            *precision = Some(wanted);
            true
        }
        _ => false,
    }
}

/// The next of 0, 3, 6, 9 at or above `p` (9 for anything beyond).
fn round_timestamp_precision(p: u64) -> u64 {
    match p {
        0 => 0,
        1..=3 => 3,
        4..=6 => 6,
        _ => 9,
    }
}

/// What a `TIMESTAMP '<text>'` literal says: its fraction digits and whether
/// a zone follows the time (`Z`, `+02:00`, `UTC`, `Europe/Amsterdam`).
struct TimestampLiteralShape {
    fraction_digits: usize,
    zone: Option<String>,
}

/// The zone string a literal carries: `Z`, `UTC` and a zero offset are `UTC`
/// (the string the datetime functions use); a region or other offset is kept.
/// None for text that is not a plain zone identifier.
fn trino_zone_name(raw: &str) -> Option<String> {
    let z = raw.trim();
    if z.is_empty()
        || z.len() > 64
        || !z
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'+' | b'-' | b':'))
    {
        return None;
    }
    let utc = z.eq_ignore_ascii_case("z")
        || z.eq_ignore_ascii_case("utc")
        || matches!(z, "+00:00" | "-00:00" | "+0000" | "+00");
    Some(if utc { "UTC".to_owned() } else { z.to_owned() })
}

/// `[+-]YYYY-MM-DD[ T]HH:MM[:SS[.fff]][ ][zone]`; None for text that is not
/// that, which is left for DataFusion to accept or reject.
fn timestamp_literal_shape(text: &str) -> Option<TimestampLiteralShape> {
    let t = text.trim();
    let bytes = t.as_bytes();
    let mut i = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
    let digits = |i: &mut usize, n: usize| -> bool {
        let ok = bytes.len() >= *i + n && bytes[*i..*i + n].iter().all(u8::is_ascii_digit);
        if ok {
            *i += n;
        }
        ok
    };
    let sep = |i: &mut usize, allowed: &[u8]| -> bool {
        let ok = bytes.get(*i).is_some_and(|b| allowed.contains(b));
        if ok {
            *i += 1;
        }
        ok
    };
    let year_start = i;
    while bytes.get(i).is_some_and(u8::is_ascii_digit) {
        i += 1;
    }
    if i - year_start < 4
        || !sep(&mut i, b"-")
        || !digits(&mut i, 2)
        || !sep(&mut i, b"-")
        || !digits(&mut i, 2)
    {
        return None;
    }
    let mut fraction_digits = 0;
    if sep(&mut i, b" T") {
        if !digits(&mut i, 2) || !sep(&mut i, b":") || !digits(&mut i, 2) {
            return None;
        }
        if sep(&mut i, b":") {
            if !digits(&mut i, 2) {
                return None;
            }
            if sep(&mut i, b".") {
                let start = i;
                while bytes.get(i).is_some_and(u8::is_ascii_digit) {
                    i += 1;
                }
                fraction_digits = i - start;
                if fraction_digits == 0 {
                    return None;
                }
            }
        }
    }
    Some(TimestampLiteralShape {
        fraction_digits,
        zone: Some(t[i..].trim().to_owned()).filter(|z| !z.is_empty()),
    })
}

/// `DECIMAL '12.34'` is `decimal(4,2)` in Trino: precision and scale come
/// from the literal's digits. DataFusion plans the typed string as
/// `decimal(38,10)`, which changes the type of every `abs`, `round`, `sum`
/// over it. The literal becomes `CAST('<text>' AS DECIMAL(p, s))`. With an
/// explicit precision (`DECIMAL(10,2) '1.5'`) the cast takes that type.
/// Text that is not plain digits (an exponent, a stray character) or does
/// not fit 38 digits is left for DataFusion.
fn rewrite_decimal_typed_string(expr: &mut Expr, info: sqlparser::ast::ExactNumberInfo) -> bool {
    use sqlparser::ast::ExactNumberInfo;
    let Expr::TypedString(ts) = expr else {
        return false;
    };
    let Value::SingleQuotedString(text) = &ts.value.value else {
        return false;
    };
    let data_type = if matches!(info, ExactNumberInfo::None) {
        let Some((precision, scale)) = decimal_literal_shape(text) else {
            return false;
        };
        SqlDataType::Decimal(ExactNumberInfo::PrecisionAndScale(precision, scale))
    } else {
        ts.data_type.clone()
    };
    *expr = Expr::Cast {
        kind: sqlparser::ast::CastKind::Cast,
        expr: Box::new(Expr::Value(Value::SingleQuotedString(text.clone()).into())),
        data_type,
        format: None,
    };
    true
}

/// Trino's `(precision, scale)` for a decimal literal's text: the digits
/// after the point are the scale, the precision counts the digits without
/// leading zeros and is at least the scale and 1.
fn decimal_literal_shape(text: &str) -> Option<(u64, i64)> {
    let digits = text.trim().trim_start_matches(['+', '-']);
    let (int_part, frac_part) = digits.split_once('.').unwrap_or((digits, ""));
    let plain = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    if digits.contains('.') && frac_part.is_empty()
        || int_part.is_empty() && frac_part.is_empty()
        || !plain(int_part)
        || !plain(frac_part)
        || text.trim().len() - digits.len() > 1
    {
        return None;
    }
    let scale = frac_part.len() as u64;
    let precision = (int_part.trim_start_matches('0').len() as u64 + scale)
        .max(scale)
        .max(1);
    (precision <= 38).then_some((precision, scale as i64))
}

/// Rewrite a SQL:2011 Unicode string literal (`U&'\2013'`) to the plain
/// string literal it denotes.
///
/// Trino re-serializes any string literal containing a non-ASCII character
/// in this form, so a view stored by Athena that concatenates an en dash
/// arrives as `U&' \2013 '`. sqlparser decodes the escapes into the
/// characters while tokenizing, so the value is already the intended text;
/// DataFusion's planner then rejects the variant outright ("Unsupported
/// Value 'UnicodeStringLiteral'"). A plain literal carries the same
/// characters and plans. Returns true if the rewrite fired.
/// Trino accepts a correlated scalar subquery without an aggregate,
/// `(SELECT display_name FROM users WHERE id = o.owner_id)`, and fails at
/// run time if it yields more than one row. DataFusion refuses the shape at
/// plan time ("Correlated scalar subquery must be aggregated to return at
/// most one row"), which is how an Athena view with two such lookups in its
/// select list stayed hidden. The single projected expression is wrapped in
/// `max(...)`: identical on the one-row lookups this idiom exists for, and a
/// defined value where Trino would raise on duplicates.
///
/// Only when the subquery looks correlated (its `WHERE` qualifies a column
/// with a name that is none of its own `FROM` tables or aliases), projects
/// exactly one item that is not already an aggregate, and has no
/// `DISTINCT`, `GROUP BY`, `HAVING`, `LIMIT` or `WITH`. An uncorrelated
/// scalar subquery is left alone: DataFusion plans it as is.
fn rewrite_correlated_scalar_subquery_to_max(expr: &mut Expr) -> bool {
    use sqlparser::ast::{GroupByExpr, SelectItem, SetExpr};
    let Expr::Subquery(query) = expr else {
        return false;
    };
    if query.limit_clause.is_some() || query.with.is_some() {
        return false;
    }
    let SetExpr::Select(select) = query.body.as_mut() else {
        return false;
    };
    if select.distinct.is_some() || select.having.is_some() || select.projection.len() != 1 {
        return false;
    }
    if !matches!(&select.group_by, GroupByExpr::Expressions(v, m) if v.is_empty() && m.is_empty()) {
        return false;
    }
    let Some(selection) = select.selection.as_ref() else {
        return false;
    };
    let local = local_relation_names(&select.from);
    if !references_outer_relation(selection, &local) {
        return false;
    }
    let target = match &mut select.projection[0] {
        SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => e,
        _ => return false,
    };
    if is_aggregate_call(target) {
        return false;
    }
    let inner = std::mem::replace(target, Expr::value(Value::Null));
    *target = Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new("max")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(inner))],
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    });
    true
}

/// The lower-cased table names and aliases a `FROM` clause introduces, so a
/// qualified column in the same query's `WHERE` can be told apart from one
/// that reaches out to an enclosing query.
fn local_relation_names(from: &[sqlparser::ast::TableWithJoins]) -> Vec<String> {
    use sqlparser::ast::TableFactor;
    let mut names = Vec::new();
    let mut push = |factor: &TableFactor| match factor {
        TableFactor::Table { name, alias, .. } => {
            if let Some(last) = name.0.last() {
                names.push(last.to_string().trim_matches('"').to_ascii_lowercase());
            }
            if let Some(alias) = alias {
                names.push(alias.name.value.to_ascii_lowercase());
            }
        }
        TableFactor::Derived {
            alias: Some(alias), ..
        } => names.push(alias.name.value.to_ascii_lowercase()),
        _ => {}
    };
    for table in from {
        push(&table.relation);
        for join in &table.joins {
            push(&join.relation);
        }
    }
    names
}

/// True when `selection` qualifies a column with a name that is not one of
/// `local`: the outer query's table or alias, which is what makes a
/// subquery correlated. Nested subqueries inside `selection` are walked
/// too, so their own aliases can read as outer names; the cost of that
/// false positive is a `max()` around a one-item projection.
fn references_outer_relation(selection: &Expr, local: &[String]) -> bool {
    let mut found = false;
    let _ = sqlparser::ast::visit_expressions(selection, |e: &Expr| {
        if let Expr::CompoundIdentifier(parts) = e {
            if parts.len() >= 2 {
                let qualifier = parts[parts.len() - 2].value.to_ascii_lowercase();
                if !local.contains(&qualifier) {
                    found = true;
                    return ControlFlow::Break(());
                }
            }
        }
        ControlFlow::<()>::Continue(())
    });
    found
}

fn is_aggregate_call(e: &Expr) -> bool {
    let Expr::Function(f) = e else {
        return false;
    };
    let name = f
        .name
        .0
        .last()
        .map(|p| p.to_string().trim_matches('"').to_ascii_lowercase())
        .unwrap_or_default();
    matches!(
        name.as_str(),
        "max"
            | "min"
            | "sum"
            | "count"
            | "avg"
            | "array_agg"
            | "any_value"
            | "arbitrary"
            | "first_value"
            | "last_value"
            | "bool_or"
            | "bool_and"
            | "string_agg"
            | "listagg"
            | "approx_distinct"
            | "approx_percentile"
    )
}

fn rewrite_unicode_string_literal(expr: &mut Expr) -> bool {
    if let Expr::Value(value) = expr {
        if let Value::UnicodeStringLiteral(text) = &value.value {
            value.value = Value::SingleQuotedString(text.clone());
            return true;
        }
    }
    false
}

/// Rewrite `CAST(ROW(v1, v2, ...) AS ROW(n1 t1, n2 t2, ...))` to
/// `named_struct('n1', CAST(v1 AS t1), 'n2', CAST(v2 AS t2), ...)`.
///
/// This is Trino's exact named-row semantics: the cast labels each positional
/// field and coerces its value. sqlparser parses the target `ROW(...)` type as
/// a `Custom` type whose modifier list is the flattened `[name, type, name,
/// type, ...]` sequence (parameterized field types like `decimal(10,2)` do not
/// parse at all, so only single-token field types reach this rewrite).
///
/// Only the constructor-then-cast idiom is handled: the inner expression must
/// itself be a `ROW(...)` / `struct(...)` constructor with one argument per
/// declared field. `CAST(<struct column> AS ROW(...))` is intentionally left
/// alone -- reconstructing it would require positional `get_field('c0')`
/// access that breaks on a real column whose fields carry real names, so the
/// fragile case is surfaced as a normal DataFusion error rather than a wrong
/// answer. Returns true if the rewrite fired.
fn rewrite_cast_as_row(expr: &mut Expr) -> bool {
    let Expr::Cast {
        expr: inner,
        data_type,
        ..
    } = expr
    else {
        return false;
    };

    // Target type must be a single-part `ROW` custom type with a non-empty,
    // even modifier list (name/type pairs).
    let SqlDataType::Custom(type_name, modifiers) = data_type else {
        return false;
    };
    let is_row_type = type_name.0.len() == 1
        && type_name.0[0]
            .as_ident()
            .map(|i| i.value.eq_ignore_ascii_case("row"))
            .unwrap_or(false);
    if !is_row_type || modifiers.is_empty() || modifiers.len() % 2 != 0 {
        return false;
    }
    let field_count = modifiers.len() / 2;

    // Inner expression must be a ROW/struct constructor with one arg per field.
    let Expr::Function(func) = inner.as_ref() else {
        return false;
    };
    if !function_name_is(func, "row") && !function_name_is(func, "struct") {
        return false;
    }
    let FunctionArguments::List(arg_list) = &func.args else {
        return false;
    };
    if arg_list.args.len() != field_count {
        return false;
    }

    // Pair each constructor argument with its declared field name and type,
    // then build `named_struct('name', CAST(arg AS type), ...)` by templating
    // and re-parsing. Hand-constructing the named_struct call would mean
    // parsing each type token into a `SqlDataType` ourselves; round-tripping
    // through the parser is shorter and reuses sqlparser's type grammar.
    let mut parts: Vec<String> = Vec::with_capacity(field_count);
    for (i, arg) in arg_list.args.iter().enumerate() {
        let FunctionArg::Unnamed(FunctionArgExpr::Expr(arg_expr)) = arg else {
            return false;
        };
        let field_name = modifiers[i * 2].replace('\'', "''");
        let field_type = &modifiers[i * 2 + 1];
        parts.push(format!("'{field_name}', CAST({arg_expr} AS {field_type})"));
    }
    let new_sql = format!("SELECT named_struct({})", parts.join(", "));

    let Ok(mut stmts) = Parser::parse_sql(&GenericDialect {}, &new_sql) else {
        return false;
    };
    let Some(Statement::Query(q)) = stmts.drain(..).next() else {
        return false;
    };
    let SetExpr::Select(select) = *q.body else {
        return false;
    };
    let mut projection = select.projection;
    let Some(item) = projection.drain(..).next() else {
        return false;
    };
    let new_expr = match item {
        sqlparser::ast::SelectItem::UnnamedExpr(e) => e,
        _ => return false,
    };
    *expr = new_expr;
    true
}

/// True if `func` is a single-part, unquoted function name matching `want`
/// case-insensitively (e.g. distinguishes the `ROW` keyword-constructor from a
/// quoted `"row"` user function).
fn function_name_is(func: &Function, want: &str) -> bool {
    func.name.0.len() == 1
        && func.name.0[0]
            .as_ident()
            .map(|i| i.quote_style.is_none() && i.value.eq_ignore_ascii_case(want))
            .unwrap_or(false)
}

/// Functions whose result Trino types as JSON. `to_json` is here because an
/// inner `CAST(.. AS JSON)` has already been rewritten by the time the outer
/// one is visited.
const JSON_RETURNING_FUNCTIONS: &[&str] = &[
    "json_parse",
    "json_extract",
    "json_array_get",
    "to_json",
    "__sqe_json_array_of_json",
];

fn rewrite_cast_as_json(expr: &mut Expr) -> bool {
    let Expr::Cast {
        kind: _,
        expr: inner,
        data_type,
        format: _,
    } = expr
    else {
        return false;
    };
    if !matches!(data_type, SqlDataType::JSON) {
        return false;
    }
    // SQE carries JSON as Utf8, so `to_json` would encode an already-JSON
    // value as a JSON string. Trino's cast of a JSON value is the identity.
    if let Expr::Function(func) = inner.as_ref() {
        if JSON_RETURNING_FUNCTIONS
            .iter()
            .any(|name| function_name_is(func, name))
        {
            *expr = std::mem::replace(
                inner.as_mut(),
                Expr::Identifier(Ident::new("__cast_as_json_placeholder__")),
            );
            return true;
        }
    }
    // An array literal drops the JSON marker of its elements, so `to_json`
    // would quote each one; Trino embeds them (#848).
    let target = if is_array_of_json(inner) {
        "__sqe_json_array_of_json"
    } else {
        "to_json"
    };
    let inner_expr = std::mem::replace(
        inner.as_mut(),
        Expr::Identifier(Ident::new("__cast_as_json_placeholder__")),
    );
    *expr = call(target, inner_expr);
    true
}

/// `ARRAY[e, ...]` whose elements are JSON-returning calls or NULL, with at
/// least one call.
fn is_array_of_json(expr: &Expr) -> bool {
    let Expr::Array(array) = expr else {
        return false;
    };
    let is_json_call = |e: &Expr| {
        matches!(e, Expr::Function(func)
            if JSON_RETURNING_FUNCTIONS.iter().any(|name| function_name_is(func, name)))
    };
    let is_null = |e: &Expr| matches!(e, Expr::Value(v) if v.value == sqlparser::ast::Value::Null);
    array.elem.iter().any(is_json_call) && array.elem.iter().all(|e| is_json_call(e) || is_null(e))
}

/// `name(arg)`, a plain one-argument function call.
fn call(name: &str, arg: Expr) -> Expr {
    Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))],
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    })
}

fn call2(name: &str, a: Expr, b: Expr) -> Expr {
    let mut f = call(name, a);
    if let Expr::Function(func) = &mut f {
        if let FunctionArguments::List(list) = &mut func.args {
            list.args
                .push(FunctionArg::Unnamed(FunctionArgExpr::Expr(b)));
        }
    }
    f
}

/// Rewrite a bare `current_schema` identifier into the `current_schema()`
/// call form. sqlparser parses bare `current_schema` as a column identifier
/// (so it reaches the planner as "No field named current_schema"). Trino
/// clients send the bare keyword; the call form resolves to the session UDF.
/// Only unquoted identifiers are rewritten, so a quoted `"current_schema"`
/// column reference is left untouched. Returns true if the rewrite fired.
fn rewrite_bare_current_schema(expr: &mut Expr) -> bool {
    let Expr::Identifier(ident) = expr else {
        return false;
    };
    if ident.quote_style.is_some() || !ident.value.eq_ignore_ascii_case("current_schema") {
        return false;
    }
    *expr = Expr::Function(Function {
        name: ObjectName::from(vec![Ident::new("current_schema")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: vec![],
            clauses: vec![],
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: vec![],
    });
    true
}

/// Rewrite a bare `current_catalog` reference into the `current_catalog()`
/// call form, mirroring [`rewrite_bare_current_schema`]. `rewrite_trino_compat`
/// parses with the Generic dialect, under which bare `current_catalog` is
/// already a reserved no-arg `Function` (unlike `current_schema`, which the
/// Generic dialect parses as a plain column `Identifier`) -- but `args` is
/// `FunctionArguments::None`, meaning "no parentheses at all", which
/// re-serializes back to the bare keyword. That is a problem downstream:
/// the coordinator's session context sets DataFusion's own SQL parser dialect
/// to DuckDB (see `session_context.rs`), and under DuckDB, bare
/// `current_catalog` parses as a plain column identifier, reaching the
/// planner as "No field named current_catalog". Forcing `args` into an empty
/// `List` here makes the call form (`current_catalog()`) survive
/// re-serialization, so it parses correctly under either dialect. Only
/// unquoted, single-part function names are matched, so a quoted
/// `"current_catalog"` column reference (which never parses as this `Function`
/// shape) is left untouched. Returns true if the rewrite fired.
fn rewrite_bare_current_catalog(expr: &mut Expr) -> bool {
    let Expr::Function(func) = expr else {
        return false;
    };
    if !function_name_is(func, "current_catalog") || func.args != FunctionArguments::None {
        return false;
    }
    func.args = FunctionArguments::List(FunctionArgumentList {
        duplicate_treatment: None,
        args: vec![],
        clauses: vec![],
    });
    true
}

/// Rewrite a bare `current_user` into `"current_user"()`. The Generic
/// dialect parses bare `current_user` as a no-arg `Function` without
/// parentheses, which re-serializes to the bare keyword; under the session's
/// DuckDB dialect that is a column ("No field named current_user"), and the
/// unquoted call form `current_user()` is a parse error there. The quoted
/// name keeps the call form and still resolves to the session UDF. A quoted
/// `"current_user"` column is not this `Function` shape and is left alone.
fn rewrite_bare_current_user(expr: &mut Expr) -> bool {
    let Expr::Function(func) = expr else {
        return false;
    };
    if !function_name_is(func, "current_user") || func.args != FunctionArguments::None {
        return false;
    }
    func.name = ObjectName::from(vec![Ident::with_quote('"', "current_user")]);
    func.args = FunctionArguments::List(FunctionArgumentList {
        duplicate_treatment: None,
        args: vec![],
        clauses: vec![],
    });
    true
}

/// Rewrite a `TableFactor::Table` whose name ends in `$<metadata_kind>`
/// (Trino's Iceberg metadata-table syntax) into a TVF call.
///
/// Examples:
///
/// - `FROM "ns.t$snapshots"` -> `FROM table_snapshots('ns', 't')`
/// - `FROM ns."t$manifests"` -> `FROM table_manifests('ns', 't')`
/// - `FROM "ns"."t$history"` -> `FROM table_history('ns', 't')`
///
/// The Trino quoted-identifier may collapse the namespace and the
/// `<table>$<kind>` part into a single identifier (when the user wrote
/// `"ns.t$snapshots"`) or split them across two idents (when each part
/// is quoted separately). We handle both shapes.
///
/// Returns true if the rewrite fired.
fn rewrite_metadata_dollar_table(factor: &mut TableFactor) -> bool {
    let TableFactor::Table {
        name,
        alias: _,
        args,
        ..
    } = factor
    else {
        return false;
    };

    // Already a TVF call? Don't double-rewrite.
    if args.is_some() {
        return false;
    }

    // The metadata suffix is on the LAST identifier component. Find it,
    // pull the suffix, and split into (bare_table, kind).
    let parts = &name.0;
    let Some(last) = parts.last().and_then(|p| p.as_ident()) else {
        return false;
    };
    let last_str = last.value.as_str();
    let dollar_pos = last_str.rfind('$');
    let Some(dollar_pos) = dollar_pos else {
        return false;
    };
    let bare_table_in_last = &last_str[..dollar_pos];
    let suffix = &last_str[dollar_pos + 1..];

    // Match the suffix case-insensitively against the known kinds.
    let tvf_name = METADATA_SUFFIXES
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(suffix))
        .map(|(_, tvf)| *tvf);
    let Some(tvf_name) = tvf_name else {
        return false;
    };

    // Flatten the reference into bare name segments, handling both the
    // multi-ident form (`"ns"."tbl$snapshots"`) and the single dotted ident
    // (`"ns.tbl$snapshots"`). The suffix has already been stripped from the
    // last segment.
    let segments: Vec<String> = if parts.len() >= 2 {
        let mut segs: Vec<String> = parts[..parts.len() - 1]
            .iter()
            .filter_map(|p| p.as_ident())
            .map(|i| i.value.clone())
            .collect();
        segs.push(bare_table_in_last.to_string());
        segs
    } else {
        bare_table_in_last.split('.').map(str::to_string).collect()
    };

    // The metadata TVFs take (namespace, table) plus an optional catalog.
    // SQE models a single-level namespace, so the namespace is the segment
    // immediately before the table. Passing the catalog-qualified
    // `catalog.schema` as the namespace made Polaris fail to load the table
    // (#317), so the catalog travels as a third argument instead: the
    // coordinator and embedded mode both pick the named catalog with it.
    let n = segments.len();
    if n < 2 {
        // Single-segment `"tbl$snapshots"` with no namespace. The TVFs require
        // both args, so we cannot rewrite without inventing a namespace. Leave
        // the FROM clause alone; DataFusion produces a "table not found" error,
        // which is the correct behaviour.
        return false;
    }
    let catalog = (n >= 3).then(|| segments[n - 3].clone());
    let namespace = segments[n - 2].clone();
    let table_name = segments[n - 1].clone();

    // Build the TableFunctionArgs (string-literal args).
    let args_vec = [Some(namespace), Some(table_name), catalog]
        .into_iter()
        .flatten()
        .map(|arg| {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                Value::SingleQuotedString(arg).into(),
            )))
        })
        .collect();

    // Replace the table name and attach args.
    *name = ObjectName::from(vec![Ident::new(tvf_name)]);
    *args = Some(TableFunctionArgs {
        args: args_vec,
        settings: None,
    });

    true
}

/// Rewrite Unity Catalog's `information_schema` tag views into the table
/// function that answers them:
///
/// - `cat.information_schema.column_tags` ->
///   `sqe_information_schema_tags('column_tags', 'cat') AS column_tags`
/// - `information_schema.table_tags` (no session catalog to qualify it) ->
///   `sqe_information_schema_tags('table_tags') AS table_tags`
///
/// DataFusion answers any `information_schema.*` name with its own provider,
/// so a table registered there would never be read. The front door
/// qualifies a bare `information_schema.x` with the session catalog first
/// ([`crate::metadata::qualify_information_schema`]), so the catalog argument
/// is the one the query means. A user alias is kept; without one the view's
/// name becomes the alias, so `column_tags.tag_name` still resolves. Names
/// match ignoring ASCII case; any other `information_schema` table and a
/// table called `column_tags` in an ordinary schema are left alone.
fn rewrite_information_schema_tag_view(factor: &mut TableFactor) -> bool {
    let TableFactor::Table {
        name, alias, args, ..
    } = factor
    else {
        return false;
    };
    if args.is_some() {
        return false;
    }
    let parts: Vec<&Ident> = name.0.iter().filter_map(|p| p.as_ident()).collect();
    if parts.len() != name.0.len() {
        return false;
    }
    let (catalog, schema, view) = match parts.as_slice() {
        [catalog, schema, view] => (Some(catalog.value.clone()), *schema, *view),
        [schema, view] => (None, *schema, *view),
        _ => return false,
    };
    if !schema.value.eq_ignore_ascii_case("information_schema") {
        return false;
    }
    let Some(view_name) = TAG_VIEWS
        .iter()
        .find(|v| v.eq_ignore_ascii_case(&view.value))
    else {
        return false;
    };

    let literal = |value: String| {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
            Value::SingleQuotedString(value).into(),
        )))
    };
    let args_vec = std::iter::once(view_name.to_string())
        .chain(catalog)
        .map(literal)
        .collect();
    if alias.is_none() {
        *alias = Some(TableAlias {
            explicit: true,
            name: Ident::new(*view_name),
            columns: vec![],
            at: None,
        });
    }
    *name = ObjectName::from(vec![Ident::new(TAG_VIEW_FUNCTION)]);
    *args = Some(TableFunctionArgs {
        args: args_vec,
        settings: None,
    });
    true
}

/// Rewrite Spark's `explode(a)` and `posexplode(a)` select items into
/// DataFusion `unnest`, in every SELECT of `body` (set-operation branches
/// included; nested queries are reached by their own `post_visit_query`).
/// Returns true if any item was rewritten. See #877.
///
/// - `explode(a)` becomes `unnest(a) AS col`.
/// - `posexplode(a)` becomes two items, `unnest(range(0, n)) AS pos` and
///   `unnest(a) AS col` with `n = CAST(array_length(a) AS BIGINT)`.
///   DataFusion zips select-list unnests, so row `i` pairs position `i`
///   (0-based, BIGINT) with element `i`. A NULL or empty array gives no
///   rows, as in Spark; a NULL element is kept.
/// - A user alias is kept: `explode(a) AS x`, `posexplode(a) AS (p, x)`.
///   A single alias on `posexplode` names nothing Spark accepts, so it is
///   left for the planner to refuse.
/// - Only a whole select item is rewritten; a generator inside another
///   expression is not valid Spark and is left alone. The argument is
///   evaluated twice for `posexplode`, so it should be deterministic.
/// - `explode` of a MAP and the `_outer` variants are not handled.
fn rewrite_spark_explode(body: &mut SetExpr) -> bool {
    let select = match body {
        SetExpr::Select(s) => s.as_mut(),
        SetExpr::SetOperation { left, right, .. } => {
            let l = rewrite_spark_explode(left.as_mut());
            let r = rewrite_spark_explode(right.as_mut());
            return l || r;
        }
        _ => return false,
    };
    let generator_arg = |expr: &Expr, name: &str| -> Option<Expr> {
        let Expr::Function(func) = expr else {
            return None;
        };
        if !function_name_is(func, name) || func.over.is_some() || func.filter.is_some() {
            return None;
        }
        let FunctionArguments::List(list) = &func.args else {
            return None;
        };
        match list.args.as_slice() {
            [FunctionArg::Unnamed(FunctionArgExpr::Expr(arg))] if list.clauses.is_empty() => {
                Some(arg.clone())
            }
            _ => None,
        }
    };
    let positions = |arg: Expr| -> Expr {
        let len = Expr::Cast {
            kind: CastKind::Cast,
            expr: Box::new(call("array_length", arg)),
            data_type: SqlDataType::BigInt(None),
            format: None,
        };
        let range = Expr::Function(Function {
            name: ObjectName::from(vec![Ident::new("range")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: None,
                args: vec![
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::value(Value::Number(
                        "0".to_string(),
                        false,
                    )))),
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(len)),
                ],
                clauses: vec![],
            }),
            filter: None,
            null_treatment: None,
            over: None,
            within_group: vec![],
        });
        call("unnest", range)
    };

    let mut changed = false;
    let mut out = Vec::with_capacity(select.projection.len() + 1);
    for item in std::mem::take(&mut select.projection) {
        let (expr, aliases) = match &item {
            SelectItem::UnnamedExpr(e) => (e, None),
            SelectItem::ExprWithAlias { expr, alias } => (expr, Some(vec![alias.clone()])),
            SelectItem::ExprWithAliases { expr, aliases } => (expr, Some(aliases.clone())),
            _ => {
                out.push(item);
                continue;
            }
        };
        if let Some(arg) = generator_arg(expr, "explode") {
            let alias = match aliases.as_deref() {
                None => Ident::new("col"),
                Some([a]) => a.clone(),
                Some(_) => {
                    out.push(item);
                    continue;
                }
            };
            out.push(SelectItem::ExprWithAlias {
                expr: call("unnest", arg),
                alias,
            });
            changed = true;
        } else if let Some(arg) = generator_arg(expr, "posexplode") {
            let (pos, col) = match aliases.as_deref() {
                None => (Ident::new("pos"), Ident::new("col")),
                Some([p, c]) => (p.clone(), c.clone()),
                Some(_) => {
                    out.push(item);
                    continue;
                }
            };
            out.push(SelectItem::ExprWithAlias {
                expr: positions(arg.clone()),
                alias: pos,
            });
            out.push(SelectItem::ExprWithAlias {
                expr: call("unnest", arg),
                alias: col,
            });
            changed = true;
        } else {
            out.push(item);
        }
    }
    select.projection = out;
    changed
}

/// Translate a `FETCH FIRST n ROW[S] {ONLY|WITH TIES}` clause that DataFusion
/// rejects (it plans only `LIMIT`, returning `not_impl_err!("FETCH clause is
/// not supported yet")` for any `query.fetch`). Returns true when the query was
/// rewritten. See #319.
///
/// - `ONLY` (and the count-less `FETCH FIRST ROW`) maps to `LIMIT n`, always.
/// - `WITH TIES` maps to a `RANK() OVER (ORDER BY ...) <= n` subquery, which
///   reproduces standard top-N-with-ties. It fires only on a tractable shape
///   (plain `SELECT`, an explicit projection whose items are all nameable,
///   `ORDER BY` present, no `LIMIT`/`OFFSET`); on any other shape it leaves
///   `query.fetch` untouched so DataFusion emits its own error rather than
///   risk a silently-wrong rewrite.
/// - `PERCENT` is left untouched (unsupported).
fn rewrite_fetch_clause(query: &mut Query) -> bool {
    let Some(fetch) = query.fetch.as_ref() else {
        return false;
    };
    if fetch.percent {
        return false;
    }
    let with_ties = fetch.with_ties;
    let quantity = fetch.quantity.clone();

    if with_ties {
        rewrite_fetch_with_ties(query, quantity)
    } else {
        rewrite_fetch_only(query, quantity)
    }
}

/// `FETCH FIRST n ROWS ONLY` -> `LIMIT n`, preserving any existing `OFFSET`.
fn rewrite_fetch_only(query: &mut Query, quantity: Option<Expr>) -> bool {
    // A query carrying the MySQL `LIMIT o, l` form alongside FETCH is too
    // unusual to reason about; leave it for DataFusion.
    if matches!(
        query.limit_clause,
        Some(LimitClause::OffsetCommaLimit { .. })
    ) {
        return false;
    }
    // `FETCH FIRST ROW ONLY` with no count means one row.
    let limit = quantity.unwrap_or_else(|| int_literal_expr(1));
    let (offset, limit_by) = match query.limit_clause.take() {
        Some(LimitClause::LimitOffset {
            offset, limit_by, ..
        }) => (offset, limit_by),
        _ => (None, Vec::new()),
    };
    query.limit_clause = Some(LimitClause::LimitOffset {
        limit: Some(limit),
        offset,
        limit_by,
    });
    query.fetch = None;
    true
}

/// `... ORDER BY k FETCH FIRST n ROWS WITH TIES` ->
/// `SELECT <cols> FROM (SELECT <cols>, RANK() OVER (ORDER BY k) AS r FROM ...)
///  WHERE r <= n ORDER BY k`, the standard top-N-with-ties translation. Gated
/// to a shape we can rewrite faithfully; returns false (leaving FETCH alone)
/// otherwise.
fn rewrite_fetch_with_ties(query: &mut Query, quantity: Option<Expr>) -> bool {
    // WITH TIES needs an explicit count and no competing LIMIT/OFFSET.
    let Some(quantity) = quantity else {
        return false;
    };
    if query.limit_clause.is_some() {
        return false;
    }
    // ORDER BY is required for WITH TIES (Trino rejects it without one).
    let Some(order_by) = query.order_by.as_ref() else {
        return false;
    };
    let OrderByKind::Expressions(order_exprs) = &order_by.kind else {
        return false;
    };
    if order_exprs.is_empty() {
        return false;
    }
    // Plain SELECT body only.
    let SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    // Every projection item must be nameable so the outer query can re-select
    // exactly the original columns (excluding the synthetic rank). Wildcards
    // and unaliased compound/computed expressions are declined.
    let mut out_names: Vec<String> = Vec::with_capacity(select.projection.len());
    for item in &select.projection {
        match item {
            SelectItem::UnnamedExpr(Expr::Identifier(id)) => out_names.push(id.value.clone()),
            SelectItem::ExprWithAlias { alias, .. } => out_names.push(alias.value.clone()),
            _ => return false,
        }
    }
    if out_names.is_empty() {
        return false;
    }

    let order_str = order_exprs
        .iter()
        .map(|e| e.to_string())
        .collect::<Vec<_>>()
        .join(", ");

    // Build the `RANK() OVER (ORDER BY ...) AS __sqe_ties_rank` projection item
    // via the parser rather than hand-assembling the Function AST.
    let rank_probe = format!("SELECT RANK() OVER (ORDER BY {order_str}) AS __sqe_ties_rank");
    let Ok(mut rank_stmts) = Parser::parse_sql(&GenericDialect {}, &rank_probe) else {
        return false;
    };
    let rank_item = match rank_stmts.pop() {
        Some(Statement::Query(q)) => match *q.body {
            SetExpr::Select(s) if s.projection.len() == 1 => s.projection.into_iter().next(),
            _ => None,
        },
        _ => None,
    };
    let Some(rank_item) = rank_item else {
        return false;
    };

    // Inner query: the original SELECT with the rank column appended, carrying
    // forward any WITH; the ORDER BY / FETCH live on the outer query.
    let mut inner_select = select.clone();
    inner_select.projection.push(rank_item);
    let inner_query = Query {
        with: query.with.clone(),
        body: Box::new(SetExpr::Select(inner_select)),
        order_by: None,
        limit_clause: None,
        fetch: None,
        locks: vec![],
        for_clause: None,
        settings: None,
        format_clause: None,
        pipe_operators: vec![],
    };

    let names_str = out_names.join(", ");
    // Order the outer query by the synthetic rank, not the original order key:
    // the inner subquery projects only `out_names + __sqe_ties_rank`, so the
    // order column (e.g. `committed_at` in `SELECT snapshot_id ... ORDER BY
    // committed_at`) is not exposed and `ORDER BY committed_at` here would fail
    // resolution. `RANK()` is monotonic with the order key (it carries the
    // ASC/DESC/NULLS direction from `order_str` into its OVER clause), so
    // ordering by the rank reproduces the user's ordering; within-tie order is
    // unspecified under WITH TIES regardless. See #319.
    let wrap_sql = format!(
        "SELECT {names} FROM ({inner}) AS __sqe_ties \
         WHERE __sqe_ties_rank <= {n} ORDER BY __sqe_ties_rank",
        names = names_str,
        inner = inner_query,
        n = quantity,
    );
    let Ok(mut stmts) = Parser::parse_sql(&GenericDialect {}, &wrap_sql) else {
        return false;
    };
    if stmts.is_empty() {
        return false;
    }
    let Statement::Query(wrap_query) = stmts.remove(0) else {
        return false;
    };
    *query = *wrap_query;
    true
}

/// Rewrite a field access by dot that follows a subscript, `l[1].b`, to the
/// subscript form `l[1]['b']`.
///
/// DataFusion folds the leading `a.b.c` run of a field-access chain into a
/// compound identifier, but plans any later `.b` only when `b` is a string
/// literal: `l[1].b` fails with "Dot access not supported for non-string
/// expr". Trino and Spark accept it. A dot on a parenthesised root, `(s).a`,
/// fails the same way. Every such `.b` becomes `['b']`, which DataFusion
/// plans as the same named struct field access. An unquoted name is
/// lowercased as DataFusion folds identifiers; a quoted one keeps its case.
/// Returns true if the rewrite fired.
fn rewrite_dot_after_subscript(expr: &mut Expr) -> bool {
    let Expr::CompoundFieldAccess { root, access_chain } = expr else {
        return false;
    };
    // The leading dots after an identifier root name a column (or a table
    // and its column); DataFusion resolves those itself.
    let skip = if matches!(**root, Expr::Identifier(_)) {
        access_chain
            .iter()
            .position(|a| !matches!(a, AccessExpr::Dot(Expr::Identifier(_))))
            .unwrap_or(access_chain.len())
    } else {
        0
    };
    let mut fired = false;
    for access in access_chain.iter_mut().skip(skip) {
        let AccessExpr::Dot(Expr::Identifier(ident)) = access else {
            continue;
        };
        let name = if ident.quote_style.is_some() {
            ident.value.clone()
        } else {
            ident.value.to_ascii_lowercase()
        };
        *access = AccessExpr::Subscript(Subscript::Index {
            index: Expr::Value(Value::SingleQuotedString(name).into()),
        });
        fired = true;
    }
    fired
}

/// A bare unsigned integer literal expression.
fn int_literal_expr(n: u64) -> Expr {
    Expr::Value(Value::Number(n.to_string(), false).into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cast_as_json_rewritten_to_to_json() {
        let out = rewrite_trino_compat("SELECT CAST(123 AS JSON)");
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("to_json"),
            "expected to_json in rewritten SQL, got: {out}"
        );
        assert!(
            !lower.contains("as json"),
            "expected `AS JSON` to be removed, got: {out}"
        );
    }

    #[test]
    fn cast_as_json_with_complex_expr() {
        // The expression inside the CAST should round-trip intact.
        let out = rewrite_trino_compat("SELECT CAST(a + b * 2 AS JSON) FROM t");
        let lower = out.to_ascii_lowercase();
        assert!(lower.contains("to_json"));
        assert!(out.contains("a + b * 2"), "operands should survive: {out}");
    }

    #[test]
    fn nested_cast_as_json() {
        // Nested CASTs: outer is AS JSON, inner is AS BIGINT.
        let out = rewrite_trino_compat("SELECT CAST(CAST(x AS BIGINT) AS JSON) FROM t");
        let lower = out.to_ascii_lowercase();
        assert!(lower.contains("to_json"), "outer cast missing: {out}");
        assert!(lower.contains("cast"), "inner cast removed: {out}");
        assert!(lower.contains("bigint"), "BIGINT type removed: {out}");
    }

    #[test]
    fn cast_of_json_value_is_the_identity() {
        let out = rewrite_trino_compat("SELECT CAST(json_parse(s) AS JSON) FROM t");
        assert_eq!(out, "SELECT json_parse(s) FROM t");
        let out = rewrite_trino_compat("SELECT CAST(json_extract(s, '$.a') AS JSON) FROM t");
        assert_eq!(out, "SELECT json_extract(s, '$.a') FROM t");
        let out = rewrite_trino_compat("SELECT CAST(CAST(x AS JSON) AS JSON) FROM t");
        assert_eq!(out, "SELECT to_json(x) FROM t");
    }

    /// An array literal of JSON values goes to the function that embeds the
    /// elements (#848); any other element keeps `to_json`.
    #[test]
    fn cast_of_array_of_json_embeds_the_elements() {
        let out =
            rewrite_trino_compat(r#"SELECT CAST(ARRAY[json_parse('{"a":1}'), NULL] AS JSON)"#);
        assert_eq!(
            out,
            r#"SELECT __sqe_json_array_of_json(ARRAY[json_parse('{"a":1}'), NULL])"#
        );
        let out = rewrite_trino_compat(
            "SELECT CAST(ARRAY[CAST(ARRAY[json_parse(s)] AS JSON)] AS JSON) FROM t",
        );
        assert_eq!(
            out,
            "SELECT __sqe_json_array_of_json(ARRAY[__sqe_json_array_of_json(ARRAY[json_parse(s)])]) FROM t"
        );
        let out = rewrite_trino_compat("SELECT CAST(ARRAY[json_parse(s), s] AS JSON) FROM t");
        assert_eq!(out, "SELECT to_json(ARRAY[json_parse(s), s]) FROM t");
        let out = rewrite_trino_compat("SELECT CAST(ARRAY[NULL] AS JSON)");
        assert_eq!(out, "SELECT to_json(ARRAY[NULL])");
    }

    #[test]
    fn no_cast_returns_input_unchanged() {
        let sql = "SELECT a, b FROM t WHERE c > 5";
        let out = rewrite_trino_compat(sql);
        assert_eq!(out, sql);
    }

    #[test]
    fn unparseable_input_returns_input_unchanged() {
        // Not even valid SQL; the rewriter must not panic and should
        // return the input verbatim so DataFusion produces its own error.
        let sql = "this is not SQL { @ }";
        let out = rewrite_trino_compat(sql);
        assert_eq!(out, sql);
    }

    #[test]
    fn other_cast_types_unchanged() {
        // Only AS JSON is rewritten. CAST AS BIGINT etc. must stay intact.
        let out = rewrite_trino_compat("SELECT CAST('123' AS BIGINT)");
        assert!(
            out.to_ascii_lowercase().contains("cast")
                && out.to_ascii_lowercase().contains("bigint"),
            "non-JSON CAST should be preserved: {out}"
        );
    }

    #[test]
    fn cast_as_json_in_where_clause() {
        let out = rewrite_trino_compat("SELECT 1 FROM t WHERE CAST(payload AS JSON) IS NOT NULL");
        assert!(
            out.to_ascii_lowercase().contains("to_json"),
            "WHERE-clause CAST should be rewritten: {out}"
        );
    }

    // ─── max(x, n) / min(x, n) -> max_n / min_n ────────────────────────────

    #[test]
    fn two_argument_max_min_become_max_n_min_n() {
        let out = rewrite_trino_compat("SELECT max(x, 2), min(y, 3) FROM t");
        assert!(out.contains("max_n(x, 2)"), "{out}");
        assert!(out.contains("min_n(y, 3)"), "{out}");
    }

    #[test]
    fn one_argument_max_min_are_untouched() {
        let out = rewrite_trino_compat("SELECT max(x), min(y) FROM t");
        assert!(out.contains("max(x)") && out.contains("min(y)"), "{out}");
        assert!(!out.contains("max_n") && !out.contains("min_n"), "{out}");
    }

    #[test]
    fn windowed_two_argument_max_is_untouched() {
        let out = rewrite_trino_compat("SELECT max(x, 2) OVER (PARTITION BY g) FROM t");
        assert!(!out.contains("max_n"), "{out}");
        assert!(out.contains("max(x, 2) OVER"), "{out}");
    }

    // ─── CAST AS VARBINARY -> BYTEA (#339) ─────────────────────────────────

    #[test]
    fn cast_as_varbinary_rewritten_to_bytea() {
        let out = rewrite_trino_compat("SELECT CAST('abc' AS VARBINARY)");
        let lower = out.to_ascii_lowercase();
        assert!(lower.contains("bytea"), "expected BYTEA target: {out}");
        assert!(
            !lower.contains("varbinary"),
            "VARBINARY should be gone: {out}"
        );
    }

    #[test]
    fn cast_as_binary_rewritten_to_bytea() {
        let out = rewrite_trino_compat("SELECT CAST(x AS BINARY) FROM t");
        let lower = out.to_ascii_lowercase();
        assert!(lower.contains("bytea"), "expected BYTEA target: {out}");
    }

    #[test]
    fn cast_as_varbinary_preserves_inner_expr() {
        let out = rewrite_trino_compat("SELECT CAST(from_hex(h) AS VARBINARY) FROM t");
        assert!(
            out.contains("from_hex(h)"),
            "inner expr should survive: {out}"
        );
        assert!(out.to_ascii_lowercase().contains("bytea"));
    }

    // ─── listagg WITHIN GROUP -> string_agg (#340) ─────────────────────────

    #[test]
    fn listagg_within_group_rewritten_to_string_agg() {
        let out = rewrite_trino_compat(
            "SELECT listagg(name, ',') WITHIN GROUP (ORDER BY name) FROM nation",
        );
        let lower = out.to_ascii_lowercase();
        assert!(lower.contains("string_agg"), "expected string_agg: {out}");
        assert!(
            !lower.contains("within group"),
            "WITHIN GROUP should be gone: {out}"
        );
        assert!(
            lower.contains("order by name"),
            "ordering should move inline: {out}"
        );
    }

    #[test]
    fn try_division_guards_divisor_with_nullif() {
        let out = rewrite_trino_compat("SELECT try(1/0)");
        let lower = out.to_ascii_lowercase();
        assert!(!lower.contains("try("), "try wrapper should be gone: {out}");
        assert!(
            lower.contains("nullif(0, 0)"),
            "divisor guard missing: {out}"
        );
    }

    #[test]
    fn try_cast_becomes_try_cast() {
        let out = rewrite_trino_compat("SELECT try(CAST('x' AS integer))");
        let lower = out.to_ascii_lowercase();
        assert!(!lower.contains("try("), "try wrapper should be gone: {out}");
        assert!(
            lower.contains("try_cast('x' as int"),
            "cast not made safe: {out}"
        );
    }

    #[test]
    fn try_of_safe_expression_unwraps() {
        let out = rewrite_trino_compat("SELECT try(1+1)");
        assert!(!out.to_ascii_lowercase().contains("try"), "{out}");
        assert!(out.contains("1 + 1"), "{out}");
    }

    #[test]
    fn try_nested_operations_all_guarded() {
        let out = rewrite_trino_compat("SELECT try(CAST(a AS bigint) / b % c) FROM t");
        let lower = out.to_ascii_lowercase();
        assert!(lower.contains("try_cast(a as bigint"), "{out}");
        assert!(lower.contains("nullif(b, 0)"), "{out}");
        assert!(lower.contains("nullif(c, 0)"), "{out}");
    }

    #[test]
    fn try_cast_function_untouched() {
        // `try_cast(...)` already works; the rewriter must not touch it.
        let sql = "SELECT try_cast('x' AS integer)";
        assert_eq!(rewrite_trino_compat(sql), sql);
    }

    #[test]
    fn quoted_try_column_function_untouched() {
        // A quoted "try" is a genuine user function/column, not the wrapper.
        let sql = "SELECT \"try\"(x) FROM t";
        assert_eq!(rewrite_trino_compat(sql), sql);
    }

    /// DataFusion 55 applies a `WITH RECURSIVE t(n)` column list itself
    /// (#348), so the SQL reaches it unchanged. Semantics: sqe-catalog
    /// `native_trino_syntax`.
    #[test]
    fn recursive_cte_passes_through_unchanged() {
        let sql = "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM t WHERE n < 5) \
                   SELECT count(*) FROM t";
        assert_eq!(rewrite_trino_compat(sql), sql);
    }

    #[test]
    fn unnest_with_ordinality_becomes_row_number_derived_table() {
        let out =
            rewrite_trino_compat("SELECT * FROM UNNEST(ARRAY[1,2]) WITH ORDINALITY AS t(x, n)");
        let lower = out.to_ascii_lowercase();
        assert!(!lower.contains("ordinality"), "{out}");
        assert!(lower.contains("row_number() over () as n"), "{out}");
        assert!(
            lower.contains("unnest(array[1, 2]) as __sqe_unnest (x)"),
            "{out}"
        );
        assert!(lower.contains(") as t"), "{out}");
    }

    #[test]
    fn unnest_ordinality_correlated_left_alone() {
        // A column reference in the array expr means the factor is
        // correlated; a global row number would be wrong, so no rewrite.
        let sql = "SELECT * FROM tbl, UNNEST(tbl.arr) WITH ORDINALITY AS t(x, n)";
        assert_eq!(rewrite_trino_compat(sql), sql);
    }

    #[test]
    fn unnest_ordinality_without_alias_columns_left_alone() {
        let sql = "SELECT * FROM UNNEST(ARRAY[1,2]) WITH ORDINALITY AS t";
        assert_eq!(rewrite_trino_compat(sql), sql);
    }

    #[test]
    fn unnest_without_ordinality_untouched() {
        let sql = "SELECT * FROM UNNEST(ARRAY[1,2]) AS t(x)";
        assert_eq!(rewrite_trino_compat(sql), sql);
    }

    #[test]
    fn posexplode_becomes_pos_and_col_unnests() {
        let out = rewrite_trino_compat("SELECT id, posexplode(a) FROM t");
        assert_eq!(
            out,
            "SELECT id, unnest(range(0, CAST(array_length(a) AS BIGINT))) AS pos, \
             unnest(a) AS col FROM t"
        );
    }

    #[test]
    fn posexplode_keeps_a_two_name_alias() {
        let out = rewrite_trino_compat("SELECT posexplode(a) AS (p, v) FROM t");
        assert!(out.contains(") AS p, unnest(a) AS v FROM t"), "{out}");
    }

    #[test]
    fn explode_becomes_unnest_named_col() {
        assert_eq!(
            rewrite_trino_compat("SELECT explode(a) FROM t"),
            "SELECT unnest(a) AS col FROM t"
        );
        assert_eq!(
            rewrite_trino_compat("SELECT explode(a) AS x FROM t"),
            "SELECT unnest(a) AS x FROM t"
        );
    }

    #[test]
    fn explode_in_subquery_and_union_branch_rewritten() {
        let out = rewrite_trino_compat(
            "SELECT * FROM (SELECT explode(a) FROM t) UNION ALL SELECT explode(b) FROM u",
        );
        assert!(!out.contains("explode"), "{out}");
        assert_eq!(out.matches("unnest(").count(), 2, "{out}");
    }

    #[test]
    fn explode_inside_an_expression_or_quoted_untouched() {
        for sql in [
            "SELECT explode(a) + 1 FROM t",
            "SELECT \"explode\"(a) FROM t",
            "SELECT posexplode(a) AS p FROM t",
            "SELECT explode_count FROM t",
        ] {
            assert_eq!(rewrite_trino_compat(sql), sql);
        }
    }

    #[test]
    fn listagg_without_within_group_untouched_by_this_rewrite() {
        // No WITHIN GROUP -> this rewrite must not fire (listagg is a UDF alias
        // that already works). The text should be unchanged.
        let sql = "SELECT listagg(name, ',') FROM nation";
        let out = rewrite_trino_compat(sql);
        assert_eq!(out, sql, "bare listagg should be left alone: {out}");
    }

    #[test]
    fn percentile_cont_within_group_not_rewritten() {
        // Genuine ordered-set aggregates keep their WITHIN GROUP clause.
        let out =
            rewrite_trino_compat("SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM t");
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("within group"),
            "WITHIN GROUP must survive: {out}"
        );
        assert!(
            !lower.contains("string_agg"),
            "must not become string_agg: {out}"
        );
    }

    // ─── information_schema tag views ──────────────────────────────────────

    #[test]
    fn tag_views_rewrite_to_the_function() {
        let cases = [
            (
                "SELECT * FROM cat.information_schema.column_tags",
                "SELECT * FROM sqe_information_schema_tags('column_tags', 'cat') AS column_tags",
            ),
            (
                "SELECT * FROM information_schema.schema_tags",
                "SELECT * FROM sqe_information_schema_tags('schema_tags') AS schema_tags",
            ),
            (
                "SELECT c.tag_value FROM \"Cat\".information_schema.CATALOG_TAGS AS c",
                "SELECT c.tag_value FROM sqe_information_schema_tags('catalog_tags', 'Cat') AS c",
            ),
            (
                "SELECT column_tags.tag_name FROM cat.information_schema.column_tags \
                 WHERE column_tags.schema_name = 's'",
                "SELECT column_tags.tag_name FROM sqe_information_schema_tags('column_tags', 'cat') \
                 AS column_tags WHERE column_tags.schema_name = 's'",
            ),
        ];
        for (sql, want) in cases {
            assert_eq!(rewrite_trino_compat(sql), want, "{sql}");
        }
    }

    #[test]
    fn other_tables_are_not_tag_views() {
        for sql in [
            "SELECT * FROM cat.information_schema.columns",
            "SELECT * FROM cat.sales.column_tags",
            "SELECT * FROM column_tags",
            "SELECT * FROM a.b.information_schema.column_tags",
        ] {
            assert_eq!(rewrite_trino_compat(sql), sql);
        }
    }

    // ─── Metadata $-syntax rewriter ────────────────────────────────────────

    #[test]
    fn dollar_snapshots_single_quoted_full_name() {
        // Full name in one quoted ident: "ns.t$snapshots"
        let out = rewrite_trino_compat(r#"SELECT * FROM "ns.t$snapshots""#);
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("table_snapshots('ns', 't')"),
            "expected TVF call, got: {out}"
        );
        assert!(
            !lower.contains("$snapshots"),
            "$snapshots literal should be gone: {out}"
        );
    }

    #[test]
    fn dollar_snapshots_split_quoted_idents() {
        // Two quoted parts: "ns"."t$snapshots"
        let out = rewrite_trino_compat(r#"SELECT * FROM "ns"."t$snapshots""#);
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("table_snapshots('ns', 't')"),
            "expected TVF call, got: {out}"
        );
    }

    #[test]
    fn dollar_manifests_history_partitions_files_refs() {
        // Each suffix maps to a different TVF.
        let cases = [
            ("manifests", "table_manifests"),
            ("history", "table_history"),
            ("partitions", "table_partitions"),
            ("files", "table_files"),
            ("refs", "table_refs"),
        ];
        for (suffix, tvf) in cases {
            let sql = format!(r#"SELECT * FROM "ns.t${suffix}""#);
            let out = rewrite_trino_compat(&sql);
            let lower = out.to_ascii_lowercase();
            assert!(
                lower.contains(&format!("{tvf}('ns', 't')")),
                "expected {tvf}('ns', 't') for ${suffix}, got: {out}"
            );
        }
    }

    #[test]
    fn dollar_suffix_case_insensitive() {
        // Uppercase suffix should still match.
        let out = rewrite_trino_compat(r#"SELECT * FROM "ns.t$SNAPSHOTS""#);
        assert!(
            out.to_ascii_lowercase()
                .contains("table_snapshots('ns', 't')"),
            "uppercase suffix should match, got: {out}"
        );
    }

    #[test]
    fn unknown_dollar_suffix_left_alone() {
        // `$wat` is not a known metadata table; the rewriter must not fire.
        // sqlparser may or may not parse this; either way the result must
        // not contain a TVF call.
        let out = rewrite_trino_compat(r#"SELECT * FROM "ns.t$wat""#);
        assert!(
            !out.to_ascii_lowercase().contains("table_wat("),
            "unknown $suffix should be left alone, got: {out}"
        );
    }

    #[test]
    fn dollar_in_normal_table_name_left_alone() {
        // No $<known_kind> suffix means no rewrite. `t$snapshots_archive`
        // does not match the suffix list and must be preserved.
        let out = rewrite_trino_compat(r#"SELECT * FROM "ns.t$snapshots_archive""#);
        assert!(
            !out.to_ascii_lowercase().contains("table_snapshots("),
            "non-suffix dollar should not trigger rewrite: {out}"
        );
    }

    #[test]
    fn no_namespace_dollar_table_left_alone() {
        // Single-segment `"t$snapshots"` cannot become a TVF call (no ns).
        // Leave it alone so DataFusion produces a table-not-found error.
        let out = rewrite_trino_compat(r#"SELECT * FROM "t$snapshots""#);
        assert!(
            !out.to_ascii_lowercase().contains("table_snapshots("),
            "single-segment $-table should not be rewritten: {out}"
        );
    }

    #[test]
    fn fetch_first_only_becomes_limit() {
        let out = rewrite_trino_compat("SELECT x FROM t FETCH FIRST 5 ROWS ONLY");
        let lower = out.to_ascii_lowercase();
        assert!(lower.contains("limit 5"), "ONLY should map to LIMIT: {out}");
        assert!(!lower.contains("fetch"), "FETCH should be gone: {out}");
    }

    #[test]
    fn fetch_first_only_no_count_is_limit_one() {
        let out = rewrite_trino_compat("SELECT x FROM t FETCH FIRST ROW ONLY");
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("limit 1"),
            "count-less ONLY is LIMIT 1: {out}"
        );
    }

    #[test]
    fn fetch_only_preserves_offset() {
        let out = rewrite_trino_compat("SELECT x FROM t OFFSET 5 ROWS FETCH FIRST 2 ROWS ONLY");
        let lower = out.to_ascii_lowercase();
        assert!(lower.contains("limit 2"), "ONLY -> LIMIT: {out}");
        assert!(lower.contains("offset 5"), "OFFSET must survive: {out}");
        assert!(!lower.contains("fetch"), "FETCH gone: {out}");
    }

    #[test]
    fn fetch_with_ties_becomes_rank_subquery() {
        // This is the exact failing shape from #319: the ORDER BY column
        // (`committed_at`) is NOT in the SELECT list (`snapshot_id`). The inner
        // subquery only projects `snapshot_id` + the rank, so the outer ORDER BY
        // must reference the rank, not `committed_at` (which would fail to
        // resolve against the subquery and re-break testRollbackToSnapshot).
        let out = rewrite_trino_compat(
            "SELECT snapshot_id FROM t WHERE p IS NOT NULL ORDER BY committed_at FETCH FIRST 1 ROW WITH TIES",
        );
        let lower = out.to_ascii_lowercase();
        assert!(lower.contains("rank() over"), "WITH TIES needs RANK: {out}");
        assert!(lower.contains("__sqe_ties_rank <= 1"), "rank filter: {out}");
        assert!(!lower.contains("fetch"), "FETCH gone: {out}");
        // The original predicate and projection survive.
        assert!(lower.contains("snapshot_id"), "projection kept: {out}");
        assert!(lower.contains("p is not null"), "WHERE kept: {out}");
        // Regression guard (#319): the outer ORDER BY rides on the synthetic
        // rank column, which the subquery exposes; it must not order by the
        // dropped order key. `committed_at` still appears once inside RANK's
        // OVER clause, so assert the outer ordering specifically.
        assert!(
            lower.contains("order by __sqe_ties_rank"),
            "outer ORDER BY uses the rank, not the dropped order column: {out}"
        );
        assert_eq!(
            lower.matches("committed_at").count(),
            1,
            "committed_at appears only inside RANK's OVER, not the outer ORDER BY: {out}"
        );
    }

    #[test]
    fn fetch_with_ties_without_order_by_left_alone() {
        // WITH TIES has no meaning without ORDER BY; leave it for the planner.
        let sql = "SELECT x FROM t FETCH FIRST 1 ROW WITH TIES";
        let out = rewrite_trino_compat(sql);
        assert!(
            out.to_ascii_lowercase().contains("fetch"),
            "no ORDER BY -> not rewritten: {out}"
        );
    }

    #[test]
    fn fetch_with_ties_wildcard_left_alone() {
        // `SELECT *` cannot be re-projected in the outer query without leaking
        // the synthetic rank column, so the rewrite declines.
        let sql = "SELECT * FROM t ORDER BY x FETCH FIRST 1 ROW WITH TIES";
        let out = rewrite_trino_compat(sql);
        assert!(
            out.to_ascii_lowercase().contains("fetch"),
            "wildcard projection -> not rewritten: {out}"
        );
    }

    #[test]
    fn fetch_percent_left_alone() {
        let sql = "SELECT x FROM t ORDER BY x FETCH FIRST 10 PERCENT ROWS ONLY";
        let out = rewrite_trino_compat(sql);
        assert!(
            out.to_ascii_lowercase().contains("fetch"),
            "PERCENT is unsupported -> not rewritten: {out}"
        );
    }

    #[test]
    fn dollar_table_with_alias() {
        // Aliasing the metadata table should be preserved through rewrite.
        let out = rewrite_trino_compat(r#"SELECT s.committed_at FROM "ns.t$snapshots" AS s"#);
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("table_snapshots('ns', 't')"),
            "expected TVF call, got: {out}"
        );
        // sqlparser preserves the AS alias through the rewrite.
        assert!(
            lower.contains(" s") || lower.contains("as s"),
            "alias should survive: {out}"
        );
    }

    #[test]
    fn dollar_table_combined_with_cast_as_json() {
        // Both rewriters should fire in one query.
        let out = rewrite_trino_compat(r#"SELECT CAST(snapshot_id AS JSON) FROM "ns.t$snapshots""#);
        let lower = out.to_ascii_lowercase();
        assert!(lower.contains("to_json"), "JSON cast missing: {out}");
        assert!(
            lower.contains("table_snapshots('ns', 't')"),
            "TVF call missing: {out}"
        );
    }

    #[test]
    fn dollar_table_three_segment_namespace() {
        // catalog.schema.table format: three quoted parts. Iceberg/Polaris
        // wants the bare schema as the namespace, not `catalog.schema`
        // (passing the catalog-qualified namespace made Polaris fail with
        // "table does not exist", #317), so the catalog moves to a third
        // argument.
        let out = rewrite_trino_compat(r#"SELECT * FROM "cat"."schema"."t$snapshots""#);
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("table_snapshots('schema', 't', 'cat')"),
            "catalog should be the third argument, got: {out}"
        );
    }

    #[test]
    fn dollar_table_three_segment_single_ident() {
        // The single-identifier dotted form splits the same way.
        let out = rewrite_trino_compat(r#"SELECT * FROM "cat.schema.t$snapshots""#);
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("table_snapshots('schema', 't', 'cat')"),
            "catalog should be the third argument in the single-ident form, got: {out}"
        );
    }

    // ── Grouping sets pass through (apache/datafusion#21570 fixed) ───────

    /// DataFusion 55 emits the grand-total row of an empty grouping set on
    /// empty input itself, so ROLLUP / CUBE / GROUPING SETS reach it as
    /// written. The old `(SELECT 1) LEFT JOIN q ON TRUE` wrap put a
    /// nested-loop join over every aggregate row (TPC-DS q67: 6.5M rows,
    /// ~1.9 s CPU). Semantics are covered in sqe-catalog
    /// `grouping_sets_empty_input`.
    #[test]
    fn grouping_set_queries_pass_through_unchanged() {
        for sql in [
            "SELECT a, SUM(b) FROM t GROUP BY ROLLUP(a) ORDER BY a LIMIT 10",
            "SELECT a, b, SUM(c) FROM t GROUP BY CUBE(a, b)",
            "SELECT a, b, SUM(c) FROM t GROUP BY GROUPING SETS ((a), (b), ())",
            "SELECT * FROM (SELECT a, SUM(b) AS s FROM t GROUP BY ROLLUP(a)) dw \
             WHERE s IS NOT NULL ORDER BY a LIMIT 100",
        ] {
            let out = rewrite_trino_compat(sql);
            let lower = out.to_ascii_lowercase();
            assert!(!lower.contains("__sqe_rollup_q"), "no wrap: {out}");
            assert!(!lower.contains("left join"), "no join added: {out}");
        }
    }

    // ── Expression-depth guard (SQL-01) ────────────────────────────────

    #[test]
    fn shallow_expression_passes_depth_check() {
        let stmts =
            Parser::parse_sql(&GenericDialect {}, "SELECT a OR b OR c FROM t").expect("parse");
        assert!(check_expression_depth(&stmts).is_ok());
    }

    #[test]
    fn deep_binary_chain_is_rejected_by_depth_check() {
        // A flat OR chain far past the cap parses cleanly (the parser's
        // recursion counter is not consumed by the infix loop) but builds a
        // very deep tree. The guard must reject it WITHOUT recursing deep
        // enough to overflow.
        let n = MAX_EXPRESSION_DEPTH + 200;
        let chain = std::iter::repeat_n("a", n).collect::<Vec<_>>().join(" OR ");
        let sql = format!("SELECT {chain} FROM t");
        let stmts = Parser::parse_sql(&GenericDialect {}, &sql).expect("parse");
        assert!(check_expression_depth(&stmts).is_err());
    }

    #[test]
    fn rewrite_trino_compat_does_not_overflow_on_deep_chain() {
        // The dollar fast-path trigger forces the rewriter past its skip, so
        // without the guard this would reach the recursive VisitMut and
        // overflow. With the guard it returns the SQL unchanged.
        let n = MAX_EXPRESSION_DEPTH + 500;
        let chain = std::iter::repeat_n("a", n).collect::<Vec<_>>().join(" OR ");
        // Embed a `$` so the cheap fast-path does not skip the walk.
        let sql = format!("SELECT {chain}, '$' AS marker FROM t");
        let out = rewrite_trino_compat(&sql);
        // No panic/abort; the deep input is returned untouched.
        assert_eq!(out, sql);
    }

    #[test]
    fn dot_after_a_subscript_becomes_a_named_subscript() {
        for (sql, want) in [
            ("SELECT l[1].b FROM t", "SELECT l[1]['b'] FROM t"),
            ("SELECT l[1].b.c FROM t", "SELECT l[1]['b']['c'] FROM t"),
            ("SELECT t.l[1].b FROM t", "SELECT t.l[1]['b'] FROM t"),
            (r#"SELECT s.a[1]."B" FROM t"#, "SELECT s.a[1]['B'] FROM t"),
            ("SELECT m['k'].B FROM t", "SELECT m['k']['b'] FROM t"),
            ("SELECT (s).a FROM t", "SELECT (s)['a'] FROM t"),
            (
                "SELECT l[1].b[2].c FROM t",
                "SELECT l[1]['b'][2]['c'] FROM t",
            ),
        ] {
            assert_eq!(rewrite_trino_compat(sql), want, "{sql}");
        }
    }

    #[test]
    fn a_leading_dot_run_is_left_to_the_planner() {
        // Table and column qualifiers, and a struct field reached by plain
        // dots, are a compound identifier DataFusion resolves itself.
        for sql in [
            "SELECT t.s.a FROM t",
            "SELECT s.a FROM t",
            "SELECT l[1] FROM t",
        ] {
            assert_eq!(rewrite_trino_compat(sql), sql);
        }
    }

    #[test]
    fn rewrites_bare_current_schema_to_call_form() {
        // sqlparser parses bare `current_schema` as a column identifier, so it
        // must be rewritten to `current_schema()` for the session UDF. (#1)
        let out = rewrite_trino_compat("SELECT current_schema");
        assert!(
            out.to_lowercase().contains("current_schema()"),
            "bare current_schema must become a call: {out}"
        );
    }

    #[test]
    fn quoted_current_schema_column_is_left_untouched() {
        // A quoted identifier is a real column reference, not the keyword.
        let out = rewrite_trino_compat(r#"SELECT "current_schema" FROM t"#);
        assert!(
            !out.contains("current_schema()"),
            "quoted column must not be rewritten: {out}"
        );
    }

    #[test]
    fn rewrites_bare_current_catalog_to_call_form() {
        // Under the DuckDB dialect (the coordinator session's parser
        // dialect) bare `current_catalog` parses as a column identifier, so
        // it must be rewritten to `current_catalog()` for the session UDF.
        let out = rewrite_trino_compat("SELECT current_catalog");
        assert!(
            out.to_lowercase().contains("current_catalog()"),
            "bare current_catalog must become a call: {out}"
        );
    }

    #[test]
    fn rewrites_bare_current_user_to_quoted_call() {
        // The Trino JDBC driver's getUserName() runs exactly this.
        for sql in ["SELECT current_user", "SELECT CURRENT_USER"] {
            let out = rewrite_trino_compat(sql);
            assert_eq!(out, r#"SELECT "current_user"()"#, "{sql}");
        }
        let out = rewrite_trino_compat(r#"SELECT "current_user" FROM t"#);
        assert_eq!(out, r#"SELECT "current_user" FROM t"#);
    }

    #[test]
    fn quoted_current_catalog_column_is_left_untouched() {
        // A quoted identifier is a real column reference, not the keyword.
        let out = rewrite_trino_compat(r#"SELECT "current_catalog" FROM t"#);
        assert!(
            !out.contains("current_catalog()"),
            "quoted column must not be rewritten: {out}"
        );
    }

    #[test]
    fn rewrites_cast_uuid_and_ipaddress_to_varchar() {
        // Trino UUID / IPADDRESS casts have no DataFusion equivalent; map to
        // VARCHAR so the read path succeeds. (#6)
        let out = rewrite_trino_compat("SELECT CAST(id AS UUID) FROM t").to_uppercase();
        assert!(out.contains("CAST(ID AS VARCHAR)"), "got: {out}");
        assert!(!out.contains("AS UUID"), "got: {out}");

        let out = rewrite_trino_compat("SELECT CAST(addr AS ipaddress) FROM t").to_uppercase();
        assert!(out.contains("CAST(ADDR AS VARCHAR)"), "got: {out}");
        assert!(!out.contains("IPADDRESS"), "got: {out}");
    }

    // ── _colN aliasing of unaliased expression columns (#8) ────────────

    #[test]
    fn anonymous_expression_gets_col0() {
        let out = alias_anonymous_select_columns("SELECT 1 + 1");
        assert!(out.contains("AS _col0"), "expected _col0 alias: {out}");
    }

    #[test]
    fn insert_source_columns_get_names_so_equal_literals_plan() {
        let out = alias_anonymous_select_columns("INSERT INTO t (a, b) SELECT 15, 15");
        assert!(out.contains("15 AS _col0, 15 AS _col1"), "{out}");
        let values = "INSERT INTO t VALUES (1, 1)";
        assert_eq!(alias_anonymous_select_columns(values), values);
    }

    #[test]
    fn col_index_is_absolute_select_position() {
        // Trino numbers by absolute position: plain `a` keeps its name, the
        // expression at position 1 becomes _col1, the literal at 2 becomes
        // _col2.
        let out = alias_anonymous_select_columns("SELECT a, 2 + 2, 'h' FROM t");
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("2 + 2 as _col1"),
            "expr should be _col1: {out}"
        );
        assert!(
            out.contains("'h' AS _col2"),
            "literal should be _col2: {out}"
        );
        // The plain column `a` is not aliased.
        assert!(
            !out.contains("a AS _col0"),
            "plain column must keep its name: {out}"
        );
    }

    #[test]
    fn aggregate_after_plain_column_is_col1() {
        // The canonical Trino case: SELECT a, count(*) -> a, _col1.
        let out = alias_anonymous_select_columns("SELECT a, count(*) FROM t GROUP BY a");
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("count(*) as _col1"),
            "count(*) should be _col1: {out}"
        );
    }

    #[test]
    fn explicit_alias_is_preserved() {
        let out = alias_anonymous_select_columns("SELECT 1 + 1 AS total, 2 * 2");
        assert!(
            out.contains("AS total"),
            "explicit alias must survive: {out}"
        );
        assert!(
            out.contains("AS _col1"),
            "second expr should be _col1: {out}"
        );
        assert!(
            !out.to_ascii_lowercase().contains("as _col0"),
            "aliased item keeps name: {out}"
        );
    }

    #[test]
    fn qualified_column_reference_is_not_aliased() {
        let out = alias_anonymous_select_columns("SELECT t.a, t.b FROM t");
        assert!(
            !out.to_ascii_lowercase().contains("_col"),
            "plain qualified columns must not be aliased: {out}"
        );
        // No rename fired -> input returned verbatim.
        assert_eq!(out, "SELECT t.a, t.b FROM t");
    }

    #[test]
    fn projection_with_wildcard_is_skipped() {
        // A wildcard makes following positions uncomputable, so the whole
        // projection is left alone.
        let sql = "SELECT *, 1 + 1 FROM t";
        let out = alias_anonymous_select_columns(sql);
        assert_eq!(
            out, sql,
            "wildcard projection must be left untouched: {out}"
        );
    }

    #[test]
    fn union_aliases_leftmost_select() {
        // Output column names come from the first branch of a UNION.
        let out = alias_anonymous_select_columns("SELECT 1 + 1 UNION SELECT 2 + 2");
        assert!(
            out.contains("AS _col0"),
            "leftmost select should be aliased: {out}"
        );
    }

    #[test]
    fn rewrites_json_literal_to_json_parse() {
        // Trino `JSON '<text>'` -> `json_parse('<text>')` (SQE stores JSON as
        // Utf8, and json_parse canonicalizes as Trino does); DataFusion
        // rejects the JSON typed string. (#7)
        let out = rewrite_trino_compat(r#"SELECT JSON '{"a": 1}' AS j"#);
        assert_eq!(out, r#"SELECT json_parse('{"a": 1}') AS j"#);
        // A cast of the literal is then the identity.
        let out = rewrite_trino_compat(r#"SELECT CAST(JSON '[1]' AS JSON)"#);
        assert_eq!(out, "SELECT json_parse('[1]')");
    }

    #[test]
    fn decimal_typed_literal_takes_precision_and_scale_from_its_digits() {
        let out = rewrite_trino_compat(
            "SELECT DECIMAL '12.34', DECIMAL '-5', DECIMAL '0.001', DECIMAL '007.50', DECIMAL '0'",
        );
        assert_eq!(
            out,
            "SELECT CAST('12.34' AS DECIMAL(4,2)), CAST('-5' AS DECIMAL(1,0)), \
             CAST('0.001' AS DECIMAL(3,3)), CAST('007.50' AS DECIMAL(3,2)), \
             CAST('0' AS DECIMAL(1,0))"
        );
        // An explicit precision wins.
        let out = rewrite_trino_compat("SELECT DECIMAL(10,2) '1.5'");
        assert_eq!(out, "SELECT CAST('1.5' AS DECIMAL(10,2))");
        // An exponent or unparseable text is left for DataFusion.
        let out = rewrite_trino_compat("SELECT DECIMAL '1e3', DECIMAL 'abc'");
        assert_eq!(out, "SELECT DECIMAL '1e3', DECIMAL 'abc'");
    }

    #[test]
    fn timestamp_literal_takes_its_precision_from_the_fraction_digits() {
        let out = rewrite_trino_compat(
            "SELECT TIMESTAMP '2024-01-01 10:00:00', TIMESTAMP '2024-01-01 10:00:00.1', \
             TIMESTAMP '2024-01-01 10:00:00.123', TIMESTAMP '2024-01-01 10:00:00.1234', \
             TIMESTAMP '2024-01-01 10:00:00.123456', TIMESTAMP '2024-01-01 10:00:00.1234567', \
             TIMESTAMP '2024-01-01 10:00:00.123456789', TIMESTAMP '2024-01-01 10:00'",
        );
        assert_eq!(
            out,
            "SELECT CAST('2024-01-01 10:00:00' AS TIMESTAMP(0)), \
             CAST('2024-01-01 10:00:00.1' AS TIMESTAMP(3)), \
             CAST('2024-01-01 10:00:00.123' AS TIMESTAMP(3)), \
             CAST('2024-01-01 10:00:00.1234' AS TIMESTAMP(6)), \
             CAST('2024-01-01 10:00:00.123456' AS TIMESTAMP(6)), \
             CAST('2024-01-01 10:00:00.1234567' AS TIMESTAMP(9)), \
             CAST('2024-01-01 10:00:00.123456789' AS TIMESTAMP(9)), \
             CAST('2024-01-01 10:00' AS TIMESTAMP(0))"
        );
    }

    #[test]
    fn timestamp_literal_with_a_zone_keeps_its_zone() {
        // (suffix as written, zone in the plan)
        for (zone, kept) in [
            ("UTC", "UTC"),
            ("Z", "UTC"),
            ("+00:00", "UTC"),
            ("+02:00", "+02:00"),
            ("Europe/Amsterdam", "Europe/Amsterdam"),
        ] {
            let sep = if zone == "Z" { "" } else { " " };
            let out = rewrite_trino_compat(&format!(
                "SELECT TIMESTAMP '2024-01-01 10:00:00.123{sep}{zone}'"
            ));
            assert_eq!(
                out,
                format!(
                    "SELECT arrow_cast(CAST('2024-01-01 10:00:00.123{sep}{zone}' AS \
                     TIMESTAMP(3) WITH TIME ZONE), 'Timestamp(Millisecond, Some(\"{kept}\"))')"
                ),
                "{zone}"
            );
        }
        let out = rewrite_trino_compat("SELECT TIMESTAMP WITH TIME ZONE '2024-01-01 10:00:00'");
        assert_eq!(
            out,
            "SELECT arrow_cast(CAST('2024-01-01 10:00:00' AS TIMESTAMP(0) WITH TIME ZONE), \
             'Timestamp(Second, Some(\"UTC\"))')"
        );
        // A zone that is not a plain identifier is never spliced into the
        // type string; the cast stays on the engine zone.
        let out = rewrite_trino_compat("SELECT TIMESTAMP '2024-01-01 10:00:00 a\"b)'");
        assert_eq!(
            out,
            "SELECT CAST('2024-01-01 10:00:00 a\"b)' AS TIMESTAMP(0) WITH TIME ZONE)"
        );
    }

    #[test]
    fn timestamp_literal_that_is_not_a_timestamp_is_left_alone() {
        let sql = "SELECT TIMESTAMP 'not a time', TIMESTAMP '2024-01-01 10:00:00.'";
        assert_eq!(rewrite_trino_compat(sql), sql);
    }

    #[test]
    fn bare_timestamp_cast_is_milliseconds_and_other_precisions_round_up() {
        let out = rewrite_trino_compat(
            "SELECT CAST(a AS TIMESTAMP), TRY_CAST(a AS TIMESTAMP WITH TIME ZONE), \
             CAST(a AS TIMESTAMP(0)), CAST(a AS TIMESTAMP(3)), CAST(a AS TIMESTAMP(6)), \
             CAST(a AS TIMESTAMP(9)), CAST(a AS TIMESTAMP(1)), CAST(a AS TIMESTAMP(2)), \
             CAST(a AS TIMESTAMP(4)), CAST(a AS TIMESTAMP(5)), CAST(a AS TIMESTAMP(7)), \
             CAST(a AS TIMESTAMP(8)), CAST(a AS TIMESTAMP(12))",
        );
        assert_eq!(
            out,
            "SELECT CAST(a AS TIMESTAMP(3)), TRY_CAST(a AS TIMESTAMP(3) WITH TIME ZONE), \
             CAST(a AS TIMESTAMP(0)), CAST(a AS TIMESTAMP(3)), CAST(a AS TIMESTAMP(6)), \
             CAST(a AS TIMESTAMP(9)), CAST(a AS TIMESTAMP(3)), CAST(a AS TIMESTAMP(3)), \
             CAST(a AS TIMESTAMP(6)), CAST(a AS TIMESTAMP(6)), CAST(a AS TIMESTAMP(9)), \
             CAST(a AS TIMESTAMP(9)), CAST(a AS TIMESTAMP(9))"
        );
    }

    /// Column types in DDL are not rewritten: `timestamp` stays the
    /// microsecond column Iceberg stores.
    #[test]
    fn ddl_timestamp_columns_are_not_rewritten() {
        let sql = "CREATE TABLE t (ts timestamp, tz timestamp with time zone, p timestamp(3))";
        assert_eq!(rewrite_trino_compat(sql), sql);
    }

    #[test]
    fn exponent_literal_is_a_double() {
        // Trino types `1e0` as double; parse_float_as_decimal made it
        // decimal(1,0). A plain decimal literal stays a decimal.
        let out = rewrite_trino_compat("SELECT 1e0, -2.5E-3, 1.5, 42");
        assert_eq!(
            out,
            "SELECT CAST('1e0' AS DOUBLE), -CAST('2.5E-3' AS DOUBLE), 1.5, 42"
        );
    }

    #[test]
    fn correlated_scalar_subquery_without_aggregate_is_wrapped_in_max() {
        // The Athena lookup idiom: one column from another table, correlated
        // on the outer row, no aggregate. DataFusion needs the aggregate.
        let out = rewrite_trino_compat(
            "SELECT o.id, (SELECT u.display_name FROM users u WHERE u.id = o.owner_id) AS owner \
             FROM orders o",
        );
        assert!(
            out.contains("(SELECT max(u.display_name) FROM users u WHERE u.id = o.owner_id)"),
            "{out}"
        );
        // Unqualified inner column, qualified outer reference: still correlated.
        let out = rewrite_trino_compat(
            "SELECT (SELECT display_name FROM users WHERE id = sa.manager_id) AS m FROM agreements sa",
        );
        assert!(
            out.contains("SELECT max(display_name) FROM users WHERE id = sa.manager_id"),
            "{out}"
        );
        // A subquery already aggregated, with DISTINCT, with LIMIT, or not
        // correlated at all is left alone.
        for sql in [
            "SELECT (SELECT count(*) FROM users u WHERE u.id = o.owner_id) AS n FROM orders o",
            "SELECT (SELECT DISTINCT u.name FROM users u WHERE u.id = o.owner_id) AS n FROM orders o",
            "SELECT (SELECT u.name FROM users u WHERE u.id = o.owner_id LIMIT 1) AS n FROM orders o",
            "SELECT (SELECT max(id) FROM users) AS n FROM orders o",
            "SELECT (SELECT name FROM users u WHERE u.id = 7) AS n FROM orders o",
        ] {
            assert_eq!(rewrite_trino_compat(sql), sql, "must be left alone");
        }
    }

    #[test]
    fn rewrites_unicode_string_literal_to_plain_literal() {
        // Trino re-serializes a literal with a non-ASCII character as
        // `U&'...'`; sqlparser decodes it, DataFusion's planner rejects the
        // variant. The plain literal carries the same characters.
        let out = rewrite_trino_compat(r"SELECT concat(a, U&' \2013 ', b) AS t FROM x");
        assert!(!out.contains("U&'"), "unicode literal kept: {out}");
        assert!(out.contains("' \u{2013} '"), "decoded text lost: {out}");
        // An escaped quote inside the literal stays a valid literal.
        let out = rewrite_trino_compat(r"SELECT U&'it''s \00e9' AS t");
        assert!(out.contains("'it''s \u{e9}'"), "{out}");
        // A plain literal is left alone.
        let sql = "SELECT 'plain' AS t";
        assert_eq!(rewrite_trino_compat(sql), sql);
    }

    #[test]
    fn rewrites_uuid_literal_to_string() {
        // Trino `UUID '<text>'` -> a plain string literal (SQE stores UUID as
        // Utf8); DataFusion rejects the UUID typed string. (#326)
        let out = rewrite_trino_compat("SELECT UUID 'bdeb4567-89ab-cdef-0123-456789abcdef' AS u");
        assert!(
            !out.to_uppercase().contains("UUID '"),
            "UUID literal kept: {out}"
        );
        assert!(
            out.contains("'bdeb4567-89ab-cdef-0123-456789abcdef'"),
            "string value lost: {out}"
        );
    }

    /// A bare ROW(...) is DataFusion 55's own row() and reaches it unchanged.
    /// Semantics: sqe-catalog `native_trino_syntax`.
    #[test]
    fn row_constructor_passes_through_unchanged() {
        let sql = "SELECT ROW(1, 'a', true)";
        assert_eq!(rewrite_trino_compat(sql), sql);
    }

    #[test]
    fn cast_row_to_named_row_uses_named_struct() {
        // CAST(ROW(...) AS ROW(name type, ...)) -> named_struct with per-field
        // CAST. Trino's named-row semantics. (#7)
        let out = rewrite_trino_compat("SELECT CAST(ROW(1, 'a') AS ROW(x int, y varchar))");
        let lower = out.to_ascii_lowercase();
        assert!(
            lower.contains("named_struct("),
            "expected named_struct: {out}"
        );
        assert!(
            lower.contains("'x'") && lower.contains("'y'"),
            "field names: {out}"
        );
        assert!(
            lower.contains("cast(1 as int)"),
            "first field cast missing: {out}"
        );
        assert!(
            lower.contains("cast('a' as varchar)"),
            "second field cast missing: {out}"
        );
        // The outer ROW custom type must be gone (DataFusion rejects it).
        assert!(
            !lower.contains("as row("),
            "ROW cast type should be gone: {out}"
        );
    }

    #[test]
    fn cast_struct_column_to_row_is_left_alone() {
        // CAST(<column> AS ROW(...)) is the fragile case we deliberately do
        // not reconstruct: the inner expr is not a ROW/struct constructor, so
        // named_struct must not fire.
        let out = rewrite_trino_compat("SELECT CAST(c AS ROW(x int, y varchar)) FROM t");
        assert!(
            !out.to_ascii_lowercase().contains("named_struct("),
            "column cast must not become named_struct: {out}"
        );
    }

    #[test]
    fn cast_row_arg_count_mismatch_left_alone() {
        // Field count != constructor arg count: do not produce a half-built
        // named_struct. The inner ROW still becomes struct() (harmless).
        let out = rewrite_trino_compat("SELECT CAST(ROW(1) AS ROW(x int, y varchar))");
        assert!(
            !out.to_ascii_lowercase().contains("named_struct("),
            "arg/field mismatch must not build named_struct: {out}"
        );
    }

    #[test]
    fn leaves_other_custom_casts_untouched() {
        // A non-UUID/ipaddress custom type (e.g. a v3 TIMESTAMP_NS) must not be
        // rewritten to VARCHAR.
        let out = rewrite_trino_compat("SELECT CAST(x AS BIGINT) FROM t");
        assert!(!out.to_uppercase().contains("VARCHAR"), "got: {out}");
    }
}
