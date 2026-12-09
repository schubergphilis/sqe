//! Parse a SQL boolean / scalar expression string into a DataFusion `Expr`,
//! schema-free. Used for Ranger `filterExpr` (row filters) and CUSTOM
//! `valueExpr` (column masks). Unqualified identifiers become unresolved
//! `Expr::Column`; they resolve later when the rewriter injects the expr into
//! a `Filter`/projection above the matching `TableScan`.

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields};
use datafusion::common::{DFSchema, DFSchemaRef};
use datafusion::logical_expr::Expr;
use datafusion::prelude::SessionContext;
use datafusion::sql::parser::DFParser;
use datafusion::sql::sqlparser::ast::{Expr as SqlExpr, Visit, Visitor};

use crate::session_udf::SessionIdentity;

/// Parse `sql` (a single SQL expression, NOT a full statement) into an `Expr`.
/// Returns `Err` if the string is not a parseable expression. Callers MUST
/// fail closed on `Err` (reject the policy) rather than ignore the filter.
///
/// Implementation uses a two-pass approach:
///   1. Parse with `DFParser::parse_sql_into_expr` to obtain the sqlparser AST.
///      This catches syntax errors and trailing garbage (fail-closed).
///   2. Walk the AST to collect all column-reference identifiers.
///   3. Build an UNQUALIFIED stub `DFSchema` containing those column names (all
///      as `Utf8`) via `DFSchema::from_unqualified_fields`. Unqualified means
///      each column gets `relation: None`, so when the expr is later spliced
///      into a `Filter` above a real `TableScan`, DataFusion matches by name
///      alone and does not compare against a fake table qualifier.
///   4. Call `SessionContext::parse_sql_expr` with that schema so DataFusion's
///      `validate_schema_satisfies_exprs` pass succeeds without real schema info.
///
/// Column type coercion is not performed here; the resulting `Expr::Column`
/// refs carry no type information and are resolved when the rewriter splices
/// the expression into a `Filter`/`Projection` above the matching `TableScan`.
///
/// Only bare, unqualified column references are supported in this MVP. Qualified
/// or compound identifiers (e.g. `t.col`) are NOT supported: the stub schema is
/// unqualified, so a compound ref fails `validate_schema_satisfies_exprs` and
/// this function returns `Err` (fail closed). Ranger `filterExpr`/`valueExpr`
/// bodies use bare column names, so this is the expected shape.
pub fn parse_sql_predicate(sql: &str, identity: &SessionIdentity) -> sqe_core::Result<Expr> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        return Err(sqe_core::error::SqeError::with_code(sqe_core::SqeErrorCode::ExecutionFailed,
            "empty policy expression".to_string(),
        ));
    }

    // Pass 1: syntactic parse via DFParser (catches garbage + trailing tokens).
    let parsed = DFParser::parse_sql_into_expr(trimmed).map_err(|e| {
        sqe_core::error::SqeError::with_code(sqe_core::SqeErrorCode::ExecutionFailed, format!(
            "failed to parse policy expression '{trimmed}': {e}"
        ))
    })?;

    // Pass 2: collect all unqualified identifiers from the sqlparser AST.
    // A Visitor is total by construction: it walks every AST variant (Cast,
    // Substring, Extract, Trim, Case, ...) so a column nested inside any node
    // is captured. A hand-written match with a catch-all would silently miss
    // columns in un-enumerated variants and wrongly reject valid policies.
    let mut col_names: HashSet<String> = HashSet::new();
    let _ = parsed.expr.visit(&mut IdentCollector(&mut col_names));

    // Build an UNQUALIFIED stub DFSchema so validate_schema_satisfies_exprs
    // passes without a real table schema. Fields are Utf8 (nullable); actual
    // types are resolved when the expr is injected into a plan above the real
    // TableScan. Using from_unqualified_fields (not try_from_qualified_schema)
    // is critical: qualified fields stamp a fake table name onto every
    // Expr::Column, which causes FieldNotFound when the expr is later spliced
    // into a Filter above a real scan (e.g. "employees.tier" != "__policy_stub__.tier").
    let fields: Fields = col_names
        .iter()
        .map(|name| Field::new(name.as_str(), DataType::Utf8, true))
        .collect();
    let df_schema = DFSchemaRef::new(
        DFSchema::from_unqualified_fields(
            fields,
            std::collections::HashMap::<String, String>::new(),
        )
        .map_err(|e| {
            sqe_core::error::SqeError::with_code(
                sqe_core::SqeErrorCode::ExecutionFailed,
                format!("failed to build policy stub schema for '{trimmed}': {e}"),
            )
        })?,
    );

    // Pass 3: build the DataFusion Expr using the stub schema.
    //
    // ISSUE 3 note: constructing a fresh SessionContext per call is acceptable
    // for the MVP. parse_sql_predicate runs at policy-resolve frequency (i.e.
    // on a cache miss in the policy store), not per row or per batch, so the
    // per-call context setup cost is negligible against the surrounding I/O.
    let ctx = SessionContext::new();
    // Register session-context UDFs so policy expressions referencing
    // is_role_in_session(), current_user(), etc. resolve correctly.
    for udf in crate::session_udf::session_udfs(Arc::new(identity.clone())) {
        ctx.register_udf(udf);
    }
    ctx.parse_sql_expr(trimmed, &df_schema).map_err(|e| {
        sqe_core::error::SqeError::with_code(sqe_core::SqeErrorCode::ExecutionFailed, format!(
            "failed to plan policy expression '{trimmed}': {e}"
        ))
    })
}

/// sqlparser `Visitor` that harvests every bare `Identifier` in an expression
/// tree into a set of column names. Compound identifiers (`table.column`) are
/// intentionally NOT collected: this MVP supports only bare column refs, and a
/// compound ref against the unqualified stub schema fails closed.
struct IdentCollector<'a>(&'a mut HashSet<String>);

impl Visitor for IdentCollector<'_> {
    type Break = ();

    fn pre_visit_expr(&mut self, expr: &SqlExpr) -> ControlFlow<()> {
        if let SqlExpr::Identifier(ident) = expr {
            // Only lowercase UNQUOTED identifiers. DataFusion's default ident
            // normalization lowercases unquoted names but preserves the case of
            // quoted ones. Lowercasing a quoted "Tier" here would put "tier" in
            // the stub while parse_sql_expr later looks up "Tier" -> FieldNotFound.
            // ASCII letters only, as DataFusion does: `ÉTAT` is looked up as `État`.
            let key = if ident.quote_style.is_none() {
                ident.value.to_ascii_lowercase()
            } else {
                ident.value.clone()
            };
            self.0.insert(key);
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session_udf::SessionIdentity;

    #[test]
    fn parses_single_comparison() {
        let e = parse_sql_predicate("clearance >= 3", &SessionIdentity::default()).unwrap();
        assert!(matches!(e, Expr::BinaryExpr(_)));
    }

    #[test]
    fn parses_predicates_to_expected_sql_tokens() {
        // (label, input, must be a BinaryExpr, tokens matched exactly,
        //  tokens matched case-insensitively)
        type Case<'a> = (&'a str, &'a str, bool, &'a [&'a str], &'a [&'a str]);
        let cases: [Case; 5] = [
            // The case the toy parser silently corrupts.
            (
                "parses_compound_and",
                "region = 'EU' AND tier < 3",
                true,
                &["region", "tier"],
                &["AND"],
            ),
            (
                "parses_in_list",
                "dept IN ('hr', 'eng')",
                false,
                &[],
                &["IN"],
            ),
            // Cast is its own AST variant; the hand-written walker missed it.
            (
                "parses_cast_in_filter",
                "CAST(tier AS INT) >= 3",
                false,
                &[],
                &["tier"],
            ),
            (
                "parses_substring_mask",
                "substr(email, 1, 3)",
                false,
                &[],
                &["email"],
            ),
            (
                "parses_or",
                "region = 'EU' OR dept = 'eng'",
                false,
                &[],
                &["OR"],
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, binary, exact, ci) in cases {
            let e = parse_sql_predicate(input, &SessionIdentity::default()).unwrap();
            if binary && !matches!(e, Expr::BinaryExpr(_)) {
                failures.push(format!("{label}: not a BinaryExpr: {e:?}"));
            }
            let sql = datafusion::sql::unparser::expr_to_sql(&e)
                .unwrap()
                .to_string();
            for tok in exact {
                if !sql.contains(tok) {
                    failures.push(format!("{label}: {sql:?} lacks {tok:?}"));
                }
            }
            for tok in ci {
                if !sql.to_lowercase().contains(&tok.to_lowercase()) {
                    failures.push(format!("{label}: {sql:?} lacks {tok:?} (any case)"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn parses_custom_mask_valueexpr() {
        // CUSTOM mask bodies are scalar exprs, often a function call.
        let e = parse_sql_predicate("concat('***', email)", &SessionIdentity::default()).unwrap();
        assert!(matches!(e, Expr::ScalarFunction(_)));
    }

    #[test]
    fn rejects_malformed_predicates() {
        let cases = [
            ("rejects_garbage", "this is not sql !!!"),
            ("rejects_empty", ""),
            ("rejects_empty (whitespace only)", "   "),
            // Fail-closed: a valid prefix followed by junk must not silently
            // parse to just the prefix. DFParser::parse_into_expr enforces EOF
            // after the expression, so this must return Err.
            ("rejects_trailing_garbage", "region = 'EU' bogus"),
        ];
        let mut failures = Vec::new();
        for (label, input) in cases {
            if let Ok(e) = parse_sql_predicate(input, &SessionIdentity::default()) {
                failures.push(format!("{label}: parsed {input:?} to {e:?}, want Err"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn parses_quoted_mixed_case_column() {
        // Quoted ident must NOT be lowercased into the stub.
        let e = parse_sql_predicate("\"Tier\" >= 3", &SessionIdentity::default()).unwrap();
        assert!(matches!(e, datafusion::logical_expr::Expr::BinaryExpr(_)));
    }

    #[test]
    fn parses_unquoted_non_ascii_uppercase_column() {
        // DataFusion folds only ASCII letters, so `ÉTAT` resolves as `État`;
        // the stub must hold that name, not the Unicode-lowercased `état`.
        let e = parse_sql_predicate("ÉTAT = 'actif'", &SessionIdentity::default()).unwrap();
        let sql = datafusion::sql::unparser::expr_to_sql(&e)
            .unwrap()
            .to_string();
        assert!(sql.contains("État"), "{sql}");
    }

    #[test]
    fn parses_is_role_in_session_in_policy() {
        let id = SessionIdentity {
            username: "bob".into(),
            roles: vec!["admin".into()],
            ..Default::default()
        };
        let e = parse_sql_predicate("is_role_in_session('admin') OR region = 'EU'", &id).unwrap();
        let s = datafusion::sql::unparser::expr_to_sql(&e)
            .unwrap()
            .to_string()
            .to_lowercase();
        assert!(s.contains("is_role_in_session"), "got: {s}");
        assert!(s.contains("region"), "got: {s}");
    }

    // `current_user()` with parens is rejected by DFParser at Pass 1: sqlparser
    // treats `current_user` as a SQL keyword, not a function identifier, so the
    // open-paren after it is unexpected. Ranger CUSTOM mask expressions that
    // reference the current user should use `current_user` (no parens) which
    // sqlparser emits as a keyword expression. The registered UDF name
    // "current_user" is also looked up without parens in practice.
    #[test]
    fn parses_current_user_in_mask_expr() {
        let id = SessionIdentity {
            username: "alice".into(),
            ..Default::default()
        };
        // Without parens: sqlparser accepts current_user as a keyword expr.
        let result = parse_sql_predicate("current_user", &id);
        assert!(
            result.is_ok(),
            "expected Ok for bare current_user, got: {:?}",
            result.err()
        );
    }

    #[test]
    fn plain_column_filter_still_parses() {
        let id = SessionIdentity::default();
        assert!(parse_sql_predicate("region = 'EU' AND tier < 3", &id).is_ok());
    }

    #[test]
    fn custom_mask_can_reference_sibling_column() {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        use datafusion::logical_expr::Expr;

        let identity = SessionIdentity {
            username: "bob".to_string(),
            roles: vec![],
            database: Some("db".to_string()),
            schema: Some("sales".to_string()),
        };

        let expr = parse_sql_predicate(
            "CASE WHEN department = 'HR' THEN salary ELSE '0' END",
            &identity,
        )
        .expect("sibling-referencing CASE mask must parse");

        let mut seen: Vec<String> = Vec::new();
        expr.apply(|e| {
            if let Expr::Column(c) = e {
                seen.push(c.name.clone());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert!(
            seen.iter().any(|n| n == "department"),
            "sibling column `department` must be in scope, saw {seen:?}"
        );
        assert!(
            seen.iter().any(|n| n == "salary"),
            "masked column `salary` must be referenced, saw {seen:?}"
        );
    }
}
