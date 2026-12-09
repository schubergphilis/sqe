//! DuckDB's bare `FROM t`, short for `SELECT * FROM t`.
//!
//! sqlparser parses `FROM t` into a `Select` with an empty projection
//! (`SelectFlavor::FromFirstNoSelect`). DataFusion plans that as zero output
//! columns, so the query ran and every client printed "0 rows". The front
//! door turns it into a standard `SELECT *` at any depth: CTEs, subqueries,
//! set-operation branches and `INSERT ... FROM t`.

use std::ops::ControlFlow;

use sqlparser::ast::{
    Query, SelectFlavor, SelectItem, SetExpr, Statement, VisitMut, VisitorMut,
    WildcardAdditionalOptions,
};

/// Rewrite every bare `FROM t` in `statements` to `SELECT * FROM t`.
/// Returns true when anything changed.
pub fn expand_from_first_select(statements: &mut [Statement]) -> bool {
    let mut visitor = FromFirstExpander { changed: false };
    for stmt in statements.iter_mut() {
        let _ = stmt.visit(&mut visitor);
    }
    visitor.changed
}

struct FromFirstExpander {
    changed: bool,
}

impl VisitorMut for FromFirstExpander {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<Self::Break> {
        self.changed |= expand_body(query.body.as_mut());
        ControlFlow::Continue(())
    }
}

/// Expand the selects of one query body. A nested `SetExpr::Query` is its own
/// `Query`, which the visitor reaches separately.
fn expand_body(body: &mut SetExpr) -> bool {
    match body {
        SetExpr::Select(select) if select.flavor == SelectFlavor::FromFirstNoSelect => {
            select.flavor = SelectFlavor::Standard;
            select.projection = vec![SelectItem::Wildcard(WildcardAdditionalOptions::default())];
            true
        }
        SetExpr::SetOperation { left, right, .. } => {
            let l = expand_body(left.as_mut());
            let r = expand_body(right.as_mut());
            l || r
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    fn expand(sql: &str) -> (bool, String) {
        let mut stmts = Parser::parse_sql(&GenericDialect {}, sql).expect(sql);
        let changed = expand_from_first_select(&mut stmts);
        (changed, stmts[0].to_string())
    }

    #[test]
    fn expand_from_first_table() {
        // (label, input, expected changed flag, expected SQL when it changed)
        let cases: [(&str, &str, bool, Option<&str>); 6] = [
            (
                "bare_from_selects_every_column",
                "FROM marts.revenue_by_month",
                true,
                Some("SELECT * FROM marts.revenue_by_month"),
            ),
            (
                "keeps_order_by_and_limit",
                "FROM t ORDER BY a LIMIT 5",
                true,
                Some("SELECT * FROM t ORDER BY a LIMIT 5"),
            ),
            (
                "reaches_ctes_subqueries_unions_and_inserts/cte_subquery_union",
                "WITH c AS (FROM a) SELECT x FROM (FROM b) AS s UNION ALL FROM c",
                true,
                Some("WITH c AS (SELECT * FROM a) SELECT x FROM (SELECT * FROM b) AS s UNION ALL SELECT * FROM c"),
            ),
            (
                "reaches_ctes_subqueries_unions_and_inserts/insert",
                "INSERT INTO t2 FROM t1",
                true,
                Some("INSERT INTO t2 SELECT * FROM t1"),
            ),
            (
                "leaves_from_first_with_select_and_plain_select_alone/from_first_with_select",
                "FROM t SELECT a",
                false,
                None,
            ),
            (
                "leaves_from_first_with_select_and_plain_select_alone/plain_select",
                "SELECT a FROM t",
                false,
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, want_changed, want_sql) in cases {
            let (changed, sql) = expand(input);
            if changed != want_changed {
                failures.push(format!("{label}: changed {changed}, want {want_changed}"));
            }
            if let Some(want) = want_sql {
                if sql != want {
                    failures.push(format!("{label}: got {sql:?}, want {want:?}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
