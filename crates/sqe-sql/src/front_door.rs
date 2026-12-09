//! The single SQL front door (review finding 700).
//!
//! Every wire protocol used to assemble its own subset of the dialect
//! rewrites: the Trino HTTP server ran five source-level rewrites, the
//! coordinator ran one AST rewrite, the embedded CLI ran neither. The same
//! statement therefore succeeded over one protocol and failed over another,
//! and a Trino-path statement was parsed up to seven times before DataFusion
//! parsed it once more.
//!
//! [`SqlFrontDoor::normalize`] owns the ordered chain and parses once:
//!
//! 1. Tokenize once; reject multi-statement input; recognise SQE-only
//!    grammar from the token stream (this is [`crate::parse_and_classify`]'s
//!    dispatch, shared). Custom statements have no sqlparser AST and are
//!    returned already classified.
//! 2. Parse with sqlparser. Only when that fails, run the source-level
//!    fallbacks (`rewrite_paren_less_values`, `rewrite_bare_table`,
//!    `rewrite_nested_row_cast`, `PARTITIONED BY` and the Spark CREATE TABLE
//!    clause order, Spark `MERGE ... UPDATE SET *` / `INSERT *`, the
//!    parentheses around an `INSERT` source query) and parse once more.
//! 3. Run the AST rewriters on the single AST: `information_schema` catalog
//!    qualification (when a session catalog is known), bare `FROM t` to
//!    `SELECT * FROM t` ([`crate::from_first`]), the Trino-compat
//!    rewriter, and `_colN` aliasing of anonymous output columns.
//! 4. Return the AST plus the serialized text. The text is the user's own
//!    when nothing changed (sqlparser's `Display` does not reproduce every
//!    input verbatim), otherwise the re-serialized statement.
//!
//! The parse dialect is `GenericDialect`, the one every rewriter in this
//! crate is written against; the DataFusion session is separately configured
//! for [`EXECUTION_DIALECT`] and re-parses the serialized text. Text the two
//! dialects tokenize differently is refused in step 1 (#683): a nested block
//! comment was one SELECT to the classifier and an INSERT to the planner.
//!
//! Callers that need the SQE clauses sqlparser cannot see (`FOR VERSION AS
//! OF`, `FOR INCREMENTAL BETWEEN`) must run [`crate::pre_parse_pipeline`]
//! first: those extractors return specs the coordinator needs, so they stay
//! outside the front door.

use sqlparser::ast::Statement;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

use crate::classifier::{classify_single, dispatch, Dispatch, StatementKind};
use crate::metadata::{self, UpdateType};
use crate::token_scan::parse_error;

/// The `datafusion.sql_parser.dialect` every engine session plans under, and
/// the dialect the front door checks the text against before classifying it.
/// One constant so the check and the session cannot name different dialects.
pub const EXECUTION_DIALECT: &str = "DuckDB";

/// The parser the engine plans with: [`EXECUTION_DIALECT`] plus the `|>` pipe
/// syntax (#851). sqlparser only tokenizes `|>` for dialects that opt in
/// (Generic, BigQuery), and DataFusion's dialect setting is a name, so a
/// DuckDB session could not read pipe queries. This wraps DuckDB, reports
/// itself as DuckDB to sqlparser's `dialect_of!` checks, and turns the pipe
/// operator on. The planner entry points in `sqe_catalog::file_tvf_prepare`
/// parse with it, and the front door's tokenization check (#683) compares
/// against it.
///
/// The delegation list mirrors every `DuckDbDialect` override in sqlparser
/// 0.62 (`src/dialect/duckdb.rs`); recheck it on a sqlparser bump.
/// `execution_dialect_parses_like_duckdb` holds the DuckDB syntax SQE
/// relies on to the same AST under both.
#[derive(Debug, Default, Clone, Copy)]
pub struct ExecutionDialect;

/// [`ExecutionDialect`] without lambda syntax, so `payload -> 'k'` on a bare
/// column parses as the JSON arrow it is (#913). The planner parses with
/// this one and promotes `x -> ...` to a lambda only where a higher-order
/// function takes it ([`crate::json_arrow::promote_lambda_arguments`]).
/// Everything else matches [`ExecutionDialect`]: both come from one macro.
#[derive(Debug, Default, Clone, Copy)]
pub struct ArrowExecutionDialect;

macro_rules! delegate_to_duckdb {
    ($($name:ident),* $(,)?) => {
        $(fn $name(&self) -> bool {
            sqlparser::dialect::DuckDbDialect.$name()
        })*
    };
}

macro_rules! execution_dialect {
    ($dialect:ty, lambdas: $lambdas:expr) => {
        impl sqlparser::dialect::Dialect for $dialect {
            fn dialect(&self) -> std::any::TypeId {
                std::any::TypeId::of::<sqlparser::dialect::DuckDbDialect>()
            }

            fn is_identifier_start(&self, ch: char) -> bool {
                sqlparser::dialect::DuckDbDialect.is_identifier_start(ch)
            }

            fn is_identifier_part(&self, ch: char) -> bool {
                sqlparser::dialect::DuckDbDialect.is_identifier_part(ch)
            }

            fn supports_pipe_operator(&self) -> bool {
                true
            }

            fn supports_lambda_functions(&self) -> bool {
                $lambdas
            }

            delegate_to_duckdb!(
                supports_trailing_commas,
                supports_filter_during_aggregation,
                supports_group_by_expr,
                supports_bitwise_shift_operators,
                supports_named_fn_args_with_eq_operator,
                supports_named_fn_args_with_assignment_operator,
                supports_dictionary_syntax,
                support_map_literal_syntax,
                allow_extract_single_quotes,
                supports_explain_with_utility_options,
                supports_load_extension,
                supports_array_typedef_with_brackets,
                supports_from_first_select,
                supports_order_by_all,
                supports_select_wildcard_exclude,
                supports_notnull_operator,
                supports_install,
                supports_detach,
                supports_select_wildcard_replace,
                supports_comma_separated_trim,
            );
        }
    };
}

execution_dialect!(ExecutionDialect, lambdas: sqlparser::dialect::DuckDbDialect.supports_lambda_functions());
execution_dialect!(ArrowExecutionDialect, lambdas: false);

/// The protocol a statement arrived on.
///
/// Trino HTTP, Flight SQL (dbt-sqe, ADBC) and the embedded CLI accept the
/// same SQL and name columns the same way. `_colN` aliasing of anonymous
/// output columns applies to all of them: the alternative name DataFusion
/// produces (`Int64(1) + Int64(1)`) is worse for every client, and nothing
/// documented a reason for Flight users to see a different name than Trino
/// users for the same query. Any divergence is declared here, in one place,
/// with a reason, rather than by which caller remembered which rewrite.
///
/// One rewrite is protocol-specific. On `Trino`, `element_at` becomes
/// `trino_element_at`: on a map it returns the value (NULL for an absent
/// key) as Trino does. The other protocols keep DataFusion's `element_at`,
/// which returns a list (`[]` for an absent key). A view created over Trino
/// stores the renamed call, so it keeps Trino semantics on every protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WireDialect {
    /// Trino HTTP protocol (`/v1/statement`).
    Trino,
    /// Arrow Flight SQL (dbt-sqe, ADBC, JDBC-over-Flight).
    Flight,
    /// `sqe-cli --embedded` and other in-process callers.
    Embedded,
    /// The MCP endpoint (`/mcp`, Streamable HTTP). Classifies through this
    /// door before the read-only / change gates so an agent's SQL is parsed
    /// exactly as a Flight or Trino client's would be; the executor then runs
    /// the engine's own door on the same text.
    Mcp,
}

/// The one place SQL text is normalized before classification and planning.
#[derive(Debug, Clone)]
pub struct SqlFrontDoor {
    dialect: WireDialect,
    session_catalog: Option<String>,
    upper_case_catalogs: crate::identifier_case::UpperCaseCatalogs,
}

impl SqlFrontDoor {
    pub fn new(dialect: WireDialect) -> Self {
        Self {
            dialect,
            session_catalog: None,
            upper_case_catalogs: Default::default(),
        }
    }

    /// Catalogs whose unquoted identifiers fold to upper case
    /// (`identifier_case = "upper"`, see [`crate::identifier_case`]). Only the
    /// engine's own door, the one whose text is planned, needs them: the
    /// classification-only doors classify the same statement either way.
    pub fn with_upper_case_catalogs(
        mut self,
        catalogs: crate::identifier_case::UpperCaseCatalogs,
    ) -> Self {
        self.upper_case_catalogs = catalogs;
        self
    }

    /// The session's default catalog. When set, two-part
    /// `information_schema.<table>` references are qualified with it so the
    /// read resolves against the catalog the client selected (Trino
    /// `X-Trino-Catalog`, `USE catalog.schema`).
    pub fn with_session_catalog(mut self, catalog: Option<impl Into<String>>) -> Self {
        self.session_catalog = catalog.map(Into::into);
        self
    }

    pub fn dialect(&self) -> WireDialect {
        self.dialect
    }

    pub fn session_catalog(&self) -> Option<&str> {
        self.session_catalog.as_deref()
    }

    /// Normalize one statement. See the module documentation for the chain.
    ///
    /// Errors are typed `SyntaxError`s: multi-statement input, a tokenizer
    /// failure, a statement that does not parse even after the source-level
    /// fallbacks, or an SQE extension with a malformed tail.
    pub fn normalize(&self, sql: &str) -> sqe_core::Result<NormalizedSql> {
        let parsed = match dispatch(sql)? {
            Dispatch::Custom(kind) => {
                // EXPLAIN FULL runs its inner query, so the query takes the
                // same rewrites it gets on its own: without them `1e0`
                // stayed a decimal and Trino shapes did not plan.
                let kind = match kind {
                    StatementKind::ExplainFull(inner) => {
                        StatementKind::ExplainFull(self.normalize(&inner)?.sql)
                    }
                    kind => kind,
                };
                return Ok(NormalizedSql {
                    sql: sql.to_string(),
                    statements: Vec::new(),
                    custom: Some(kind),
                    source_rewritten: false,
                    ast_rewritten: false,
                });
            }
            Dispatch::Standard(parsed) => parsed,
        };

        let (mut statements, sql, source_rewritten) = match parsed {
            Ok(statements) if statements.is_empty() => {
                return Err(crate::token_scan::syntax_error("Empty SQL"));
            }
            // `row(t timestamp with time zone)` parses, but as a flattened
            // modifier list no type mapper can read back; spell Trino
            // nested column types the way sqlparser structures them.
            Ok(statements) => {
                let ddl = matches!(
                    statements[0],
                    Statement::CreateTable(_) | Statement::AlterTable(_)
                );
                let rewritten = if ddl {
                    crate::rewrite_trino_ddl_types(sql)
                } else {
                    sql.to_string()
                };
                // `CAST(x AS map(..))` and `CAST(x AS time(3))` parse but do
                // not plan; `array(..)` does not parse (the fallback below).
                let rewritten = crate::rewrite_trino_cast_types(&rewritten);
                // Bare `PARTITIONED BY (id)` parses too, as a Hive partition
                // column list the DDL handler never reads, so the table came
                // out unpartitioned. Rewrite it to `PARTITION BY` as the
                // Flight path's `pre_parse_pipeline` does for every
                // statement. `CREATE EXTERNAL TABLE` is left alone.
                let rewritten = if matches!(statements[0], Statement::CreateTable(_)) {
                    let rewritten = crate::partition::normalize_partitioned_by(&rewritten);
                    crate::partition::reorder_create_table_clauses(&rewritten)
                } else {
                    rewritten
                };
                if rewritten == sql {
                    (statements, rewritten, false)
                } else {
                    let statements =
                        Parser::parse_sql(&GenericDialect {}, &rewritten).map_err(parse_error)?;
                    (statements, rewritten, true)
                }
            }
            Err(first_err) => {
                // Source-level fallbacks for Trino shapes sqlparser rejects.
                // Each is parse-gated internally, so they compose; the order
                // is the one the Trino HTTP path used.
                let rewritten = crate::rewrite_paren_less_values(sql);
                let rewritten = crate::rewrite_bare_table(&rewritten);
                let rewritten = crate::rewrite_nested_row_cast(&rewritten);
                let rewritten = crate::rewrite_trino_cast_types(&rewritten);
                let rewritten = crate::rewrite_trim_both_from(&rewritten);
                let rewritten = crate::rewrite_trino_ddl_types(&rewritten);
                // `PARTITIONED BY (day(ts))` and the Spark clause order. The
                // Flight path runs both in `pre_parse_pipeline`; the embedded
                // CLI and the Trino path enter here directly.
                let rewritten = crate::partition::normalize_partitioned_by(&rewritten);
                let rewritten = crate::partition::reorder_create_table_clauses(&rewritten);
                // Trino `CREATE VIEW ... SECURITY DEFINER|INVOKER`: the Flight
                // path folds it in `pre_parse_pipeline`; the Trino path enters
                // here directly, so fold it here too (#768).
                let rewritten = crate::rewrite_view_compat(&rewritten).sql;
                // `INSERT INTO t (WITH ... SELECT ...)`, as dbt's append
                // strategy emits it (#889).
                let rewritten = crate::rewrite_insert_paren_query(&rewritten);
                if rewritten == sql {
                    return Err(parse_error(first_err));
                }
                let statements =
                    Parser::parse_sql(&GenericDialect {}, &rewritten).map_err(parse_error)?;
                (statements, rewritten, true)
            }
        };

        let mut ast_rewritten = false;
        if let Some(catalog) = self.session_catalog.as_deref() {
            for stmt in statements.iter_mut() {
                ast_rewritten |= metadata::qualify_information_schema(stmt, catalog);
            }
        }
        // Before the column aliasing: a bare `FROM t` has no projection yet.
        ast_rewritten |= crate::from_first::expand_from_first_select(&mut statements);
        // Before the Trino-compat pass and the `_colN` aliasing, which read
        // and add column names.
        ast_rewritten |= crate::identifier_case::fold_upper_case_identifiers(
            &mut statements,
            &self.upper_case_catalogs,
            self.session_catalog.as_deref(),
        );
        ast_rewritten |= crate::trino_compat::apply_trino_compat(&mut statements, &sql);
        ast_rewritten |= crate::trino_compat::apply_anonymous_column_aliases(&mut statements);
        // The one protocol-specific rewrite (see `WireDialect`). After the
        // aliasing, so `_colN` names are the same on every protocol.
        if self.dialect == WireDialect::Trino {
            ast_rewritten |= crate::trino_compat::apply_trino_element_at(&mut statements, &sql);
        }

        let sql = if ast_rewritten {
            statements
                .iter()
                .map(Statement::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        } else {
            sql
        };

        Ok(NormalizedSql {
            sql,
            statements,
            custom: None,
            source_rewritten,
            ast_rewritten,
        })
    }
}

/// A statement after the front door: the text to hand to DataFusion and the
/// AST it was produced from.
#[derive(Debug)]
pub struct NormalizedSql {
    sql: String,
    statements: Vec<Statement>,
    /// Set for SQE-only grammar, which sqlparser cannot parse; the statement
    /// is already classified and `statements` is empty.
    custom: Option<StatementKind>,
    source_rewritten: bool,
    ast_rewritten: bool,
}

impl NormalizedSql {
    /// The SQL text to execute: the user's own text when nothing changed,
    /// otherwise the re-serialized statement.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The parsed (and rewritten) statements. Empty for SQE-only grammar.
    pub fn statements(&self) -> &[Statement] {
        &self.statements
    }

    /// The single parsed statement, when sqlparser produced one.
    pub fn statement(&self) -> Option<&Statement> {
        self.statements.first()
    }

    /// True when a source-level fallback rewrote the text before parsing.
    pub fn source_rewritten(&self) -> bool {
        self.source_rewritten
    }

    /// True when an AST rewriter changed the statement (the text is then
    /// re-serialized).
    pub fn ast_rewritten(&self) -> bool {
        self.ast_rewritten
    }

    /// True when the statement reads `information_schema` (any depth).
    /// Always false for SQE-only grammar.
    pub fn reads_information_schema(&self) -> bool {
        self.statement()
            .is_some_and(metadata::reads_information_schema)
    }

    /// True when the Trino layer should reshape the result as catalog
    /// metadata (`information_schema` reads, `SHOW COLUMNS`, `DESCRIBE`).
    pub fn is_metadata_query(&self) -> bool {
        self.statement().is_some_and(metadata::is_metadata_query)
    }

    /// The Trino `updateType`, or `None` for reads.
    pub fn update_type(&self) -> Option<UpdateType> {
        match &self.custom {
            Some(kind) => kind.update_type(),
            None => self.statement().and_then(metadata::update_type),
        }
    }

    /// Consume into `(sql, statements)`.
    pub fn into_parts(self) -> (String, Vec<Statement>) {
        (self.sql, self.statements)
    }
}

/// Classify a normalized statement without re-tokenizing. SQE-only grammar
/// was classified during dispatch; standard statements are classified from
/// the AST the front door already holds.
pub fn classify_normalized(normalized: NormalizedSql) -> sqe_core::Result<StatementKind> {
    match normalized.custom {
        Some(kind) => Ok(kind),
        None => classify_single(normalized.statements),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqe_core::SqeErrorCode;
    use sqlparser::ast::HiveDistributionStyle;

    const DIALECTS: [WireDialect; 3] = [
        WireDialect::Trino,
        WireDialect::Flight,
        WireDialect::Embedded,
    ];

    /// Trino-shape statements that only worked over the Trino HTTP door
    /// before the front door existed, plus plain ones. Every dialect must
    /// produce byte-identical output.
    const TRINO_SHAPES: &[&str] = &[
        "INSERT INTO t VALUES 1",
        "INSERT INTO t VALUES 1, 2, 3",
        "TABLE nation",
        "SELECT CAST(ROW(1, 'a') AS ROW(x INTEGER, y VARCHAR))",
        "SELECT 1+1",
        "SELECT a, count(*) FROM t GROUP BY a",
        "SELECT * FROM t WHERE x = 1",
        "SELECT CAST(j AS JSON) FROM t",
        "SELECT * FROM t FETCH FIRST 5 ROWS ONLY",
        "SELECT * FROM information_schema.tables",
        "SHOW TABLES",
        "CREATE TABLE t (id INT)",
        "SELECT 'information_schema.tables'",
    ];

    /// EXPLAIN FULL runs its inner query, so the query gets the rewrites it
    /// gets on its own: `25e-1` becomes a double, as in a plain SELECT, and
    /// a Trino `FETCH FIRST` becomes `LIMIT`.
    #[test]
    fn explain_full_normalizes_its_query() {
        let inner = "SELECT a FROM t WHERE d = 25e-1 FETCH FIRST 5 ROWS ONLY";
        for dialect in DIALECTS {
            let door = SqlFrontDoor::new(dialect);
            let alone = door.normalize(inner).unwrap().sql().to_string();
            assert_ne!(alone, inner, "the plain query is rewritten");
            let kind =
                classify_normalized(door.normalize(&format!("EXPLAIN FULL {inner}")).unwrap())
                    .unwrap();
            match kind {
                StatementKind::ExplainFull(sql) => assert_eq!(sql, alone, "{dialect:?}"),
                other => panic!("{dialect:?}: {other:?}"),
            }
        }
        // A query no rewrite touches keeps the user's text.
        let door = SqlFrontDoor::new(WireDialect::Flight);
        let kind =
            classify_normalized(door.normalize("EXPLAIN FULL SELECT  a FROM t").unwrap()).unwrap();
        assert!(matches!(kind, StatementKind::ExplainFull(sql) if sql == "SELECT  a FROM t"));
    }

    /// #851: pipe queries pass the front door (they used to fail the #683
    /// tokenization check, DuckDB reading `|>` as `|` then `>`) and come out
    /// as text the execution dialect parses to the same statement.
    #[test]
    fn pipe_syntax_passes_the_front_door() {
        let door = SqlFrontDoor::new(WireDialect::Flight);
        for sql in [
            "FROM orders |> WHERE order_date >= DATE '2026-01-01' \
             |> AGGREGATE SUM(amount) AS total_spent GROUP BY customer_id \
             |> WHERE total_spent > 1000 |> ORDER BY total_spent DESC",
            "SELECT * FROM orders |> WHERE amount > 1 |> SELECT customer_id |> LIMIT 5",
            "SELECT a FROM t |> EXTEND a * 2 AS b |> AS x |> WHERE x.b > 2",
        ] {
            let normalized = door.normalize(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let text = normalized.sql();
            assert!(text.contains("|>"), "{sql} lost its pipes: {text}");
            assert!(text.starts_with("SELECT "), "FROM not expanded: {text}");
            let reparsed = Parser::parse_sql(&ExecutionDialect, text)
                .unwrap_or_else(|e| panic!("{text}: {e}"));
            assert_eq!(reparsed.len(), 1, "{text}");
        }
        // Relation walkers reach tables named only inside a pipe step.
        let sql = "SELECT a FROM t |> JOIN information_schema.tables ON true";
        let stmt = &Parser::parse_sql(&GenericDialect {}, sql).unwrap()[0];
        assert!(metadata::reads_information_schema(stmt), "{sql}");
    }

    /// The DuckDB syntax SQE relies on parses to the same AST under
    /// [`ExecutionDialect`] as under sqlparser's DuckDB dialect, and `|`
    /// stays bitwise OR (#851).
    #[test]
    fn execution_dialect_parses_like_duckdb() {
        let duckdb = sqlparser::dialect::DuckDbDialect;
        for sql in [
            "SELECT filter([1, 2, 3], x -> x > 1)",
            "SELECT {'a': 1, 'b': 2}",
            "SELECT MAP {'a': 1}",
            "SELECT * EXCLUDE (a) FROM t",
            "SELECT * REPLACE (a + 1 AS a) FROM t",
            "SELECT a, b, FROM t",
            "SELECT a FROM t ORDER BY ALL",
            "FROM t SELECT a",
            "SELECT a FROM t WHERE a NOTNULL",
            "SELECT 1 << 2, 6 | 1, a$b FROM t",
            "SELECT f(a := 1), g(b => 2)",
            "SELECT count(*) FILTER (WHERE a > 1) FROM t",
            "SELECT EXTRACT('year' FROM d) FROM t",
            "SELECT TRIM(a, 'x') FROM t",
            "CREATE TABLE t (a INT[])",
        ] {
            let expected = Parser::parse_sql(&duckdb, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            let actual =
                Parser::parse_sql(&ExecutionDialect, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(actual, expected, "{sql}");
        }
    }

    #[test]
    fn every_dialect_normalizes_trino_shapes_identically() {
        for sql in TRINO_SHAPES {
            let outputs: Vec<String> = DIALECTS
                .iter()
                .map(|d| {
                    SqlFrontDoor::new(*d)
                        .with_session_catalog(Some("iceberg"))
                        .normalize(sql)
                        .unwrap_or_else(|e| panic!("{sql} via {d:?}: {e}"))
                        .sql()
                        .to_string()
                })
                .collect();
            assert!(
                outputs.windows(2).all(|w| w[0] == w[1]),
                "{sql}: dialects disagree: {outputs:?}"
            );
        }
    }

    /// Spark `MERGE ... UPDATE SET *` / `INSERT *` parse natively (sqlparser
    /// 0.63); the MERGE handler expands the wildcard against the target.
    #[test]
    fn merge_star_forms_parse_without_a_rewrite() {
        let sql = "MERGE INTO t USING s ON t.id = s.id \
                   WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *";
        let out = SqlFrontDoor::new(WireDialect::Flight)
            .normalize(sql)
            .unwrap();
        assert!(!out.source_rewritten());
        assert!(matches!(out.statement(), Some(Statement::Merge(_))));
    }

    /// The one protocol-specific rewrite: only the Trino door renames
    /// `element_at`, any case, nested, and idempotently.
    #[test]
    fn only_the_trino_door_renames_element_at() {
        let sql = "SELECT ELEMENT_AT(m, 'k'), upper(element_at(a, 1)) FROM t";
        let trino = SqlFrontDoor::new(WireDialect::Trino)
            .normalize(sql)
            .unwrap();
        assert_eq!(
            trino.sql(),
            "SELECT trino_element_at(m, 'k') AS _col0, upper(trino_element_at(a, 1)) AS _col1 FROM t"
        );
        let again = SqlFrontDoor::new(WireDialect::Trino)
            .normalize(trino.sql())
            .unwrap();
        assert_eq!(again.sql(), trino.sql());
        for d in DIALECTS.into_iter().filter(|d| *d != WireDialect::Trino) {
            let n = SqlFrontDoor::new(d).normalize(sql).unwrap();
            assert!(!n.sql().contains("trino_element_at"), "{d:?}: {}", n.sql());
        }
        // A qualified name is a user function, not the built-in.
        let qualified = SqlFrontDoor::new(WireDialect::Trino)
            .normalize("SELECT s.element_at(m, 'k') FROM t")
            .unwrap();
        assert_eq!(
            qualified.sql(),
            "SELECT s.element_at(m, 'k') AS _col0 FROM t"
        );
    }

    /// A bare `information_schema.column_tags` is qualified with the session
    /// catalog first, so the tag-view function gets that catalog.
    #[test]
    fn tag_views_become_the_tag_view_function() {
        for d in DIALECTS {
            let door = SqlFrontDoor::new(d).with_session_catalog(Some("lake"));
            let bare = door
                .normalize("SELECT tag_name FROM information_schema.column_tags")
                .unwrap();
            assert_eq!(
                bare.sql(),
                "SELECT tag_name FROM sqe_information_schema_tags('column_tags', 'lake') AS column_tags",
                "{d:?}"
            );
            let qualified = door
                .normalize("SELECT * FROM other.INFORMATION_SCHEMA.Table_Tags t LIMIT 1")
                .unwrap();
            assert_eq!(
                qualified.sql(),
                "SELECT * FROM sqe_information_schema_tags('table_tags', 'other') t LIMIT 1",
                "{d:?}"
            );
        }
    }

    #[test]
    fn source_fallbacks_run_only_when_the_first_parse_fails() {
        let door = SqlFrontDoor::new(WireDialect::Flight);
        let n = door.normalize("INSERT INTO t VALUES 1").unwrap();
        assert!(n.source_rewritten());
        assert_eq!(n.sql(), "INSERT INTO t VALUES (1)");
        assert!(matches!(n.statement(), Some(Statement::Insert(_))));

        let n = door.normalize("TABLE nation").unwrap();
        assert!(n.source_rewritten());
        assert!(matches!(n.statement(), Some(Statement::Query(_))));

        let n = door.normalize("SELECT * FROM t WHERE x = 1").unwrap();
        assert!(!n.source_rewritten());
        assert!(!n.ast_rewritten());
        assert_eq!(n.sql(), "SELECT * FROM t WHERE x = 1");
    }

    #[test]
    fn partitioned_by_transforms_and_spark_clause_order_parse() {
        let door = SqlFrontDoor::new(WireDialect::Embedded);
        for sql in [
            "CREATE TABLE c.s.t (id INT, ts TIMESTAMP) PARTITIONED BY (day(ts))",
            "CREATE TABLE c.s.t (id INT) PARTITIONED BY (bucket(4, id)) \
             TBLPROPERTIES ('write.delete.mode' = 'merge-on-read')",
        ] {
            let n = door.normalize(sql).unwrap();
            assert!(n.source_rewritten(), "{sql}");
            let Some(Statement::CreateTable(ct)) = n.statement() else {
                panic!("{sql}: not a CREATE TABLE");
            };
            assert!(ct.partition_by.is_some(), "{sql}");
        }
    }

    #[test]
    fn bare_column_partitioned_by_becomes_partition_by() {
        // `PARTITIONED BY (id)` already parses, as a Hive partition column
        // list, so the parse-failure fallbacks never rewrote it.
        for d in DIALECTS {
            let door = SqlFrontDoor::new(d);
            for sql in [
                "CREATE TABLE c.s.t (id INT, v VARCHAR) PARTITIONED BY (id)",
                "CREATE TABLE c.s.t (id INT, v VARCHAR) PARTITIONED BY (v, id)",
            ] {
                let n = door.normalize(sql).unwrap();
                let Some(Statement::CreateTable(ct)) = n.statement() else {
                    panic!("{sql}: not a CREATE TABLE");
                };
                assert!(ct.partition_by.is_some(), "{d:?} {sql}");
                assert!(
                    matches!(ct.hive_distribution, HiveDistributionStyle::NONE),
                    "{d:?} {sql}"
                );
            }
        }
        // External tables keep the Hive column list.
        let n = SqlFrontDoor::new(WireDialect::Embedded)
            .normalize(
                "CREATE EXTERNAL TABLE s.t (id INT) PARTITIONED BY (dt STRING) \
                 STORED AS PARQUET LOCATION '/tmp/t'",
            )
            .unwrap();
        let Some(Statement::CreateTable(ct)) = n.statement() else {
            panic!("not a CREATE TABLE");
        };
        assert!(ct.partition_by.is_none());
        assert!(matches!(
            ct.hive_distribution,
            HiveDistributionStyle::PARTITIONED { .. }
        ));
    }

    #[test]
    fn anonymous_columns_get_trino_names_on_every_dialect() {
        for d in DIALECTS {
            let n = SqlFrontDoor::new(d).normalize("SELECT 1+1").unwrap();
            assert!(n.ast_rewritten(), "{d:?}");
            assert_eq!(n.sql(), "SELECT 1 + 1 AS _col0", "{d:?}");
        }
    }

    #[test]
    fn information_schema_is_qualified_with_the_session_catalog_only_in_relations() {
        let door = SqlFrontDoor::new(WireDialect::Trino).with_session_catalog(Some("cat"));
        let n = door
            .normalize("SELECT table_name FROM information_schema.tables")
            .unwrap();
        assert!(n.reads_information_schema());
        assert!(n.is_metadata_query());
        assert_eq!(
            n.sql(),
            "SELECT table_name FROM \"cat\".information_schema.tables"
        );

        let n = door
            .normalize("SELECT 'information_schema.tables'")
            .unwrap();
        assert!(!n.reads_information_schema());
        // The literal is not a relation, and the anonymous column gets its
        // Trino name; the literal itself is untouched.
        assert_eq!(n.sql(), "SELECT 'information_schema.tables' AS _col0");

        let n = door
            .normalize("SELECT x FROM t -- information_schema.tables")
            .unwrap();
        assert!(!n.reads_information_schema());
        assert_eq!(n.sql(), "SELECT x FROM t -- information_schema.tables");
    }

    #[test]
    fn no_session_catalog_means_no_qualification() {
        let n = SqlFrontDoor::new(WireDialect::Flight)
            .normalize("SELECT table_name FROM information_schema.tables")
            .unwrap();
        assert!(n.reads_information_schema());
        assert_eq!(n.sql(), "SELECT table_name FROM information_schema.tables");
    }

    #[test]
    fn front_door_syntax_error_table() {
        // (label, dialect, input, message must contain, parser error kept as source)
        let cases: [(&str, WireDialect, &str, Option<&str>, bool); 3] = [
            (
                "empty_input_is_a_syntax_error",
                WireDialect::Flight,
                "   ",
                None,
                false,
            ),
            // #550
            (
                "multi_statement_input_is_a_syntax_error",
                WireDialect::Trino,
                "CREATE TABLE t (id INT); INSERT INTO t VALUES (1)",
                Some("line 1, column 26"),
                false,
            ),
            (
                "unparseable_input_is_a_sourced_syntax_error",
                WireDialect::Embedded,
                "SELEC 1",
                None,
                true,
            ),
        ];
        let mut failures = Vec::new();
        for (label, dialect, input, contains, sourced) in cases {
            let err = SqlFrontDoor::new(dialect).normalize(input).unwrap_err();
            if err.error_code() != SqeErrorCode::SyntaxError {
                failures.push(format!("{label}: code {:?}", err.error_code()));
            }
            if let Some(want) = contains {
                if !err.to_string().contains(want) {
                    failures.push(format!("{label}: {err} does not contain {want:?}"));
                }
            }
            // The parser error must be kept as source.
            if sourced && std::error::Error::source(&err).is_none() {
                failures.push(format!("{label}: parser error not kept as source"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn custom_grammar_is_classified_during_dispatch() {
        let n = SqlFrontDoor::new(WireDialect::Trino)
            .normalize("-- leading comment\nSHOW TAGS ON ns.t")
            .unwrap();
        assert!(n.statements().is_empty());
        assert_eq!(n.update_type(), None);
        assert!(matches!(
            classify_normalized(n).unwrap(),
            StatementKind::ShowTags(ref t) if t == "ns.t"
        ));
    }

    #[test]
    fn classify_normalized_reuses_the_ast() {
        let n = SqlFrontDoor::new(WireDialect::Flight)
            .normalize("CREATE VIEW v AS SELECT 1")
            .unwrap();
        assert_eq!(n.update_type(), Some(UpdateType::CreateView));
        assert!(matches!(
            classify_normalized(n).unwrap(),
            StatementKind::CreateView(_)
        ));

        let n = SqlFrontDoor::new(WireDialect::Flight)
            .normalize("INSERT INTO t VALUES 1")
            .unwrap();
        assert_eq!(n.update_type(), Some(UpdateType::Insert));
        assert!(matches!(
            classify_normalized(n).unwrap(),
            StatementKind::Insert(_)
        ));
    }

    #[test]
    fn create_view_security_clause_parses_on_every_door() {
        // #768: dbt-trino renders `security definer`; Flight accepted it, the
        // Trino door said "Expected: AS, found: security".
        for dialect in DIALECTS {
            let n = SqlFrontDoor::new(dialect)
                .normalize(
                    "create or replace view quickstart.demo.v1 security definer as select 1 as x",
                )
                .unwrap_or_else(|e| panic!("{dialect:?}: {e}"));
            assert_eq!(n.update_type(), Some(UpdateType::CreateView));
            assert!(n.source_rewritten());
            assert!(n.sql().contains(crate::VIEW_SECURITY_OPTION), "{}", n.sql());
        }
    }

    /// One door's verdict: the kind name, or the error code.
    fn verdict(r: sqe_core::Result<StatementKind>) -> String {
        match r {
            Ok(kind) => kind.name().to_string(),
            Err(e) => format!("{:?}", e.error_code()),
        }
    }

    /// Every wire door's verdict: pre-parse pipeline, front door, classify.
    fn door_verdicts(sql: &str) -> Vec<(String, String)> {
        let user = crate::UserSql::new(sql);
        [
            WireDialect::Trino,
            WireDialect::Flight,
            WireDialect::Embedded,
            WireDialect::Mcp,
        ]
        .iter()
        .map(|d| {
            let r = crate::pre_parse_pipeline(&user).and_then(|c| {
                SqlFrontDoor::new(*d)
                    .with_session_catalog(Some("iceberg"))
                    .normalize(c.as_str())
                    .and_then(classify_normalized)
            });
            (format!("{d:?}"), verdict(r))
        })
        .collect()
    }

    /// #811: every door reaches the same verdict for the same statement, and
    /// an EXPLAIN of anything but a query is refused while classifying, in
    /// every EXPLAIN form, rather than by whichever handler runs it.
    #[test]
    fn every_door_reaches_the_same_verdict() {
        const NOT_SUPPORTED: &str = "NotSupported";
        let cases: &[(&str, &str)] = &[
            ("SELECT 1", "query"),
            ("WITH t AS (SELECT 1 AS n) SELECT n FROM t", "query"),
            ("INSERT INTO t VALUES (1)", "insert"),
            ("INSERT INTO t VALUES 1", "insert"),
            // The EXPLAIN FULL inner is classified as written, without the
            // Trino folds, as the explain handler then plans it.
            ("EXPLAIN FULL TABLE t", "SyntaxError"),
            ("DELETE FROM t WHERE id = 1", "delete"),
            ("DROP TABLE t", "drop"),
            ("EXPLAIN SELECT 1", "utility"),
            ("EXPLAIN ANALYZE SELECT 1", "utility"),
            ("EXPLAIN FULL SELECT 1", "explain_full"),
            (
                "EXPLAIN WITH t AS (SELECT 1 AS n) SELECT n FROM t",
                "utility",
            ),
            ("EXPLAIN INSERT INTO t VALUES (1)", NOT_SUPPORTED),
            ("EXPLAIN ANALYZE INSERT INTO t VALUES (1)", NOT_SUPPORTED),
            ("EXPLAIN FULL INSERT INTO t VALUES (1)", NOT_SUPPORTED),
            ("EXPLAIN DELETE FROM t WHERE id = 1", NOT_SUPPORTED),
            ("EXPLAIN ANALYZE DELETE FROM t WHERE id = 1", NOT_SUPPORTED),
            ("EXPLAIN FULL DELETE FROM t WHERE id = 1", NOT_SUPPORTED),
            ("EXPLAIN DROP TABLE t", NOT_SUPPORTED),
            ("EXPLAIN FULL DROP TABLE t", NOT_SUPPORTED),
            ("EXPLAIN CREATE TABLE t AS SELECT 1", NOT_SUPPORTED),
            ("EXPLAIN FULL CREATE TABLE t AS SELECT 1", NOT_SUPPORTED),
            // sqlparser rejects a nested EXPLAIN before classification.
            ("EXPLAIN EXPLAIN SELECT 1", "SyntaxError"),
            ("EXPLAIN FULL EXPLAIN SELECT 1", NOT_SUPPORTED),
            ("EXPLAIN FULL EXPLAIN FULL SELECT 1", NOT_SUPPORTED),
            ("EXPLAIN SHOW TABLES", NOT_SUPPORTED),
            ("EXPLAIN FULL SHOW TAGS ON ns.t", NOT_SUPPORTED),
            ("EXPLAIN FULL", "SyntaxError"),
            (
                "WITH w AS (INSERT INTO t VALUES (1)) SELECT * FROM w",
                NOT_SUPPORTED,
            ),
            ("SELECT * INTO t2 FROM t", NOT_SUPPORTED),
            ("EXPLAIN SELECT * INTO t2 FROM t", NOT_SUPPORTED),
            ("EXPLAIN FULL SELECT * INTO t2 FROM t", NOT_SUPPORTED),
            ("SELECT 1; DROP TABLE t", "SyntaxError"),
            ("EXPLAIN SELECT 1; DROP TABLE t", "SyntaxError"),
            ("EXPLAIN FULL SELECT 1; DROP TABLE t", "SyntaxError"),
            // #683: one SELECT to GenericDialect, a write or two statements
            // to the DuckDB dialect DataFusion plans under.
            (
                "/* /* */ INSERT INTO t SELECT * FROM t; -- */ SELECT * FROM t",
                "SyntaxError",
            ),
            (
                "/* /* */ DELETE FROM t; -- */ SELECT * FROM t",
                "SyntaxError",
            ),
            (
                "/* /* */ COPY (SELECT * FROM t) TO 'out.parquet'; -- */ SELECT * FROM t",
                "SyntaxError",
            ),
            (
                "SELECT q'[', 1 FROM t; DROP TABLE t; -- ]' FROM t",
                "SyntaxError",
            ),
            ("SELECT * FROM t /* closed */", "query"),
        ];
        let mut gaps = Vec::new();
        for (sql, want) in cases {
            for (door, got) in door_verdicts(sql) {
                if got != *want {
                    gaps.push(format!("{door:>8} | {sql} => {got}, want {want}"));
                }
            }
        }
        assert!(
            gaps.is_empty(),
            "door verdicts differ:\n{}",
            gaps.join("\n")
        );
    }
}
