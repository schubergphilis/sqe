//! Ahead-of-planning preparation of the file table functions (architecture
//! review 806).
//!
//! `TableFunctionImpl::call` is synchronous and DataFusion invokes it while
//! planning, but `read_parquet` / `read_csv` / `read_json` have to reach
//! object storage to infer a schema. Until this module they bridged onto the
//! network from inside the hook (`runtime_bridge::block_on_compat`), which is
//! the same shape as the catalog listing hooks the rest of 806 removed: a
//! blocking call in the middle of the planner, and on a current-thread
//! runtime a dedicated thread with a hard deadline.
//!
//! The split here: every file table function implements
//! [`PreparableTableFunction::prepare`], an `async fn` that parses the
//! arguments, runs the path policy, builds the provider and stores it in the
//! function's [`PreparedProviders`] under a key derived from the arguments.
//! `call` then only parses, checks the policy again (cheap, and it keeps the
//! hook itself a gate) and looks the provider up. The coordinator, the
//! embedded CLI and any other planner entry point call
//! [`prepare_statement`] with the final SQL text right before `ctx.sql`; it
//! finds the file-function calls in the statement, converts their literal
//! arguments to the `Expr`s DataFusion would hand to `call`, and awaits each
//! function's `prepare`.
//!
//! A `call` whose arguments were never prepared is a planning error naming
//! the function and the entry point that forgot, not a silent fallback: the
//! bridge is gone, and the error is the only way a new planner path that
//! skips [`prepare_statement`] can be noticed.
//!
//! The session's file functions are recorded in a [`FileTableFunctions`]
//! stored as a `SessionConfig` extension by [`FileTableFunctions::register`],
//! which is also what registers them with DataFusion, so a session cannot
//! have a file function DataFusion knows about that `prepare_statement`
//! does not.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::catalog::{TableFunctionImpl, TableProvider};
use datafusion::common::tree_node::Transformed;
use datafusion::common::Column;
use datafusion::dataframe::DataFrame;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::prelude::SessionContext;
use datafusion::scalar::ScalarValue;
use datafusion::sql::sqlparser::ast::{
    self as sql, FunctionArg, FunctionArgExpr, TableFactor, Visit, Visitor,
};
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use datafusion_expr::{lit, when, Expr, LogicalPlan, Projection};
use futures::future::BoxFuture;

use crate::file_tvf_common::scalar_to_str;

tokio::task_local! {
    /// Providers prepared for the statement being executed. See
    /// [`in_statement`].
    static STATEMENT_PROVIDERS: Arc<StatementProviders>;
}

/// The file-function providers of one statement, keyed by function name and
/// argument list.
///
/// Per statement, not per function instance: the instances live on the
/// session's cached `SessionContext`, and a statement may plan on a context
/// other than the one it prepared on. Another statement's commit invalidates
/// the user's session cache, so the write handler's context for a CTAS can
/// be a fresh one whose functions never saw the front door's `prepare`. With
/// four dbt threads on one token that made `CREATE TABLE ... AS SELECT ...
/// FROM read_parquet(...)` fail intermittently with "not prepared before
/// planning". Keying by name lets any context's function find what this
/// statement prepared, and nothing outlives the statement.
#[derive(Default)]
struct StatementProviders {
    inner: Mutex<HashMap<String, Arc<dyn TableProvider>>>,
    /// `(namespace, table)` names the catalog listed but would not load as
    /// Iceberg during this statement; see [`note_not_iceberg`].
    not_iceberg: Mutex<Vec<(String, String)>>,
    /// Metadata-cache keys this statement already checked against the
    /// catalog; see [`first_check_in_statement`].
    checked: Mutex<std::collections::HashSet<String>>,
}

/// Whether this is the statement's first catalog check of the metadata-cache
/// entry `key`, and record it (#903). Outside a statement scope every call is
/// a first check: nothing bounds the answer, so nothing may be skipped.
// Its only caller is the REST session catalog.
#[cfg_attr(not(feature = "rest"), allow(dead_code))]
pub(crate) fn first_check_in_statement(key: &str) -> bool {
    STATEMENT_PROVIDERS
        .try_with(|scope| {
            let mut checked = scope.checked.lock().unwrap_or_else(PoisonError::into_inner);
            checked.insert(key.to_string())
        })
        .unwrap_or(true)
}

/// Record that the catalog listed `namespace.table` but refused to load it
/// as an Iceberg table (Unity Catalog's Delta tables). The schema provider
/// resolves such a name to no table, so DataFusion's planner reports it as
/// "not found" while `SHOW TABLES` lists it; [`explain_not_iceberg`] uses
/// the note to say what the table is instead. Outside a statement scope it
/// does nothing.
// Its only caller is the REST schema provider.
#[cfg_attr(not(feature = "rest"), allow(dead_code))]
pub(crate) fn note_not_iceberg(namespace: &str, table: &str) {
    let _ = STATEMENT_PROVIDERS.try_with(|scope| {
        scope
            .not_iceberg
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((namespace.to_string(), table.to_string()));
    });
}

/// Reword DataFusion's `table '<name>' not found` for a name this statement
/// noted with [`note_not_iceberg`]. Every other error passes through.
fn explain_not_iceberg(error: DataFusionError) -> DataFusionError {
    let Ok(Some(name)) = STATEMENT_PROVIDERS.try_with(|scope| {
        let noted = scope
            .not_iceberg
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let DataFusionError::Plan(message) = error.find_root() else {
            return None;
        };
        let name = message
            .strip_prefix("table '")?
            .strip_suffix("' not found")?;
        let reference = datafusion::common::TableReference::parse_str(name);
        noted
            .iter()
            .any(|(ns, table)| {
                reference.table() == table && reference.schema().is_some_and(|s| s == ns)
            })
            .then(|| name.to_string())
    }) else {
        return error;
    };
    DataFusionError::Plan(format!(
        "table '{name}' is not an Iceberg table: the catalog lists it but does not \
         serve it as Iceberg (a Delta table in Unity Catalog, for example)"
    ))
}

/// Run `fut`, one statement's execution or planning, with a statement-scoped
/// provider map. Nested calls reuse the outer scope, so a statement's
/// front-door preparation is visible to every plan it makes.
pub async fn in_statement<F: std::future::Future>(fut: F) -> F::Output {
    if STATEMENT_PROVIDERS.try_with(|_| ()).is_ok() {
        fut.await
    } else {
        STATEMENT_PROVIDERS
            .scope(Arc::new(StatementProviders::default()), fut)
            .await
    }
}

/// What [`plan_sql`] and [`plan_parsed`] let DataFusion plan.
///
/// `SessionContext::sql` does not only plan: a DDL statement runs right
/// there, before the caller holds a plan. `SELECT ... INTO
/// datafusion.public.t FROM governed` therefore collected the governed table
/// raw into a session MemTable before the policy rewriter ever saw a plan,
/// and the next query read it back with no row filter or restriction
/// applied. Nothing may execute before policy enforcement sees the plan, so
/// DDL is refused here; the engine's own DDL never reaches DataFusion
/// through SQL text (scratch relations are registered through the API).
fn planning_options() -> datafusion::execution::context::SQLOptions {
    datafusion::execution::context::SQLOptions::new().with_allow_ddl(false)
}

/// Bounds [`plan_with_lateral_aliases`]: one round per alias a chain uses.
const LATERAL_ALIAS_ROUNDS: usize = 16;

/// Plan `sql` with `plan`; when planning fails on a bare name that an
/// earlier select-list item aliases (`SELECT a + 1 AS b, b * 2 AS c`,
/// #878), inline that alias ([`sqe_sql::inline_lateral_alias`]) and plan
/// again. A name the `FROM` relation has never fails, so the column wins
/// over the alias, as in Databricks. Returns the last planning error when no
/// alias explains it.
async fn plan_with_lateral_aliases<T, F, Fut>(sql: &str, mut plan: F) -> DFResult<T>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = DFResult<T>>,
{
    let mut text = sql.to_string();
    for _ in 0..LATERAL_ALIAS_ROUNDS {
        let error = match plan(text.clone()).await {
            Ok(planned) => return Ok(planned),
            Err(error) => error,
        };
        let inlined = unresolved_bare_name(&error)
            .and_then(|name| sqe_sql::inline_lateral_alias(&text, name));
        match inlined {
            Some(next) => text = next,
            None => return Err(error),
        }
    }
    plan(text).await
}

/// The unqualified column name a planning error could not resolve.
fn unresolved_bare_name(error: &DataFusionError) -> Option<&str> {
    let DataFusionError::SchemaError(schema_error, _) = error.find_root() else {
        return None;
    };
    match schema_error.as_ref() {
        datafusion::common::SchemaError::FieldNotFound { field, .. }
            if field.relation.is_none() =>
        {
            Some(field.name.as_str())
        }
        _ => None,
    }
}

/// `SessionState::create_logical_plan`, parsing with
/// [`sqe_sql::ExecutionDialect`] instead of the session's named dialect.
/// DataFusion's dialect setting is a name, and the DuckDB dialect it names
/// does not tokenize the `|>` pipe operator (#851); the planner does plan
/// pipe queries. Same recursion limit and single-statement rule as
/// DataFusion's own `sql_to_statement`.
///
/// `->` is parsed as an operator first ([`sqe_sql::ArrowExecutionDialect`])
/// and promoted to a lambda only inside higher-order calls, so a JSON arrow
/// on a bare column is not read as a lambda (#913). Text that only parses
/// with lambda syntax (`lambda x: ...`, a typed parameter) is parsed as
/// before.
async fn parse_and_plan(
    state: &datafusion::execution::SessionState,
    sql: &str,
) -> DFResult<LogicalPlan> {
    let recursion_limit = state.config().options().sql_parser.recursion_limit.get();
    let parse = |dialect: &dyn datafusion::sql::sqlparser::dialect::Dialect| {
        datafusion::sql::parser::DFParserBuilder::new(sql)
            .with_dialect(dialect)
            .with_recursion_limit(recursion_limit)
            .build()?
            .parse_statements()
    };
    let mut statements = match parse(&sqe_sql::ArrowExecutionDialect) {
        Ok(mut statements) => {
            let higher_order = |name: &str| state.higher_order_functions().contains_key(name);
            for statement in &mut statements {
                promote_lambdas(statement, &higher_order);
            }
            statements
        }
        Err(_) => parse(&sqe_sql::ExecutionDialect)?,
    };
    if statements.len() > 1 {
        return datafusion::common::not_impl_err!(
            "The context currently only supports a single SQL statement"
        );
    }
    let statement = statements.pop_front().ok_or_else(|| {
        DataFusionError::Plan("No SQL statements were provided in the query string".into())
    })?;
    state.statement_to_plan(statement).await
}

/// [`sqe_sql::promote_lambda_arguments`] through DataFusion's statement
/// wrappers (`EXPLAIN`, `COPY (query) TO`).
fn promote_lambdas(
    statement: &mut datafusion::sql::parser::Statement,
    higher_order: &dyn Fn(&str) -> bool,
) {
    use datafusion::sql::parser::{CopyToSource, Statement as DFStatement};
    match statement {
        DFStatement::Statement(statement) => {
            sqe_sql::promote_lambda_arguments(statement.as_mut(), higher_order);
        }
        DFStatement::Explain(explain) => promote_lambdas(&mut explain.statement, higher_order),
        DFStatement::CopyTo(copy) => {
            if let CopyToSource::Query(query) = &mut copy.source {
                sqe_sql::promote_lambda_arguments(query.as_mut(), higher_order);
            }
        }
        DFStatement::CreateExternalTable(_)
        | DFStatement::CreateExternalCatalog(_)
        | DFStatement::Reset(_) => {}
    }
}

/// `SessionContext::sql_with_options` over [`parse_and_plan`].
async fn sql_with_options(
    ctx: &SessionContext,
    sql: &str,
    options: datafusion::execution::context::SQLOptions,
) -> DFResult<DataFrame> {
    let plan = parse_and_plan(&ctx.state(), sql).await?;
    options.verify_plan(&plan)?;
    ctx.execute_logical_plan(plan).await
}

/// Prepare the file table functions `sql` calls, then plan it: the one way
/// a planner entry point should reach `ctx.sql`. Refuses DDL
/// ([`planning_options`]).
pub async fn plan_sql(
    ctx: &SessionContext,
    sql: &str,
) -> DFResult<datafusion::dataframe::DataFrame> {
    in_statement(async {
        prepare_statement(ctx, sql).await?;
        let df = plan_with_lateral_aliases(sql, |sql| async move {
            sql_with_options(ctx, &sql, planning_options()).await
        })
        .await
        .map_err(explain_not_iceberg)?;
        finish_plan(df)
    })
    .await
}

/// The steps every planner entry point runs on a plan just made from SQL
/// text, before the policy enforcer sees it.
fn finish_plan(df: DataFrame) -> DFResult<DataFrame> {
    let (state, plan) = bind_statement_params(df)?.into_parts();
    let enabled = state.config().information_schema();
    let plan = crate::info_schema_scope::scope_information_schema(plan, enabled)?;
    name_unknown_types(DataFrame::new(state, plan))
}

/// Bind the statement's parameter values ([`crate::txn::with_params`]) into
/// a plan just made from SQL text. Every planner entry point calls it, so a
/// statement whose executor plans several derived queries (a MERGE's source
/// and its checks, a DELETE's filter) binds each one, before the policy
/// enforcer sees the plan.
fn bind_statement_params(df: DataFrame) -> DFResult<DataFrame> {
    let Some(params) = crate::txn::params() else {
        return Ok(df);
    };
    let (state, plan) = df.into_parts();
    let plan = match crate::txn::insert_target() {
        Some(target) => sqe_core::type_insert_placeholders(plan, &target)?,
        None => plan,
    };
    let plan = sqe_core::bind_params(plan, &params).map_err(DataFusionError::Plan)?;
    Ok(DataFrame::new(state, plan))
}

/// `information_schema.columns` names each type by its Arrow display, so an
/// Iceberg V3 `unknown` column (Arrow `Null`) read as `Null` over Flight SQL
/// while DESCRIBE and the Trino endpoint said `unknown` (#859). Rewritten at
/// the scan, before the optimizer pushes filters into it, so `WHERE
/// data_type = 'unknown'` matches as well. Only the bare `Null` changes;
/// nested types keep their Arrow display.
fn name_unknown_types(df: DataFrame) -> DFResult<DataFrame> {
    let (state, plan) = df.into_parts();
    let plan = plan
        .transform_up_with_subqueries(|node| {
            let LogicalPlan::TableScan(scan) = &node else {
                return Ok(Transformed::no(node));
            };
            let is_columns = scan.table_name.schema() == Some("information_schema")
                && scan.table_name.table() == "columns";
            let schema = Arc::clone(node.schema());
            if !is_columns || schema.field_with_unqualified_name("data_type").is_err() {
                return Ok(Transformed::no(node));
            }
            let exprs = schema
                .iter()
                .map(|(qualifier, field)| {
                    let column = Expr::Column(Column::from((qualifier, field)));
                    if field.name() != "data_type" {
                        return Ok(column);
                    }
                    Ok(when(column.clone().eq(lit("Null")), lit("unknown"))
                        .otherwise(column)?
                        .alias_qualified(qualifier.cloned(), "data_type"))
                })
                .collect::<DFResult<Vec<_>>>()?;
            let projection = Projection::try_new(exprs, Arc::new(node))?;
            Ok(Transformed::yes(LogicalPlan::Projection(projection)))
        })?
        .data;
    Ok(DataFrame::new(state, plan))
}

/// [`plan_sql`] for a session no policy governs (the embedded CLI: no auth,
/// no policy), whose users create tables through DataFusion's own DDL. DDL
/// runs while planning, so never call this where a policy enforcer exists.
pub async fn plan_sql_without_policy(
    ctx: &SessionContext,
    sql: &str,
) -> DFResult<datafusion::dataframe::DataFrame> {
    in_statement(async {
        prepare_statement(ctx, sql).await?;
        let df = plan_with_lateral_aliases(sql, |sql| async move {
            sql_with_options(ctx, &sql, datafusion::execution::context::SQLOptions::new()).await
        })
        .await
        .map_err(explain_not_iceberg)?;
        finish_plan(df)
    })
    .await
}

/// [`plan_sql`] preparing from a statement the caller already parsed (the
/// engine's front door accepts syntax `GenericDialect` does not).
pub async fn plan_parsed(
    ctx: &SessionContext,
    statement: &sql::Statement,
    sql: &str,
) -> DFResult<datafusion::dataframe::DataFrame> {
    in_statement(async {
        prepare_parsed_statement(ctx, statement).await?;
        let df = plan_with_lateral_aliases(sql, |sql| async move {
            sql_with_options(ctx, &sql, planning_options()).await
        })
        .await
        .map_err(explain_not_iceberg)?;
        finish_plan(df)
    })
    .await
}

/// The schema `plan` yields once the analyzer has coerced it, which is what
/// execution produces. A freshly planned `DataFrame` carries the
/// pre-analysis schema. Before DataFusion 56 a `UNION` of decimal literals
/// with different precisions took its first branch's type there
/// (`500000.0` and `1000000.0`: Decimal(7,1)) while execution widened it
/// (Decimal(8,1)), and a table created from the pre-analysis schema refused
/// its own rows (#839). 56 widens the union at planning; other coercions can
/// still differ, so CTAS keeps reading this schema. Recursive like
/// planning: call it where the plan was planned.
pub fn analyzed_schema(
    ctx: &SessionContext,
    plan: &datafusion::logical_expr::LogicalPlan,
) -> DFResult<datafusion::common::DFSchemaRef> {
    let state = ctx.state();
    let analyzed = state
        .analyzer()
        .execute_and_check(plan.clone(), state.config_options(), |_, _| {})?;
    Ok(Arc::clone(analyzed.schema()))
}

/// [`plan_sql`] for callers that hold a `SessionState` and want the logical
/// plan.
pub async fn create_logical_plan(
    state: &datafusion::execution::SessionState,
    sql: &str,
) -> DFResult<datafusion_expr::LogicalPlan> {
    in_statement(async {
        if mentions_file_function(sql) {
            if let Some(registry) = state.config().get_extension::<FileTableFunctions>() {
                registry.prepare_statement(sql).await?;
            }
        }
        let plan =
            plan_with_lateral_aliases(sql, |sql| async move { parse_and_plan(state, &sql).await })
                .await
                .map_err(explain_not_iceberg)?;
        match crate::txn::params() {
            Some(params) => sqe_core::bind_params(plan, &params).map_err(DataFusionError::Plan),
            None => Ok(plan),
        }
    })
    .await
}

/// A file table function's handle on the current statement's prepared
/// providers. Holds only the function's name; the providers themselves live
/// in the statement scope ([`in_statement`]).
#[derive(Debug, Default)]
pub struct PreparedProviders {
    name: String,
}

impl PreparedProviders {
    /// The handle for the function registered as `name`.
    pub fn named(name: &str) -> Self {
        Self {
            name: name.to_ascii_lowercase(),
        }
    }

    fn slot(&self, exprs: &[Expr]) -> String {
        format!("{}\u{1e}{}", self.name, Self::key(exprs))
    }

    /// The lookup key for an argument list: every literal rendered as its
    /// string value, `col = 'v'` named forms as `col=v`, so the `Expr`s the
    /// SQL planner builds and the ones [`prepare_statement`] builds from the
    /// same text agree regardless of how each spells a literal internally.
    pub fn key(exprs: &[Expr]) -> String {
        exprs
            .iter()
            .map(|e| match e {
                Expr::Literal(sv, _) => scalar_to_str(sv)
                    .map(str::to_string)
                    .unwrap_or_else(|| sv.to_string()),
                Expr::BinaryExpr(b) => match (b.left.as_ref(), b.right.as_ref()) {
                    (Expr::Column(c), Expr::Literal(sv, _)) => format!(
                        "{}={}",
                        c.name,
                        scalar_to_str(sv)
                            .map(str::to_string)
                            .unwrap_or_else(|| sv.to_string())
                    ),
                    _ => format!("{e:?}"),
                },
                other => format!("{other:?}"),
            })
            .collect::<Vec<_>>()
            .join("\u{1f}")
    }

    /// Store the provider built for `exprs` in the current statement's scope.
    /// Outside a statement scope there is nowhere to keep it: the following
    /// `call` then reports "not prepared", naming the entry point to fix.
    pub fn insert(&self, exprs: &[Expr], provider: Arc<dyn TableProvider>) {
        let provider: Arc<dyn TableProvider> = Arc::new(FileTableProvider { inner: provider });
        let slot = self.slot(exprs);
        let stored = STATEMENT_PROVIDERS.try_with(|scope| {
            scope
                .inner
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(slot, provider);
        });
        if stored.is_err() {
            tracing::debug!(function = %self.name, "file table function prepared outside a statement scope; dropped");
        }
    }

    /// The provider this statement prepared for `exprs`, if any.
    pub fn get(&self, exprs: &[Expr]) -> Option<Arc<dyn TableProvider>> {
        let slot = self.slot(exprs);
        STATEMENT_PROVIDERS
            .try_with(|scope| {
                scope
                    .inner
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .get(&slot)
                    .cloned()
            })
            .ok()
            .flatten()
    }

    /// The error `call` returns when nothing was prepared for its arguments.
    pub fn not_prepared(fn_name: &str, exprs: &[Expr]) -> DataFusionError {
        let path = exprs
            .first()
            .and_then(|e| match e {
                Expr::Literal(sv, _) => scalar_to_str(sv).map(str::to_string),
                _ => None,
            })
            .unwrap_or_default();
        DataFusionError::Plan(format!(
            "{fn_name}('{path}', ...): the table function was not prepared before planning. \
             Every planner entry point must plan through \
             sqe_catalog::file_tvf_prepare::plan_sql (or prepare inside in_statement) \
             rather than calling ctx.sql directly \
             (architecture review 806: no network IO inside DataFusion's synchronous hooks)"
        ))
    }
}

/// The provider of a file table function call, as the plan sees it.
///
/// Marks the scan as a file read for the policy rewriter
/// ([`is_file_table_provider`]): a file carries no Iceberg column tags, and
/// access to it is governed by the `[storage.tvf]` path policy, so the
/// rewriter must not deny it for an unknown tag state. The marker is the
/// provider's type, not the scan name, so a table named `read_csv()` gains
/// nothing. Read-only: the write methods keep the trait's refusals.
#[derive(Debug)]
struct FileTableProvider {
    inner: Arc<dyn TableProvider>,
}

#[async_trait::async_trait]
impl TableProvider for FileTableProvider {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.inner.schema()
    }
    fn constraints(&self) -> Option<&datafusion::common::Constraints> {
        self.inner.constraints()
    }
    fn table_type(&self) -> datafusion::datasource::TableType {
        self.inner.table_type()
    }
    fn get_table_definition(&self) -> Option<&str> {
        self.inner.get_table_definition()
    }
    fn get_logical_plan(
        &'_ self,
    ) -> Option<std::borrow::Cow<'_, datafusion::logical_expr::LogicalPlan>> {
        self.inner.get_logical_plan()
    }
    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.inner.get_column_default(column)
    }
    // Desugared `async_trait` signatures that hand back the inner provider's
    // future: no new async block, so no new `Send` proof to compile.
    fn scan<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        state: &'life1 dyn datafusion::catalog::Session,
        projection: Option<&'life2 [usize]>,
        filters: &'life3 [Expr],
        limit: Option<usize>,
    ) -> BoxFuture<'async_trait, DFResult<Arc<dyn datafusion::physical_plan::ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.scan(state, projection, filters, limit)
    }
    fn scan_with_args<'a, 'life0, 'life1, 'async_trait>(
        &'life0 self,
        state: &'life1 dyn datafusion::catalog::Session,
        args: datafusion::catalog::ScanArgs<'a>,
    ) -> BoxFuture<'async_trait, DFResult<datafusion::catalog::ScanResult>>
    where
        'a: 'async_trait,
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        self.inner.scan_with_args(state, args)
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DFResult<Vec<datafusion::logical_expr::TableProviderFilterPushDown>> {
        self.inner.supports_filters_pushdown(filters)
    }
    fn statistics(&self) -> Option<datafusion::common::Statistics> {
        self.inner.statistics()
    }
}

/// Whether `provider` is a file table function's (`read_csv`,
/// `read_parquet`, `read_json`, ...). Injected into the policy rewriter,
/// which cannot name the type.
pub fn is_file_table_provider(provider: &dyn TableProvider) -> bool {
    (provider as &dyn std::any::Any)
        .downcast_ref::<FileTableProvider>()
        .is_some()
}

/// A table function whose provider is built ahead of planning.
pub trait PreparableTableFunction: TableFunctionImpl {
    /// Parse `exprs`, enforce the path policy, build the provider and store it
    /// so the following `call(exprs)` can return it without blocking.
    fn prepare<'a>(&'a self, exprs: &'a [Expr]) -> BoxFuture<'a, DFResult<()>>;
}

/// The file table functions registered on one session, so
/// [`prepare_statement`] can find them by name. Lives in the session's
/// `SessionConfig` extensions.
#[derive(Default)]
pub struct FileTableFunctions {
    functions: Mutex<HashMap<String, Arc<dyn PreparableTableFunction>>>,
}

impl std::fmt::Debug for FileTableFunctions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<String> = self
            .functions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .keys()
            .cloned()
            .collect();
        f.debug_struct("FileTableFunctions").field("functions", &names).finish()
    }
}

impl FileTableFunctions {
    /// Register `function` with DataFusion under `name` and record it for
    /// [`prepare_statement`]. The one way a file table function reaches a
    /// session: `ctx.register_udtf` alone would leave `call` with nothing
    /// prepared.
    pub fn register(ctx: &SessionContext, name: &str, function: Arc<dyn PreparableTableFunction>) {
        let registry = match ctx.state().config().get_extension::<FileTableFunctions>() {
            Some(existing) => existing,
            None => {
                let fresh = Arc::new(FileTableFunctions::default());
                ctx.state_ref()
                    .write()
                    .config_mut()
                    .set_extension(Arc::clone(&fresh));
                fresh
            }
        };
        registry
            .functions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name.to_ascii_lowercase(), Arc::clone(&function));
        ctx.register_udtf(name, function);
    }

    fn get(&self, name: &str) -> Option<Arc<dyn PreparableTableFunction>> {
        self.functions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(&name.to_ascii_lowercase())
            .cloned()
    }

    /// Prepare every call to a registered file table function in `sql`.
    ///
    /// `sql` must be the text that is about to be handed to `ctx.sql`, after
    /// every rewrite (named `k => v` arguments are already positional
    /// `'k=v'` literals by then; both forms are accepted anyway). Text that
    /// does not parse prepares nothing and returns `Ok`: the planner reports
    /// the syntax error with its own wording. A call whose arguments are not
    /// literals is an error here, as it would be in `call`.
    pub async fn prepare_statement(&self, sql: &str) -> DFResult<()> {
        let Ok(statements) = Parser::parse_sql(&GenericDialect {}, sql) else {
            return Ok(());
        };
        self.prepare_parsed(&statements).await
    }

    /// Prepare every call in statements the caller has already parsed.
    ///
    /// For a caller holding the engine's own parse of the user's text:
    /// `GenericDialect` rejects syntax the engine accepts (a CTAS with
    /// `PARTITIONED BY (month(d))`), and [`Self::prepare_statement`] then
    /// prepares nothing, so the write handler's later `ctx.sql` of the
    /// SELECT failed with "the table function was not prepared".
    pub async fn prepare_parsed(&self, statements: &[sql::Statement]) -> DFResult<()> {
        let mut calls = FileFunctionCalls::default();
        for statement in statements {
            let _ = statement.visit(&mut calls);
        }
        for (name, args) in calls.calls {
            let Some(function) = self.get(&name) else {
                continue;
            };
            let exprs = args
                .iter()
                .map(convert_arg)
                .collect::<DFResult<Vec<Expr>>>()
                .map_err(|e| DataFusionError::Plan(format!("{name}: {e}")))?;
            // A statement prepares each call once: the front door prepares
            // from its own parse, and the write handler's `plan_sql` of the
            // CTAS SELECT would otherwise list the same prefix again.
            if PreparedProviders::named(&name).get(&exprs).is_some() {
                continue;
            }
            function.prepare(&exprs).await?;
        }
        Ok(())
    }
}

/// The file table functions this module knows how to prepare. A statement
/// that mentions none of them (case-insensitively) has nothing to prepare,
/// which lets callers skip the parse and the session-context build.
pub const FILE_TABLE_FUNCTIONS: [&str; 3] = ["read_parquet", "read_csv", "read_json"];

/// True when `sql` mentions one of [`FILE_TABLE_FUNCTIONS`]; a textual test
/// that may say yes for a comment or a string, never no for a real call.
pub fn mentions_file_function(sql: &str) -> bool {
    let lower = sql.to_ascii_lowercase();
    FILE_TABLE_FUNCTIONS.iter().any(|f| lower.contains(f))
}

/// Prepare the file table functions `sql` calls on `ctx`; a no-op for a
/// session that registered none or a statement that calls none. Call right
/// before `ctx.sql(sql)`.
pub async fn prepare_statement(ctx: &SessionContext, sql: &str) -> DFResult<()> {
    if !mentions_file_function(sql) {
        return Ok(());
    }
    let Some(registry) = ctx.state().config().get_extension::<FileTableFunctions>() else {
        return Ok(());
    };
    registry.prepare_statement(sql).await
}

/// [`prepare_statement`] for a statement the caller already parsed (the
/// engine's front door accepts syntax `GenericDialect` does not).
pub async fn prepare_parsed_statement(
    ctx: &SessionContext,
    statement: &sql::Statement,
) -> DFResult<()> {
    let Some(registry) = ctx.state().config().get_extension::<FileTableFunctions>() else {
        return Ok(());
    };
    registry.prepare_parsed(std::slice::from_ref(statement)).await
}

/// Every `FROM f(args)` in a statement, by lowercased function name.
#[derive(Default)]
struct FileFunctionCalls {
    calls: Vec<(String, Vec<FunctionArg>)>,
}

impl Visitor for FileFunctionCalls {
    type Break = ();

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<Self::Break> {
        if let TableFactor::Table {
            name,
            args: Some(args),
            ..
        } = factor
        {
            if let Some(last) = name.0.last().and_then(|p| p.as_ident()) {
                self.calls
                    .push((last.value.to_ascii_lowercase(), args.args.clone()));
            }
        }
        ControlFlow::Continue(())
    }
}

/// One sqlparser function argument as the `Expr` DataFusion's planner would
/// build for it: literals stay literals, `name => 'v'` and `name = 'v'`
/// become the positional `'name=v'` literal `parse_file_tvf_args` accepts.
fn convert_arg(arg: &FunctionArg) -> DFResult<Expr> {
    match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(sql::Expr::BinaryOp {
            left,
            op: sql::BinaryOperator::Eq,
            right,
        })) => match (left.as_ref(), literal_text(right)) {
            (sql::Expr::Identifier(ident), Some(value)) => {
                Ok(lit(format!("{}={value}", ident.value)))
            }
            _ => Err(DataFusionError::Plan(format!(
                "named argument must be `name = <literal>`, got `{arg}`"
            ))),
        },
        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => literal_expr(expr)
            .ok_or_else(|| DataFusionError::Plan(format!("argument must be a literal, got `{arg}`"))),
        FunctionArg::Named { name, arg, .. } | FunctionArg::ExprNamed { name: sql::Expr::Identifier(name), arg, .. } => {
            match arg {
                FunctionArgExpr::Expr(expr) => literal_text(expr)
                    .map(|value| lit(format!("{}={value}", name.value)))
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "named argument `{}` must be a literal, got `{arg}`",
                            name.value
                        ))
                    }),
                _ => Err(DataFusionError::Plan(format!(
                    "named argument `{}` cannot be a wildcard",
                    name.value
                ))),
            }
        }
        other => Err(DataFusionError::Plan(format!(
            "unsupported table function argument `{other}`"
        ))),
    }
}

/// The `Expr::Literal` for a sqlparser literal expression, or `None` when it
/// is not one.
fn literal_expr(expr: &sql::Expr) -> Option<Expr> {
    match expr {
        sql::Expr::Value(v) => match &v.value {
            sql::Value::SingleQuotedString(s)
            | sql::Value::DoubleQuotedString(s)
            | sql::Value::EscapedStringLiteral(s)
            | sql::Value::TripleSingleQuotedString(s) => Some(lit(s.as_str())),
            sql::Value::Number(n, _) => {
                let text = n.to_string();
                text.parse::<i64>()
                    .map(lit)
                    .or_else(|_| text.parse::<f64>().map(lit))
                    .ok()
            }
            sql::Value::Boolean(b) => Some(lit(*b)),
            sql::Value::Null => Some(Expr::Literal(ScalarValue::Null, None)),
            _ => None,
        },
        sql::Expr::Nested(inner) => literal_expr(inner),
        sql::Expr::UnaryOp {
            op: sql::UnaryOperator::Minus,
            expr,
        } => match literal_expr(expr)? {
            Expr::Literal(ScalarValue::Int64(Some(i)), _) => Some(lit(-i)),
            Expr::Literal(ScalarValue::Float64(Some(f)), _) => Some(lit(-f)),
            _ => None,
        },
        _ => None,
    }
}

/// The text of a literal used as a named-argument value.
fn literal_text(expr: &sql::Expr) -> Option<String> {
    match literal_expr(expr)? {
        Expr::Literal(sv, _) => Some(
            scalar_to_str(&sv)
                .map(str::to_string)
                .unwrap_or_else(|| sv.to_string()),
        ),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Records what it was asked to prepare; `call` serves a stub only when
    /// prepared, like the real functions.
    #[derive(Debug, Default)]
    struct Recording {
        prepared: PreparedProviders,
        calls: Mutex<Vec<Vec<Expr>>>,
        prepares: AtomicUsize,
    }

    impl TableFunctionImpl for Recording {
        fn call(&self, exprs: &[Expr]) -> DFResult<Arc<dyn TableProvider>> {
            self.calls.lock().unwrap().push(exprs.to_vec());
            self.prepared
                .get(exprs)
                .ok_or_else(|| PreparedProviders::not_prepared("recording", exprs))
        }
    }

    impl PreparableTableFunction for Recording {
        fn prepare<'a>(&'a self, exprs: &'a [Expr]) -> BoxFuture<'a, DFResult<()>> {
            Box::pin(async move {
                self.prepares.fetch_add(1, Ordering::SeqCst);
                use datafusion::arrow::datatypes::{DataType, Field, Schema};
                let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
                let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![]])?;
                self.prepared.insert(exprs, Arc::new(table));
                Ok(())
            })
        }
    }

    /// #851: a pipe query plans through every entry point under the engine
    /// session config (DuckDB dialect) and returns what its standard-SQL
    /// form returns. DataFusion plans pipes; DuckDB did not tokenize `|>`.
    #[tokio::test]
    async fn pipe_query_matches_its_standard_sql_form() {
        use datafusion::arrow::util::pretty::pretty_format_batches;
        let ctx = SessionContext::new_with_config(crate::session_tuning::engine_session_config());
        let orders = "CREATE TABLE orders AS SELECT * FROM (VALUES \
            (1, DATE '2026-02-01', 800), (1, DATE '2026-03-01', 400), \
            (2, DATE '2025-12-01', 5000), (2, DATE '2026-01-05', 900), \
            (3, DATE '2026-04-01', 3000)) AS v(customer_id, order_date, amount)";
        ctx.sql(orders).await.unwrap();
        let pipe = "FROM orders \
            |> WHERE order_date >= DATE '2026-01-01' \
            |> AGGREGATE SUM(amount) AS total_spent GROUP BY customer_id \
            |> WHERE total_spent > 1000 \
            |> ORDER BY total_spent DESC";
        let standard = "SELECT customer_id, SUM(amount) AS total_spent FROM orders \
            WHERE order_date >= DATE '2026-01-01' GROUP BY customer_id \
            HAVING SUM(amount) > 1000 ORDER BY total_spent DESC";
        let expected = "+-------------+-------------+\n\
                        | customer_id | total_spent |\n\
                        +-------------+-------------+\n\
                        | 3           | 3000        |\n\
                        | 1           | 1200        |\n\
                        +-------------+-------------+";
        // Every protocol hands the planner front-door text (bare `FROM t`
        // becomes `SELECT * FROM t` there).
        let door = sqe_sql::SqlFrontDoor::new(sqe_sql::WireDialect::Flight);
        for sql in [pipe, standard] {
            let normalized = door.normalize(sql).unwrap();
            let sql = normalized.sql();
            let df = plan_sql(&ctx, sql).await.unwrap();
            let rows = df.collect().await.unwrap();
            assert_eq!(pretty_format_batches(&rows).unwrap().to_string(), expected);
            let plan = create_logical_plan(&ctx.state(), sql).await.unwrap();
            let df = ctx.execute_logical_plan(plan).await.unwrap();
            let rows = df.collect().await.unwrap();
            assert_eq!(pretty_format_batches(&rows).unwrap().to_string(), expected);
        }
        // Pipe operators DataFusion does not plan say so.
        let drop = "FROM orders |> DROP amount";
        let err = plan_sql(&ctx, drop).await.unwrap_err();
        assert!(err.to_string().contains("not supported"), "{err}");
        // Two statements stay refused, as in DataFusion's own parser.
        let err = plan_sql(&ctx, "SELECT 1; SELECT 2").await.unwrap_err();
        assert!(err.to_string().contains("single SQL statement"), "{err}");
    }

    /// #913: a JSON arrow on a bare column plans as a JSON arrow through
    /// every entry point, `EXPLAIN` included, while lambdas in higher-order
    /// calls keep planning.
    #[tokio::test]
    async fn json_arrow_on_a_bare_column_is_not_a_lambda() {
        use datafusion::arrow::util::pretty::pretty_format_batches;
        let mut ctx =
            SessionContext::new_with_config(crate::session_tuning::engine_session_config());
        crate::session_tuning::register_engine_functions(&mut ctx).unwrap();
        ctx.sql(
            "CREATE TABLE events AS SELECT * FROM (VALUES \
             ('{\"session\": {\"device\": {\"type\": \"mobile\"}}}')) AS v(payload)",
        )
        .await
        .unwrap();
        let cases = [
            (
                "SELECT payload -> 'session' -> 'device' ->> 'type' AS device_type FROM events",
                "+-------------+\n\
                 | device_type |\n\
                 +-------------+\n\
                 | mobile      |\n\
                 +-------------+",
            ),
            (
                "SELECT count(*) AS n FROM events \
                 WHERE (payload -> 'session' -> 'device' ->> 'type') = 'mobile'",
                "+---+\n\
                 | n |\n\
                 +---+\n\
                 | 1 |\n\
                 +---+",
            ),
            (
                "SELECT transform(filter([1, 2, 3], x -> x > 1), x -> x * 10) AS v",
                "+----------+\n\
                 | v        |\n\
                 +----------+\n\
                 | [20, 30] |\n\
                 +----------+",
            ),
        ];
        for (sql, expected) in cases {
            let rows = plan_sql(&ctx, sql).await.unwrap().collect().await.unwrap();
            assert_eq!(
                pretty_format_batches(&rows).unwrap().to_string(),
                expected,
                "{sql}"
            );
            let plan = create_logical_plan(&ctx.state(), sql).await.unwrap();
            let rows = ctx
                .execute_logical_plan(plan)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(
                pretty_format_batches(&rows).unwrap().to_string(),
                expected,
                "{sql}"
            );
            plan_sql(&ctx, &format!("EXPLAIN {sql}")).await.unwrap();
        }
    }

    /// #878 over #851: a lateral alias in a pipe `SELECT` or `EXTEND` step
    /// plans through every entry point, as it does in a plain `SELECT`.
    #[tokio::test]
    async fn lateral_alias_in_a_pipe_step_plans() {
        use datafusion::arrow::util::pretty::pretty_format_batches;
        let ctx = SessionContext::new_with_config(crate::session_tuning::engine_session_config());
        ctx.sql("CREATE TABLE t AS SELECT * FROM (VALUES (1), (2)) AS v(a)")
            .await
            .unwrap();
        let expected = "+---+---+\n\
                        | b | c |\n\
                        +---+---+\n\
                        | 2 | 4 |\n\
                        | 3 | 6 |\n\
                        +---+---+";
        for sql in [
            "SELECT * FROM t |> SELECT a + 1 AS b, b * 2 AS c |> ORDER BY b",
            "SELECT * FROM t |> EXTEND a + 1 AS b, b * 2 AS c |> SELECT b, c |> ORDER BY b",
        ] {
            let rows = plan_sql(&ctx, sql).await.unwrap().collect().await.unwrap();
            assert_eq!(
                pretty_format_batches(&rows).unwrap().to_string(),
                expected,
                "{sql}"
            );
            let plan = create_logical_plan(&ctx.state(), sql).await.unwrap();
            let rows = ctx
                .execute_logical_plan(plan)
                .await
                .unwrap()
                .collect()
                .await
                .unwrap();
            assert_eq!(
                pretty_format_batches(&rows).unwrap().to_string(),
                expected,
                "{sql}"
            );
        }
    }

    /// #839: the analyzed schema matches what execution yields. Before
    /// DataFusion 56 the planned schema typed the UNION by its first branch
    /// (7, 1); since 56 it is widened at planning as well.
    #[tokio::test]
    async fn analyzed_schema_widens_a_mixed_precision_decimal_union() {
        use datafusion::arrow::datatypes::DataType;
        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new()
                .set_bool("datafusion.sql_parser.parse_float_as_decimal", true),
        );
        let df = plan_sql(&ctx, "SELECT 500000.0 AS b UNION ALL SELECT 1000000.0")
            .await
            .unwrap();
        assert_eq!(
            df.schema().field(0).data_type(),
            &DataType::Decimal128(8, 1)
        );
        let analyzed = analyzed_schema(&ctx, df.logical_plan()).unwrap();
        assert_eq!(analyzed.field(0).data_type(), &DataType::Decimal128(8, 1));
        let batches = df.collect().await.unwrap();
        assert_eq!(
            batches[0].schema().field(0).data_type(),
            analyzed.field(0).data_type()
        );
    }

    /// #859: an unknown column (Arrow `Null`) is `unknown` in
    /// `information_schema.columns`, in the projection and in a filter, also
    /// from a subquery; other types keep their Arrow display.
    #[tokio::test]
    async fn information_schema_names_a_null_column_unknown() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        let ctx = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new().with_information_schema(true),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new("u", DataType::Null, true),
        ]));
        let table = datafusion::datasource::MemTable::try_new(schema, vec![vec![]]).unwrap();
        ctx.register_table("t", Arc::new(table)).unwrap();
        let rows = |sql: &'static str| {
            let ctx = ctx.clone();
            async move {
                let batches = plan_sql(&ctx, sql).await.unwrap().collect().await.unwrap();
                datafusion::arrow::util::pretty::pretty_format_batches(&batches)
                    .unwrap()
                    .to_string()
            }
        };
        let all = rows(
            "SELECT column_name, data_type FROM information_schema.columns \
             WHERE table_name = 't' ORDER BY ordinal_position",
        )
        .await;
        assert!(all.contains("| id          | Int32     |"), "{all}");
        assert!(all.contains("| u           | unknown   |"), "{all}");
        let filtered = rows(
            "SELECT column_name FROM information_schema.columns \
             WHERE table_name = 't' AND data_type = 'unknown'",
        )
        .await;
        assert!(
            filtered.contains("| u ") && !filtered.contains("| id"),
            "{filtered}"
        );
        let nested = rows(
            "SELECT count(*) AS n FROM (SELECT c.data_type FROM information_schema.columns c \
             WHERE c.table_name = 't') WHERE data_type = 'unknown'",
        )
        .await;
        assert!(nested.contains("| 1 |"), "{nested}");
    }

    fn session_with(name: &str) -> (SessionContext, Arc<Recording>) {
        let ctx = SessionContext::new();
        let f = Arc::new(Recording::default());
        FileTableFunctions::register(
            &ctx,
            name,
            Arc::clone(&f) as Arc<dyn PreparableTableFunction>,
        );
        (ctx, f)
    }

    #[tokio::test]
    async fn a_call_without_preparation_is_a_planning_error_naming_the_function() {
        let (ctx, _f) = session_with("read_parquet");
        let err = ctx
            .sql("SELECT * FROM read_parquet('s3://b/x.parquet')")
            .await
            .expect_err("nothing was prepared");
        let msg = err.to_string();
        assert!(msg.contains("recording('s3://b/x.parquet'") && msg.contains("not prepared"), "{msg}");
        assert!(msg.contains("plan_sql"), "{msg}");
    }

    #[tokio::test]
    async fn prepare_statement_builds_the_provider_the_planner_then_finds() {
        let (ctx, f) = session_with("read_parquet");
        let sql = "SELECT x FROM read_parquet('s3://b/x.parquet', 'region=eu') WHERE x > 1";
        plan_sql(&ctx, sql).await.expect("planning finds the prepared provider");
        assert_eq!(f.prepares.load(Ordering::SeqCst), 1);
        let calls = f.calls.lock().unwrap();
        assert_eq!(calls.len(), 1);
        assert_eq!(
            PreparedProviders::key(&calls[0]),
            PreparedProviders::key(&[lit("s3://b/x.parquet"), lit("region=eu")]),
            "the planner's argument list and the prepared one key the same"
        );
    }

    #[tokio::test]
    async fn a_partitioned_ctas_prepares_from_the_engines_parse_not_the_text() {
        // The text form fails GenericDialect (`PARTITIONED BY (month(d))`),
        // so text-based preparation silently does nothing: the bug that
        // broke every partitioned TPC-H load. The engine's pre-parse
        // pipeline rewrites the clause; its parse must prepare the call.
        let (ctx, f) = session_with("read_parquet");
        in_statement(async {
        let sql = "CREATE TABLE t PARTITIONED BY (month(d)) \
                   AS SELECT * FROM read_parquet('s3://b/x.parquet', region => 'eu')";
        prepare_statement(&ctx, sql).await.expect("text path returns Ok");
        assert_eq!(f.prepares.load(Ordering::SeqCst), 0, "the text path cannot parse this");

        let rewritten = sqe_sql::pre_parse_pipeline(&sqe_sql::UserSql::from(sql)).expect("pipeline");
        let statements =
            Parser::parse_sql(&GenericDialect {}, rewritten.as_str()).expect("engine form parses");
        prepare_parsed_statement(&ctx, &statements[0]).await.expect("prepare");
        assert_eq!(f.prepares.load(Ordering::SeqCst), 1);
        assert!(f
            .prepared
            .get(&[lit("s3://b/x.parquet"), lit("region=eu")])
            .is_some());
        })
        .await;
    }

    #[tokio::test]
    async fn named_and_equals_arguments_prepare_as_positional_literals() {
        let (ctx, f) = session_with("read_parquet");
        in_statement(async {
            prepare_statement(
                &ctx,
                "SELECT * FROM read_parquet('/tmp/x.csv', delimiter => ';', header = true, n => 5)",
            )
            .await
            .expect("prepare");
            assert_eq!(f.prepares.load(Ordering::SeqCst), 1);
            assert!(f
                .prepared
                .get(&[lit("/tmp/x.csv"), lit("delimiter=;"), lit("header=true"), lit("n=5")])
                .is_some());
        })
        .await;
    }

    /// The dbt race: the statement prepares at the front door on the cached
    /// context, another statement's commit invalidates the cache, and the
    /// write handler plans the CTAS SELECT on a freshly built context whose
    /// functions never ran `prepare`. Inside one statement that must still
    /// plan; a later statement must not see the earlier one's providers.
    #[tokio::test]
    async fn a_statement_finds_its_providers_on_a_rebuilt_context() {
        let (front_door, f1) = session_with("read_parquet");
        let (rebuilt, f2) = session_with("read_parquet");
        let sql = "SELECT * FROM read_parquet('s3://cbs-landing/raw/x/')";
        in_statement(async {
            prepare_statement(&front_door, sql).await.expect("prepare");
            rebuilt.sql(sql).await.expect("the rebuilt context finds this statement's provider");
        })
        .await;
        assert_eq!(f1.prepares.load(Ordering::SeqCst), 1);
        assert_eq!(f2.prepares.load(Ordering::SeqCst), 0);

        // Nothing outlives the statement.
        let err = rebuilt.sql(sql).await.expect_err("a new statement starts empty");
        assert!(err.to_string().contains("not prepared"), "{err}");
        assert!(f1.prepared.get(&[lit("s3://cbs-landing/raw/x/")]).is_none());
    }

    /// Four dbt threads on one token share one cached context. Each statement
    /// prepares and plans in its own scope; none loses another's providers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn parallel_statements_on_one_context_all_plan() {
        let (ctx, f) = session_with("read_parquet");
        let ctx = Arc::new(ctx);
        let tasks: Vec<_> = (0..16)
            .map(|i| {
                let ctx = Arc::clone(&ctx);
                tokio::spawn(async move {
                    let sql = format!("SELECT * FROM read_parquet('s3://b/part-{}/')", i % 4);
                    plan_sql(&ctx, &sql).await.map(|_| ())
                })
            })
            .collect();
        for task in tasks {
            task.await.expect("join").expect("every parallel statement plans");
        }
        assert_eq!(f.prepares.load(Ordering::SeqCst), 16, "one prepare per statement");
    }

    #[tokio::test]
    async fn unregistered_functions_and_unparsable_text_prepare_nothing() {
        let (ctx, f) = session_with("read_parquet");
        prepare_statement(&ctx, "SELECT * FROM other_fn('a') JOIN t ON true")
            .await
            .expect("other functions are not ours");
        prepare_statement(&ctx, "SELEC broken FROM").await.expect("syntax is the planner's job");
        assert_eq!(f.prepares.load(Ordering::SeqCst), 0);

        let plain = SessionContext::new();
        prepare_statement(&plain, "SELECT 1").await.expect("no registry is a no-op");
    }

    #[tokio::test]
    async fn a_non_literal_argument_is_rejected_at_prepare_time() {
        let (ctx, _f) = session_with("read_parquet");
        let err = prepare_statement(&ctx, "SELECT * FROM read_parquet(some_column)")
            .await
            .expect_err("columns are not arguments");
        assert!(err.to_string().contains("literal"), "{err}");
    }

    #[test]
    fn keys_ignore_how_a_string_literal_is_spelled_internally() {
        let utf8 = [Expr::Literal(ScalarValue::Utf8(Some("p".into())), None)];
        let large = [Expr::Literal(ScalarValue::LargeUtf8(Some("p".into())), None)];
        assert_eq!(PreparedProviders::key(&utf8), PreparedProviders::key(&large));
        assert_ne!(PreparedProviders::key(&utf8), PreparedProviders::key(&[lit("q")]));
    }

    /// `SELECT ... INTO` is DDL that `SessionContext::sql` would run while
    /// planning, before policy enforcement holds a plan; it must be refused,
    /// and nothing may be registered.
    #[tokio::test]
    async fn planning_refuses_ddl_and_registers_nothing() {
        let ctx = SessionContext::new();
        for sql in [
            "SELECT 1 AS a INTO into_t",
            "CREATE TABLE ctas_t AS SELECT 1 AS a",
            "CREATE VIEW view_t AS SELECT 1 AS a",
        ] {
            plan_sql(&ctx, sql).await.expect_err(sql);
            let statement = Parser::parse_sql(&GenericDialect {}, sql).unwrap().remove(0);
            plan_parsed(&ctx, &statement, sql).await.expect_err(sql);
        }
        for t in ["into_t", "ctas_t", "view_t"] {
            assert!(ctx.table(t).await.is_err(), "{t} was registered");
        }
        plan_sql(&ctx, "SELECT 1")
            .await
            .expect("queries still plan");
    }

    /// DataFusion 56 adds `CREATE EXTERNAL CATALOG` (and `DROP CATALOG`),
    /// DataFusion-only statements sqlparser does not parse. They plan as DDL
    /// and are refused the same way; no catalog is registered.
    #[tokio::test]
    async fn planning_refuses_external_catalog_ddl() {
        let ctx = SessionContext::new();
        for sql in [
            "CREATE EXTERNAL CATALOG ext_c STORED AS ICEBERG",
            "CREATE OR REPLACE EXTERNAL CATALOG IF NOT EXISTS ext_c STORED AS ICEBERG \
             OPTIONS ('catalog.uri' 'http://localhost:1')",
            "DROP CATALOG datafusion",
        ] {
            plan_sql(&ctx, sql).await.expect_err(sql);
        }
        assert!(ctx.catalog("ext_c").is_none(), "ext_c was registered");
        assert!(
            ctx.catalog("datafusion").is_some(),
            "datafusion was dropped"
        );
    }

    /// #903: one catalog currency check per table per statement. Outside a
    /// statement every load checks (the safe direction).
    #[tokio::test]
    async fn a_table_is_checked_once_per_statement() {
        assert!(first_check_in_statement("k"), "no scope: always check");
        assert!(first_check_in_statement("k"), "no scope: always check");
        for _ in 0..2 {
            in_statement(async {
                assert!(first_check_in_statement("k"), "first load in the statement");
                assert!(!first_check_in_statement("k"), "second load reuses it");
                assert!(first_check_in_statement("other"), "another table checks");
                in_statement(async {
                    let again = first_check_in_statement("k");
                    assert!(!again, "nested plan shares the scope");
                })
                .await;
            })
            .await;
        }
    }
}
