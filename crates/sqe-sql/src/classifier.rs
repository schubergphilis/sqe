use sqlparser::ast::{
    AlterTableOperation, Expr, ObjectName, ObjectNamePart, ObjectType, Statement, Use, Value,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::Token;

use crate::attach::{
    try_parse_attach, try_parse_create_secret, try_parse_detach, try_parse_drop_secret,
    AttachStatement, CreateSecretStatement, DetachStatement, DropSecretStatement,
};
use crate::ddl::{try_parse_ref_ddl, RefDdl};
use crate::grant_policy::{try_parse_grant_policy, GrantWithPolicy};
use crate::identifier_fields::{try_parse_identifier_fields, IdentifierFieldsDdl};
use crate::metadata::UpdateType;
use crate::object_tags::{try_parse_object_tags, ObjectTagsStatement, TagObject};
use crate::partition_evolution::{try_parse_partition_evolution, PartitionEvolution};
use crate::policy_ddl::{try_parse_policy_ddl, PolicyDdlStatement};
use crate::procedures::{try_parse_call, ProcedureCall};
use crate::tags::{
    try_parse_masking_policy, try_parse_set_tags, MaskingPolicyOp, SetTagsStatement,
};
use crate::token_scan::{
    at_end, consume_word, consume_words, expect_end, expect_word, leading_words, parse_error,
    parse_name_ref, parse_principal_name, remaining_text, strip_prefix_ci, syntax_error, word_at,
};

/// Target for SHOW GRANTS statements.
#[derive(Debug)]
pub enum ShowGrantsTarget {
    /// SHOW GRANTS ON [catalog.]namespace[.table]
    OnResource {
        catalog: Option<String>,
        namespace: Option<String>,
        table: Option<String>,
    },
    /// SHOW GRANTS TO ROLE/USER "name"
    ToGrantee {
        grantee_type: String,
        grantee_name: String,
    },
}

/// Parameters for CHECK ACCESS statements.
#[derive(Debug)]
pub struct CheckAccessParams {
    pub privilege: String,
    pub catalog: Option<String>,
    pub namespace: Option<String>,
    pub table: Option<String>,
    pub user: String,
}

/// Parameters for `SHOW EFFECTIVE POLICY [FOR USER <u>] ON <table>`.
///
/// `user` is `None` for the self form (`SHOW EFFECTIVE POLICY ON t`); the
/// coordinator substitutes the session user. The `FOR USER u` form is gated
/// `require_self_or_admin` exactly like SHOW EFFECTIVE GRANTS. `table` is the
/// raw (possibly dotted/quoted) reference; the handler parses it into a
/// `(namespace, table)` policy key using the same scheme as the plan rewriter.
#[derive(Debug)]
pub struct ShowEffectivePolicyParams {
    pub user: Option<String>,
    pub table: String,
}

/// Classifies a parsed SQL statement into a high-level kind
/// for routing to the appropriate handler in the coordinator.
#[derive(Debug)]
pub enum StatementKind {
    Query(Box<Statement>),
    CreateTable(Box<Statement>),
    /// `CREATE EXTERNAL TABLE ... LOCATION ...` (Hive/Athena external table).
    /// Routed away from the Iceberg create path, which would otherwise try to
    /// create a managed table in the catalog.
    CreateExternalTable(Box<crate::hive_ddl::HiveTableSpec>),
    Ctas(Box<Statement>),
    Insert(Box<Statement>),
    Merge(Box<Statement>),
    Delete(Box<Statement>),
    Update(Box<Statement>),
    Drop(Box<Statement>),
    Rename(Box<Statement>),
    AlterSchema(Box<Statement>),
    CreateView(Box<Statement>),
    DropView(Box<Statement>),
    CreateSchema(Box<Statement>),
    DropSchema(Box<Statement>),
    ShowCatalogs,
    ShowSchemas(String),
    ShowTables(String),
    /// `SHOW VIEWS [FROM <catalog>.<schema>]`: the views among a schema's
    /// tables, same `IN`/`FROM` filter string as `ShowTables`.
    ShowViews(String),
    /// GRANT or DENY privilege statement
    Grant(Box<Statement>),
    /// `GRANT SELECT ... MASKED WITH (...)` / `ROWS WHERE ...`: a grant that
    /// also writes the grantee's column masks and row filter.
    GrantWithPolicy(Box<GrantWithPolicy>),
    /// REVOKE privilege statement
    Revoke(Box<Statement>),
    /// `DENY <priv> ON <object> TO <grantee>`: an explicit denial, distinct from
    /// revoking an allow. Ranger carries it as `denyPolicyItems`.
    Deny(Box<Statement>),
    /// SHOW GRANTS ON resource / SHOW GRANTS TO grantee
    ShowGrants(ShowGrantsTarget),
    /// SHOW EFFECTIVE GRANTS FOR USER "name"
    ShowEffectiveGrants(String),
    /// CHECK ACCESS privilege ON resource FOR USER "name"
    CheckAccess(CheckAccessParams),
    /// SHOW EFFECTIVE POLICY [FOR USER "name"] ON <table> — introspect the
    /// row filters, column masks, and restrictions that the policy resolver
    /// would apply for (user, table). Diagnostic read path (issue
    /// no-show-effective-policy-or-tags).
    ShowEffectivePolicy(ShowEffectivePolicyParams),
    /// SHOW TAGS ON <table> — read back the `sqe.column-tags` property as
    /// (column, tag) rows. Diagnostic round-trip for ALTER TABLE ... SET TAGS.
    ShowTags(String),
    /// `SHOW MASKING POLICIES` / `SHOW MASKING POLICY <name>`. `None` lists all;
    /// `Some(name)` filters to one policy.
    ShowMaskingPolicies(Option<String>),
    /// `CREATE [OR REPLACE] POLICY` / `DROP POLICY [IF EXISTS]`: SQL-managed
    /// Ranger row filters and column masks shared with Spark/Kyuubi.
    PolicyDdl(Box<PolicyDdlStatement>),
    Utility(Box<Statement>),
    ExplainFull(String), // inner SQL string (EXPLAIN FULL pre-processed)
    // Explicit transactions (#820). SQE writes only in autocommit: a
    // transaction may read, and any write or DDL inside it is refused (see
    // `allowed_in_transaction`). The isolation level and access mode are
    // validated at classification and carry no further meaning.
    Begin,
    Commit,
    Rollback,
    /// `SET TRANSACTION ...`: modes validated, otherwise a no-op.
    SetTransaction,
    /// USE catalog.schema — switch default catalog/schema for session
    Use(String),
    /// SHOW CREATE TABLE name — reconstruct DDL from metadata
    ShowCreateTable(Box<Statement>),
    /// SHOW CREATE SCHEMA name — reconstruct namespace DDL from metadata.
    /// sqlparser 0.62 rejects the SCHEMA form outright (it only models
    /// SHOW CREATE TABLE/VIEW/...), so this is detected by prefix before the
    /// parser runs. Carries the raw (possibly dotted/quoted) schema reference.
    /// (#351a)
    ShowCreateSchema(String),
    /// ALTER TABLE t DROP COLUMN a.b — drop a nested struct subfield. The
    /// dotted path is rejected by sqlparser 0.62 (`Expected: end of statement,
    /// found: .`), so it is detected by prefix before the parser runs. Carries
    /// the raw table reference and the dotted field path split into components
    /// (e.g. `["info", "age"]`). (#336)
    DropNestedColumn {
        table: String,
        path: Vec<String>,
        if_exists: bool,
    },
    /// ALTER TABLE t ALTER COLUMN a.b [SET DATA] TYPE T — promote a nested
    /// struct member. sqlparser rejects the dotted name like it does for
    /// DROP COLUMN, so it is detected the same way. (#859)
    AlterNestedColumnType {
        table: String,
        path: Vec<String>,
        data_type: sqlparser::ast::DataType,
    },
    /// TRUNCATE TABLE name — routes to DELETE FROM without WHERE
    Truncate(String),
    /// ANALYZE [catalog.][schema.]table [WITH (...)] — Trino table-statistics
    /// command. Carries the raw (possibly dotted/quoted) table reference; the
    /// handler resolves it against the catalog (so a missing table errors) and
    /// treats stats collection as a no-op (#329).
    Analyze(String),
    /// CALL procedure — not supported, returns informative error
    Call(Box<Statement>),
    /// CALL system.<maintenance procedure>(...) matched against the
    /// Iceberg maintenance procedure registry.
    Procedure(Box<ProcedureCall>),
    /// ALTER TABLE ... SET TBLPROPERTIES (...) — update Iceberg table properties
    AlterTableProps(Box<Statement>),
    /// COMMENT ON TABLE/COLUMN — store comment as Iceberg table property
    Comment(Box<Statement>),
    /// SHOW STATS FOR table — return row/file/size stats from snapshot summary
    ShowStats(String),
    /// ALTER TABLE ... CREATE/DROP BRANCH/TAG — branching and tagging DDL
    RefDdl(Box<RefDdl>),
    /// SET WRITE_BRANCH = 'name' — route writes in this session to a named branch.
    /// SET WRITE_BRANCH = DEFAULT (or unquoted) resets to main.
    SetWriteBranch(Option<String>),
    /// `SET SNAPSHOT_PROPERTIES [=] ('k' = 'v', ...)` — the Iceberg snapshot
    /// summary properties later writes stamp into their commit. An empty vec
    /// (`()` or `RESET SNAPSHOT_PROPERTIES`) clears them. The keys are not
    /// validated here; dispatch builds a `SnapshotProperties` from the pairs.
    SetSnapshotProperties(Vec<(String, String)>),
    /// ALTER TABLE ... ADD/DROP/REPLACE PARTITION FIELD — partition spec evolution.
    /// sqlparser-rs has no AST for transform-based partition fields, so this
    /// variant carries the pre-parsed `PartitionEvolution` and routes through
    /// a dedicated coordinator handler.
    PartitionEvolution(Box<PartitionEvolution>),
    /// `ALTER TABLE ... SET | DROP IDENTIFIER FIELDS <cols>` (Spark syntax).
    /// sqlparser-rs has no AST for it.
    IdentifierFields(Box<IdentifierFieldsDdl>),
    /// `ALTER TABLE ... SET TAGS / UNSET TAGS` and the Snowflake-compatible
    /// `MODIFY|ALTER COLUMN ... SET TAG / UNSET TAG` column-tag authoring DDL.
    SetTags(Box<SetTagsStatement>),
    /// `ALTER TABLE|SCHEMA|DATABASE|CATALOG <name> SET|UNSET TAGS ('k' = 'v')`:
    /// tags on the object itself, metadata only (#922).
    SetObjectTags(Box<ObjectTagsStatement>),
    /// `ALTER TABLE ... MODIFY|ALTER COLUMN <col> SET|UNSET MASKING POLICY <name>`.
    /// Snowflake-compatible. Resolved against the policy store, not here: the
    /// named policy has to be looked up to find the tag it is keyed on.
    SetMaskingPolicy(Box<MaskingPolicyOp>),
    /// `ATTACH '<location>' AS <name> (TYPE <kind>, ...)` — register a new
    /// Iceberg catalog at runtime. sqlparser-rs has no native AST for the
    /// SQE/DuckDB option list, so this variant carries the pre-parsed
    /// `AttachStatement` and routes through a dedicated coordinator handler.
    Attach(Box<AttachStatement>),
    /// `DETACH <name>` — unregister a runtime-attached catalog.
    Detach(Box<DetachStatement>),
    /// `CREATE SECRET <name> (TYPE <kind>, ...)` — store credentials in the
    /// process-global in-memory secret store.
    CreateSecret(Box<CreateSecretStatement>),
    /// `DROP SECRET <name>` — remove a secret. Errors if any attached catalog
    /// still references it.
    DropSecret(Box<DropSecretStatement>),
    /// `SHOW SECRETS` — list secret names and their kinds (never the values).
    ShowSecrets,
    /// `MSCK REPAIR TABLE <t>` — rebuild a Hive external table's partition
    /// index from storage. sqlparser parses this natively (`Statement::Msck`);
    /// only `REPAIR` (and no ADD/DROP/SYNC PARTITIONS suffix) is accepted.
    MsckRepairTable(String),
    /// `SHOW PARTITIONS <t>` — list a Hive external table's partitions.
    /// sqlparser delivers this as a generic `ShowVariable`, so it is
    /// intercepted by prefix before parsing.
    ShowPartitions(String),
    /// `ALTER TABLE ... ADD/DROP PARTITION` on a Hive external table.
    /// Pre-parsed because sqlparser 0.62 cannot express `LOCATION` after an
    /// added partition spec or `PURGE` after a dropped one; see
    /// [`crate::hive_partitions`].
    HivePartitionDdl(Box<crate::hive_partitions::HivePartitionDdl>),
    /// `SET CATALOG <name>` -- switch the session's default catalog. Parsed
    /// from the token stream (sqlparser has no form for it). (#628)
    SetCatalog(String),
    /// `SET SESSION <name> = <value>` -- Trino session property. `value` is
    /// the literal's unquoted text (`'ZSTD'` -> `ZSTD`, `1` -> `1`); the
    /// protocol layer validates the property name against its allow-list.
    SetSession {
        name: String,
        value: String,
    },
    /// `RESET SESSION <name>`.
    ResetSession(String),
    /// `PREPARE <name> FROM <statement>` (Trino) or `PREPARE <name> AS
    /// <statement>` (PostgreSQL). The body is parsed here, so `PREPARE p
    /// FROM SELEC 1` fails at PREPARE time, as it does in Trino.
    Prepare {
        name: String,
        body: Box<Statement>,
    },
    /// `DEALLOCATE [PREPARE] <name>`.
    Deallocate(String),
    /// `EXECUTE <name> [USING <expr>, ...]`. `params` are the `USING`
    /// arguments (or the parenthesised argument list), already parsed, so
    /// the protocol layer binds expressions rather than splicing text.
    Execute {
        name: String,
        params: Vec<Expr>,
    },
    /// `DESCRIBE OUTPUT <prepared-statement>`.
    DescribeOutput(String),
    /// `DESCRIBE INPUT <prepared-statement>`.
    DescribeInput(String),
    /// `SHOW SESSION [LIKE '<pattern>']`.
    ShowSession {
        like: Option<String>,
    },
}

impl StatementKind {
    /// Return a stable lowercase label for metrics and audit logging.
    pub fn name(&self) -> &'static str {
        match self {
            StatementKind::Query(_) => "query",
            StatementKind::CreateTable(_) => "createtable",
            StatementKind::CreateExternalTable(_) => "createexternaltable",
            StatementKind::Ctas(_) => "ctas",
            StatementKind::Insert(_) => "insert",
            StatementKind::Merge(_) => "merge",
            StatementKind::Delete(_) => "delete",
            StatementKind::Update(_) => "update",
            StatementKind::Drop(_) => "drop",
            StatementKind::Rename(_) => "rename",
            StatementKind::AlterSchema(_) => "alterschema",
            StatementKind::CreateView(_) => "createview",
            StatementKind::DropView(_) => "dropview",
            StatementKind::CreateSchema(_) => "createschema",
            StatementKind::DropSchema(_) => "dropschema",
            StatementKind::ShowCatalogs => "showcatalogs",
            StatementKind::ShowSchemas(_) => "showschemas",
            StatementKind::ShowTables(_) => "showtables",
            StatementKind::ShowViews(_) => "showviews",
            StatementKind::Grant(_) => "grant",
            StatementKind::GrantWithPolicy(_) => "grant",
            StatementKind::Revoke(_) => "revoke",
            StatementKind::Deny(_) => "deny",
            StatementKind::ShowGrants(_) => "showgrants",
            StatementKind::ShowEffectiveGrants(_) => "showeffectivegrants",
            StatementKind::CheckAccess(_) => "checkaccess",
            StatementKind::ShowEffectivePolicy(_) => "showeffectivepolicy",
            StatementKind::ShowTags(_) => "showtags",
            StatementKind::ShowMaskingPolicies(_) => "showmaskingpolicies",
            StatementKind::PolicyDdl(_) => "policyddl",
            StatementKind::Utility(_) => "utility",
            StatementKind::ExplainFull(_) => "explain_full",
            StatementKind::Begin => "begin",
            StatementKind::Commit => "commit",
            StatementKind::Rollback => "rollback",
            StatementKind::SetTransaction => "settransaction",
            StatementKind::Use(_) => "use",
            StatementKind::ShowCreateTable(_) => "showcreatetable",
            StatementKind::ShowCreateSchema(_) => "showcreateschema",
            StatementKind::DropNestedColumn { .. } => "dropnestedcolumn",
            StatementKind::AlterNestedColumnType { .. } => "alternestedcolumntype",
            StatementKind::Truncate(_) => "truncate",
            StatementKind::Analyze(_) => "analyze",
            StatementKind::Call(_) => "call",
            StatementKind::Procedure(_) => "procedure",
            StatementKind::AlterTableProps(_) => "altertableprops",
            StatementKind::Comment(_) => "comment",
            StatementKind::ShowStats(_) => "showstats",
            StatementKind::RefDdl(_) => "refddl",
            StatementKind::SetWriteBranch(_) => "setwritebranch",
            StatementKind::SetSnapshotProperties(_) => "setsnapshotproperties",
            StatementKind::PartitionEvolution(_) => "partitionevolution",
            StatementKind::IdentifierFields(_) => "identifierfields",
            StatementKind::SetTags(_) => "settags",
            StatementKind::SetObjectTags(_) => "setobjecttags",
            StatementKind::SetMaskingPolicy(_) => "setmaskingpolicy",
            StatementKind::Attach(_) => "attach",
            StatementKind::Detach(_) => "detach",
            StatementKind::CreateSecret(_) => "create_secret",
            StatementKind::DropSecret(_) => "drop_secret",
            StatementKind::ShowSecrets => "show_secrets",
            StatementKind::MsckRepairTable(_) => "msckrepairtable",
            StatementKind::ShowPartitions(_) => "showpartitions",
            StatementKind::HivePartitionDdl(_) => "hivepartitionddl",
            StatementKind::SetCatalog(_) => "setcatalog",
            StatementKind::SetSession { .. } => "setsession",
            StatementKind::ResetSession(_) => "resetsession",
            StatementKind::Prepare { .. } => "prepare",
            StatementKind::Deallocate(_) => "deallocate",
            StatementKind::Execute { .. } => "execute",
            StatementKind::DescribeOutput(_) => "describeoutput",
            StatementKind::DescribeInput(_) => "describeinput",
            StatementKind::ShowSession { .. } => "showsession",
        }
    }

    /// Statements that change table data: the audit log's DML category.
    pub fn is_data_write(&self) -> bool {
        self.reports_rows_affected() || matches!(self, StatementKind::Truncate(_))
    }

    /// Data writes whose result is a one-row `rows_affected` count.
    /// TRUNCATE is a data write that reports no count.
    pub fn reports_rows_affected(&self) -> bool {
        matches!(
            self,
            StatementKind::Insert(_)
                | StatementKind::Ctas(_)
                | StatementKind::Update(_)
                | StatementKind::Delete(_)
                | StatementKind::Merge(_)
        )
    }

    /// Statements that only read: queries and the catalog / policy SHOW
    /// forms. A `Query` never hides a write; [`classify`] refuses the shapes
    /// that would ([`hidden_write`]).
    pub fn is_read_only(&self) -> bool {
        matches!(
            self,
            StatementKind::Query(_)
                | StatementKind::ShowCatalogs
                | StatementKind::ShowSchemas(_)
                | StatementKind::ShowTables(_)
                | StatementKind::ShowViews(_)
                | StatementKind::ShowGrants(_)
                | StatementKind::ShowEffectiveGrants(_)
                | StatementKind::ShowEffectivePolicy(_)
                | StatementKind::ShowTags(_)
                | StatementKind::ShowMaskingPolicies(_)
                | StatementKind::ShowCreateTable(_)
                | StatementKind::ShowCreateSchema(_)
                | StatementKind::ShowStats(_)
                | StatementKind::ShowPartitions(_)
        )
    }

    /// Statements an explicit transaction may run: reads, EXPLAIN, session
    /// and transaction control, and the DML that writes to the
    /// transaction's branch (#821). CTAS, DDL, grants and procedures stay
    /// autocommit only and are refused with `AUTOCOMMIT_WRITE_CONFLICT`
    /// (#820). An allow-list, so a statement kind added later is refused
    /// until someone decides how it behaves in a transaction.
    pub fn allowed_in_transaction(&self) -> bool {
        if self.is_read_only() {
            return true;
        }
        match self {
            StatementKind::Insert(_)
            | StatementKind::Update(_)
            | StatementKind::Delete(_)
            | StatementKind::Merge(_)
            | StatementKind::Truncate(_) => true,
            StatementKind::Begin
            | StatementKind::Commit
            | StatementKind::Rollback
            | StatementKind::SetTransaction
            | StatementKind::Use(_)
            | StatementKind::SetCatalog(_)
            | StatementKind::SetSession { .. }
            | StatementKind::ResetSession(_)
            | StatementKind::ShowSession { .. }
            | StatementKind::SetWriteBranch(_)
            | StatementKind::SetSnapshotProperties(_)
            | StatementKind::Prepare { .. }
            | StatementKind::Deallocate(_)
            | StatementKind::DescribeOutput(_)
            | StatementKind::DescribeInput(_)
            | StatementKind::CheckAccess(_)
            | StatementKind::ShowSecrets
            | StatementKind::ExplainFull(_) => true,
            // `EXECUTE` is bound to its template before it runs, and the
            // bound statement is what gets checked.
            StatementKind::Execute { .. } => true,
            // EXPLAIN (queries only, see `require_explainable`), DESCRIBE,
            // the SHOW variants and `SET <variable>`. Named rather than
            // excluded: a DROP of an unmodelled object kind and the ALTER
            // TABLE operations without their own kind also land in Utility.
            StatementKind::Utility(stmt) => matches!(
                stmt.as_ref(),
                Statement::Explain { .. }
                    | Statement::ExplainTable { .. }
                    | Statement::Set(_)
                    | Statement::ShowVariable { .. }
                    | Statement::ShowFunctions { .. }
                    | Statement::ShowStatus { .. }
                    | Statement::ShowVariables { .. }
                    | Statement::ShowColumns { .. }
                    | Statement::ShowCollation { .. }
            ),
            _ => false,
        }
    }

    /// The Trino `updateType` for this statement, or `None` for reads. Kinds
    /// that wrap a sqlparser statement defer to [`crate::metadata::update_type`];
    /// SQE-only kinds map to the closest Trino name (a partition-spec change
    /// is an `ALTER TABLE`, a maintenance procedure is a `CALL`).
    pub fn update_type(&self) -> Option<UpdateType> {
        use UpdateType as U;
        if let Some(stmt) = self.statement() {
            return crate::metadata::update_type(stmt);
        }
        Some(match self {
            StatementKind::CreateExternalTable(_) => U::CreateTable,
            StatementKind::Begin => U::StartTransaction,
            StatementKind::Commit => U::Commit,
            StatementKind::Rollback => U::Rollback,
            StatementKind::Use(_) | StatementKind::SetCatalog(_) => U::Use,
            StatementKind::DropNestedColumn { .. }
            | StatementKind::AlterNestedColumnType { .. }
            | StatementKind::RefDdl(_)
            | StatementKind::PartitionEvolution(_)
            | StatementKind::IdentifierFields(_)
            | StatementKind::SetTags(_)
            | StatementKind::SetMaskingPolicy(_)
            | StatementKind::HivePartitionDdl(_) => U::AlterTable,
            StatementKind::SetObjectTags(stmt) => match stmt.object {
                TagObject::Table(_) => U::AlterTable,
                TagObject::Schema(_) | TagObject::Catalog(_) => U::AlterSchema,
            },
            StatementKind::Truncate(_) => U::Truncate,
            StatementKind::Analyze(_) => U::Analyze,
            StatementKind::Procedure(_) => U::Call,
            StatementKind::SetWriteBranch(_)
            | StatementKind::SetSnapshotProperties(_)
            | StatementKind::SetSession { .. } => U::SetSession,
            StatementKind::ResetSession(_) => U::ResetSession,
            StatementKind::Prepare { .. } => U::Prepare,
            StatementKind::Deallocate(_) => U::Deallocate,
            _ => return None,
        })
    }

    /// Borrow the underlying parsed `sqlparser::ast::Statement` when
    /// this kind wraps one. Returns `None` for variants that are
    /// pre-parsed into custom shapes (RefDdl, PartitionEvolution,
    /// IdentifierFields, Procedure, ExplainFull, ShowSchemas, ShowTables, ShowStats,
    /// ShowGrants, SetWriteBranch, SetSnapshotProperties, Use, Truncate,
    /// Begin/Commit/Rollback).
    ///
    /// Used by the coordinator to walk the AST for cross-cutting
    /// validations (e.g. unknown catalog qualifier in 3-part names)
    /// without enumerating every variant by hand.
    pub fn statement(&self) -> Option<&Statement> {
        match self {
            StatementKind::Query(s)
            | StatementKind::CreateTable(s)
            | StatementKind::Ctas(s)
            | StatementKind::Insert(s)
            | StatementKind::Merge(s)
            | StatementKind::Delete(s)
            | StatementKind::Update(s)
            | StatementKind::Drop(s)
            | StatementKind::Rename(s)
            | StatementKind::AlterSchema(s)
            | StatementKind::CreateView(s)
            | StatementKind::DropView(s)
            | StatementKind::CreateSchema(s)
            | StatementKind::DropSchema(s)
            | StatementKind::Grant(s)
            | StatementKind::Revoke(s)
            | StatementKind::Deny(s)
            | StatementKind::Utility(s)
            | StatementKind::ShowCreateTable(s)
            | StatementKind::Call(s)
            | StatementKind::AlterTableProps(s)
            | StatementKind::Comment(s) => Some(s.as_ref()),
            StatementKind::GrantWithPolicy(g) => Some(&g.grant),
            _ => None,
        }
    }
}

/// Parse a `ClassifiableSql` and classify the first statement. Prefer
/// this over `parse_and_classify` at the trust boundary: the type bound
/// proves the input ran through the pre-parse pipeline (issue #117).
pub fn parse_and_classify_typed(
    sql: &crate::pipeline_types::ClassifiableSql,
) -> sqe_core::Result<StatementKind> {
    parse_and_classify(sql.as_str())
}

/// Detect the Trino/SQL `ALTER TABLE ... DROP COLUMN [IF EXISTS] <a.b...>`
/// dotted-path form (a nested struct-subfield drop) and return the dotted path.
/// Returns `None` for a plain (non-dotted) `DROP COLUMN`, which sqlparser
/// parses natively. Matching is tolerant of case and whitespace; the path is
/// the token sequence after `DROP COLUMN [IF EXISTS]` up to the next clause
/// separator (comma, whitespace-then-clause, or end). Only fires when a `.`
/// appears inside that path. (#336)
/// Detect `ALTER TABLE <table> DROP COLUMN [IF EXISTS] <a.b[.c]>` (a dotted
/// nested-field drop). Returns `(table_ref, path_components, if_exists)` where
/// `table_ref` is the raw (possibly qualified/quoted) table reference and
/// `path_components` are the dot-split, unquoted field names. Returns `None`
/// for a non-dotted DROP COLUMN (which sqlparser handles normally). (#336)
fn detect_nested_drop_column(trimmed: &str) -> Option<(String, Vec<String>, bool)> {
    let upper = trimmed.to_ascii_uppercase();
    let idx = upper.find("DROP COLUMN")?;
    // The table reference sits between `ALTER TABLE [IF EXISTS]` and `DROP COLUMN`.
    let prefix = trimmed[..idx].trim_end();
    let prefix_rest = strip_prefix_ci(prefix.trim_start(), "ALTER TABLE")?;
    let table_ref = strip_prefix_ci(prefix_rest.trim_start(), "IF EXISTS")
        .map(|r| r.trim())
        .unwrap_or_else(|| prefix_rest.trim());
    if table_ref.is_empty() {
        return None;
    }

    let after = trimmed[idx + "DROP COLUMN".len()..].trim_start();
    // Optional `IF EXISTS` on the column itself.
    let (if_exists, after) = match strip_prefix_ci(after, "IF EXISTS") {
        Some(r) => (true, r.trim_start()),
        None => (false, after),
    };
    // The column reference runs until a delimiter: whitespace, comma, terminator.
    let end = after
        .find(|c: char| c.is_whitespace() || c == ',' || c == ';')
        .unwrap_or(after.len());
    let path_str = after[..end].trim();
    if !path_str.contains('.') || path_str.is_empty() {
        return None;
    }
    let path: Vec<String> = path_str
        .split('.')
        .map(|s| s.trim().trim_matches('"').to_string())
        .filter(|s| !s.is_empty())
        .collect();
    if path.len() < 2 {
        return None;
    }
    Some((table_ref.to_string(), path, if_exists))
}

/// Detect `ALTER TABLE <table> ALTER COLUMN <a.b[.c]> [SET DATA] TYPE <type>`
/// (a nested struct-member type change) and return the raw table reference,
/// the dot-split member path and the parsed type. Returns `None` for a
/// non-dotted column, which sqlparser handles. (#859)
fn detect_nested_alter_column_type(
    trimmed: &str,
) -> sqe_core::Result<Option<(String, Vec<String>, sqlparser::ast::DataType)>> {
    let upper = trimmed.to_ascii_uppercase();
    let Some(idx) = upper.find("ALTER COLUMN") else {
        return Ok(None);
    };
    let Some(table_ref) = strip_prefix_ci(trimmed[..idx].trim(), "ALTER TABLE") else {
        return Ok(None);
    };
    let table_ref = strip_prefix_ci(table_ref.trim_start(), "IF EXISTS")
        .unwrap_or(table_ref)
        .trim();
    let after = trimmed[idx + "ALTER COLUMN".len()..].trim_start();
    let end = after.find(char::is_whitespace).unwrap_or(after.len());
    let path_str = &after[..end];
    if table_ref.is_empty() || !path_str.contains('.') {
        return Ok(None);
    }
    let rest = after[end..].trim_start();
    let Some(type_sql) =
        strip_prefix_ci(rest, "SET DATA TYPE ").or_else(|| strip_prefix_ci(rest, "TYPE "))
    else {
        return Ok(None);
    };
    let path: Vec<String> = path_str
        .split('.')
        .map(|s| s.trim().trim_matches('"').to_string())
        .collect();
    if path.iter().any(String::is_empty) {
        return Ok(None);
    }
    let type_sql = type_sql.trim().trim_end_matches(';');
    let parse_error = crate::token_scan::parse_error;
    let mut parser = Parser::new(&GenericDialect {})
        .try_with_sql(type_sql)
        .map_err(parse_error)?;
    let data_type = parser.parse_data_type().map_err(parse_error)?;
    if parser.peek_token().token != Token::EOF {
        return Err(parse_error(ParserError::ParserError(format!(
            "unexpected text after the type in ALTER COLUMN {path_str}: {type_sql}"
        ))));
    }
    Ok(Some((table_ref.to_string(), path, data_type)))
}

/// Outcome of the shared tokenize-and-dispatch step: either an SQE-only
/// statement classified from the token stream, or the sqlparser result for
/// everything else (the parser error is kept so the front door can decide
/// whether a source-level fallback applies).
pub(crate) enum Dispatch {
    Custom(StatementKind),
    Standard(Result<Vec<Statement>, ParserError>),
}

/// Tokenize once, reject text the execution dialect reads differently and
/// multi-statement input, classify SQE-only grammar
/// from the tokens, and otherwise parse with sqlparser. Both
/// [`parse_and_classify`] and the SQL front door start here.
pub(crate) fn dispatch(sql: &str) -> sqe_core::Result<Dispatch> {
    let dialect = GenericDialect {};
    let tokens = crate::token_scan::tokenize(&dialect, sql)?;
    crate::token_scan::reject_dialect_divergence(sql, &tokens)?;
    crate::token_scan::reject_multi_statement(&tokens)?;
    let mut parser = Parser::new(&dialect).with_tokens_with_locations(tokens);
    if let Some(kind) = try_classify_custom(&mut parser, sql)? {
        return Ok(Dispatch::Custom(kind));
    }
    Ok(Dispatch::Standard(parser.parse_statements()))
}

/// Parse a SQL string and classify its statement.
///
/// Exactly one statement is accepted: `SELECT 1; SELECT 2` is a
/// `SyntaxError` naming the position of the second statement, never a
/// silent execution of the first (finding 107). SQE-only grammar is
/// recognised on the token stream, so comments, quoting and case are
/// handled the way the parser handles them; standard statements are
/// classified from the sqlparser AST. Errors carry `SqeErrorCode::SyntaxError`
/// with the parser error as source.
pub fn parse_and_classify(sql: &str) -> sqe_core::Result<StatementKind> {
    match dispatch(sql)? {
        Dispatch::Custom(kind) => Ok(kind),
        Dispatch::Standard(parsed) => {
            let statements = parsed.map_err(parse_error)?;
            classify_single(statements)
        }
    }
}

/// Classify the one statement in `statements` after the expression-depth
/// guard. Shared by [`parse_and_classify`] and the front door.
pub(crate) fn classify_single(statements: Vec<Statement>) -> sqe_core::Result<StatementKind> {
    // Reject pathologically deep expression trees up front, before any
    // recursive AST visitor (the Trino-compat rewrite, then DataFusion's
    // analyzer) walks them and overflows the stack. A flat `a OR a OR ...`
    // chain parses cleanly but builds a depth-N tree; the guard turns that
    // into a clean parse error instead of an uncatchable process abort.
    crate::trino_compat::check_expression_depth(&statements)
        .map_err(|e| syntax_error(format!("Parse error: {e}")))?;
    let stmt = statements
        .into_iter()
        .next()
        .ok_or_else(|| syntax_error("Empty SQL"))?;
    classify(stmt)
}

/// True when the token after `USE CATALOG` is a name: not the end of the
/// statement (`USE catalog`, a schema called `catalog`) and not a `.`
/// (`USE catalog.sch`).
fn use_catalog_names_a_catalog(parser: &Parser) -> bool {
    !matches!(
        parser.peek_nth_token(2).token,
        Token::EOF | Token::SemiColon | Token::Period
    )
}

/// Recognise SQE-only grammar from the leading tokens and parse it.
///
/// Dispatch is on the leading unquoted words, so a quoted identifier such as
/// `"show"` never matches, a leading `-- comment` is skipped, and `ShOw TaGs`
/// is the same as `SHOW TAGS`. Every arm that consumes tokens returns; the
/// arms that hand the statement text to a string-based sub-parser only peek,
/// so on `Ok(None)` the parser is still at the first token and the caller
/// can run the standard parse on the same token stream.
///
/// `body` is the statement text from its first significant token (leading
/// comments and whitespace removed). It is what the remaining string-based
/// sub-parsers (`ALTER TABLE` extensions, `ATTACH`, secrets, policy DDL)
/// receive.
fn try_classify_custom(parser: &mut Parser, sql: &str) -> sqe_core::Result<Option<StatementKind>> {
    let words = leading_words(parser, 5);
    let w: Vec<&str> = words.iter().map(String::as_str).collect();
    let body = remaining_text(parser, sql);

    let kind = match w.as_slice() {
        // `CREATE [OR REPLACE] POLICY ...` / `DROP POLICY ...` (string-based
        // sub-parser; returns None for every other CREATE/DROP).
        ["CREATE", ..] | ["DROP", ..] if try_parse_policy_ddl(body)?.is_some() => {
            try_parse_policy_ddl(body)?.map(|p| StatementKind::PolicyDdl(Box::new(p)))
        }
        // GRANT ... MASKED WITH (...) / ROWS WHERE ...: peek-only; a GRANT
        // without either clause is left to the standard parse.
        ["GRANT", ..] => {
            try_parse_grant_policy(body)?.map(|g| StatementKind::GrantWithPolicy(Box::new(g)))
        }
        // SHOW CATALOGS [anything]: sqlparser reads it as a variable.
        ["SHOW", "CATALOGS", ..] => Some(StatementKind::ShowCatalogs),
        // SHOW CREATE SCHEMA <name>: sqlparser 0.62 only models SHOW CREATE
        // for TABLE/VIEW/... and rejects the SCHEMA form outright. (#351a)
        ["SHOW", "CREATE", "SCHEMA", ..] => {
            consume_words(parser, &["SHOW", "CREATE", "SCHEMA"]);
            if at_end(parser) {
                return Err(syntax_error("SHOW CREATE SCHEMA requires a schema name"));
            }
            let schema = parse_name_ref(parser)?;
            expect_end(parser)?;
            Some(StatementKind::ShowCreateSchema(schema))
        }
        // EXPLAIN FULL <statement>: not standard SQL. The inner statement is
        // carried as text, but classified here so only a query is explained.
        ["EXPLAIN", "FULL", ..] => {
            consume_words(parser, &["EXPLAIN", "FULL"]);
            let inner = remaining_text(parser, sql);
            if inner.is_empty() {
                return Err(syntax_error("EXPLAIN FULL requires a statement"));
            }
            require_explainable(&parse_and_classify(inner)?)?;
            Some(StatementKind::ExplainFull(inner.to_string()))
        }
        // SHOW STATS FOR <table>: sqlparser reads it as a variable.
        ["SHOW", "STATS", "FOR", ..] => {
            consume_words(parser, &["SHOW", "STATS", "FOR"]);
            let table = parse_name_ref(parser)?;
            expect_end(parser)?;
            Some(StatementKind::ShowStats(table))
        }
        // SHOW PARTITIONS <table>: sqlparser reads it as a variable. LIKE /
        // WHERE / extra clauses are not implemented and are rejected rather
        // than swallowed into the table name.
        ["SHOW", "PARTITIONS", ..] => {
            consume_words(parser, &["SHOW", "PARTITIONS"]);
            if at_end(parser) {
                return Err(syntax_error(
                    "SHOW PARTITIONS requires: SHOW PARTITIONS <table>",
                ));
            }
            let table = parse_name_ref(parser)?;
            if !at_end(parser) {
                return Err(syntax_error(
                    "SHOW PARTITIONS does not support LIKE or extra clauses; use \
                     SHOW PARTITIONS <table>",
                ));
            }
            Some(StatementKind::ShowPartitions(table))
        }
        // ANALYZE [TABLE] <table> [WITH (...)]: sqlparser's parse_analyze
        // stops at WITH. SQE treats ANALYZE as a stats no-op (#329), so the
        // trailing properties clause is accepted and ignored.
        ["ANALYZE", ..] => {
            consume_word(parser, "ANALYZE");
            consume_word(parser, "TABLE");
            if at_end(parser) {
                return Err(syntax_error(
                    "ANALYZE requires a table name: ANALYZE [catalog.][schema.]table [WITH (...)]",
                ));
            }
            let table = parse_name_ref(parser)?;
            Some(StatementKind::Analyze(table))
        }
        // SHOW EFFECTIVE GRANTS FOR USER "name"
        ["SHOW", "EFFECTIVE", "GRANTS", "FOR", "USER"] => {
            consume_words(parser, &["SHOW", "EFFECTIVE", "GRANTS", "FOR", "USER"]);
            let user = parse_principal_name(parser)?;
            expect_end(parser)?;
            Some(StatementKind::ShowEffectiveGrants(user))
        }
        // SHOW GRANTS ON [catalog.]namespace[.table]
        ["SHOW", "GRANTS", "ON", ..] => {
            consume_words(parser, &["SHOW", "GRANTS", "ON"]);
            let name = parser.parse_object_name(false).map_err(parse_error)?;
            expect_end(parser)?;
            let (catalog, namespace, table) = resource_parts(&name)?;
            Some(StatementKind::ShowGrants(ShowGrantsTarget::OnResource {
                catalog,
                namespace,
                table,
            }))
        }
        // SHOW GRANTS TO GROUP|USER|ROLE "name"
        ["SHOW", "GRANTS", "TO", ..] => {
            consume_words(parser, &["SHOW", "GRANTS", "TO"]);
            let Some(grantee_type) = word_at(parser, 0) else {
                return Err(syntax_error(
                    "SHOW GRANTS TO requires: SHOW GRANTS TO GROUP|USER \"name\"",
                ));
            };
            parser.next_token();
            if at_end(parser) {
                return Err(syntax_error(
                    "SHOW GRANTS TO requires: SHOW GRANTS TO GROUP|USER \"name\"",
                ));
            }
            let grantee_name = parse_principal_name(parser)?;
            expect_end(parser)?;
            Some(StatementKind::ShowGrants(ShowGrantsTarget::ToGrantee {
                grantee_type,
                grantee_name,
            }))
        }
        // CHECK ACCESS <privilege> ON <resource> FOR USER "name"
        ["CHECK", "ACCESS", ..] => {
            consume_words(parser, &["CHECK", "ACCESS"]);
            Some(parse_check_access(parser)?)
        }
        // SHOW EFFECTIVE POLICY [FOR USER "name"] ON <table>
        ["SHOW", "EFFECTIVE", "POLICY", ..] => {
            consume_words(parser, &["SHOW", "EFFECTIVE", "POLICY"]);
            Some(parse_show_effective_policy(parser)?)
        }
        // SHOW TAGS ON <table>: sqlparser reads `SHOW TAGS` as a variable.
        ["SHOW", "TAGS", ..] => {
            consume_words(parser, &["SHOW", "TAGS"]);
            if !consume_word(parser, "ON") || at_end(parser) {
                return Err(syntax_error("SHOW TAGS requires: SHOW TAGS ON <table>"));
            }
            let table = parse_name_ref(parser)?;
            expect_end(parser)?;
            Some(StatementKind::ShowTags(table))
        }
        // SHOW MASKING POLICIES / SHOW MASKING POLICY [<name>]. Both spellings
        // are accepted with or without a name: operators type both, and the
        // name simply filters.
        ["SHOW", "MASKING", "POLICIES" | "POLICY", ..] => {
            parser.next_token();
            parser.next_token();
            parser.next_token();
            let name = if at_end(parser) {
                None
            } else {
                let n = parse_principal_name(parser)?;
                expect_end(parser)?;
                Some(n)
            };
            Some(StatementKind::ShowMaskingPolicies(name))
        }
        // SHOW SECRETS: names and kinds only, never values.
        ["SHOW", "SECRETS", ..] => {
            consume_words(parser, &["SHOW", "SECRETS"]);
            expect_end(parser)?;
            Some(StatementKind::ShowSecrets)
        }
        // SHOW SESSION [LIKE '<pattern>'] (Trino session properties). (#628)
        ["SHOW", "SESSION", ..] => {
            consume_words(parser, &["SHOW", "SESSION"]);
            let like = if consume_word(parser, "LIKE") {
                Some(parser.parse_literal_string().map_err(parse_error)?)
            } else {
                None
            };
            expect_end(parser)?;
            Some(StatementKind::ShowSession { like })
        }
        // SET WRITE_BRANCH [=] 'name' | DEFAULT | NULL: route this session's
        // writes to a named Iceberg branch, bypassing DataFusion's generic SET.
        ["SET", "WRITE_BRANCH", ..] => {
            consume_words(parser, &["SET", "WRITE_BRANCH"]);
            // The `=` is optional: `SET WRITE_BRANCH 'name'` is accepted too.
            let _ = parser.consume_token(&Token::Eq);
            let branch = parse_write_branch_value(parser)?;
            expect_end(parser)?;
            Some(StatementKind::SetWriteBranch(branch))
        }
        // RESET WRITE_BRANCH: back to main, the same as `SET WRITE_BRANCH =
        // DEFAULT`. The refusals that a write branch causes name this form.
        ["RESET", "WRITE_BRANCH", ..] => {
            consume_words(parser, &["RESET", "WRITE_BRANCH"]);
            expect_end(parser)?;
            Some(StatementKind::SetWriteBranch(None))
        }
        // SET SNAPSHOT_PROPERTIES [=] ('k' = 'v', ...) | (): the snapshot
        // summary properties that later writes stamp into their commit.
        ["SET", "SNAPSHOT_PROPERTIES", ..] => {
            consume_words(parser, &["SET", "SNAPSHOT_PROPERTIES"]);
            // The `=` is optional, as it is for `SET WRITE_BRANCH`.
            let _ = parser.consume_token(&Token::Eq);
            let pairs = parse_snapshot_property_list(parser)?;
            expect_end(parser)?;
            Some(StatementKind::SetSnapshotProperties(pairs))
        }
        // RESET SNAPSHOT_PROPERTIES: the same as `SET SNAPSHOT_PROPERTIES ()`.
        ["RESET", "SNAPSHOT_PROPERTIES", ..] => {
            consume_words(parser, &["RESET", "SNAPSHOT_PROPERTIES"]);
            expect_end(parser)?;
            Some(StatementKind::SetSnapshotProperties(Vec::new()))
        }
        // SET SESSION <name> = <value> (Trino session property). (#628)
        ["SET", "SESSION", ..] => {
            consume_words(parser, &["SET", "SESSION"]);
            let name = parse_name_ref(parser)?;
            parser.expect_token(&Token::Eq).map_err(parse_error)?;
            let value = literal_text(parser.parse_expr().map_err(parse_error)?);
            expect_end(parser)?;
            Some(StatementKind::SetSession { name, value })
        }
        // SET CATALOG <name>. (#628)
        ["SET", "CATALOG", ..] => {
            consume_words(parser, &["SET", "CATALOG"]);
            let catalog = parse_name_ref(parser)?;
            expect_end(parser)?;
            Some(StatementKind::SetCatalog(catalog))
        }
        // USE CATALOG <name>: the Generic dialect reads `USE <name>` only, so
        // `USE CATALOG finance` was a syntax error. It is `SET CATALOG` under
        // another spelling. `USE catalog`, `USE catalog.sch` and `USE catalog
        // sch` keep their schema meaning: only a name after the keyword makes
        // it the catalog form. (#910)
        ["USE", "CATALOG", ..] if use_catalog_names_a_catalog(parser) => {
            consume_words(parser, &["USE", "CATALOG"]);
            let catalog = parse_name_ref(parser)?;
            expect_end(parser)?;
            Some(StatementKind::SetCatalog(catalog))
        }
        // RESET SESSION <name>. (#628)
        ["RESET", "SESSION", ..] => {
            consume_words(parser, &["RESET", "SESSION"]);
            let name = parse_name_ref(parser)?;
            expect_end(parser)?;
            Some(StatementKind::ResetSession(name))
        }
        // DESCRIBE OUTPUT|INPUT <prepared>: sqlparser would read these as
        // `DESCRIBE <table>`. (#628)
        ["DESCRIBE" | "DESC", "OUTPUT", ..] => {
            parser.next_token();
            parser.next_token();
            let name = parser.parse_identifier().map_err(parse_error)?.value;
            expect_end(parser)?;
            Some(StatementKind::DescribeOutput(name))
        }
        ["DESCRIBE" | "DESC", "INPUT", ..] => {
            parser.next_token();
            parser.next_token();
            let name = parser.parse_identifier().map_err(parse_error)?.value;
            expect_end(parser)?;
            Some(StatementKind::DescribeInput(name))
        }
        // PREPARE <name> FROM <statement> (Trino). The PostgreSQL `AS` form
        // parses natively and is classified from the AST. The body is parsed
        // here so a malformed statement fails at PREPARE time. (#628)
        ["PREPARE", _, "FROM", ..] => {
            consume_word(parser, "PREPARE");
            let name = parser.parse_identifier().map_err(parse_error)?.value;
            expect_word(parser, "FROM")?;
            let body = parser.parse_statement().map_err(parse_error)?;
            expect_end(parser)?;
            crate::trino_compat::check_expression_depth(std::slice::from_ref(&body))
                .map_err(|e| syntax_error(format!("Parse error: {e}")))?;
            Some(StatementKind::Prepare {
                name,
                body: Box::new(body),
            })
        }
        // ALTER TABLE extensions that sqlparser rejects or flattens
        // (branch/tag DDL, partition evolution, Hive partitions, tags,
        // masking policies, nested DROP COLUMN, Trino SET PROPERTIES).
        ["ALTER", "TABLE", ..] => classify_alter_table_extension(body)?,
        // Tags on a schema or catalog (#922); every other ALTER SCHEMA form
        // returns None here and reaches sqlparser.
        ["ALTER", "SCHEMA" | "DATABASE" | "CATALOG", ..] => {
            try_parse_object_tags(body)?.map(|s| StatementKind::SetObjectTags(Box::new(s)))
        }
        // ATTACH / DETACH / CREATE SECRET / DROP SECRET: SQE extensions with a
        // DuckDB-style option list. A legacy SQLite `ATTACH '<file>' AS
        // <name>` falls through to sqlparser and its NotImplemented error.
        ["ATTACH", ..] => try_parse_attach(body)?.map(|s| StatementKind::Attach(Box::new(s))),
        ["DETACH", ..] => try_parse_detach(body)?.map(|s| StatementKind::Detach(Box::new(s))),
        ["CREATE", "SECRET", ..] => {
            try_parse_create_secret(body)?.map(|s| StatementKind::CreateSecret(Box::new(s)))
        }
        ["DROP", "SECRET", ..] => {
            try_parse_drop_secret(body)?.map(|s| StatementKind::DropSecret(Box::new(s)))
        }
        // Trino's `CREATE TABLE new (LIKE src)`: rewritten to the plain
        // `CREATE TABLE new LIKE src` sqlparser records in `CreateTable.like`,
        // then re-classified. (#343)
        ["CREATE", "TABLE", ..] => match rewrite_create_table_like(body) {
            Some(rewritten) => Some(parse_and_classify(&rewritten)?),
            None => None,
        },
        _ => None,
    };
    Ok(kind)
}

/// The `ALTER TABLE` family that sqlparser cannot express. Each sub-parser
/// returns `Ok(None)` for the others' shapes; the order is belt-and-braces
/// (most specific first) rather than load-bearing. These sub-parsers still
/// take the statement text; `body` has leading comments removed.
fn classify_alter_table_extension(body: &str) -> sqe_core::Result<Option<StatementKind>> {
    // Trino spells Iceberg table-property updates
    // `ALTER TABLE t SET PROPERTIES k = v [, ...]` (no parentheses, no
    // TBLPROPERTIES keyword). sqlparser only accepts the parenthesized
    // `SET TBLPROPERTIES (k = v, ...)` form, so rewrite the Trino form and
    // re-classify; the existing AlterTableProps handler then commits them
    // as Iceberg SetProperties (#338).
    if let Some(rewritten) = rewrite_set_properties(body) {
        return parse_and_classify(&rewritten).map(Some);
    }
    if let Some(ref_ddl) = try_parse_ref_ddl(body)? {
        return Ok(Some(StatementKind::RefDdl(Box::new(ref_ddl))));
    }
    // Hive-style ADD/DROP PARTITION (concrete values, optional LOCATION /
    // PURGE) before the partition-evolution form: both start with ADD/DROP
    // PARTITION, the evolution form continues with FIELD and this one with
    // `(`.
    if let Some(ddl) = crate::hive_partitions::try_parse_hive_partition_ddl(body)? {
        return Ok(Some(StatementKind::HivePartitionDdl(Box::new(ddl))));
    }
    if let Some(pe) = try_parse_partition_evolution(body)? {
        return Ok(Some(StatementKind::PartitionEvolution(Box::new(pe))));
    }
    if let Some(ddl) = try_parse_identifier_fields(body)? {
        return Ok(Some(StatementKind::IdentifierFields(Box::new(ddl))));
    }
    // MODIFY|ALTER COLUMN ... SET|UNSET MASKING POLICY before the tag forms:
    // the tag parser returns Ok(None) for these (asserted by
    // `the_tag_parser_does_not_claim_the_masking_policy_forms`), so keeping
    // the more specific form first means a future loosening of the tag parser
    // cannot silently capture a masking-policy statement.
    if let Some(op) = try_parse_masking_policy(body)? {
        return Ok(Some(StatementKind::SetMaskingPolicy(Box::new(op))));
    }
    // Tags on the table itself: the list starts with a string literal. The
    // column parser returns Ok(None) for that shape, so the order is not
    // load-bearing either.
    if let Some(stmt) = try_parse_object_tags(body)? {
        return Ok(Some(StatementKind::SetObjectTags(Box::new(stmt))));
    }
    if let Some(set_tags) = try_parse_set_tags(body)? {
        return Ok(Some(StatementKind::SetTags(Box::new(set_tags))));
    }
    // DROP COLUMN a.b drops a nested struct subfield; sqlparser 0.62 rejects
    // the `.`. A non-dotted DROP COLUMN flows to sqlparser. (#336)
    if let Some((table, path, if_exists)) = detect_nested_drop_column(body) {
        return Ok(Some(StatementKind::DropNestedColumn {
            table,
            path,
            if_exists,
        }));
    }
    if let Some((table, path, data_type)) = detect_nested_alter_column_type(body)? {
        return Ok(Some(StatementKind::AlterNestedColumnType {
            table,
            path,
            data_type,
        }));
    }
    Ok(None)
}

/// `SET WRITE_BRANCH` value: a quoted or bare name, or `DEFAULT` / `NULL` /
/// nothing to reset to main.
fn parse_write_branch_value(parser: &mut Parser) -> sqe_core::Result<Option<String>> {
    let tok = parser.peek_token();
    let value = match tok.token {
        Token::EOF | Token::SemiColon => return Ok(None),
        Token::Word(w) if w.quote_style.is_none() => {
            if w.value.eq_ignore_ascii_case("DEFAULT") || w.value.eq_ignore_ascii_case("NULL") {
                parser.next_token();
                return Ok(None);
            }
            w.value
        }
        Token::Word(w) => w.value,
        Token::SingleQuotedString(s) | Token::DoubleQuotedString(s) => s,
        other => {
            return Err(syntax_error(format!(
                "SET WRITE_BRANCH expects a branch name, DEFAULT or NULL, found: {other}"
            )));
        }
    };
    parser.next_token();
    Ok(Some(value))
}

/// `SET SNAPSHOT_PROPERTIES` value: `( 'k' = 'v' [, ...] )` or `()`. Keys and
/// values must be single-quoted string literals; anything else is a syntax
/// error. The pairs are returned in source order and are not validated.
fn parse_snapshot_property_list(parser: &mut Parser) -> sqe_core::Result<Vec<(String, String)>> {
    parser.expect_token(&Token::LParen).map_err(parse_error)?;
    let mut pairs = Vec::new();
    if parser.consume_token(&Token::RParen) {
        return Ok(pairs);
    }
    loop {
        let key = parse_snapshot_property_string(parser, "key")?;
        parser.expect_token(&Token::Eq).map_err(parse_error)?;
        let value = parse_snapshot_property_string(parser, "value")?;
        pairs.push((key, value));
        if parser.consume_token(&Token::Comma) {
            continue;
        }
        parser.expect_token(&Token::RParen).map_err(parse_error)?;
        return Ok(pairs);
    }
}

/// One single-quoted string literal of a snapshot-property pair.
fn parse_snapshot_property_string(parser: &mut Parser, what: &str) -> sqe_core::Result<String> {
    let tok = parser.next_token();
    match tok.token {
        Token::SingleQuotedString(s) => Ok(s),
        other => Err(syntax_error(format!(
            "SET SNAPSHOT_PROPERTIES expects a single-quoted string for the {what}, found: {other}"
        ))),
    }
}

/// The user-facing text of a literal expression: the unquoted string for
/// string literals, the SQL text for everything else (`1`, `true`, `1.5`).
fn literal_text(expr: Expr) -> String {
    match expr {
        Expr::Value(v) => match v.value {
            Value::SingleQuotedString(s)
            | Value::DoubleQuotedString(s)
            | Value::EscapedStringLiteral(s)
            | Value::NationalStringLiteral(s) => s,
            other => other.to_string(),
        },
        other => other.to_string(),
    }
}

/// Split a parsed `[catalog.][namespace.]table` reference into its unquoted
/// parts. One part is a catalog, two are catalog.namespace, three are
/// catalog.namespace.table; four or more is an error.
fn resource_parts(
    name: &ObjectName,
) -> sqe_core::Result<(Option<String>, Option<String>, Option<String>)> {
    let parts: Vec<String> = name
        .0
        .iter()
        .map(|p| match p {
            ObjectNamePart::Identifier(i) => i.value.clone(),
            ObjectNamePart::Function(f) => f.to_string(),
        })
        .collect();
    let mut it = parts.iter().cloned();
    match parts.len() {
        1 => Ok((it.next(), None, None)),
        2 => Ok((it.next(), it.next(), None)),
        3 => Ok((it.next(), it.next(), it.next())),
        n => Err(syntax_error(format!(
            "Resource reference has {n} parts (max 3): {name}"
        ))),
    }
}

/// Finds a write inside a statement that reads: `SELECT ... INTO` or a
/// data statement used as a query body (`WITH x AS (...) INSERT ...`, a
/// nested `(DELETE ...)`).
struct HiddenWrite(Option<&'static str>);

impl sqlparser::ast::Visitor for HiddenWrite {
    type Break = ();

    fn pre_visit_query(&mut self, query: &sqlparser::ast::Query) -> std::ops::ControlFlow<()> {
        use sqlparser::ast::SetExpr;
        self.0 = match query.body.as_ref() {
            SetExpr::Insert(_) => Some("insert statement"),
            SetExpr::Update(_) => Some("update statement"),
            SetExpr::Delete(_) => Some("delete statement"),
            SetExpr::Merge(_) => Some("merge statement"),
            _ => None,
        };
        if self.0.is_some() {
            std::ops::ControlFlow::Break(())
        } else {
            std::ops::ControlFlow::Continue(())
        }
    }

    fn pre_visit_select(&mut self, select: &sqlparser::ast::Select) -> std::ops::ControlFlow<()> {
        if select.into.is_some() {
            self.0 = Some("select into statement");
            std::ops::ControlFlow::Break(())
        } else {
            std::ops::ControlFlow::Continue(())
        }
    }
}

/// The write a query or EXPLAIN hides, if any (#811). These shapes classify
/// as reads by their outer statement, so every check keyed on the kind
/// (read-only tools, audit category, routing) would take them for one;
/// DataFusion would then run `SELECT INTO` as DDL while planning.
pub fn hidden_write(stmt: &Statement) -> Option<&'static str> {
    use sqlparser::ast::Visit;
    let mut finder = HiddenWrite(None);
    let _ = stmt.visit(&mut finder);
    finder.0
}

/// Refuse a query or EXPLAIN that hides a write ([`hidden_write`]).
fn refuse_hidden_write(stmt: &Statement) -> sqe_core::Result<()> {
    match hidden_write(stmt) {
        Some(shape) => Err(sqe_core::SqeError::with_code(
            sqe_core::SqeErrorCode::NotSupported,
            format!("a {shape} inside a query is not supported; run the write as its own statement"),
        )),
        None => Ok(()),
    }
}

/// Refuse an EXPLAIN whose inner statement is not a query (#711, #811).
/// Every EXPLAIN form plans the inner statement through `ctx.sql`, and
/// ANALYZE / FULL then execute it. DataFusion runs DDL while planning and DML
/// on collect, so an explained write would skip SQE's write gates. Refusing
/// here, by kind, holds for every door and every EXPLAIN form alike.
fn require_explainable(inner: &StatementKind) -> sqe_core::Result<()> {
    if matches!(inner, StatementKind::Query(_)) {
        return Ok(());
    }
    Err(sqe_core::SqeError::with_code(
        sqe_core::SqeErrorCode::NotSupported,
        format!(
            "EXPLAIN only accepts a query; {} statements are not explained (run them directly)",
            inner.name()
        ),
    ))
}

/// Validate `START TRANSACTION` / `SET TRANSACTION` modes. Both access modes
/// and the four standard isolation levels are accepted: writes are refused
/// inside any transaction, so they never need isolating (#820). `SNAPSHOT`
/// is not standard or Trino grammar and is refused.
fn check_transaction_modes(modes: &[sqlparser::ast::TransactionMode]) -> sqe_core::Result<()> {
    use sqlparser::ast::{TransactionIsolationLevel, TransactionMode};
    for mode in modes {
        if let TransactionMode::IsolationLevel(TransactionIsolationLevel::Snapshot) = mode {
            return Err(sqe_core::SqeError::with_code(
                sqe_core::SqeErrorCode::NotSupported,
                "Unsupported isolation level: SNAPSHOT (supported: READ UNCOMMITTED, \
                 READ COMMITTED, REPEATABLE READ, SERIALIZABLE)"
                    .to_string(),
            ));
        }
    }
    Ok(())
}

/// Classify a parsed statement. Custom SQE grammar never reaches this
/// function; see [`try_classify_custom`].
pub(crate) fn classify(stmt: Statement) -> sqe_core::Result<StatementKind> {
    match stmt {
        // SELECT / WITH ... SELECT
        Statement::Query(_) => {
            refuse_hidden_write(&stmt)?;
            Ok(StatementKind::Query(Box::new(stmt)))
        }

        // CREATE TABLE ... AS SELECT (CTAS) vs regular CREATE TABLE (columns)
        Statement::CreateTable(ref ct) => {
            // EXTERNAL is checked before CTAS, on purpose: sqlparser's
            // GenericDialect does not currently accept `external: true`
            // together with a trailing `AS SELECT` at all (it errors at
            // parse time, verified for several clause orderings), so this
            // ordering is defensive against a future sqlparser version that
            // does accept the combination. If that ever happens, this
            // ordering makes it route to the Hive path (and be rejected
            // there) instead of silently falling through to CTAS and
            // creating an Iceberg table.
            if ct.external {
                if let Some(spec) = crate::hive_ddl::try_extract_hive_table(&stmt)? {
                    return Ok(StatementKind::CreateExternalTable(Box::new(spec)));
                }
            }
            if ct.query.is_some() {
                Ok(StatementKind::Ctas(Box::new(stmt)))
            } else {
                Ok(StatementKind::CreateTable(Box::new(stmt)))
            }
        }

        // INSERT INTO
        Statement::Insert(_) => Ok(StatementKind::Insert(Box::new(stmt))),

        // MERGE INTO
        Statement::Merge { .. } => Ok(StatementKind::Merge(Box::new(stmt))),

        // DELETE FROM
        Statement::Delete(_) => Ok(StatementKind::Delete(Box::new(stmt))),

        // DROP TABLE / DROP VIEW / DROP SCHEMA / DROP other
        Statement::Drop {
            object_type: ObjectType::View,
            ..
        } => Ok(StatementKind::DropView(Box::new(stmt))),

        Statement::Drop {
            object_type: ObjectType::Table,
            ..
        } => Ok(StatementKind::Drop(Box::new(stmt))),

        Statement::Drop {
            object_type: ObjectType::Schema,
            ..
        } => Ok(StatementKind::DropSchema(Box::new(stmt))),

        // For other DROP types (index, etc.), treat as utility
        Statement::Drop { .. } => Ok(StatementKind::Utility(Box::new(stmt))),

        // ALTER TABLE — check for RENAME operations
        Statement::AlterTable(ref alter) => {
            let operations = &alter.operations;
            let is_rename = operations
                .iter()
                .any(|op| matches!(op, AlterTableOperation::RenameTable { .. }));
            let is_schema_change = operations.iter().any(|op| {
                matches!(
                    op,
                    AlterTableOperation::AddColumn { .. }
                        | AlterTableOperation::DropColumn { .. }
                        | AlterTableOperation::RenameColumn { .. }
                        | AlterTableOperation::AlterColumn { .. }
                )
            });
            let is_set_properties = operations
                .iter()
                .any(|op| matches!(op, AlterTableOperation::SetTblProperties { .. }));
            if is_rename {
                Ok(StatementKind::Rename(Box::new(stmt)))
            } else if is_schema_change {
                Ok(StatementKind::AlterSchema(Box::new(stmt)))
            } else if is_set_properties {
                Ok(StatementKind::AlterTableProps(Box::new(stmt)))
            } else {
                Ok(StatementKind::Utility(Box::new(stmt)))
            }
        }

        // CREATE VIEW
        Statement::CreateView { .. } => Ok(StatementKind::CreateView(Box::new(stmt))),

        // CREATE SCHEMA
        Statement::CreateSchema { .. } => Ok(StatementKind::CreateSchema(Box::new(stmt))),

        // GRANT → dedicated variant for access control
        Statement::Grant { .. } => Ok(StatementKind::Grant(Box::new(stmt))),

        // REVOKE → dedicated variant for access control
        Statement::Revoke { .. } => Ok(StatementKind::Revoke(Box::new(stmt))),
        Statement::Deny { .. } => Ok(StatementKind::Deny(Box::new(stmt))),

        // EXPLAIN → Utility. The inner statement is classified like any
        // other, so a query hiding a write is refused by the Query arm and
        // anything that is not a query by `require_explainable`.
        Statement::Explain { ref statement, .. } => {
            require_explainable(&classify((**statement).clone())?)?;
            Ok(StatementKind::Utility(Box::new(stmt)))
        }
        Statement::ExplainTable { .. } => Ok(StatementKind::Utility(Box::new(stmt))),

        // SET → Utility (sqlparser 0.62 consolidates every SET flavour
        // (SetVariable / SetTimeZone / SetNames / SetNamesDefault /
        // SetTransaction / SetRole) into a single Statement::Set(Set) variant).
        // SET TRANSACTION is transaction control (#820), the rest Utility.
        Statement::Set(sqlparser::ast::Set::SetTransaction {
            ref modes,
            ref snapshot,
            ..
        }) => {
            if snapshot.is_some() {
                return Err(sqe_core::SqeError::with_code(
                    sqe_core::SqeErrorCode::NotSupported,
                    "SET TRANSACTION SNAPSHOT is not supported".to_string(),
                ));
            }
            check_transaction_modes(modes)?;
            Ok(StatementKind::SetTransaction)
        }
        Statement::Set(_) => Ok(StatementKind::Utility(Box::new(stmt))),

        // SHOW SCHEMAS — sqlparser has a ShowSchemas variant
        Statement::ShowSchemas {
            ref show_options, ..
        } => Ok(StatementKind::ShowSchemas(show_filter_text(show_options))),

        // SHOW TABLES — sqlparser has a ShowTables variant
        Statement::ShowTables {
            ref show_options, ..
        } => Ok(StatementKind::ShowTables(show_filter_text(show_options))),

        // SHOW DATABASES — treat like ShowCatalogs
        Statement::ShowDatabases { .. } => Ok(StatementKind::ShowCatalogs),

        // SHOW <variable> — could be "SHOW CATALOGS" parsed as variable
        Statement::ShowVariable { ref variable } => {
            let words: Vec<String> = variable
                .iter()
                .map(|i| i.value.to_ascii_uppercase())
                .collect();
            match words.split_first() {
                Some((first, [])) if first == "CATALOGS" => Ok(StatementKind::ShowCatalogs),
                Some((first, rest)) if first == "SCHEMAS" => {
                    Ok(StatementKind::ShowSchemas(rest.join(" ")))
                }
                Some((first, rest)) if first == "TABLES" => {
                    Ok(StatementKind::ShowTables(rest.join(" ")))
                }
                _ => Ok(StatementKind::Utility(Box::new(stmt))),
            }
        }

        // SHOW CREATE TABLE — reconstruct DDL from metadata
        Statement::ShowCreate { .. } => Ok(StatementKind::ShowCreateTable(Box::new(stmt))),

        // SHOW VIEWS — the views of one schema, same filter shape as
        // SHOW TABLES. Routed rather than left to DataFusion, which has no
        // SHOW VIEWS and answered with a parse error.
        Statement::ShowViews {
            ref show_options, ..
        } => {
            let filter = show_options
                .show_in
                .as_ref()
                .map(|si| si.to_string())
                .unwrap_or_default();
            Ok(StatementKind::ShowViews(filter))
        }

        // Other SHOW variants → Utility
        Statement::ShowFunctions { .. }
        | Statement::ShowStatus { .. }
        | Statement::ShowVariables { .. }
        | Statement::ShowColumns { .. }
        | Statement::ShowCollation { .. } => Ok(StatementKind::Utility(Box::new(stmt))),

        // UPDATE → dedicated variant for routing to the write handler
        Statement::Update { .. } => Ok(StatementKind::Update(Box::new(stmt))),

        // Explicit transactions (#820). Trino JDBC with setAutoCommit(false)
        // sends `START TRANSACTION ISOLATION LEVEL READ UNCOMMITTED, READ
        // WRITE`. A `BEGIN ... END` block parses into the same variant and
        // is a procedural block, not a transaction start.
        Statement::StartTransaction {
            ref modes,
            ref statements,
            ref exception,
            has_end_keyword,
            ..
        } => {
            if !statements.is_empty() || exception.is_some() || has_end_keyword {
                return Err(sqe_core::SqeError::with_code(
                    sqe_core::SqeErrorCode::NotSupported,
                    "BEGIN ... END blocks are not supported".to_string(),
                ));
            }
            check_transaction_modes(modes)?;
            Ok(StatementKind::Begin)
        }
        Statement::Commit { .. } => Ok(StatementKind::Commit),
        Statement::Rollback {
            savepoint: Some(ref name),
            ..
        } => Err(sqe_core::SqeError::with_code(
            sqe_core::SqeErrorCode::NotSupported,
            format!("ROLLBACK TO SAVEPOINT {name}: savepoints are not supported"),
        )),
        Statement::Rollback { .. } => Ok(StatementKind::Rollback),

        // USE [CATALOG|SCHEMA|DATABASE] catalog.schema — session context
        // switching. Read from the AST: the target is the object name as
        // written (quotes preserved). Role / warehouse / secondary-role forms
        // have no meaning here.
        Statement::Use(ref use_stmt) => match use_stmt {
            Use::Object(name) | Use::Catalog(name) | Use::Schema(name) | Use::Database(name) => {
                Ok(StatementKind::Use(name.to_string()))
            }
            Use::Warehouse(_) | Use::Role(_) | Use::SecondaryRoles(_) | Use::Default => Err(
                sqe_core::SqeError::NotImplemented(format!("Statement type not supported: {stmt}")),
            ),
        },

        // TRUNCATE TABLE — routes to DELETE FROM without WHERE. Exactly one
        // table: `TRUNCATE a, b` used to truncate `a` and report success
        // (finding 107).
        Statement::Truncate(ref truncate) => match truncate.table_names.as_slice() {
            [single] => Ok(StatementKind::Truncate(single.name.to_string())),
            many => Err(syntax_error(format!(
                "TRUNCATE accepts exactly one table; got {} ({}). Run one TRUNCATE per table.",
                many.len(),
                many.iter()
                    .map(|t| t.name.to_string())
                    .collect::<Vec<_>>()
                    .join(", ")
            ))),
        },

        // PREPARE name AS <statement> (PostgreSQL form; the Trino FROM form
        // is parsed from the token stream). The body is already parsed, so a
        // malformed body never gets this far. (#628)
        Statement::Prepare {
            name, statement, ..
        } => {
            crate::trino_compat::check_expression_depth(std::slice::from_ref(&statement))
                .map_err(|e| syntax_error(format!("Parse error: {e}")))?;
            Ok(StatementKind::Prepare {
                name: name.value,
                body: statement,
            })
        }

        // EXECUTE name [USING a, b] / EXECUTE name (a, b). (#628)
        Statement::Execute {
            name: Some(name),
            parameters,
            using,
            immediate: false,
            ..
        } => {
            let params = if using.is_empty() {
                parameters
            } else {
                using.into_iter().map(|e| e.expr).collect()
            };
            Ok(StatementKind::Execute {
                name: name.to_string(),
                params,
            })
        }

        // DEALLOCATE [PREPARE] name. (#628)
        Statement::Deallocate { name, .. } => Ok(StatementKind::Deallocate(name.value)),

        // CALL procedure — dispatch to Iceberg maintenance procedures when the
        // name is `system.<known>`. Unknown calls fall through to the generic
        // `Call(_)` variant so the existing "not supported" error triggers.
        Statement::Call(_) => match try_parse_call(&stmt)? {
            Some(proc) => Ok(StatementKind::Procedure(Box::new(proc))),
            None => Ok(StatementKind::Call(Box::new(stmt))),
        },

        // COMMENT ON TABLE/COLUMN — store as Iceberg table property
        Statement::Comment { .. } => Ok(StatementKind::Comment(Box::new(stmt))),

        // MSCK [REPAIR] TABLE — Hive partition maintenance. Only the REPAIR
        // form with no ADD/DROP/SYNC PARTITIONS suffix is a cycle-2
        // statement; the other shapes get a rejection naming what was
        // actually written rather than "Statement type not supported".
        Statement::Msck(ref msck) => {
            let table = msck.table_name.to_string();
            if !msck.repair {
                return Err(sqe_core::SqeError::NotImplemented(
                    "bare MSCK TABLE is not supported; use MSCK REPAIR TABLE to rebuild the \
                     hive_external partition index"
                        .to_string(),
                ));
            }
            if msck.partition_action.is_some() {
                return Err(sqe_core::SqeError::NotImplemented(
                    "MSCK REPAIR TABLE ... ADD/DROP/SYNC PARTITIONS is not supported; \
                     plain MSCK REPAIR TABLE rebuilds the whole hive_external partition index"
                        .to_string(),
                ));
            }
            Ok(StatementKind::MsckRepairTable(table))
        }

        _ => Err(sqe_core::SqeError::NotImplemented(format!(
            "Statement type not supported: {stmt}"
        ))),
    }
}

/// Rewrite Trino's `ALTER TABLE t SET PROPERTIES k = v [, ...]` (no
/// parentheses, no `TBLPROPERTIES` keyword) into the parenthesized
/// `ALTER TABLE t SET TBLPROPERTIES (k = v, ...)` form that sqlparser parses
/// into `AlterTableOperation::SetTblProperties`. Returns `None` when the
/// statement is not a bare `SET PROPERTIES` (so `SET TBLPROPERTIES (...)` and
/// every other ALTER TABLE flavour fall through untouched). See #338.
fn rewrite_set_properties(trimmed: &str) -> Option<String> {
    // Match ` SET PROPERTIES ` case-insensitively on the byte-equal uppercased
    // copy (the statement is ASCII up to this keyword). The leading space plus
    // the literal `PROPERTIES` (not `TBLPROPERTIES`) means the already-valid
    // `SET TBLPROPERTIES` form never matches here, so re-classification of the
    // rewritten string does not loop.
    const NEEDLE: &str = " SET PROPERTIES ";
    let idx = trimmed.to_ascii_uppercase().find(NEEDLE)?;
    let head = &trimmed[..idx];
    let body = trimmed[idx + NEEDLE.len()..]
        .trim()
        .trim_end_matches(';')
        .trim();
    if body.is_empty() {
        return None;
    }
    // Split into `key = value` pairs on top-level commas. Iceberg property
    // names are dotted/hyphenated (e.g. `commit.retry.num-retries`) and do not
    // parse as bare identifiers, so such a key is double-quoted. A plain
    // identifier key stays unquoted: an unquoted key is Trino vocabulary
    // (`partitioning`, `sorted_by`, ...) as in `CREATE TABLE ... WITH`, while
    // a quoted one is an Iceberg property (#897). Values are kept verbatim
    // (they may themselves contain commas inside `ARRAY[...]`, which the
    // top-level split preserves).
    let mut pairs: Vec<String> = Vec::new();
    for segment in split_top_level(body, ',') {
        let seg = segment.trim();
        if seg.is_empty() {
            return None;
        }
        let eq_parts = split_top_level(seg, '=');
        if eq_parts.len() < 2 {
            return None;
        }
        let raw_key = eq_parts[0].trim();
        let key = raw_key.trim_matches('"').trim_matches('\'');
        let value = eq_parts[1..].join("=");
        let value = value.trim();
        if key.is_empty() || value.is_empty() {
            return None;
        }
        let bare = raw_key.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && raw_key
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_');
        if bare {
            pairs.push(format!("{key} = {value}"));
        } else {
            let key_esc = key.replace('"', "\"\"");
            pairs.push(format!("\"{key_esc}\" = {value}"));
        }
    }
    if pairs.is_empty() {
        return None;
    }
    Some(format!("{head} SET TBLPROPERTIES ({})", pairs.join(", ")))
}

/// Split `s` on top-level occurrences of `delim` -- occurrences at bracket
/// depth zero and outside single/double quotes. Used to break a
/// `key = value, key = value` property list without tripping on commas or `=`
/// nested inside `ARRAY[...]`, `(...)`, or quoted string values.
fn split_top_level(s: &str, delim: char) -> Vec<String> {
    let mut out = Vec::new();
    let mut depth = 0i32;
    let mut in_single = false;
    let mut in_double = false;
    let mut start = 0usize;
    for (i, c) in s.char_indices() {
        match c {
            '\'' if !in_double => in_single = !in_single,
            '"' if !in_single => in_double = !in_double,
            '(' | '[' if !in_single && !in_double => depth += 1,
            ')' | ']' if !in_single && !in_double => depth -= 1,
            _ if c == delim && depth == 0 && !in_single && !in_double => {
                out.push(s[start..i].to_string());
                start = i + c.len_utf8();
            }
            _ => {}
        }
    }
    out.push(s[start..].to_string());
    out
}

/// Rewrite Trino's parenthesized `CREATE TABLE new (LIKE src)` into the plain
/// `CREATE TABLE new LIKE src` form that sqlparser's GenericDialect records in
/// `CreateTable.like`. Only the pure LIKE-only body is rewritten: a mixed
/// `(LIKE src, extra_col ...)` list would silently drop the extra columns, so
/// it is declined (returns `None`) and surfaces as a normal error. Any
/// `INCLUDING`/`EXCLUDING PROPERTIES` suffix is dropped (SQE copies the schema
/// only). See #343.
fn rewrite_create_table_like(trimmed: &str) -> Option<String> {
    // The caller has already established `CREATE TABLE` from the token
    // stream. The parenthesized body begins at the first `(`.
    let lparen = trimmed.find('(')?;
    let inner = trimmed[lparen + 1..].trim_start();
    let after_like = strip_prefix_ci(inner, "LIKE ")?;
    // Reject a mixed column list: only the pure `(LIKE src ...)` form is safe.
    let close = after_like.find(')')?;
    let clause = &after_like[..close];
    if clause.contains(',') {
        return None;
    }
    let src = clause.split_whitespace().next()?;
    if src.is_empty() {
        return None;
    }
    let head = trimmed[..lparen].trim_end();
    Some(format!("{head} LIKE {src}"))
}

/// Parse the tail of `CHECK ACCESS <privilege> ON <resource> FOR USER "name"`
/// (the parser is positioned after `CHECK ACCESS`). The privilege is one or
/// more words up to `ON`, kept as written.
fn parse_check_access(parser: &mut Parser) -> sqe_core::Result<StatementKind> {
    let bad_syntax = || {
        syntax_error(
            "CHECK ACCESS requires: CHECK ACCESS <privilege> ON <resource> FOR USER \"<name>\"",
        )
    };
    let mut privilege_words: Vec<String> = Vec::new();
    loop {
        match parser.peek_token().token {
            Token::Word(w) if w.quote_style.is_none() && w.value.eq_ignore_ascii_case("ON") => {
                parser.next_token();
                break;
            }
            Token::Word(w) => {
                parser.next_token();
                privilege_words.push(w.value);
            }
            _ => return Err(bad_syntax()),
        }
    }
    if privilege_words.is_empty() {
        return Err(bad_syntax());
    }
    let resource = parser.parse_object_name(false).map_err(|_| bad_syntax())?;
    if !consume_words(parser, &["FOR", "USER"]) || at_end(parser) {
        return Err(bad_syntax());
    }
    let user = parse_principal_name(parser)?;
    expect_end(parser)?;
    let (catalog, namespace, table) = resource_parts(&resource)?;
    Ok(StatementKind::CheckAccess(CheckAccessParams {
        privilege: privilege_words.join(" "),
        catalog,
        namespace,
        table,
        user,
    }))
}

/// Parse the tail of `SHOW EFFECTIVE POLICY [FOR USER "name"] ON <table>`
/// (the parser is positioned after `SHOW EFFECTIVE POLICY`). Without `FOR
/// USER` the user is `None` and the coordinator substitutes the session user.
fn parse_show_effective_policy(parser: &mut Parser) -> sqe_core::Result<StatementKind> {
    let bad_syntax = || {
        syntax_error(
            "SHOW EFFECTIVE POLICY requires: SHOW EFFECTIVE POLICY [FOR USER \"<name>\"] ON <table>",
        )
    };
    let user = if consume_words(parser, &["FOR", "USER"]) {
        if at_end(parser) || word_at(parser, 0).as_deref() == Some("ON") {
            return Err(syntax_error(
                "SHOW EFFECTIVE POLICY FOR USER requires a non-empty user name",
            ));
        }
        Some(parse_principal_name(parser)?)
    } else {
        None
    };
    if !consume_word(parser, "ON") {
        return Err(bad_syntax());
    }
    if at_end(parser) {
        return Err(syntax_error(
            "SHOW EFFECTIVE POLICY requires a table after ON",
        ));
    }
    let table = parse_name_ref(parser)?;
    expect_end(parser)?;
    Ok(StatementKind::ShowEffectivePolicy(
        ShowEffectivePolicyParams { user, table },
    ))
}

/// The `SHOW SCHEMAS` / `SHOW TABLES` filter as text: the `FROM`/`IN` scope
/// followed by any `LIKE` / `ILIKE` pattern, e.g. `FROM ws_cbs_energy LIKE
/// 'cbs%'`. The pattern used to be dropped, so `SHOW SCHEMAS FROM c LIKE 'x%'`
/// listed every schema and dbt-trino's existence check saw a match for
/// anything. The handler splits the pattern back off.
fn show_filter_text(options: &sqlparser::ast::ShowStatementOptions) -> String {
    use sqlparser::ast::{ShowStatementFilter, ShowStatementFilterPosition};
    let mut text = options
        .show_in
        .as_ref()
        .map(|si| si.to_string())
        .unwrap_or_default();
    let filter = match &options.filter_position {
        Some(ShowStatementFilterPosition::Infix(f) | ShowStatementFilterPosition::Suffix(f)) => Some(f),
        None => None,
    };
    let pattern = match filter {
        Some(ShowStatementFilter::Like(p)) => Some(("LIKE", p)),
        Some(ShowStatementFilter::ILike(p)) => Some(("ILIKE", p)),
        _ => None,
    };
    if let Some((keyword, pattern)) = pattern {
        if !text.is_empty() {
            text.push(' ');
        }
        text.push_str(&format!("{keyword} '{}'", pattern.replace('\'', "''")));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The variant `parse_and_classify` returns, by `StatementKind::name()`.
    /// The names are distinct per variant except Grant / GrantWithPolicy and
    /// ShowGrants targets, which the extra checks at the end pin directly.
    #[test]
    fn classify_statement_kind_table() {
        let rows: &[(&str, &str, &str)] = &[
            (
                "classifier_accepts_normal_query",
                "SELECT a OR b OR c FROM t WHERE x > 1",
                "query",
            ),
            ("test_select_is_query", "SELECT 1", "query"),
            (
                "test_select_with_cte_is_query",
                "WITH cte AS (SELECT 1) SELECT * FROM cte",
                "query",
            ),
            ("test_ctas", "CREATE TABLE foo AS SELECT 1", "ctas"),
            (
                "test_create_or_replace_table_as_select",
                "CREATE OR REPLACE TABLE foo AS SELECT 1",
                "ctas",
            ),
            (
                "test_create_table_without_query_is_create_table",
                "CREATE TABLE foo (id INT)",
                "createtable",
            ),
            (
                "test_create_table_if_not_exists",
                "CREATE TABLE IF NOT EXISTS ns.table (id BIGINT, name VARCHAR)",
                "createtable",
            ),
            ("test_insert", "INSERT INTO foo SELECT 1", "insert"),
            ("test_delete", "DELETE FROM foo WHERE id = 1", "delete"),
            (
                "classify_update",
                "UPDATE ns.t SET col1 = 1 WHERE id = 5",
                "update",
            ),
            (
                "classify_update_no_where",
                "UPDATE ns.t SET val = val + 1",
                "update",
            ),
            ("test_drop_table", "DROP TABLE foo", "drop"),
            (
                "test_drop_table_if_exists",
                "DROP TABLE IF EXISTS foo",
                "drop",
            ),
            (
                "test_create_view",
                "CREATE VIEW v AS SELECT 1",
                "createview",
            ),
            ("test_drop_view", "DROP VIEW v", "dropview"),
            ("test_grant_is_grant", "GRANT SELECT ON foo TO bar", "grant"),
            (
                "test_revoke_is_revoke",
                "REVOKE SELECT ON foo FROM bar",
                "revoke",
            ),
            (
                "test_show_grants_on_resource",
                "SHOW GRANTS ON my_catalog.my_ns.my_table",
                "showgrants",
            ),
            (
                "test_show_grants_to_role",
                "SHOW GRANTS TO ROLE \"admin\"",
                "showgrants",
            ),
            (
                "test_check_access",
                "CHECK ACCESS SELECT ON my_catalog.my_ns.orders FOR USER \"alice\"",
                "checkaccess",
            ),
            ("test_explain_is_utility", "EXPLAIN SELECT 1", "utility"),
            ("test_set_is_utility", "SET search_path = public", "utility"),
            (
                "test_explain_analyze_is_utility",
                "EXPLAIN ANALYZE SELECT 1",
                "utility",
            ),
            ("test_show_catalogs", "SHOW CATALOGS", "showcatalogs"),
            (
                "test_show_databases_is_show_catalogs",
                "SHOW DATABASES",
                "showcatalogs",
            ),
            ("test_show_schemas", "SHOW SCHEMAS", "showschemas"),
            ("test_show_tables", "SHOW TABLES", "showtables"),
            (
                "test_merge",
                "MERGE INTO target USING source ON target.id = source.id \
                 WHEN MATCHED THEN UPDATE SET target.val = source.val",
                "merge",
            ),
            (
                "test_alter_table_rename_is_rename",
                "ALTER TABLE foo RENAME TO bar",
                "rename",
            ),
            (
                "test_alter_table_add_column_is_alter_schema",
                "ALTER TABLE foo ADD COLUMN bar INT",
                "alterschema",
            ),
            // RENAME COLUMN should route to AlterSchema, not Rename.
            (
                "test_alter_table_rename_column_is_alter_schema",
                "ALTER TABLE foo RENAME COLUMN old_col TO new_col",
                "alterschema",
            ),
            (
                "test_alter_table_drop_column_is_alter_schema",
                "ALTER TABLE foo DROP COLUMN bar",
                "alterschema",
            ),
            (
                "test_alter_table_alter_column_set_not_null",
                "ALTER TABLE foo ALTER COLUMN bar SET NOT NULL",
                "alterschema",
            ),
            (
                "test_alter_table_alter_column_drop_not_null",
                "ALTER TABLE foo ALTER COLUMN bar DROP NOT NULL",
                "alterschema",
            ),
            (
                "test_alter_table_alter_column_set_data_type",
                "ALTER TABLE foo ALTER COLUMN bar SET DATA TYPE BIGINT",
                "alterschema",
            ),
            (
                "test_alter_schema_name",
                "ALTER TABLE foo ADD COLUMN bar INT",
                "alterschema",
            ),
            // Regression: the nested-drop pre-scan must not steal a plain
            // (non-dotted) DROP COLUMN, which sqlparser parses natively.
            (
                "test_drop_top_level_column_still_alter_schema",
                "ALTER TABLE t DROP COLUMN x",
                "alterschema",
            ),
            (
                "test_create_schema",
                "CREATE SCHEMA my_schema",
                "createschema",
            ),
            (
                "test_create_schema_if_not_exists",
                "CREATE SCHEMA IF NOT EXISTS my_schema",
                "createschema",
            ),
            ("test_drop_schema", "DROP SCHEMA my_schema", "dropschema"),
            (
                "test_drop_schema_if_exists",
                "DROP SCHEMA IF EXISTS my_schema",
                "dropschema",
            ),
            ("test_begin_is_begin", "BEGIN", "begin"),
            (
                "test_start_transaction_is_begin",
                "START TRANSACTION",
                "begin",
            ),
            ("test_commit_is_commit", "COMMIT", "commit"),
            ("test_rollback_is_rollback", "ROLLBACK", "rollback"),
            (
                "set_transaction_is_transaction_control/isolation",
                "SET TRANSACTION ISOLATION LEVEL READ COMMITTED",
                "settransaction",
            ),
            (
                "set_transaction_is_transaction_control/read_only",
                "SET TRANSACTION READ ONLY",
                "settransaction",
            ),
            (
                "test_explain_full_is_explain_full",
                "EXPLAIN FULL SELECT 1",
                "explain_full",
            ),
            (
                "test_explain_full_lowercase",
                "explain full SELECT 1",
                "explain_full",
            ),
            ("test_use_catalog_schema", "USE my_catalog.my_schema", "use"),
            ("test_use_schema_only", "USE my_schema", "use"),
            (
                "test_show_create_table",
                "SHOW CREATE TABLE my_schema.my_table",
                "showcreatetable",
            ),
            (
                "test_truncate_table",
                "TRUNCATE TABLE my_schema.my_table",
                "truncate",
            ),
            ("test_call_is_call", "CALL my_procedure()", "call"),
            (
                "test_call_system_rewrite_data_files_is_procedure",
                "CALL system.rewrite_data_files(table => 'ns.t')",
                "procedure",
            ),
            (
                "test_call_system_unknown_is_plain_call",
                "CALL system.unknown_proc(table => 'ns.t')",
                "call",
            ),
            (
                "test_create_or_replace_view_is_create_view",
                "CREATE OR REPLACE VIEW v AS SELECT 1",
                "createview",
            ),
            (
                "test_alter_table_set_tblproperties_is_alter_table_props",
                "ALTER TABLE my_table SET TBLPROPERTIES ('write.format.default' = 'parquet')",
                "altertableprops",
            ),
            // Trino's bare `SET PROPERTIES k = v` is rewritten to
            // `SET TBLPROPERTIES (k = v)` and classified as AlterTableProps (#338).
            (
                "test_set_properties_classifies_as_alter_table_props",
                "ALTER TABLE nation SET PROPERTIES format_version = 2",
                "altertableprops",
            ),
            (
                "test_set_properties_multiple_pairs",
                "ALTER TABLE ns.t SET PROPERTIES format_version = 2, commit.retry.num-retries = 4",
                "altertableprops",
            ),
            (
                "test_set_properties_dotted_hyphenated_key",
                "ALTER TABLE t SET PROPERTIES \"write.format.default\" = 'PARQUET'",
                "altertableprops",
            ),
            (
                "set_tags_classifies_as_set_tags",
                "ALTER TABLE t SET TAGS (email = ('PII'))",
                "settags",
            ),
            (
                "modify_column_set_tag_classifies_as_set_tags",
                "ALTER TABLE t MODIFY COLUMN email SET TAG PII = 'true'",
                "settags",
            ),
            (
                "databricks_column_tag_forms_classify_as_set_tags/set_value",
                "ALTER TABLE t ALTER COLUMN email SET TAGS ('lt_uc' = 'v')",
                "settags",
            ),
            (
                "databricks_column_tag_forms_classify_as_set_tags/set_bare",
                "ALTER TABLE t ALTER COLUMN email SET TAGS ('lt_uc')",
                "settags",
            ),
            (
                "databricks_column_tag_forms_classify_as_set_tags/unset",
                "ALTER TABLE t ALTER COLUMN email UNSET TAGS ('lt_uc')",
                "settags",
            ),
            // Guard: Iceberg snapshot CREATE TAG must not be stolen.
            (
                "create_tag_still_classifies_as_refddl",
                "ALTER TABLE t CREATE TAG v1",
                "refddl",
            ),
            (
                "test_create_tag_classified_as_ref_ddl",
                "ALTER TABLE t CREATE TAG v1",
                "refddl",
            ),
            (
                "test_create_branch_classified_as_ref_ddl",
                "ALTER TABLE t CREATE BRANCH feature_x",
                "refddl",
            ),
            (
                "test_drop_branch_classified_as_ref_ddl",
                "ALTER TABLE t DROP BRANCH stale",
                "refddl",
            ),
            (
                "test_drop_tag_if_exists_classified_as_ref_ddl",
                "ALTER TABLE t DROP TAG v1 IF EXISTS",
                "refddl",
            ),
            (
                "test_ref_ddl_name",
                "ALTER TABLE t CREATE BRANCH b",
                "refddl",
            ),
            (
                "test_comment_on_table",
                "COMMENT ON TABLE my_schema.my_table IS 'A description'",
                "comment",
            ),
            (
                "test_comment_on_column",
                "COMMENT ON COLUMN my_table.my_col IS 'Col description'",
                "comment",
            ),
            // IS NULL removes an existing comment.
            (
                "test_comment_on_table_null",
                "COMMENT ON TABLE my_table IS NULL",
                "comment",
            ),
            ("test_show_stats_for", "SHOW STATS FOR orders", "showstats"),
            (
                "test_show_stats_for_qualified",
                "SHOW STATS FOR my_schema.orders",
                "showstats",
            ),
            (
                "test_show_stats_case_insensitive",
                "show stats for orders",
                "showstats",
            ),
            (
                "test_set_write_branch_name",
                "SET WRITE_BRANCH = 'x'",
                "setwritebranch",
            ),
            (
                "classify_partition_evolution_name",
                "ALTER TABLE t ADD PARTITION FIELD region",
                "partitionevolution",
            ),
            (
                "test_show_effective_grants",
                "SHOW EFFECTIVE GRANTS FOR USER \"alice\"",
                "showeffectivegrants",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, want) in rows {
            match parse_and_classify(sql) {
                Ok(kind) if kind.name() == *want => {}
                other => failures.push(format!("{label}: {sql}: want {want}, got {other:?}")),
            }
        }
        // Variants whose name() is shared: pin them directly.
        if !matches!(
            parse_and_classify("GRANT SELECT ON foo TO bar"),
            Ok(StatementKind::Grant(_))
        ) {
            failures.push("test_grant_is_grant: not a plain Grant".to_string());
        }
        if !matches!(
            parse_and_classify("SHOW GRANTS ON my_catalog.my_ns.my_table"),
            Ok(StatementKind::ShowGrants(
                ShowGrantsTarget::OnResource { .. }
            ))
        ) {
            failures.push("test_show_grants_on_resource: not OnResource".to_string());
        }
        if !matches!(
            parse_and_classify("SHOW GRANTS TO ROLE \"admin\""),
            Ok(StatementKind::ShowGrants(
                ShowGrantsTarget::ToGrantee { .. }
            ))
        ) {
            failures.push("test_show_grants_to_role: not ToGrantee".to_string());
        }

        // name() of directly constructed kinds.
        use crate::procedures::{ProcedureCall, TableRef};
        let stmt = |sql: &str| {
            Parser::parse_sql(&GenericDialect {}, sql)
                .unwrap()
                .remove(0)
        };
        let named = vec![
            (
                "classify_update_name",
                StatementKind::Update(Box::new(stmt("UPDATE t SET x = 1"))),
                "update",
            ),
            (
                "test_show_effective_policy_name",
                StatementKind::ShowEffectivePolicy(ShowEffectivePolicyParams {
                    user: None,
                    table: "t".to_string(),
                }),
                "showeffectivepolicy",
            ),
            (
                "test_show_tags_name",
                StatementKind::ShowTags("t".to_string()),
                "showtags",
            ),
            (
                "test_grant_name",
                StatementKind::Grant(Box::new(stmt("GRANT SELECT ON foo TO bar"))),
                "grant",
            ),
            (
                "test_revoke_name",
                StatementKind::Revoke(Box::new(stmt("REVOKE SELECT ON foo FROM bar"))),
                "revoke",
            ),
            (
                "test_show_grants_name",
                StatementKind::ShowGrants(ShowGrantsTarget::OnResource {
                    catalog: None,
                    namespace: None,
                    table: None,
                }),
                "showgrants",
            ),
            (
                "test_show_effective_grants_name",
                StatementKind::ShowEffectiveGrants("alice".to_string()),
                "showeffectivegrants",
            ),
            (
                "test_check_access_name",
                StatementKind::CheckAccess(CheckAccessParams {
                    privilege: "SELECT".to_string(),
                    catalog: None,
                    namespace: None,
                    table: None,
                    user: "alice".to_string(),
                }),
                "checkaccess",
            ),
            ("test_begin_name", StatementKind::Begin, "begin"),
            ("test_commit_name", StatementKind::Commit, "commit"),
            ("test_rollback_name", StatementKind::Rollback, "rollback"),
            (
                "test_explain_full_name",
                StatementKind::ExplainFull("SELECT 1".to_string()),
                "explain_full",
            ),
            (
                "test_use_name",
                StatementKind::Use("catalog.schema".to_string()),
                "use",
            ),
            (
                "test_show_create_table_name",
                StatementKind::ShowCreateTable(Box::new(stmt("SHOW CREATE TABLE foo"))),
                "showcreatetable",
            ),
            (
                "test_analyze_name_label",
                StatementKind::Analyze("t".to_string()),
                "analyze",
            ),
            (
                "test_truncate_name",
                StatementKind::Truncate("orders".to_string()),
                "truncate",
            ),
            (
                "test_call_name",
                StatementKind::Call(Box::new(stmt("CALL foo()"))),
                "call",
            ),
            (
                "test_procedure_name",
                StatementKind::Procedure(Box::new(ProcedureCall::RewriteManifests {
                    table: TableRef::parse("ns.t").unwrap(),
                })),
                "procedure",
            ),
            (
                "test_alter_table_props_name",
                StatementKind::AlterTableProps(Box::new(stmt(
                    "ALTER TABLE t SET TBLPROPERTIES ('k' = 'v')",
                ))),
                "altertableprops",
            ),
            (
                "test_comment_name",
                StatementKind::Comment(Box::new(stmt("COMMENT ON TABLE t IS 'desc'"))),
                "comment",
            ),
            (
                "test_show_stats_name",
                StatementKind::ShowStats("orders".to_string()),
                "showstats",
            ),
        ];
        for (label, kind, want) in named {
            if kind.name() != want {
                failures.push(format!("{label}: name() is {}, want {want}", kind.name()));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// The payload a statement carries: (variant label, payload text).
    fn kind_payload(kind: StatementKind) -> Option<(&'static str, String)> {
        match kind {
            StatementKind::Analyze(t) => Some(("analyze", t)),
            StatementKind::ShowCreateSchema(n) => Some(("showcreateschema", n)),
            StatementKind::ShowStats(n) => Some(("showstats", n)),
            StatementKind::ShowTags(n) => Some(("showtags", n)),
            StatementKind::Truncate(n) => Some(("truncate", n)),
            StatementKind::RefDdl(b) => match *b {
                RefDdl::CreateBranch { name, .. } => Some(("create_branch", name)),
                _ => None,
            },
            StatementKind::PartitionEvolution(b) => match *b {
                PartitionEvolution::AddField {
                    table,
                    transform_sql,
                } => Some(("add_field", format!("{table}|{transform_sql}"))),
                PartitionEvolution::DropField { .. } => Some(("drop_field", String::new())),
                PartitionEvolution::ReplaceField { .. } => Some(("replace_field", String::new())),
            },
            _ => None,
        }
    }

    #[test]
    fn classify_payload_table() {
        let rows: &[(&str, &str, &str, &str)] = &[
            ("test_analyze_bare_table", "ANALYZE t", "analyze", "t"),
            (
                "test_analyze_schema_qualified",
                "ANALYZE myschema.orders",
                "analyze",
                "myschema.orders",
            ),
            // sqlparser cannot parse the trailing WITH (...); the pre-scan must.
            (
                "test_analyze_catalog_qualified_with_properties",
                "ANALYZE iceberg.default.t WITH (partitioning = ARRAY['x'])",
                "analyze",
                "iceberg.default.t",
            ),
            (
                "test_analyze_table_keyword_stripped",
                "ANALYZE TABLE cat.sch.tbl",
                "analyze",
                "cat.sch.tbl",
            ),
            // sqlparser rejects SHOW CREATE SCHEMA at parse time, so the prefix
            // detection must intercept it and carry the raw schema name. (#351a)
            (
                "test_show_create_schema_bare",
                "SHOW CREATE SCHEMA my_schema",
                "showcreateschema",
                "my_schema",
            ),
            (
                "test_show_create_schema_qualified_and_trailing_semicolon",
                "show create schema iceberg.tpch_demo;",
                "showcreateschema",
                "iceberg.tpch_demo",
            ),
            (
                "test_show_stats_extracts_table_name",
                "SHOW STATS FOR orders",
                "showstats",
                "orders",
            ),
            (
                "test_show_tags_dotted_name",
                "SHOW TAGS ON cat.ns.customers",
                "showtags",
                "cat.ns.customers",
            ),
            (
                "test_show_tags_case_insensitive",
                "show tags on orders",
                "showtags",
                "orders",
            ),
            (
                "test_show_tags_quoted_name",
                "SHOW TAGS ON \"my ns\".\"my tbl\"",
                "showtags",
                "\"my ns\".\"my tbl\"",
            ),
            (
                "test_truncate_table_name_extracted",
                "TRUNCATE TABLE orders",
                "truncate",
                "orders",
            ),
            (
                "test_create_branch_classified_as_ref_ddl/name",
                "ALTER TABLE t CREATE BRANCH feature_x",
                "create_branch",
                "feature_x",
            ),
            (
                "classify_add_partition_field",
                "ALTER TABLE ns.t ADD PARTITION FIELD year(ts)",
                "add_field",
                "ns.t|year(ts)",
            ),
            (
                "classify_drop_partition_field",
                "ALTER TABLE ns.t DROP PARTITION FIELD region",
                "drop_field",
                "",
            ),
            (
                "classify_replace_partition_field",
                "ALTER TABLE ns.t REPLACE PARTITION FIELD region WITH bucket(8, region)",
                "replace_field",
                "",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, variant, payload) in rows {
            match parse_and_classify(sql).map(kind_payload) {
                Ok(Some((v, p))) if v == *variant && p == *payload => {}
                other => failures.push(format!(
                    "{label}: {sql}: want ({variant}, {payload:?}), got {other:?}"
                )),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn set_snapshot_properties_accepted() {
        let pairs = |v: &[(&str, &str)]| -> Vec<(String, String)> {
            v.iter()
                .map(|(k, x)| (k.to_string(), x.to_string()))
                .collect()
        };
        type Row<'a> = (&'a str, &'a str, Vec<(String, String)>);
        let rows: Vec<Row> = vec![
            (
                "test_set_snapshot_properties_pairs/two",
                "SET SNAPSHOT_PROPERTIES = ('copy.run' = '42', 'owner' = 'it''s me')",
                pairs(&[("copy.run", "42"), ("owner", "it's me")]),
            ),
            (
                "test_set_snapshot_properties_pairs/semicolon",
                "SET SNAPSHOT_PROPERTIES ('a' = '1');",
                pairs(&[("a", "1")]),
            ),
            (
                "test_set_snapshot_properties_equals_is_optional/with",
                "SET SNAPSHOT_PROPERTIES = ('a' = '1')",
                pairs(&[("a", "1")]),
            ),
            (
                "test_set_snapshot_properties_equals_is_optional/without",
                "SET SNAPSHOT_PROPERTIES ('a' = '1')",
                pairs(&[("a", "1")]),
            ),
            (
                "test_set_snapshot_properties_empty_list_clears/bare",
                "SET SNAPSHOT_PROPERTIES ()",
                pairs(&[]),
            ),
            (
                "test_set_snapshot_properties_empty_list_clears/spaced",
                "SET SNAPSHOT_PROPERTIES = ( )",
                pairs(&[]),
            ),
            (
                "test_reset_snapshot_properties_clears/upper",
                "RESET SNAPSHOT_PROPERTIES",
                pairs(&[]),
            ),
            (
                "test_reset_snapshot_properties_clears/lower",
                "reset snapshot_properties",
                pairs(&[]),
            ),
            (
                "test_reset_snapshot_properties_clears/semicolon",
                "RESET SNAPSHOT_PROPERTIES;",
                pairs(&[]),
            ),
            (
                "test_set_snapshot_properties_keywords_are_case_insensitive/lower",
                "set snapshot_properties = ('Key' = 'Value')",
                pairs(&[("Key", "Value")]),
            ),
            (
                "test_set_snapshot_properties_keywords_are_case_insensitive/mixed",
                "Set Snapshot_Properties ('a' = '1')",
                pairs(&[("a", "1")]),
            ),
            // Validation belongs to dispatch (`SnapshotProperties::try_new`).
            (
                "test_set_snapshot_properties_does_not_validate_keys",
                "SET SNAPSHOT_PROPERTIES ('operation' = 'x')",
                pairs(&[("operation", "x")]),
            ),
            (
                "test_set_snapshot_properties_after_leading_comment",
                "-- c\nSET SNAPSHOT_PROPERTIES ('a' = '1')",
                pairs(&[("a", "1")]),
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, want) in rows {
            match parse_and_classify(sql) {
                Ok(StatementKind::SetSnapshotProperties(got)) if got == want => {}
                other => failures.push(format!("{label}: {sql}: want {want:?}, got {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn set_snapshot_properties_rejected() {
        let rows = [
            // non-string literals
            (
                "refuses_non_string_literals/bare_dotted_key",
                "SET SNAPSHOT_PROPERTIES (copy.run = '42')",
            ),
            (
                "refuses_non_string_literals/bare_key",
                "SET SNAPSHOT_PROPERTIES (copy = '42')",
            ),
            (
                "refuses_non_string_literals/quoted_key",
                "SET SNAPSHOT_PROPERTIES (\"copy.run\" = '42')",
            ),
            (
                "refuses_non_string_literals/number",
                "SET SNAPSHOT_PROPERTIES ('a' = 42)",
            ),
            (
                "refuses_non_string_literals/ident",
                "SET SNAPSHOT_PROPERTIES ('a' = value)",
            ),
            (
                "refuses_non_string_literals/quoted_ident",
                "SET SNAPSHOT_PROPERTIES ('a' = \"v\")",
            ),
            (
                "refuses_non_string_literals/null",
                "SET SNAPSHOT_PROPERTIES ('a' = NULL)",
            ),
            // malformed lists
            ("refuses_malformed_lists/none", "SET SNAPSHOT_PROPERTIES"),
            (
                "refuses_malformed_lists/equals_only",
                "SET SNAPSHOT_PROPERTIES =",
            ),
            (
                "refuses_malformed_lists/bare_string",
                "SET SNAPSHOT_PROPERTIES 'a'",
            ),
            (
                "refuses_malformed_lists/key_only",
                "SET SNAPSHOT_PROPERTIES ('a')",
            ),
            (
                "refuses_malformed_lists/unclosed",
                "SET SNAPSHOT_PROPERTIES ('a' = '1'",
            ),
            (
                "refuses_malformed_lists/trailing_comma",
                "SET SNAPSHOT_PROPERTIES ('a' = '1',)",
            ),
            (
                "refuses_malformed_lists/missing_equals",
                "SET SNAPSHOT_PROPERTIES ('a' '1')",
            ),
            (
                "refuses_malformed_lists/lone_comma",
                "SET SNAPSHOT_PROPERTIES (,)",
            ),
            // trailing garbage
            (
                "refuses_trailing_garbage/word",
                "SET SNAPSHOT_PROPERTIES ('a' = '1') extra",
            ),
            (
                "refuses_trailing_garbage/empty_word",
                "SET SNAPSHOT_PROPERTIES () extra",
            ),
            (
                "refuses_trailing_garbage/second_list",
                "SET SNAPSHOT_PROPERTIES ('a' = '1') ('b' = '2')",
            ),
            (
                "refuses_trailing_garbage/comma_list",
                "SET SNAPSHOT_PROPERTIES ('a' = '1'), ('b' = '2')",
            ),
            // RESET takes no list
            (
                "test_reset_snapshot_properties_clears/with_list",
                "RESET SNAPSHOT_PROPERTIES ('a' = '1')",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql) in rows {
            if let Ok(kind) = parse_and_classify(sql) {
                failures.push(format!("{label}: {sql}: accepted as {kind:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn set_write_branch_forms() {
        let rows: &[(&str, &str, Option<&str>)] = &[
            (
                "test_set_write_branch_quoted",
                "SET WRITE_BRANCH = 'feature_x'",
                Some("feature_x"),
            ),
            (
                "test_set_write_branch_without_equals",
                "SET WRITE_BRANCH 'trunk'",
                Some("trunk"),
            ),
            (
                "test_set_write_branch_default_clears",
                "SET WRITE_BRANCH = DEFAULT",
                None,
            ),
            (
                "test_set_write_branch_null_clears",
                "SET WRITE_BRANCH = NULL",
                None,
            ),
            // The write-branch refusals tell the user to run this form.
            (
                "test_reset_write_branch_clears/upper",
                "RESET WRITE_BRANCH",
                None,
            ),
            (
                "test_reset_write_branch_clears/lower",
                "reset write_branch",
                None,
            ),
            (
                "test_reset_write_branch_clears/semicolon",
                "RESET WRITE_BRANCH;",
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, want) in rows {
            match parse_and_classify(sql) {
                Ok(StatementKind::SetWriteBranch(got)) if got.as_deref() == *want => {}
                other => failures.push(format!("{label}: {sql}: want {want:?}, got {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// (label, sql, text the error must contain, if any)
    #[test]
    fn malformed_custom_statements_rejected() {
        let rows: &[(&str, &str, Option<&str>)] = &[
            (
                "test_show_grants_on_four_part_name_errors",
                "SHOW GRANTS ON a.b.c.d",
                Some("4 parts"),
            ),
            (
                "test_check_access_four_part_name_errors",
                "CHECK ACCESS SELECT ON a.b.c.d FOR USER \"alice\"",
                Some("4 parts"),
            ),
            (
                "test_show_effective_policy_missing_on_errors",
                "SHOW EFFECTIVE POLICY orders",
                None,
            ),
            ("test_show_tags_missing_table_errors", "SHOW TAGS ON ", None),
            (
                "test_show_create_schema_missing_name_errors/bare",
                "SHOW CREATE SCHEMA",
                None,
            ),
            (
                "test_show_create_schema_missing_name_errors/spaces",
                "SHOW CREATE SCHEMA   ",
                None,
            ),
            (
                "test_reset_write_branch_clears/with_argument",
                "RESET WRITE_BRANCH dev",
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, needle) in rows {
            match parse_and_classify(sql) {
                Ok(kind) => failures.push(format!("{label}: {sql}: accepted as {kind:?}")),
                Err(e) => {
                    let msg = e.to_string();
                    if let Some(n) = needle {
                        if !msg.contains(n) {
                            failures.push(format!("{label}: error lacks {n:?}: {msg}"));
                        }
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn show_effective_policy_forms() {
        let rows: &[(&str, &str, Option<&str>, &str)] = &[
            (
                "test_show_effective_policy_self_form",
                "SHOW EFFECTIVE POLICY ON cat.ns.orders",
                None,
                "cat.ns.orders",
            ),
            (
                "test_show_effective_policy_for_user_form",
                "SHOW EFFECTIVE POLICY FOR USER \"alice\" ON ns.orders",
                Some("alice"),
                "ns.orders",
            ),
            (
                "test_show_effective_policy_case_insensitive_and_bare_table",
                "show effective policy on orders",
                None,
                "orders",
            ),
            (
                "test_show_effective_policy_quoted_user",
                "SHOW EFFECTIVE POLICY FOR USER 'bob' ON \"my ns\".\"my tbl\"",
                Some("bob"),
                "\"my ns\".\"my tbl\"",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, user, table) in rows {
            match parse_and_classify(sql) {
                Ok(StatementKind::ShowEffectivePolicy(p))
                    if p.user.as_deref() == *user && p.table == *table => {}
                other => failures.push(format!(
                    "{label}: {sql}: want ({user:?}, {table}), got {other:?}"
                )),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn show_effective_grants_user_forms() {
        let rows: &[(&str, &str, &str)] = &[
            (
                "show_effective_grants_parses_with_lowercase_keyword",
                "show effective grants for user \"alice\"",
                "alice",
            ),
            (
                "test_show_effective_grants_extracts_user",
                "SHOW EFFECTIVE GRANTS FOR USER \"alice\"",
                "alice",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, user) in rows {
            match parse_and_classify(sql) {
                Ok(StatementKind::ShowEffectiveGrants(u)) if u == *user => {}
                other => failures.push(format!("{label}: {sql}: want {user}, got {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn drop_nested_column_forms() {
        let s = |v: &[&str]| v.iter().map(|x| x.to_string()).collect::<Vec<_>>();
        let mut failures = Vec::new();

        // detect_nested_drop_column on its own.
        type DetectRow<'a> = (&'a str, &'a str, Option<(String, Vec<String>, bool)>);
        let detect_rows: Vec<DetectRow> = vec![
            (
                "detect_nested_drop_column_unit/a_b",
                "ALTER TABLE t DROP COLUMN a.b",
                Some(("t".to_string(), s(&["a", "b"]), false)),
            ),
            (
                "detect_nested_drop_column_unit/if_exists",
                "alter table ns.t drop column IF EXISTS a.b.c",
                Some(("ns.t".to_string(), s(&["a", "b", "c"]), true)),
            ),
            (
                "detect_nested_drop_column_unit/top_level",
                "ALTER TABLE t DROP COLUMN x",
                None,
            ),
            (
                "detect_nested_drop_column_unit/add_column",
                "ALTER TABLE t ADD COLUMN x INT",
                None,
            ),
        ];
        for (label, sql, want) in detect_rows {
            let got = detect_nested_drop_column(sql);
            if got != want {
                failures.push(format!("{label}: {sql}: want {want:?}, got {got:?}"));
            }
        }

        // #336: a dotted DROP COLUMN path routes to the nested-drop handler
        // instead of sqlparser's `Expected: end of statement, found: .`.
        let classify_rows: Vec<(&str, &str, &str, Vec<String>, bool)> = vec![
            (
                "test_drop_nested_column_classifies_to_dropnestedcolumn",
                "ALTER TABLE t DROP COLUMN nested.subfield",
                "t",
                s(&["nested", "subfield"]),
                false,
            ),
            (
                "test_drop_nested_column_if_exists",
                "ALTER TABLE t DROP COLUMN IF EXISTS a.b.c",
                "t",
                s(&["a", "b", "c"]),
                true,
            ),
        ];
        for (label, sql, table, path, if_exists) in classify_rows {
            match parse_and_classify(sql) {
                Ok(StatementKind::DropNestedColumn {
                    table: t,
                    path: p,
                    if_exists: e,
                }) if t == table && p == path && e == if_exists => {}
                other => failures.push(format!("{label}: {sql}: got {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn strip_prefix_ci_cases() {
        let rows: &[(&str, &str, &str, Option<&str>)] = &[
            (
                "strip_prefix_ci_matches_case_insensitively/lower",
                "show stats for ns.t",
                "SHOW STATS FOR ",
                Some("ns.t"),
            ),
            (
                "strip_prefix_ci_matches_case_insensitively/upper",
                "SHOW STATS FOR ns.t",
                "SHOW STATS FOR ",
                Some("ns.t"),
            ),
            (
                "strip_prefix_ci_matches_case_insensitively/no_match",
                "SELECT 1",
                "SHOW STATS FOR ",
                None,
            ),
            // #438
            // The remainder after the ASCII prefix can contain multi-byte
            // chars; slicing must land on a char boundary. No panic.
            (
                "strip_prefix_ci_does_not_panic_on_non_ascii_remainder",
                "SHOW STATS FOR ☃ns",
                "SHOW STATS FOR ",
                Some("☃ns"),
            ),
        ];
        let mut failures = Vec::new();
        for (label, s, prefix, want) in rows {
            let got = strip_prefix_ci(s, prefix);
            if got != *want {
                failures.push(format!("{label}: want {want:?}, got {got:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// SET TIME ZONE is a precondition for the coordinator's no-op handling
    /// (#351b): it must classify as Utility carrying a
    /// Statement::Set(Set::SetTimeZone { .. }) so the handler can match it
    /// narrowly. `SET WRITE_BRANCH` must still not be caught here.
    #[test]
    fn set_time_zone_forms() {
        let mut failures = Vec::new();
        match parse_and_classify("SET TIME ZONE 'UTC'") {
            Ok(StatementKind::Utility(stmt)) => {
                if !matches!(
                    stmt.as_ref(),
                    sqlparser::ast::Statement::Set(sqlparser::ast::Set::SetTimeZone { .. })
                ) {
                    failures.push(format!(
                        "test_set_time_zone_classifies_as_utility_settimezone: got {stmt:?}"
                    ));
                }
            }
            other => failures.push(format!(
                "test_set_time_zone_classifies_as_utility_settimezone: got {other:?}"
            )),
        }
        match parse_and_classify("SET TIME ZONE LOCAL") {
            Ok(StatementKind::Utility(_)) => {}
            other => failures.push(format!(
                "test_set_time_zone_local_classifies_as_utility_settimezone: got {other:?}"
            )),
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn unicode_case_expansion_never_changes_prescan_offsets() {
        for sql in [
            "ſHOW TAGS FROM t",
            "SELECT 'ß' FROM t FOR VERSION AS OF 1",
            "ALTER TABLE café CREATE TAG v1",
            "ALTER TABLE ß ADD PARTITION FIELD x",
            "ALTER TABLE t SET TAGS ('ß' = 'ſ')",
            "SELECT 'ıſßﬃ'",
        ] {
            // The parser may reject unsupported syntax; none may panic.
            let _ = parse_and_classify(sql);
            let _ = crate::time_travel::extract_time_travel_spec(sql);
            let _ = crate::time_travel::extract_incremental_spec(sql);
            let _ = crate::ddl::try_parse_ref_ddl(sql);
            let _ = crate::tags::try_parse_set_tags(sql);
            let _ = crate::partition_evolution::try_parse_partition_evolution(sql);
            let _ = crate::identifier_fields::try_parse_identifier_fields(sql);
            let _ = crate::hive_partitions::try_parse_hive_partition_ddl(sql);
        }
    }

    /// The tag-change audit record (#958) is joined to its statement by
    /// these labels; consumers match on them.
    #[test]
    fn tag_write_statement_labels_are_stable() {
        for (sql, label) in [
            ("ALTER TABLE t SET TAGS (c = ('pii'))", "settags"),
            (
                "ALTER TABLE t SET TBLPROPERTIES ('k' = 'v')",
                "altertableprops",
            ),
            ("ALTER SCHEMA s SET TAGS ('gold')", "setobjecttags"),
            (
                "ALTER TABLE t MODIFY COLUMN c SET MASKING POLICY p",
                "setmaskingpolicy",
            ),
        ] {
            let kind = parse_and_classify(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(kind.name(), label, "{sql}");
        }
    }

    // ── SQL-01: deep expression chains rejected with a clean error ──────

    #[test]
    fn classifier_rejects_deep_expression_chain() {
        // 2000 OR-terms is far above the depth cap (256) and far below the
        // ~16k stack-overflow threshold, so the guard rejects it cleanly.
        let chain = std::iter::repeat_n("a", 2000)
            .collect::<Vec<_>>()
            .join(" OR ");
        let sql = format!("SELECT {chain} FROM t");
        let result = parse_and_classify(&sql);
        assert!(result.is_err(), "deep chain must be rejected, not overflow");
    }

    #[test]
    fn test_grant_masked_with_and_rows_where() {
        let result = parse_and_classify(
            "-- lead comment\n grant select on s.t to role r masked with (a = sha256(a)) rows where b = 1",
        );
        let Ok(StatementKind::GrantWithPolicy(g)) = result else {
            panic!("expected GrantWithPolicy, got {result:?}");
        };
        assert_eq!(g.masks[0].column, "a");
        assert_eq!(g.row_filter.as_deref(), Some("b = 1"));
        assert!(parse_and_classify("GRANT SELECT ON s.t TO ROLE r MASKED WITH (a = )").is_err());
    }

    #[test]
    fn test_show_grants_to_group() {
        let result = parse_and_classify("SHOW GRANTS TO GROUP \"SG-Risk-Analysts\"");
        assert!(result.is_ok());
        match result.unwrap() {
            StatementKind::ShowGrants(ShowGrantsTarget::ToGrantee {
                grantee_type,
                grantee_name,
            }) => {
                assert_eq!(grantee_type, "GROUP");
                assert_eq!(grantee_name, "SG-Risk-Analysts");
            }
            other => panic!("Expected ShowGrants(ToGrantee), got {other:?}"),
        }
    }

    #[test]
    fn test_check_access_extracts_params() {
        let result =
            parse_and_classify("CHECK ACCESS SELECT ON cat.ns.tbl FOR USER \"bob\"").unwrap();
        if let StatementKind::CheckAccess(params) = result {
            assert_eq!(params.privilege, "SELECT");
            assert_eq!(params.catalog.as_deref(), Some("cat"));
            assert_eq!(params.namespace.as_deref(), Some("ns"));
            assert_eq!(params.table.as_deref(), Some("tbl"));
            assert_eq!(params.user, "bob");
        } else {
            panic!("Expected CheckAccess");
        }
    }

    #[test]
    fn show_views_carries_the_same_filter_as_show_tables() {
        let bare = parse_and_classify("SHOW VIEWS");
        assert!(
            matches!(bare, Ok(StatementKind::ShowViews(ref f)) if f.is_empty()),
            "Expected ShowViews with no filter, got: {bare:?}",
        );
        let qualified = parse_and_classify("SHOW VIEWS FROM \"glue\".\"bi\"");
        let tables = parse_and_classify("SHOW TABLES FROM \"glue\".\"bi\"");
        match (qualified, tables) {
            (Ok(StatementKind::ShowViews(views)), Ok(StatementKind::ShowTables(tables))) => {
                assert_eq!(views, tables, "one filter parser serves both statements");
                assert!(views.contains("bi"), "{views}");
            }
            other => panic!("expected ShowViews and ShowTables, got: {other:?}"),
        }
        assert_eq!(StatementKind::ShowViews(String::new()).name(), "showviews");
    }

    // ── Transaction stub tests ─────────────────────────────────────────────

    #[test]
    fn jdbc_start_transaction_classifies_through_the_trino_front_door() {
        // The exact text Trino JDBC sends after setAutoCommit(false) (#820).
        for sql in [
            "START TRANSACTION ISOLATION LEVEL READ UNCOMMITTED, READ WRITE",
            "START TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY",
            "START TRANSACTION READ ONLY",
        ] {
            let normalized = crate::SqlFrontDoor::new(crate::WireDialect::Trino)
                .normalize(sql)
                .expect("normalize");
            let kind = crate::classify_normalized(normalized).expect("classify");
            assert!(matches!(kind, StatementKind::Begin), "{sql}: {kind:?}");
        }
    }

    #[test]
    fn snapshot_isolation_savepoints_and_blocks_are_refused() {
        for sql in [
            "START TRANSACTION ISOLATION LEVEL SNAPSHOT",
            "SET TRANSACTION ISOLATION LEVEL SNAPSHOT",
            "ROLLBACK TO SAVEPOINT sp1",
        ] {
            let err = parse_and_classify(sql).expect_err(sql);
            assert_eq!(
                err.error_code(),
                sqe_core::SqeErrorCode::NotSupported,
                "{sql}"
            );
        }
    }

    #[test]
    fn transactions_allow_reads_control_and_dml_but_not_ddl() {
        for sql in [
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE",
            "TRUNCATE TABLE t",
            "SELECT 1",
            "EXPLAIN SELECT 1",
            "SHOW TABLES",
            "DESCRIBE t",
            "USE c.s",
            "COMMIT",
            "ROLLBACK",
            "START TRANSACTION",
            "SET TRANSACTION READ ONLY",
            "SET datafusion.execution.batch_size = 1024",
            "SHOW COLUMNS FROM t",
            "SHOW FUNCTIONS",
        ] {
            let kind = parse_and_classify(sql).expect(sql);
            assert!(
                kind.allowed_in_transaction(),
                "{sql} must run in a transaction"
            );
        }
        for sql in [
            "CREATE TABLE t2 AS SELECT 1 AS a",
            "CREATE TABLE t3 (a INT)",
            "DROP TABLE t",
            "ALTER TABLE t ADD COLUMN b INT",
            "CREATE VIEW v AS SELECT 1",
            "GRANT SELECT ON t TO alice",
            // ALTER TABLE operations and DROPs with no kind of their own
            // classify as Utility, which only allows named statements.
            "ALTER TABLE t ADD PARTITION (p = 1)",
            "DROP SEQUENCE s",
            "ALTER TABLE t OWNER TO bob",
            "ALTER TABLE t ADD CONSTRAINT pk PRIMARY KEY (a)",
            "CALL system.expire_snapshots(table => 't')",
            "ANALYZE TABLE t COMPUTE STATISTICS",
        ] {
            let kind = parse_and_classify(sql).expect(sql);
            assert!(
                !kind.allowed_in_transaction(),
                "{sql} must be refused in a transaction"
            );
        }
    }

    // ── USE / ShowCreateTable / Truncate / Call tests ──────────────────────

    /// #910: `USE CATALOG finance` names a catalog. It used to be a syntax
    /// error (the Generic dialect has no such form), so a session could not
    /// switch catalog with it. It classifies as `SET CATALOG`; the schema
    /// forms keep their meaning, including a schema called `catalog`.
    #[test]
    fn test_use_catalog_names_a_catalog_not_a_schema() {
        for (sql, catalog) in [
            ("USE CATALOG finance", "finance"),
            ("use catalog finance;", "finance"),
            ("USE CATALOG \"My Cat\"", "\"My Cat\""),
        ] {
            let result = parse_and_classify(sql);
            assert!(
                matches!(result, Ok(StatementKind::SetCatalog(ref c)) if c == catalog),
                "{sql}: got {result:?}"
            );
            let door = crate::front_door::SqlFrontDoor::new(crate::front_door::WireDialect::Flight)
                .normalize(sql)
                .and_then(crate::front_door::classify_normalized);
            assert!(
                matches!(door, Ok(StatementKind::SetCatalog(ref c)) if c == catalog),
                "{sql} through the front door: got {door:?}"
            );
        }
        for (sql, target) in [
            ("USE catalog", "catalog"),
            ("USE catalog.sales", "catalog.sales"),
            ("USE finance.gold", "finance.gold"),
            ("USE finance", "finance"),
        ] {
            let result = parse_and_classify(sql);
            assert!(
                matches!(result, Ok(StatementKind::Use(ref t)) if t == target),
                "{sql}: got {result:?}"
            );
        }
        assert!(parse_and_classify("USE CATALOG finance extra").is_err());
    }

    #[test]
    fn test_set_properties_keeps_identifier_keys_unquoted() {
        // An identifier key stays unquoted so the write path reads it as Trino
        // vocabulary; a dotted key or one the user quoted is an Iceberg
        // property and is quoted (#897).
        let result = parse_and_classify(
            "ALTER TABLE t SET PROPERTIES partitioning = ARRAY['region', 'bucket(id, 4)'], \
             commit.retry.num-retries = 4, \"location\" = 's3://b/t', sorted_by = ARRAY[]",
        )
        .unwrap();
        let StatementKind::AlterTableProps(stmt) = result else {
            panic!("Expected AlterTableProps, got: {result:?}");
        };
        let Statement::AlterTable(alter) = *stmt else {
            panic!("expected AlterTable");
        };
        let Some(AlterTableOperation::SetTblProperties { table_properties }) =
            alter.operations.first()
        else {
            panic!("expected SetTblProperties: {:?}", alter.operations);
        };
        let keys: Vec<_> = table_properties
            .iter()
            .map(|o| match o {
                sqlparser::ast::SqlOption::KeyValue { key, .. } => {
                    (key.value.clone(), key.quote_style.is_some())
                }
                other => panic!("unexpected option {other:?}"),
            })
            .collect();
        assert_eq!(
            keys,
            [
                ("partitioning".to_string(), false),
                ("commit.retry.num-retries".to_string(), true),
                ("location".to_string(), true),
                ("sorted_by".to_string(), false),
            ]
        );
    }

    #[test]
    fn test_create_table_like_parenthesized_rewritten() {
        // Trino's `(LIKE src)` must be rewritten so sqlparser records it in
        // CreateTable.like rather than mis-parsing it as a column (#343).
        let result = parse_and_classify("CREATE TABLE nation_copy (LIKE nation)").unwrap();
        match result {
            StatementKind::CreateTable(stmt) => {
                let Statement::CreateTable(ct) = *stmt else {
                    panic!("expected inner CreateTable");
                };
                assert!(
                    ct.like.is_some(),
                    "expected like clause populated, columns={:?}",
                    ct.columns
                );
            }
            other => panic!("Expected CreateTable, got: {other:?}"),
        }
    }

    #[test]
    fn test_plain_create_table_not_treated_as_like() {
        // A normal column-def CREATE TABLE opens with `(` but does not start
        // with LIKE, so the rewrite must decline and leave it a CreateTable
        // with real columns (like clause absent).
        let result = parse_and_classify("CREATE TABLE t (a INT, b VARCHAR)").unwrap();
        match result {
            StatementKind::CreateTable(stmt) => {
                let Statement::CreateTable(ct) = *stmt else {
                    panic!("expected inner CreateTable");
                };
                assert!(
                    ct.like.is_none(),
                    "plain create must not gain a LIKE clause"
                );
                assert_eq!(ct.columns.len(), 2, "columns should be preserved");
            }
            other => panic!("Expected CreateTable, got: {other:?}"),
        }
    }

    #[test]
    fn object_tag_forms_classify_as_set_object_tags() {
        use crate::metadata::UpdateType;
        for (sql, update) in [
            (
                "ALTER TABLE c.s.t SET TAGS ('owner' = 'finance')",
                UpdateType::AlterTable,
            ),
            ("ALTER TABLE t UNSET TAGS ('owner')", UpdateType::AlterTable),
            (
                "ALTER SCHEMA c.s SET TAGS ('domain' = 'sales')",
                UpdateType::AlterSchema,
            ),
            ("ALTER DATABASE s UNSET TAGS ('k')", UpdateType::AlterSchema),
            ("ALTER CATALOG c SET TAGS ('env')", UpdateType::AlterSchema),
        ] {
            let kind = parse_and_classify(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert!(
                matches!(kind, StatementKind::SetObjectTags(_)),
                "expected SetObjectTags for {sql}, got: {kind:?}"
            );
            assert_eq!(kind.update_type(), Some(update), "{sql}");
        }
        // Other ALTER SCHEMA forms still reach sqlparser.
        assert!(!matches!(
            parse_and_classify("ALTER SCHEMA s RENAME TO s2"),
            Ok(StatementKind::SetObjectTags(_))
        ));
        assert!(parse_and_classify("ALTER TABLE t SET TAGS ('k' = 'v', email = ('pii'))").is_err());
    }

    #[test]
    fn a_dotted_alter_column_type_classifies_to_alternestedcolumntype() {
        for sql in [
            "ALTER TABLE ns.t ALTER COLUMN s.a SET DATA TYPE BIGINT",
            "alter table ns.t alter column s.a type bigint;",
        ] {
            match parse_and_classify(sql).unwrap() {
                StatementKind::AlterNestedColumnType {
                    table,
                    path,
                    data_type,
                } => {
                    assert_eq!(table, "ns.t", "{sql}");
                    assert_eq!(path, ["s", "a"], "{sql}");
                    assert_eq!(data_type.to_string().to_uppercase(), "BIGINT", "{sql}");
                }
                other => panic!("{sql}: expected AlterNestedColumnType, got {other:?}"),
            }
        }
        let kind =
            parse_and_classify("ALTER TABLE t ALTER COLUMN s.d SET DATA TYPE DECIMAL(12, 2)");
        assert_eq!(kind.unwrap().name(), "alternestedcolumntype");
        // A top-level column still goes to sqlparser.
        let kind = parse_and_classify("ALTER TABLE t ALTER COLUMN a SET DATA TYPE BIGINT");
        assert_eq!(kind.unwrap().name(), "alterschema");
        // Trailing text after the type is a syntax error, not ignored.
        let err =
            parse_and_classify("ALTER TABLE t ALTER COLUMN s.a TYPE BIGINT junk").unwrap_err();
        assert_eq!(
            err.error_code(),
            sqe_core::SqeErrorCode::SyntaxError,
            "{err}"
        );
    }

    // ── SET SNAPSHOT_PROPERTIES tests ─────────────────────────────────────

    fn snapshot_pairs(sql: &str) -> Vec<(String, String)> {
        match parse_and_classify(sql) {
            Ok(StatementKind::SetSnapshotProperties(pairs)) => pairs,
            other => panic!("{sql}: expected SetSnapshotProperties, got: {other:?}"),
        }
    }

    #[test]
    fn test_set_snapshot_properties_kind_traits() {
        let kind = parse_and_classify("SET SNAPSHOT_PROPERTIES ('a' = '1')").unwrap();
        assert_eq!(kind.name(), "setsnapshotproperties");
        assert!(kind.allowed_in_transaction());
        assert!(matches!(kind.update_type(), Some(UpdateType::SetSession)));
        assert!(kind.statement().is_none());
        assert!(!kind.is_data_write());
    }

    #[test]
    fn test_set_snapshot_properties_after_leading_comment() {
        assert_eq!(
            snapshot_pairs("-- c\nSET SNAPSHOT_PROPERTIES ('a' = '1')"),
            vec![("a".to_string(), "1".to_string())]
        );
    }

    // ── PARTITION FIELD evolution tests ───────────────────────────────────

    #[test]
    fn classify_identifier_fields() {
        let kind = parse_and_classify("ALTER TABLE ns.t SET IDENTIFIER FIELDS (id)").unwrap();
        assert_eq!(kind.name(), "identifierfields");
        assert!(!kind.allowed_in_transaction());
        match kind {
            StatementKind::IdentifierFields(ddl) => {
                assert_eq!(ddl.table, "ns.t");
                assert!(ddl.set);
                assert_eq!(ddl.columns, vec!["id"]);
            }
            other => panic!("expected IdentifierFields, got {other:?}"),
        }
        let kind = parse_and_classify("ALTER TABLE ns.t DROP IDENTIFIER FIELDS id").unwrap();
        assert!(matches!(kind, StatementKind::IdentifierFields(d) if !d.set));
    }
}

#[cfg(test)]
mod show_masking_policy_tests {
    use super::*;

    #[test]
    fn show_masking_policy_forms() {
        // (label, sql, expected name filter)
        let rows: &[(&str, &str, Option<&str>)] = &[
            (
                "the_plural_with_no_name_lists_everything/upper",
                "SHOW MASKING POLICIES",
                None,
            ),
            (
                "the_plural_with_no_name_lists_everything/lower",
                "show masking policies",
                None,
            ),
            (
                "the_plural_with_no_name_lists_everything/semicolon",
                "SHOW MASKING POLICIES;",
                None,
            ),
            // The singular with no name lists everything too. Refusing it would
            // be a papercut: operators type both spellings and neither is
            // ambiguous.
            (
                "the_singular_with_no_name_also_lists_everything",
                "SHOW MASKING POLICY",
                None,
            ),
            (
                "a_name_filters_to_one_policy/bare",
                "SHOW MASKING POLICY mask_ssn",
                Some("mask_ssn"),
            ),
            (
                "a_name_filters_to_one_policy/quoted",
                "SHOW MASKING POLICY \"mask_ssn\"",
                Some("mask_ssn"),
            ),
            (
                "a_name_filters_to_one_policy/plural_semicolon",
                "SHOW MASKING POLICIES mask_ssn;",
                Some("mask_ssn"),
            ),
            // The plural form is never read as "singular plus a name".
            //
            // I first wrote this test believing the prefix ORDER was
            // load-bearing, and that checking the singular first would leave a
            // stray "IES" as the policy name. It cannot: "POLICIES" is "POLIC" +
            // "IES" while the singular prefix ends "POLICY", so the two diverge
            // at that character and the singular prefix does not match the
            // plural input at all. Mutation-checked, and the mutation SURVIVED,
            // which is what exposed the wrong reasoning. The row is kept as a
            // plain regression guard on the list-all form. The order of the
            // prefixes is cosmetic.
            (
                "the_plural_is_not_mistaken_for_a_singular_with_a_name",
                "SHOW MASKING POLICIES",
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, want) in rows {
            match parse_and_classify(sql) {
                Ok(StatementKind::ShowMaskingPolicies(got)) if got.as_deref() == *want => {}
                other => failures.push(format!("{label}: {sql}: want {want:?}, got {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}

/// Token-based dispatch (finding 107) and the Trino session statements
/// (finding 708, item 1).
#[cfg(test)]
mod token_dispatch_tests {
    use super::*;
    use sqe_core::SqeErrorCode;

    #[test]
    fn multi_statement_input_is_rejected_with_a_typed_syntax_error() {
        let err =
            parse_and_classify("CREATE TABLE t (id INT); INSERT INTO t VALUES (1)").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
        assert!(
            err.to_string().contains("line 1, column 26"),
            "must name the second statement's position: {err}"
        );
        let err = parse_and_classify("SELECT 1; SELECT 2").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
        // Custom grammar goes through the same guard.
        let err = parse_and_classify("SHOW TAGS ON t; SELECT 1").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
    }

    #[test]
    fn trailing_semicolons_and_semicolons_inside_literals_are_fine() {
        assert!(matches!(
            parse_and_classify("SELECT 1;"),
            Ok(StatementKind::Query(_))
        ));
        assert!(matches!(
            parse_and_classify("SELECT 'a; b';;"),
            Ok(StatementKind::Query(_))
        ));
        assert!(matches!(
            parse_and_classify("SHOW TAGS ON t;"),
            Ok(StatementKind::ShowTags(ref t)) if t == "t"
        ));
    }

    #[test]
    fn truncate_of_several_tables_errors_instead_of_truncating_the_first() {
        let err = parse_and_classify("TRUNCATE a, b").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
        assert!(err.to_string().contains("a, b"), "{err}");
        assert!(matches!(
            parse_and_classify("TRUNCATE TABLE a"),
            Ok(StatementKind::Truncate(ref t)) if t == "a"
        ));
    }

    #[test]
    fn use_is_read_from_the_ast() {
        assert!(matches!(
            parse_and_classify("USE cat.sch"),
            Ok(StatementKind::Use(ref t)) if t == "cat.sch"
        ));
        assert!(matches!(
            parse_and_classify("use \"My Cat\".\"my schema\""),
            Ok(StatementKind::Use(ref t)) if t == "\"My Cat\".\"my schema\""
        ));
        // Snowflake-style role/warehouse forms are not SQE grammar. The
        // Generic dialect rejects them outright; either way, not a `Use`.
        assert!(parse_and_classify("USE ROLE admin").is_err());
    }

    #[test]
    fn a_leading_comment_does_not_hide_the_statement() {
        assert!(matches!(
            parse_and_classify("-- switch\nUSE x"),
            Ok(StatementKind::Use(ref t)) if t == "x"
        ));
        assert!(matches!(
            parse_and_classify("/* c */ show tags on t"),
            Ok(StatementKind::ShowTags(ref t)) if t == "t"
        ));
        assert!(matches!(
            parse_and_classify("-- c\nALTER TABLE t CREATE BRANCH b"),
            Ok(StatementKind::RefDdl(_))
        ));
        assert!(matches!(
            parse_and_classify("-- c\nSET WRITE_BRANCH = 'b'"),
            Ok(StatementKind::SetWriteBranch(Some(ref b))) if b == "b"
        ));
    }

    #[test]
    fn parse_errors_are_typed_syntax_errors_with_the_parser_error_as_source() {
        let err = parse_and_classify("SELEC 1").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
        assert!(err.to_string().contains("Parse error"), "{err}");
        assert!(std::error::Error::source(&err).is_some());
        let err = parse_and_classify("").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
        let err = parse_and_classify("SHOW TAGS").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
        let err = parse_and_classify("SELECT 'unterminated").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
    }

    #[test]
    fn quoted_identifiers_never_match_the_custom_dispatch() {
        // `"show"` is a table name, not the SHOW keyword.
        let err = parse_and_classify("\"show\" tags on t").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
        // A statement whose first word only looks like a keyword.
        assert!(matches!(
            parse_and_classify("SELECT * FROM analyze"),
            Ok(StatementKind::Query(_))
        ));
    }

    #[test]
    fn custom_statements_reject_trailing_garbage() {
        for sql in [
            "SHOW STATS FOR t extra",
            "SHOW TAGS ON t LIKE 'x'",
            "SHOW SECRETS please",
            "SHOW CREATE SCHEMA s t",
            "SET WRITE_BRANCH = 'b' extra",
        ] {
            let err = parse_and_classify(sql).unwrap_err();
            assert_eq!(err.error_code(), SqeErrorCode::SyntaxError, "{sql}");
        }
    }

    #[test]
    fn show_grants_and_check_access_unquote_their_parts() {
        match parse_and_classify("SHOW GRANTS ON \"cat\".\"my ns\".t").unwrap() {
            StatementKind::ShowGrants(ShowGrantsTarget::OnResource {
                catalog,
                namespace,
                table,
            }) => {
                assert_eq!(catalog.as_deref(), Some("cat"));
                assert_eq!(namespace.as_deref(), Some("my ns"));
                assert_eq!(table.as_deref(), Some("t"));
            }
            other => panic!("{other:?}"),
        }
        match parse_and_classify("check access CREATE TABLE on cat.ns for user 'al ice'").unwrap() {
            StatementKind::CheckAccess(p) => {
                assert_eq!(p.privilege, "CREATE TABLE");
                assert_eq!(p.catalog.as_deref(), Some("cat"));
                assert_eq!(p.namespace.as_deref(), Some("ns"));
                assert_eq!(p.table, None);
                assert_eq!(p.user, "al ice");
            }
            other => panic!("{other:?}"),
        }
        let err = parse_and_classify("SHOW GRANTS TO").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
        let err = parse_and_classify("CHECK ACCESS ON t FOR USER x").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
    }

    #[test]
    fn explain_full_keeps_the_inner_text_verbatim() {
        match parse_and_classify("-- c\nexplain full SELECT  a,b FROM t WHERE s = 'x;y';").unwrap()
        {
            StatementKind::ExplainFull(inner) => {
                assert_eq!(inner, "SELECT  a,b FROM t WHERE s = 'x;y'")
            }
            other => panic!("{other:?}"),
        }
        assert!(parse_and_classify("EXPLAIN FULL").is_err());
    }

    #[test]
    fn analyze_accepts_and_ignores_trino_properties() {
        assert!(matches!(
            parse_and_classify("ANALYZE \"c\".\"s\".t WITH (columns = ARRAY['x'])"),
            Ok(StatementKind::Analyze(ref t)) if t == "\"c\".\"s\".t"
        ));
        assert!(parse_and_classify("ANALYZE").is_err());
        assert!(parse_and_classify("ANALYZE TABLE").is_err());
    }

    // -- Trino session statements (finding 708, item 1) --------------------

    #[test]
    fn prepare_from_parses_the_body_at_prepare_time() {
        let err = parse_and_classify("PREPARE p FROM SELEC 1").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
        match parse_and_classify("PREPARE p FROM SELECT * FROM t WHERE x = ?").unwrap() {
            StatementKind::Prepare { name, body } => {
                assert_eq!(name, "p");
                assert!(matches!(*body, Statement::Query(_)));
            }
            other => panic!("{other:?}"),
        }
        // PostgreSQL spelling classifies the same way.
        assert!(matches!(
            parse_and_classify("PREPARE p AS SELECT 1"),
            Ok(StatementKind::Prepare { .. })
        ));
        assert_eq!(
            parse_and_classify("PREPARE p FROM SELECT 1")
                .unwrap()
                .name(),
            "prepare"
        );
    }

    #[test]
    fn execute_and_deallocate_come_from_the_ast() {
        match parse_and_classify("EXECUTE p USING 1, 'a'").unwrap() {
            StatementKind::Execute { name, params } => {
                assert_eq!(name, "p");
                assert_eq!(params.len(), 2);
            }
            other => panic!("{other:?}"),
        }
        assert!(matches!(
            parse_and_classify("EXECUTE p"),
            Ok(StatementKind::Execute { ref name, ref params }) if name == "p" && params.is_empty()
        ));
        assert!(matches!(
            parse_and_classify("DEALLOCATE PREPARE p"),
            Ok(StatementKind::Deallocate(ref n)) if n == "p"
        ));
        assert!(matches!(
            parse_and_classify("deallocate p"),
            Ok(StatementKind::Deallocate(ref n)) if n == "p"
        ));
    }

    #[test]
    fn session_property_statements() {
        match parse_and_classify("SET SESSION iceberg.compression_codec = 'ZSTD'").unwrap() {
            StatementKind::SetSession { name, value } => {
                assert_eq!(name, "iceberg.compression_codec");
                assert_eq!(value, "ZSTD");
            }
            other => panic!("{other:?}"),
        }
        match parse_and_classify("set session query_max_memory = 1").unwrap() {
            StatementKind::SetSession { name, value } => {
                assert_eq!(name, "query_max_memory");
                assert_eq!(value, "1");
            }
            other => panic!("{other:?}"),
        }
        let err = parse_and_classify("SET SESSION x").unwrap_err();
        assert_eq!(err.error_code(), SqeErrorCode::SyntaxError);
        assert!(matches!(
            parse_and_classify("RESET SESSION iceberg.compression_codec"),
            Ok(StatementKind::ResetSession(ref n)) if n == "iceberg.compression_codec"
        ));
        assert!(matches!(
            parse_and_classify("SHOW SESSION"),
            Ok(StatementKind::ShowSession { like: None })
        ));
        assert!(matches!(
            parse_and_classify("SHOW SESSION LIKE 'iceberg%'"),
            Ok(StatementKind::ShowSession { like: Some(ref p) }) if p == "iceberg%"
        ));
        assert!(matches!(
            parse_and_classify("SET CATALOG iceberg"),
            Ok(StatementKind::SetCatalog(ref c)) if c == "iceberg"
        ));
        // Plain SET stays a utility statement for DataFusion.
        assert!(matches!(
            parse_and_classify("SET x = 1"),
            Ok(StatementKind::Utility(_))
        ));
        // SET WRITE_BRANCH is still its own kind.
        assert!(matches!(
            parse_and_classify("SET WRITE_BRANCH = \"dev\""),
            Ok(StatementKind::SetWriteBranch(Some(ref b))) if b == "dev"
        ));
    }

    #[test]
    fn describe_output_and_input() {
        assert!(matches!(
            parse_and_classify("DESCRIBE OUTPUT p"),
            Ok(StatementKind::DescribeOutput(ref n)) if n == "p"
        ));
        assert!(matches!(
            parse_and_classify("desc input p"),
            Ok(StatementKind::DescribeInput(ref n)) if n == "p"
        ));
        // A plain DESCRIBE <table> still reaches sqlparser.
        assert!(matches!(
            parse_and_classify("DESCRIBE t"),
            Ok(StatementKind::Utility(_))
        ));
    }

    #[test]
    fn update_type_of_kinds() {
        use crate::metadata::UpdateType;
        assert_eq!(
            parse_and_classify("CREATE VIEW v AS SELECT 1")
                .unwrap()
                .update_type(),
            Some(UpdateType::CreateView)
        );
        assert_eq!(
            parse_and_classify("ALTER TABLE t ADD PARTITION FIELD bucket(16, id)")
                .unwrap()
                .update_type(),
            Some(UpdateType::AlterTable)
        );
        assert_eq!(
            parse_and_classify("SET SESSION a = 1")
                .unwrap()
                .update_type(),
            Some(UpdateType::SetSession)
        );
        assert_eq!(
            parse_and_classify("SHOW TAGS ON t").unwrap().update_type(),
            None
        );
        assert_eq!(parse_and_classify("SELECT 1").unwrap().update_type(), None);
    }

    /// The LIKE pattern used to be dropped, so dbt's existence check
    /// `SHOW SCHEMAS FROM c LIKE 'x'` matched every schema.
    #[test]
    fn show_filters_keep_the_like_pattern() {
        let kind = |sql: &str| parse_and_classify(sql).unwrap();
        match kind("SHOW SCHEMAS FROM ws_cbs_energy LIKE 'cbs%'") {
            StatementKind::ShowSchemas(f) => assert_eq!(f, "FROM ws_cbs_energy LIKE 'cbs%'"),
            other => panic!("{other:?}"),
        }
        match kind("SHOW TABLES FROM ws.cbs_silver LIKE 'o''x%'") {
            StatementKind::ShowTables(f) => assert_eq!(f, "FROM ws.cbs_silver LIKE 'o''x%'"),
            other => panic!("{other:?}"),
        }
        match kind("SHOW SCHEMAS FROM ws_cbs_energy") {
            StatementKind::ShowSchemas(f) => assert_eq!(f, "FROM ws_cbs_energy"),
            other => panic!("{other:?}"),
        }
    }

    /// #811: a write hiding inside a query or EXPLAIN is refused at
    /// classification, so no kind-keyed check takes it for a read.
    #[test]
    fn queries_hiding_a_write_are_refused() {
        for (sql, shape) in [
            ("SELECT 1 INTO t", "select into"),
            ("SELECT * INTO datafusion.public.t FROM ns.src", "select into"),
            ("SELECT a FROM (SELECT 1 AS a) s UNION ALL SELECT 2 INTO t", "select into"),
            ("WITH x AS (SELECT 1 AS a) INSERT INTO t SELECT * FROM x", "insert"),
            ("WITH x AS (SELECT 1 AS a) DELETE FROM t", "delete"),
            ("WITH x AS (SELECT 1 AS a) UPDATE t SET a = 1", "update"),
            ("EXPLAIN SELECT 1 INTO t", "select into"),
            ("EXPLAIN ANALYZE WITH x AS (SELECT 1 AS a) INSERT INTO t SELECT * FROM x", "insert"),
        ] {
            let err = parse_and_classify(sql).expect_err(sql);
            assert_eq!(err.error_code(), SqeErrorCode::NotSupported, "{sql}");
            assert!(err.to_string().contains(&format!("{shape} statement")), "{sql}: {err}");
        }
        for sql in [
            "SELECT 1",
            "WITH x AS (SELECT 1 AS a) SELECT * FROM x",
            "SELECT * FROM t WHERE a IN (SELECT a FROM u)",
            "EXPLAIN SELECT 1",
            "EXPLAIN ANALYZE SELECT 1",
        ] {
            parse_and_classify(sql).expect(sql);
        }
        // A data statement is not a hidden write.
        assert!(matches!(
            parse_and_classify("INSERT INTO t SELECT * FROM u").unwrap(),
            StatementKind::Insert(_)
        ));
    }

    /// Every EXPLAIN form classifies its inner statement and explains only a
    /// query (#711, #811).
    #[test]
    fn explain_refuses_anything_but_a_query() {
        for sql in [
            "EXPLAIN SELECT 1",
            "EXPLAIN ANALYZE WITH t AS (SELECT 1 AS n) SELECT n FROM t",
            "EXPLAIN FULL SELECT 1",
            "EXPLAIN FULL WITH t AS (SELECT 1 AS n) SELECT n FROM t",
        ] {
            parse_and_classify(sql).expect(sql);
        }
        for (sql, inner) in [
            ("EXPLAIN INSERT INTO lake.sales.orders SELECT 1, 2.0, 'x'", "insert"),
            ("EXPLAIN ANALYZE DELETE FROM lake.sales.orders WHERE id = 1", "delete"),
            ("EXPLAIN DROP TABLE lake.sales.orders", "drop"),
            ("EXPLAIN SHOW TABLES", "showtables"),
            ("EXPLAIN FULL UPDATE t SET a = 1", "update"),
            (
                "EXPLAIN FULL CREATE EXTERNAL TABLE t (a INT) STORED AS PARQUET LOCATION 's3://b/p'",
                "createexternaltable",
            ),
            ("EXPLAIN FULL SHOW TAGS ON ns.t", "showtags"),
            ("EXPLAIN FULL EXPLAIN FULL SELECT 1", "explain_full"),
        ] {
            let err = parse_and_classify(sql).expect_err(sql);
            assert_eq!(err.error_code(), SqeErrorCode::NotSupported, "{sql}");
            assert_eq!(
                err.to_string(),
                format!(
                    "EXPLAIN only accepts a query; {inner} statements are not explained (run them directly)"
                ),
                "{sql}"
            );
        }
    }

    #[test]
    fn write_and_read_predicates_agree() {
        for (sql, data_write, rows_affected, read_only) in [
            ("SELECT 1", false, false, true),
            ("SHOW TABLES", false, false, true),
            ("INSERT INTO t VALUES (1)", true, true, false),
            ("CREATE TABLE t AS SELECT 1 AS a", true, true, false),
            ("UPDATE t SET a = 1", true, true, false),
            ("DELETE FROM t", true, true, false),
            ("MERGE INTO t USING u ON t.a = u.a WHEN MATCHED THEN DELETE", true, true, false),
            ("TRUNCATE TABLE t", true, false, false),
            ("CREATE TABLE t (a INT)", false, false, false),
            ("EXPLAIN SELECT 1", false, false, false),
        ] {
            let k = parse_and_classify(sql).expect(sql);
            assert_eq!(k.is_data_write(), data_write, "{sql}");
            assert_eq!(k.reports_rows_affected(), rows_affected, "{sql}");
            assert_eq!(k.is_read_only(), read_only, "{sql}");
        }
    }
}
