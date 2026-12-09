//! Iceberg maintenance procedure call AST.
//!
//! SQE exposes `CALL system.<proc>(table => 'ns.t', ...)` as a SQL surface for
//! the vendored iceberg-rust transaction actions (rewrite files, expire
//! snapshots, remove orphan files, rewrite manifests). The parser produces
//! a [`ProcedureCall`] that the coordinator dispatches to a handler; handlers
//! in turn wrap the vendored action, commit the transaction, and return a
//! `RecordBatch` summary.
//!
//! ## Supported procedures
//!
//! - `system.rewrite_data_files(table => 'ns.t'[, target_file_size_bytes => N,
//!   min_input_files => N, max_concurrent_file_group_rewrites => N,
//!   strategy => 'binpack'|'sort', sort_order => '...', delete_file_threshold => N,
//!   delete_ratio_threshold => R,
//!   distributed => 'auto'|'local'|'require', rewrite_all => true])`
//! - `system.expire_snapshots(table => 'ns.t'[, older_than => TIMESTAMP,
//!   retain_last => N])`
//! - `system.remove_orphan_files(table => 'ns.t'[, older_than => TIMESTAMP,
//!   dry_run => true])`
//! - `system.rewrite_manifests(table => 'ns.t')`
//! - `system.table_health(table => 'ns.t')` -- read-only compaction-debt
//!   report (small/delete-heavy file counts, eligible rewrite groups,
//!   estimated rewrite bytes). Never mutates the table and never requires
//!   write privilege (Phase 4a advisory compaction, task 3).
//! - `system.reproject_column_tags(table => 'ns.t' | namespace => 'ns' |
//!   catalog => 'cat')` -- admin-only. Project existing Iceberg
//!   `sqe.column-tags` into Ranger for tables tagged before the projector
//!   existed. Also accepted as `CALL sqe.system.reproject_column_tags(...)`.
//!
//! Options use Iceberg's named-argument syntax (`name => value`). Unknown
//! options produce a parse error so typos fail fast instead of being silently
//! accepted.
//!
//! Table references accept 1-part (`t`), 2-part (`ns.t`), or 3-part
//! (`cat.ns.t`) identifiers. The catalog prefix is ignored; the handler
//! resolves namespace + name against the session's bound catalog.

use chrono::{DateTime, Utc};
use sqlparser::ast::{
    DataType, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, ObjectName, Statement, Value,
    ValueWithSpan,
};

use sqe_core::{SqeError, SqeErrorCode};

/// A parsed `CALL system.<proc>(...)` invocation. `PartialEq` only:
/// `delete_ratio_threshold` is an `f64`.
#[derive(Debug, Clone, PartialEq)]
pub enum ProcedureCall {
    /// Compact small data files via vendored `RewriteFilesAction`.
    RewriteDataFiles {
        table: TableRef,
        /// Target size for rewritten data files. Default is 512 MiB.
        target_file_size_bytes: Option<u64>,
        /// Minimum number of input files before a group is eligible.
        /// Default is 5.
        min_input_files: Option<usize>,
        /// Maximum concurrent rewrite groups. Default is 4.
        max_concurrent_file_group_rewrites: Option<usize>,
        /// Rewrite strategy: `binpack` (default) or `sort`. Validated in the
        /// handler where the table schema is available.
        strategy: Option<String>,
        /// Sort specification when `strategy => 'sort'`. Either a comma-
        /// separated column list (`'col ASC, col2 DESC'`) or a z-order
        /// clustering spec (`'zorder(a, b)'`). Parsed and validated against the
        /// table schema in the handler.
        sort_order: Option<String>,
        /// Rewrite any data file with at least this many delete files applying
        /// to it, even when the file is already at or above the target size
        /// (bin-pack would otherwise leave it alone). Counts every delete file
        /// the scan planner attaches to the data file, including equality
        /// deletes, so a low threshold on an equality-heavy table rewrites
        /// broadly. Off (`None`) by default. No-op under `strategy => 'sort'`,
        /// which already rewrites the whole partition.
        delete_file_threshold: Option<usize>,
        /// Also rewrite any data file whose deleted rows are at least this share
        /// of its rows, `0 < r <= 1`. The trigger for V3 tables, where a data
        /// file carries at most one deletion vector and so never reaches a
        /// delete-file count above 1. Counts position deletes scoped to the one
        /// file (every deletion vector, and V2 position delete files written for
        /// a single data file); equality deletes do not count. Off (`None`) by
        /// default. No-op under `strategy => 'sort'`, like the count.
        delete_ratio_threshold: Option<f64>,
        /// Per-call override of `[maintenance.distribution] mode` (Phase 4c
        /// Task 5): `'auto'`, `'local'`, or `'require'` (case-insensitive).
        /// `None` (default) means "use the configured `distribution.mode`".
        /// Kept as a raw string here -- validated against `DistributionMode`
        /// in the coordinator handler, which already owns that type, rather
        /// than giving this parser crate a dependency on `sqe-core::config`.
        distributed: Option<String>,
        /// Force a rewrite of every data file, including files already at or
        /// above the target size and partitions below `min_input_files`. Applies
        /// all deletes and re-encodes at the target size. Off (`false`) by
        /// default. Subsumed by `strategy => 'sort'`, which already rewrites the
        /// whole partition.
        rewrite_all: Option<bool>,
    },
    /// Drop old snapshots via vendored `RemoveSnapshotAction`.
    ExpireSnapshots {
        table: TableRef,
        /// Expire snapshots older than this timestamp.
        older_than: Option<DateTime<Utc>>,
        /// Keep at least this many snapshots regardless of age.
        retain_last: Option<usize>,
    },
    /// Delete files under the table prefix not referenced by any live snapshot.
    RemoveOrphanFiles {
        table: TableRef,
        /// Only consider files older than this timestamp.
        /// Default is 3 days before now, to avoid races with in-flight writes.
        older_than: Option<DateTime<Utc>>,
        /// When true, list the orphan files and delete none. Default false.
        dry_run: bool,
    },
    /// Consolidate small manifest files via vendored `RewriteManifestsAction`.
    RewriteManifests { table: TableRef },
    /// Suggest columns for `write.parquet.bloom-filter-columns` based on
    /// recent query history (Phase F task 7.10).
    SuggestBloomFilterColumns {
        table: TableRef,
        /// Optional history window (default 1000). Caps the number of
        /// finished-query records examined.
        history_limit: Option<usize>,
    },
    /// Sweep a namespace's warehouse prefix for S3 directories that are not
    /// registered as tables in the catalog. Default `dry_run = true` reports
    /// what would be deleted; `dry_run => false` actually deletes via the
    /// table-namespace's FileIO. Targets one namespace at a time; the catalog
    /// component is resolved against the session's bound catalog.
    PurgeOrphanLocations {
        namespace: NamespaceRef,
        /// When true (default), only enumerate and report. When false,
        /// delete the orphan prefixes.
        dry_run: bool,
    },
    /// Register an existing Iceberg table (data files + metadata already on
    /// the object store) into the session's catalog by recording a pointer
    /// to its current `metadata.json`. No data movement. Mirrors Spark's
    /// `CALL <catalog>.system.register_table(...)`.
    RegisterTable {
        table: TableRef,
        /// Absolute URI of the table's current `metadata.json`. The catalog
        /// backend reads it to validate schema + partition spec + current
        /// snapshot before committing the registration.
        metadata_location: String,
    },
    /// Drop a table from the catalog. Default `purge => false` removes the
    /// catalog entry only; data and metadata files on the object store are
    /// preserved (the table can be re-registered with [`RegisterTable`]).
    /// `purge => true` additionally deletes the table's location prefix with
    /// the caller's FileIO after the catalog drop (see
    /// `MaintenanceHandler::drop_table` for the refusal rules).
    DropTable {
        table: TableRef,
        /// When true, delete data + metadata files in addition to the catalog
        /// entry. Default false (catalog-only drop, safe for migration and
        /// recovery workflows).
        purge: bool,
    },
    /// Move a table's current snapshot pointer to a previous snapshot id.
    /// Subsequent reads without an explicit `FOR VERSION AS OF` see the
    /// chosen snapshot. Used for pinning to a known-good state for
    /// reproducible testing. Does NOT append a new snapshot — the history
    /// is rewritten to mark `snapshot_id` as current.
    SetCurrentSnapshot {
        table: TableRef,
        /// Target snapshot id. Must exist in the table's snapshot log.
        snapshot_id: i64,
    },
    /// Roll a table back to a previous snapshot by appending a new snapshot
    /// whose state matches the target. Preserves the snapshot log (audit
    /// trail) unlike [`SetCurrentSnapshot`].
    RollbackToSnapshot {
        table: TableRef,
        /// Target snapshot id. Must exist in the table's snapshot log.
        snapshot_id: i64,
    },
    /// Read-only compaction-debt report (Phase 4a advisory compaction, task
    /// 3). Reports small-file / delete-heavy-file counts and estimated
    /// rewrite volume without mutating the table or requiring write
    /// privilege. The later advisory scheduler reuses the same analysis to
    /// emit per-table metrics.
    TableHealth { table: TableRef },
    /// Self-scoped catalog cache refresh (`CALL system.refresh_catalog_cache()`).
    /// Drops the caller's own cached `SessionContext`, so the caller's next query
    /// re-enumerates catalogs and picks up a catalog created out-of-band (e.g. by
    /// the platform) without waiting out the TTL. Scoped to the caller only: it
    /// touches no process-global cache, needs no write privilege, and has no
    /// cross-tenant effect. The global, admin-gated equivalent (which also drops
    /// the shared REST-catalog cache for the rebind case) is
    /// `POST /api/v1/catalogs/refresh`.
    ///
    /// Optional narrowing (issue #666): `table => 'cat.db.t'` or `schema =>
    /// 'cat.db'` additionally drops that table's, or that database's, cached
    /// Hive manifests. Those entries are process-shared but hold no per-user
    /// data, and the cost of dropping them is bounded by the scope named, the
    /// same as the invalidation every DDL on the table already performs.
    RefreshCatalogCache {
        table: Option<TableRef>,
        schema: Option<NamespaceRef>,
    },
    /// Project existing Iceberg `sqe.column-tags` into Ranger's tag store
    /// for tables tagged before the projector existed (issue #421).
    /// Admin-only. Does not write Iceberg; a failed SET TAG projection is
    /// still repaired by re-running SET TAG.
    ReprojectColumnTags { scope: ReprojectScope },
}

/// Target of [`ProcedureCall::ReprojectColumnTags`]. Exactly one of table,
/// namespace, or catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReprojectScope {
    Table(TableRef),
    Namespace(NamespaceRef),
    Catalog(String),
}

impl ReprojectScope {
    /// Display label for audit logs and result rows that name the request.
    pub fn as_string(&self) -> String {
        match self {
            ReprojectScope::Table(t) => t.as_string(),
            ReprojectScope::Namespace(ns) => ns.as_string(),
            ReprojectScope::Catalog(c) => c.clone(),
        }
    }
}

impl ProcedureCall {
    /// Lowercase identifier for metrics and audit logging.
    pub fn name(&self) -> &'static str {
        match self {
            ProcedureCall::RewriteDataFiles { .. } => "rewrite_data_files",
            ProcedureCall::ExpireSnapshots { .. } => "expire_snapshots",
            ProcedureCall::RemoveOrphanFiles { .. } => "remove_orphan_files",
            ProcedureCall::RewriteManifests { .. } => "rewrite_manifests",
            ProcedureCall::SuggestBloomFilterColumns { .. } => "suggest_bloom_filter_columns",
            ProcedureCall::PurgeOrphanLocations { .. } => "purge_orphan_locations",
            ProcedureCall::RegisterTable { .. } => "register_table",
            ProcedureCall::DropTable { .. } => "drop_table",
            ProcedureCall::SetCurrentSnapshot { .. } => "set_current_snapshot",
            ProcedureCall::RollbackToSnapshot { .. } => "rollback_to_snapshot",
            ProcedureCall::TableHealth { .. } => "table_health",
            ProcedureCall::RefreshCatalogCache { .. } => "refresh_catalog_cache",
            ProcedureCall::ReprojectColumnTags { .. } => "reproject_column_tags",
        }
    }

    /// The target table for table-targeted procedures. Returns `None` for
    /// namespace-targeted procedures like `PurgeOrphanLocations`.
    pub fn table(&self) -> Option<&TableRef> {
        match self {
            ProcedureCall::RewriteDataFiles { table, .. }
            | ProcedureCall::ExpireSnapshots { table, .. }
            | ProcedureCall::RemoveOrphanFiles { table, .. }
            | ProcedureCall::RewriteManifests { table }
            | ProcedureCall::SuggestBloomFilterColumns { table, .. }
            | ProcedureCall::RegisterTable { table, .. }
            | ProcedureCall::DropTable { table, .. }
            | ProcedureCall::SetCurrentSnapshot { table, .. }
            | ProcedureCall::RollbackToSnapshot { table, .. }
            | ProcedureCall::TableHealth { table } => Some(table),
            ProcedureCall::ReprojectColumnTags {
                scope: ReprojectScope::Table(table),
            } => Some(table),
            ProcedureCall::PurgeOrphanLocations { .. }
            | ProcedureCall::RefreshCatalogCache { .. }
            | ProcedureCall::ReprojectColumnTags { .. } => None,
        }
    }

    /// Display label for audit logs. Returns the table identifier for
    /// table-targeted procedures, the namespace identifier for
    /// namespace-targeted ones.
    pub fn target_label(&self) -> String {
        match self {
            ProcedureCall::PurgeOrphanLocations { namespace, .. } => namespace.as_string(),
            ProcedureCall::ReprojectColumnTags { scope } => scope.as_string(),
            _ => self.table().map(|t| t.as_string()).unwrap_or_default(),
        }
    }
}

/// A parsed namespace reference: `ns`, `cat.ns`, or `cat.a.b` for a nested
/// namespace (`a.b`). Mirrors [`TableRef`] but with no `name` segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceRef {
    pub catalog: Option<String>,
    /// Namespace levels joined with `.`; see [`Self::namespace_parts`].
    pub namespace: String,
}

impl NamespaceRef {
    pub fn parse(s: &str) -> sqe_core::Result<Self> {
        let parts = dotted_parts(s, "namespace")?;
        match parts.as_slice() {
            [ns] => Ok(Self {
                catalog: None,
                namespace: (*ns).to_string(),
            }),
            [cat, ns @ ..] => Ok(Self {
                catalog: Some((*cat).to_string()),
                namespace: ns.join("."),
            }),
            [] => unreachable!("split yields at least one part"),
        }
    }

    /// The namespace levels, for `NamespaceIdent::from_vec`.
    pub fn namespace_parts(&self) -> Vec<String> {
        self.namespace.split('.').map(str::to_string).collect()
    }

    pub fn as_string(&self) -> String {
        match &self.catalog {
            Some(c) => format!("{c}.{}", self.namespace),
            None => self.namespace.clone(),
        }
    }
}

/// A parsed table reference: `t`, `ns.t`, `cat.ns.t`, or `cat.a.b.t` for a
/// table in a nested namespace (`a.b`). A nested namespace needs the catalog
/// prefix: `a.b.t` is catalog `a`.
///
/// Namespace defaults to `default` for single-part references, mirroring the
/// engine's CREATE TABLE behaviour.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableRef {
    pub catalog: Option<String>,
    /// Namespace levels joined with `.`; see [`Self::namespace_parts`].
    pub namespace: String,
    pub name: String,
}

/// Split a dotted CALL argument, refusing empty segments (`a..t`).
fn dotted_parts<'a>(s: &'a str, what: &str) -> sqe_core::Result<Vec<&'a str>> {
    let parts: Vec<&str> = s.split('.').map(|p| p.trim()).collect();
    if parts.iter().any(|p| p.is_empty()) {
        return Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("Invalid {what} reference in CALL: '{s}' (empty name segment)"),
        ));
    }
    Ok(parts)
}

impl TableRef {
    /// The namespace levels, for `NamespaceIdent::from_vec`.
    pub fn namespace_parts(&self) -> Vec<String> {
        self.namespace.split('.').map(str::to_string).collect()
    }

    /// Construct from a dotted string; see the type docs for the forms.
    pub fn parse(s: &str) -> sqe_core::Result<Self> {
        let parts = dotted_parts(s, "table")?;
        match parts.as_slice() {
            [name] => Ok(Self {
                catalog: None,
                namespace: "default".to_string(),
                name: (*name).to_string(),
            }),
            [ns, name] => Ok(Self {
                catalog: None,
                namespace: (*ns).to_string(),
                name: (*name).to_string(),
            }),
            [cat, ns @ .., name] => Ok(Self {
                catalog: Some((*cat).to_string()),
                namespace: ns.join("."),
                name: (*name).to_string(),
            }),
            [] => unreachable!("split yields at least one part"),
        }
    }

    /// Render as `ns.table` or `cat.ns.table`.
    pub fn as_string(&self) -> String {
        match &self.catalog {
            Some(c) => format!("{c}.{}.{}", self.namespace, self.name),
            None => format!("{}.{}", self.namespace, self.name),
        }
    }
}

/// Try to interpret a sqlparser [`Statement::Call`] as an Iceberg maintenance
/// procedure. Returns `Ok(Some(_))` on a match, `Ok(None)` if the statement is
/// not a `system.<known>` call (handler should treat it as unsupported), and
/// `Err(_)` for malformed arguments to a known procedure.
pub fn try_parse_call(stmt: &Statement) -> sqe_core::Result<Option<ProcedureCall>> {
    let func = match stmt {
        Statement::Call(func) => func,
        _ => return Ok(None),
    };

    let Some((schema, proc)) = split_system_name(&func.name) else {
        return Ok(None);
    };

    if !schema.eq_ignore_ascii_case("system") {
        return Ok(None);
    }

    let proc_lower = proc.to_ascii_lowercase();
    let args = extract_args(&proc_lower, &func.args)?;

    match proc_lower.as_str() {
        "rewrite_data_files" => parse_rewrite_data_files(args).map(Some),
        "expire_snapshots" => parse_expire_snapshots(args).map(Some),
        "remove_orphan_files" => parse_remove_orphan_files(args).map(Some),
        "rewrite_manifests" => parse_rewrite_manifests(args).map(Some),
        "suggest_bloom_filter_columns" => parse_suggest_bloom_filter_columns(args).map(Some),
        "purge_orphan_locations" => parse_purge_orphan_locations(args).map(Some),
        "register_table" => parse_register_table(args).map(Some),
        "drop_table" => parse_drop_table(args).map(Some),
        "set_current_snapshot" => parse_set_current_snapshot(args).map(Some),
        "rollback_to_snapshot" => parse_rollback_to_snapshot(args).map(Some),
        "table_health" => parse_table_health(args).map(Some),
        "refresh_catalog_cache" => parse_refresh_catalog_cache(args).map(Some),
        "reproject_column_tags" => parse_reproject_column_tags(args).map(Some),
        _ => Ok(None),
    }
}

/// Parse `CALL system.refresh_catalog_cache()`, optionally narrowed with
/// `table => 'cat.db.t'` or `schema => 'cat.db'`. Both may be given; any
/// other argument is rejected by name so a typo does not silently become a
/// session-only refresh.
fn parse_refresh_catalog_cache(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_option(&mut args, "table", |e| {
        expect_string(e, "table").and_then(|s| TableRef::parse(&s))
    })?;
    let schema = take_option(&mut args, "schema", |e| {
        expect_string(e, "schema").and_then(|s| NamespaceRef::parse(&s))
    })?;
    expect_no_remaining(&args, "refresh_catalog_cache")?;
    Ok(ProcedureCall::RefreshCatalogCache { table, schema })
}

/// Parse `CALL system.register_table(table => 'ns.t', metadata_location => 's3://...')`.
fn parse_register_table(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_table(&mut args)?;
    let metadata_location = take_option(&mut args, "metadata_location", |e| {
        expect_string(e, "metadata_location")
    })?
    .ok_or_else(|| {
        SqeError::with_code(SqeErrorCode::ExecutionFailed,
            "CALL system.register_table requires `metadata_location => 's3://...'`",
        )
    })?;
    expect_no_remaining(&args, "register_table")?;
    Ok(ProcedureCall::RegisterTable {
        table,
        metadata_location,
    })
}

/// Parse `CALL system.drop_table(table => 'ns.t'[, purge => true|false])`.
///
/// `purge` defaults to `false` so the safe operation (catalog-only drop,
/// data files preserved) is the default. A typo cannot cause data loss.
fn parse_drop_table(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_table(&mut args)?;
    let purge = take_option(&mut args, "purge", |e| expect_bool(e, "purge"))?.unwrap_or(false);
    expect_no_remaining(&args, "drop_table")?;
    Ok(ProcedureCall::DropTable { table, purge })
}

/// Parse `CALL system.set_current_snapshot(table => 'ns.t', snapshot_id => 1234567890)`.
fn parse_set_current_snapshot(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_table(&mut args)?;
    let snapshot_id = take_option(&mut args, "snapshot_id", |e| expect_i64(e, "snapshot_id"))?
        .ok_or_else(|| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed,
                "CALL system.set_current_snapshot requires `snapshot_id => <id>`",
            )
        })?;
    expect_no_remaining(&args, "set_current_snapshot")?;
    Ok(ProcedureCall::SetCurrentSnapshot { table, snapshot_id })
}

/// Parse `CALL system.rollback_to_snapshot(table => 'ns.t', snapshot_id => 1234567890)`.
fn parse_rollback_to_snapshot(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_table(&mut args)?;
    let snapshot_id = take_option(&mut args, "snapshot_id", |e| expect_i64(e, "snapshot_id"))?
        .ok_or_else(|| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed,
                "CALL system.rollback_to_snapshot requires `snapshot_id => <id>`",
            )
        })?;
    expect_no_remaining(&args, "rollback_to_snapshot")?;
    Ok(ProcedureCall::RollbackToSnapshot { table, snapshot_id })
}

/// Parse a signed integer literal. Iceberg snapshot ids are i64; sqlparser
/// emits them through `Value::Number`. Negative literals show up as
/// `UnaryOp(Minus, Number)` because sqlparser does not fold unary minus
/// into the number itself.
fn expect_i64(expr: &Expr, field: &str) -> sqe_core::Result<i64> {
    use sqlparser::ast::UnaryOperator;
    match expr {
        Expr::Value(ValueWithSpan {
            value: Value::Number(n, _),
            ..
        }) => n
            .parse::<i64>()
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Invalid integer for '{field}': {n} ({e})"))),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => {
            let inner_val = expect_i64(inner, field)?;
            inner_val
                .checked_neg()
                .ok_or_else(|| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Value for '{field}' overflows i64")))
        }
        other => Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "Expected integer for '{field}', got: {other}"
        ))),
    }
}

/// Parse `CALL system.purge_orphan_locations(namespace => 'ns'[, dry_run => true|false])`.
///
/// `dry_run` defaults to `true` so a typo like `CALL system.purge_orphan_locations(namespace => 'ns')`
/// is a safe report-only operation. Operators must explicitly pass `dry_run => false`
/// to actually delete.
fn parse_purge_orphan_locations(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let namespace = take_namespace(&mut args)?;
    let dry_run = take_option(&mut args, "dry_run", |e| expect_bool(e, "dry_run"))?.unwrap_or(true);
    expect_no_remaining(&args, "purge_orphan_locations")?;
    Ok(ProcedureCall::PurgeOrphanLocations { namespace, dry_run })
}

fn take_namespace(args: &mut Vec<(String, Expr)>) -> sqe_core::Result<NamespaceRef> {
    let pos = args
        .iter()
        .position(|(k, _)| k.eq_ignore_ascii_case("namespace"))
        .ok_or_else(|| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed,
                "CALL system.purge_orphan_locations requires a `namespace => 'ns'` argument",
            )
        })?;
    let (_, expr) = args.remove(pos);
    let s = expect_string(&expr, "namespace")?;
    NamespaceRef::parse(&s)
}

fn expect_bool(expr: &Expr, field: &str) -> sqe_core::Result<bool> {
    match expr {
        Expr::Value(ValueWithSpan {
            value: Value::Boolean(b),
            ..
        }) => Ok(*b),
        other => Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "Expected boolean literal for '{field}', got: {other}"
        ))),
    }
}

/// Split `system.rewrite_data_files` or similar into (schema, proc).
fn split_system_name(name: &ObjectName) -> Option<(String, String)> {
    let parts: Vec<String> = name
        .0
        .iter()
        .filter_map(|p| p.as_ident())
        .map(|i| i.value.clone())
        .collect();
    match parts.as_slice() {
        [a, b] => Some((a.clone(), b.clone())),
        // Spark-style `CALL <catalog>.system.<proc>(...)`. The catalog prefix
        // is display-only; handlers resolve against the session catalog.
        [_, schema, proc] if schema.eq_ignore_ascii_case("system") => {
            Some((schema.clone(), proc.clone()))
        }
        _ => None,
    }
}

/// Resolve a `CALL system.<proc>(...)` argument list into the `name => value`
/// pairs the per-procedure parsers consume.
///
/// Trino accepts both named (`table => 'ns.t'`) and positional
/// (`'ns', 't', <id>`) procedure arguments, but a single CALL must be one or
/// the other: Trino rejects any mix with "Named and positional arguments
/// cannot be mixed", and we match that. Named args pass through. Positional
/// args are mapped to names via `positional_spec` for the procedures whose
/// Trino signature we have verified; folding Trino's leading `(schema, table)`
/// pair into SQE's single `table => 'schema.table'` ref. Procedures without a
/// verified positional signature stay named-only.
fn extract_args(proc: &str, args: &FunctionArguments) -> sqe_core::Result<Vec<(String, Expr)>> {
    let list = match args {
        FunctionArguments::List(list) => list,
        FunctionArguments::None => return Ok(Vec::new()),
        FunctionArguments::Subquery(_) => {
            return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed,
                "CALL system.* does not accept subquery arguments".to_string(),
            ));
        }
    };

    let mut named = Vec::with_capacity(list.args.len());
    let mut positional = Vec::with_capacity(list.args.len());
    for arg in &list.args {
        match arg {
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Expr(expr),
                ..
            } => named.push((name.value.clone(), expr.clone())),
            FunctionArg::ExprNamed {
                name: Expr::Identifier(ident),
                arg: FunctionArgExpr::Expr(expr),
                ..
            } => named.push((ident.value.clone(), expr.clone())),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => positional.push(expr.clone()),
            _ => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Unsupported argument shape for CALL system.*: {arg}"
                )));
            }
        }
    }

    if !named.is_empty() && !positional.is_empty() {
        return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed,
            "Named and positional arguments cannot be mixed".to_string(),
        ));
    }

    if positional.is_empty() {
        return Ok(named);
    }
    positional_to_named(proc, positional)
}

/// One positional parameter slot in a procedure's Trino signature, expressed in
/// terms of how SQE consumes it.
enum PosSlot {
    /// Trino's leading `(schema_name, table_name)` pair, folded into SQE's
    /// single `table => 'schema.table'` reference.
    SchemaThenTable,
    /// A single positional argument bound to the named key SQE expects.
    Named(&'static str),
}

/// Trino positional signatures for the procedures we have verified against the
/// Trino 465 connector source. Procedures absent here stay named-only: shipping
/// an unverified positional order would silently bind arguments to the wrong
/// parameter, which is worse than requiring named args.
fn positional_spec(proc: &str) -> Option<&'static [PosSlot]> {
    match proc {
        // io.trino.plugin.iceberg.procedure.RollbackToSnapshotProcedure:
        // (SCHEMA, TABLE, SNAPSHOT_ID).
        "rollback_to_snapshot" => Some(&[PosSlot::SchemaThenTable, PosSlot::Named("snapshot_id")]),
        _ => None,
    }
}

/// Map positional arguments onto their procedure's named parameters.
fn positional_to_named(proc: &str, exprs: Vec<Expr>) -> sqe_core::Result<Vec<(String, Expr)>> {
    let spec = positional_spec(proc).ok_or_else(|| {
        SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "CALL system.{proc} does not support positional arguments; use named arguments like `table => 'ns.t'`"
        ))
    })?;

    let mut it = exprs.into_iter();
    let mut out = Vec::new();
    for slot in spec {
        match slot {
            PosSlot::SchemaThenTable => {
                let schema = next_positional(&mut it, proc)?;
                let table = next_positional(&mut it, proc)?;
                let schema = expect_non_null_string(&schema, "schema")?;
                let table = expect_non_null_string(&table, "table")?;
                out.push((
                    "table".to_string(),
                    string_expr(format!("{schema}.{table}")),
                ));
            }
            PosSlot::Named(key) => {
                let expr = next_positional(&mut it, proc)?;
                reject_null(&expr, key)?;
                out.push(((*key).to_string(), expr));
            }
        }
    }
    if it.next().is_some() {
        return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "Too many positional arguments for CALL system.{proc}"
        )));
    }
    Ok(out)
}

fn next_positional(it: &mut std::vec::IntoIter<Expr>, proc: &str) -> sqe_core::Result<Expr> {
    it.next().ok_or_else(|| {
        SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "Too few positional arguments for CALL system.{proc}"
        ))
    })
}

fn is_null(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Value(ValueWithSpan {
            value: Value::Null,
            ..
        })
    )
}

/// Reject a NULL positional argument with Trino's `<field> cannot be null`
/// phrasing (asserted by testRollbackToSnapshotWithNullArgument).
fn reject_null(expr: &Expr, field: &str) -> sqe_core::Result<()> {
    if is_null(expr) {
        return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("{field} cannot be null")));
    }
    Ok(())
}

fn expect_non_null_string(expr: &Expr, field: &str) -> sqe_core::Result<String> {
    reject_null(expr, field)?;
    expect_string(expr, field)
}

fn string_expr(s: String) -> Expr {
    Expr::Value(Value::SingleQuotedString(s).with_empty_span())
}

fn take_table(args: &mut Vec<(String, Expr)>) -> sqe_core::Result<TableRef> {
    let pos = args
        .iter()
        .position(|(k, _)| k.eq_ignore_ascii_case("table"))
        .ok_or_else(|| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed, "CALL system.* requires a `table => 'ns.t'` argument".to_string())
        })?;
    let (_, expr) = args.remove(pos);
    let s = expect_string(&expr, "table")?;
    TableRef::parse(&s)
}

fn take_option<T, F>(
    args: &mut Vec<(String, Expr)>,
    key: &str,
    parse: F,
) -> sqe_core::Result<Option<T>>
where
    F: FnOnce(&Expr) -> sqe_core::Result<T>,
{
    if let Some(pos) = args.iter().position(|(k, _)| k.eq_ignore_ascii_case(key)) {
        let (_, expr) = args.remove(pos);
        let parsed = parse(&expr)?;
        Ok(Some(parsed))
    } else {
        Ok(None)
    }
}

fn expect_no_remaining(args: &[(String, Expr)], proc: &str) -> sqe_core::Result<()> {
    if let Some((k, _)) = args.first() {
        return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "Unknown argument '{k}' for CALL system.{proc}"
        )));
    }
    Ok(())
}

fn expect_string(expr: &Expr, field: &str) -> sqe_core::Result<String> {
    match expr {
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(s) | Value::DoubleQuotedString(s),
            ..
        }) => Ok(s.clone()),
        other => Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "Expected string literal for '{field}', got: {other}"
        ))),
    }
}

fn expect_u64(expr: &Expr, field: &str) -> sqe_core::Result<u64> {
    match expr {
        Expr::Value(ValueWithSpan {
            value: Value::Number(n, _),
            ..
        }) => n
            .parse::<u64>()
            .map_err(|e| SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Invalid integer for '{field}': {n} ({e})"))),
        other => Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
            "Expected integer for '{field}', got: {other}"
        ))),
    }
}

fn expect_usize(expr: &Expr, field: &str) -> sqe_core::Result<usize> {
    expect_u64(expr, field).and_then(|v| {
        usize::try_from(v).map_err(|_| {
            SqeError::with_code(SqeErrorCode::ExecutionFailed, format!("Value for '{field}' does not fit in usize: {v}"))
        })
    })
}

/// Parse a share in `(0, 1]`, such as `0.3`. `0` is refused rather than
/// read as "off": leaving the argument out already means off, and a caller
/// who writes a ratio means to turn the trigger on.
fn expect_ratio(expr: &Expr, field: &str) -> sqe_core::Result<f64> {
    let raw = match expr {
        Expr::Value(ValueWithSpan {
            value: Value::Number(n, _),
            ..
        }) => n.clone(),
        other => {
            return Err(SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("Expected a number between 0 and 1 for '{field}', got: {other}"),
            ))
        }
    };
    match raw.parse::<f64>() {
        Ok(v) if v > 0.0 && v <= 1.0 => Ok(v),
        _ => Err(SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            format!("'{field}' must be greater than 0 and at most 1, got: {raw}"),
        )),
    }
}

fn expect_timestamp(expr: &Expr, field: &str) -> sqe_core::Result<DateTime<Utc>> {
    let s = match expr {
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(s) | Value::DoubleQuotedString(s),
            ..
        }) => s.clone(),
        // The Trino rewrite turns `TIMESTAMP '...'` into
        // `CAST('...' AS TIMESTAMP(0))` before the CALL is parsed.
        Expr::Cast {
            expr: inner,
            data_type: DataType::Timestamp(..),
            ..
        } if matches!(**inner, Expr::Value(_)) => return expect_timestamp(inner, field),
        Expr::TypedString(ts) => match ts.value.clone().into_string() {
            Some(s) => s,
            None => {
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                    "Expected timestamp literal for '{field}', got: {expr}"
                )));
            }
        },
        other => {
            return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                "Expected timestamp literal for '{field}', got: {other}"
            )));
        }
    };

    // Accept RFC 3339 directly, or a bare "YYYY-MM-DD HH:MM:SS" at UTC.
    if let Ok(ts) = DateTime::parse_from_rfc3339(&s) {
        return Ok(ts.with_timezone(&Utc));
    }
    if let Ok(ts) = DateTime::parse_from_str(&format!("{s} +0000"), "%Y-%m-%d %H:%M:%S %z") {
        return Ok(ts.with_timezone(&Utc));
    }

    Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
        "Could not parse timestamp for '{field}': '{s}' (expected RFC 3339 or 'YYYY-MM-DD HH:MM:SS')"
    )))
}

fn parse_rewrite_data_files(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_table(&mut args)?;
    let target_file_size_bytes = take_option(&mut args, "target_file_size_bytes", |e| {
        expect_u64(e, "target_file_size_bytes")
    })?;
    let min_input_files = take_option(&mut args, "min_input_files", |e| {
        expect_usize(e, "min_input_files")
    })?;
    let max_concurrent_file_group_rewrites =
        take_option(&mut args, "max_concurrent_file_group_rewrites", |e| {
            expect_usize(e, "max_concurrent_file_group_rewrites")
        })?;
    let strategy = take_option(&mut args, "strategy", |e| expect_string(e, "strategy"))?;
    let sort_order = take_option(&mut args, "sort_order", |e| expect_string(e, "sort_order"))?;
    let delete_file_threshold = take_option(&mut args, "delete_file_threshold", |e| {
        expect_usize(e, "delete_file_threshold")
    })?;
    let delete_ratio_threshold = take_option(&mut args, "delete_ratio_threshold", |e| {
        expect_ratio(e, "delete_ratio_threshold")
    })?;
    let distributed = take_option(&mut args, "distributed", |e| {
        expect_string(e, "distributed")
    })?;
    let rewrite_all = take_option(&mut args, "rewrite_all", |e| expect_bool(e, "rewrite_all"))?;
    expect_no_remaining(&args, "rewrite_data_files")?;

    Ok(ProcedureCall::RewriteDataFiles {
        table,
        target_file_size_bytes,
        min_input_files,
        max_concurrent_file_group_rewrites,
        strategy,
        sort_order,
        delete_file_threshold,
        delete_ratio_threshold,
        distributed,
        rewrite_all,
    })
}

fn parse_expire_snapshots(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_table(&mut args)?;
    let older_than = take_option(&mut args, "older_than", |e| {
        expect_timestamp(e, "older_than")
    })?;
    let retain_last = take_option(&mut args, "retain_last", |e| expect_usize(e, "retain_last"))?;
    expect_no_remaining(&args, "expire_snapshots")?;

    Ok(ProcedureCall::ExpireSnapshots {
        table,
        older_than,
        retain_last,
    })
}

fn parse_remove_orphan_files(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_table(&mut args)?;
    let older_than = take_option(&mut args, "older_than", |e| {
        expect_timestamp(e, "older_than")
    })?;
    let dry_run =
        take_option(&mut args, "dry_run", |e| expect_bool(e, "dry_run"))?.unwrap_or(false);
    expect_no_remaining(&args, "remove_orphan_files")?;

    Ok(ProcedureCall::RemoveOrphanFiles {
        table,
        older_than,
        dry_run,
    })
}

fn parse_rewrite_manifests(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_table(&mut args)?;
    expect_no_remaining(&args, "rewrite_manifests")?;
    Ok(ProcedureCall::RewriteManifests { table })
}

/// Parse `CALL system.table_health(table => 'ns.t')`. Read-only: no options
/// beyond the target table.
fn parse_table_health(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_table(&mut args)?;
    expect_no_remaining(&args, "table_health")?;
    Ok(ProcedureCall::TableHealth { table })
}

/// Parse `CALL system.reproject_column_tags(table => ... | namespace => ... | catalog => ...)`.
/// Exactly one scope argument is required so a typo cannot silently widen the
/// blast radius from one table to a whole catalog.
fn parse_reproject_column_tags(mut args: Vec<(String, Expr)>) -> sqe_core::Result<ProcedureCall> {
    let table = take_option(&mut args, "table", |e| {
        TableRef::parse(&expect_string(e, "table")?)
    })?;
    let namespace = take_option(&mut args, "namespace", |e| {
        NamespaceRef::parse(&expect_string(e, "namespace")?)
    })?;
    let catalog = take_option(&mut args, "catalog", |e| expect_string(e, "catalog"))?;
    expect_no_remaining(&args, "reproject_column_tags")?;

    let filled = usize::from(table.is_some())
        + usize::from(namespace.is_some())
        + usize::from(catalog.is_some());
    if filled != 1 {
        return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed,
            "CALL system.reproject_column_tags requires exactly one of \
             `table => 'ns.t'`, `namespace => 'ns'`, or `catalog => 'cat'`",
        ));
    }

    let scope = if let Some(table) = table {
        ReprojectScope::Table(table)
    } else if let Some(namespace) = namespace {
        ReprojectScope::Namespace(namespace)
    } else {
        ReprojectScope::Catalog(catalog.expect("filled == 1 and not table/namespace"))
    };
    Ok(ProcedureCall::ReprojectColumnTags { scope })
}

fn parse_suggest_bloom_filter_columns(
    mut args: Vec<(String, Expr)>,
) -> sqe_core::Result<ProcedureCall> {
    let table = take_table(&mut args)?;
    let history_limit = take_option(&mut args, "history_limit", |e| {
        expect_usize(e, "history_limit")
    })?;
    expect_no_remaining(&args, "suggest_bloom_filter_columns")?;
    Ok(ProcedureCall::SuggestBloomFilterColumns {
        table,
        history_limit,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    fn parse_first(sql: &str) -> Statement {
        Parser::parse_sql(&GenericDialect {}, sql)
            .expect("parse")
            .remove(0)
    }

    #[test]
    fn tableref_rejects_empty_segments() {
        assert!(TableRef::parse("cat.a..t").is_err());
        assert!(TableRef::parse("cat..t").is_err());
        assert!(TableRef::parse(".t").is_err());
    }

    #[test]
    fn namespaceref_three_parts_is_catalog_and_nested_namespace() {
        let r = NamespaceRef::parse("cat.a.b").unwrap();
        assert_eq!(r.catalog.as_deref(), Some("cat"));
        assert_eq!(r.namespace_parts(), vec!["a", "b"]);
        assert_eq!(r.as_string(), "cat.a.b");
        assert!(NamespaceRef::parse("cat..b").is_err());
    }

    #[test]
    fn parses_rewrite_data_files_bare() {
        let stmt = parse_first("CALL system.rewrite_data_files(table => 'ns.t')");
        let call = try_parse_call(&stmt).unwrap().expect("match");
        match call {
            ProcedureCall::RewriteDataFiles {
                table,
                target_file_size_bytes,
                min_input_files,
                max_concurrent_file_group_rewrites,
                strategy,
                sort_order,
                delete_file_threshold,
                delete_ratio_threshold,
                distributed,
                rewrite_all,
            } => {
                assert_eq!(table.namespace, "ns");
                assert_eq!(table.name, "t");
                assert!(target_file_size_bytes.is_none());
                assert!(min_input_files.is_none());
                assert!(max_concurrent_file_group_rewrites.is_none());
                assert!(strategy.is_none());
                assert!(sort_order.is_none());
                assert!(delete_file_threshold.is_none());
                assert!(delete_ratio_threshold.is_none());
                assert!(distributed.is_none());
                assert!(rewrite_all.is_none());
            }
            other => panic!("Expected RewriteDataFiles, got {other:?}"),
        }
    }

    #[test]
    fn parses_rewrite_data_files_delete_ratio_threshold() {
        for (arg, want) in [("0.3", 0.3), ("1", 1.0), ("1.0", 1.0)] {
            let stmt = parse_first(&format!(
                "CALL system.rewrite_data_files(table => 'ns.t', delete_ratio_threshold => {arg})"
            ));
            match try_parse_call(&stmt).unwrap().expect("match") {
                ProcedureCall::RewriteDataFiles {
                    delete_ratio_threshold,
                    ..
                } => assert_eq!(delete_ratio_threshold, Some(want), "{arg}"),
                other => panic!("Expected RewriteDataFiles, got {other:?}"),
            }
        }
        let stmt = parse_first("CALL system.rewrite_data_files(table => 'ns.t')");
        match try_parse_call(&stmt).unwrap().expect("match") {
            ProcedureCall::RewriteDataFiles {
                delete_ratio_threshold,
                ..
            } => assert_eq!(delete_ratio_threshold, None),
            other => panic!("Expected RewriteDataFiles, got {other:?}"),
        }
    }

    #[test]
    fn rejects_a_delete_ratio_threshold_outside_zero_to_one() {
        for arg in ["0", "1.5", "-0.3", "'0.3'"] {
            let stmt = parse_first(&format!(
                "CALL system.rewrite_data_files(table => 'ns.t', delete_ratio_threshold => {arg})"
            ));
            let msg = try_parse_call(&stmt).unwrap_err().to_string();
            assert!(msg.contains("delete_ratio_threshold"), "{arg}: {msg}");
        }
    }

    #[test]
    fn parses_expire_snapshots_time_and_count() {
        let stmt = parse_first(
            "CALL system.expire_snapshots(table => 'ns.t', older_than => '2026-04-01T00:00:00Z', \
             retain_last => 5)",
        );
        let call = try_parse_call(&stmt).unwrap().expect("match");
        match call {
            ProcedureCall::ExpireSnapshots {
                older_than,
                retain_last,
                ..
            } => {
                assert!(older_than.is_some());
                assert_eq!(retain_last, Some(5));
            }
            other => panic!("Expected ExpireSnapshots, got {other:?}"),
        }
    }

    #[test]
    fn parses_older_than_as_a_rewritten_timestamp_cast() {
        // What the Trino rewrite makes of `TIMESTAMP '2999-01-01 00:00:00'`.
        let stmt = parse_first(
            "CALL system.expire_snapshots(table => 'ns.t', \
             older_than => CAST('2999-01-01 00:00:00' AS TIMESTAMP(0)))",
        );
        let call = try_parse_call(&stmt).unwrap().expect("match");
        match call {
            ProcedureCall::ExpireSnapshots { older_than, .. } => {
                let want = DateTime::parse_from_rfc3339("2999-01-01T00:00:00Z").unwrap();
                assert_eq!(older_than, Some(want.with_timezone(&Utc)));
            }
            other => panic!("Expected ExpireSnapshots, got {other:?}"),
        }
        let stmt = parse_first(
            "CALL system.expire_snapshots(table => 'ns.t', \
             older_than => CAST(now() AS TIMESTAMP(0)))",
        );
        assert!(try_parse_call(&stmt).is_err(), "only a literal is accepted");
    }

    #[test]
    fn timestamp_without_tz_defaults_to_utc() {
        let stmt = parse_first(
            "CALL system.expire_snapshots(table => 'ns.t', older_than => '2026-04-01 12:00:00')",
        );
        let call = try_parse_call(&stmt).unwrap().expect("match");
        if let ProcedureCall::ExpireSnapshots { older_than, .. } = call {
            let ts = older_than.expect("parsed");
            assert_eq!(ts.to_rfc3339(), "2026-04-01T12:00:00+00:00");
        } else {
            panic!("wrong variant");
        }
    }

    // ── Catalog procedures: register_table / drop_table / snapshots ──────

    #[test]
    fn parses_register_table() {
        let stmt = parse_first(
            "CALL system.register_table(table => 'ns.t', metadata_location => 's3://bucket/ns/t/metadata/v1.metadata.json')",
        );
        let call = try_parse_call(&stmt).unwrap().expect("match");
        match call {
            ProcedureCall::RegisterTable {
                table,
                metadata_location,
            } => {
                assert_eq!(table.namespace, "ns");
                assert_eq!(table.name, "t");
                assert_eq!(
                    metadata_location,
                    "s3://bucket/ns/t/metadata/v1.metadata.json"
                );
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn parses_refresh_catalog_cache() {
        let stmt = parse_first("CALL system.refresh_catalog_cache()");
        let call = try_parse_call(&stmt).unwrap().expect("match");
        assert!(matches!(
            call,
            ProcedureCall::RefreshCatalogCache {
                table: None,
                schema: None
            }
        ));
        assert_eq!(call.name(), "refresh_catalog_cache");
        // Not a maintenance target even when narrowed: the router, not the
        // table-scoped maintenance handler, answers it.
        assert!(call.table().is_none());
    }

    // Issue #666: the refresh can be narrowed to one table or one schema so
    // a Hive/Glue manifest cached past its change is dropped on demand.
    #[test]
    fn parses_refresh_catalog_cache_scoped() {
        let stmt =
            parse_first("CALL system.refresh_catalog_cache(table => 'glue.sales.orders')");
        let call = try_parse_call(&stmt).unwrap().expect("match");
        match call {
            ProcedureCall::RefreshCatalogCache {
                table: Some(t),
                schema: None,
            } => {
                assert_eq!(t.catalog.as_deref(), Some("glue"));
                assert_eq!(t.namespace, "sales");
                assert_eq!(t.name, "orders");
            }
            other => panic!("unexpected: {other:?}"),
        }

        let stmt = parse_first("CALL system.refresh_catalog_cache(schema => 'glue.sales')");
        let call = try_parse_call(&stmt).unwrap().expect("match");
        match call {
            ProcedureCall::RefreshCatalogCache {
                table: None,
                schema: Some(ns),
            } => {
                assert_eq!(ns.catalog.as_deref(), Some("glue"));
                assert_eq!(ns.namespace, "sales");
            }
            other => panic!("unexpected: {other:?}"),
        }

        let stmt = parse_first("CALL system.refresh_catalog_cache(tabel => 'x')");
        let err = try_parse_call(&stmt).unwrap_err();
        assert!(err.to_string().contains("Unknown argument 'tabel'"), "{err}");
    }

    #[test]
    fn parses_reproject_column_tags_table() {
        let stmt = parse_first("CALL system.reproject_column_tags(table => 'ns.t')");
        let call = try_parse_call(&stmt).unwrap().expect("match");
        match &call {
            ProcedureCall::ReprojectColumnTags {
                scope: ReprojectScope::Table(table),
            } => assert_eq!(table.as_string(), "ns.t"),
            other => panic!("unexpected: {other:?}"),
        }
        assert_eq!(call.name(), "reproject_column_tags");
        assert_eq!(call.table().unwrap().as_string(), "ns.t");
        assert_eq!(call.target_label(), "ns.t");
    }

    #[test]
    fn parses_reproject_column_tags_namespace_and_catalog() {
        let ns = try_parse_call(&parse_first(
            "CALL system.reproject_column_tags(namespace => 'sales')",
        ))
        .unwrap()
        .expect("match");
        match ns {
            ProcedureCall::ReprojectColumnTags {
                scope: ReprojectScope::Namespace(namespace),
            } => {
                assert_eq!(namespace.as_string(), "sales");
                assert!(namespace.catalog.is_none());
            }
            other => panic!("unexpected: {other:?}"),
        }

        let cat = try_parse_call(&parse_first(
            "CALL sqe.system.reproject_column_tags(catalog => 'sales_wh')",
        ))
        .unwrap()
        .expect("match");
        match cat {
            ProcedureCall::ReprojectColumnTags {
                scope: ReprojectScope::Catalog(ref name),
            } => assert_eq!(name, "sales_wh"),
            other => panic!("unexpected: {other:?}"),
        }
        assert!(cat.table().is_none());
        assert_eq!(cat.target_label(), "sales_wh");
    }

    #[test]
    fn tableref_parse_table() {
        // (label, input, catalog, namespace, name, namespace parts, as_string)
        type Row = (
            &'static str,
            &'static str,
            Option<&'static str>,
            &'static str,
            &'static str,
            Option<&'static [&'static str]>,
            Option<&'static str>,
        );
        let rows: [Row; 4] = [
            (
                "tableref_parses_two_part",
                "ns.t",
                None,
                "ns",
                "t",
                None,
                None,
            ),
            (
                "tableref_parses_three_part",
                "cat.ns.t",
                Some("cat"),
                "ns",
                "t",
                None,
                None,
            ),
            (
                "tableref_single_part_uses_default_namespace",
                "orders",
                None,
                "default",
                "orders",
                None,
                None,
            ),
            (
                "tableref_four_parts_is_catalog_and_nested_namespace",
                "cat.a.b.t",
                Some("cat"),
                "a.b",
                "t",
                Some(&["a", "b"]),
                Some("cat.a.b.t"),
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, catalog, ns, name, parts, as_string) in rows {
            let r = match TableRef::parse(input) {
                Ok(r) => r,
                Err(e) => {
                    failures.push(format!("{label}: {e}"));
                    continue;
                }
            };
            if r.catalog.as_deref() != catalog {
                failures.push(format!("{label}: catalog {:?}", r.catalog));
            }
            if r.namespace != ns || r.name != name {
                failures.push(format!("{label}: got {}.{}", r.namespace, r.name));
            }
            if let Some(p) = parts {
                if r.namespace_parts() != p {
                    failures.push(format!("{label}: parts {:?}", r.namespace_parts()));
                }
            }
            if let Some(s) = as_string {
                if r.as_string() != s {
                    failures.push(format!("{label}: as_string {}", r.as_string()));
                }
            }
        }
        // A flat namespace has one part (from tableref_four_parts_...).
        let flat = TableRef::parse("ns.t").unwrap();
        if flat.namespace_parts() != vec!["ns"] {
            failures.push("tableref_four_parts_is_catalog_and_nested_namespace/flat".to_string());
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn rewrite_data_files_args_table() {
        // (label, sql, [(field, Debug of the parsed value)])
        type Row<'a> = (&'a str, &'a str, &'a [(&'a str, &'a str)]);
        let rows: [Row; 5] = [
            (
                "parses_rewrite_data_files_sort_strategy",
                "CALL system.rewrite_data_files(table => 'ns.t', strategy => 'sort', \
                 sort_order => 'a ASC, b DESC')",
                &[
                    ("strategy", "Some(\"sort\")"),
                    ("sort_order", "Some(\"a ASC, b DESC\")"),
                ],
            ),
            (
                "parses_rewrite_data_files_rewrite_all",
                "CALL system.rewrite_data_files(table => 'ns.t', rewrite_all => true)",
                &[("rewrite_all", "Some(true)")],
            ),
            (
                "parses_rewrite_data_files_delete_file_threshold",
                "CALL system.rewrite_data_files(table => 'ns.t', delete_file_threshold => 3)",
                &[("delete_file_threshold", "Some(3)")],
            ),
            (
                "parses_rewrite_data_files_distributed_override",
                "CALL system.rewrite_data_files(table => 'ns.t', distributed => 'require')",
                &[("distributed", "Some(\"require\")")],
            ),
            (
                "parses_rewrite_data_files_with_options",
                "CALL system.rewrite_data_files(table => 'ns.t', target_file_size_bytes => 268435456, \
                 min_input_files => 10, max_concurrent_file_group_rewrites => 2)",
                &[
                    ("target_file_size_bytes", "Some(268435456)"),
                    ("min_input_files", "Some(10)"),
                    ("max_concurrent_file_group_rewrites", "Some(2)"),
                ],
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, want) in rows {
            let call = try_parse_call(&parse_first(sql)).unwrap().expect("match");
            let ProcedureCall::RewriteDataFiles {
                target_file_size_bytes,
                min_input_files,
                max_concurrent_file_group_rewrites,
                strategy,
                sort_order,
                delete_file_threshold,
                distributed,
                rewrite_all,
                ..
            } = call
            else {
                failures.push(format!("{label}: not RewriteDataFiles"));
                continue;
            };
            let got = [
                (
                    "target_file_size_bytes",
                    format!("{target_file_size_bytes:?}"),
                ),
                ("min_input_files", format!("{min_input_files:?}")),
                (
                    "max_concurrent_file_group_rewrites",
                    format!("{max_concurrent_file_group_rewrites:?}"),
                ),
                ("strategy", format!("{strategy:?}")),
                ("sort_order", format!("{sort_order:?}")),
                (
                    "delete_file_threshold",
                    format!("{delete_file_threshold:?}"),
                ),
                ("distributed", format!("{distributed:?}")),
                ("rewrite_all", format!("{rewrite_all:?}")),
            ];
            for (field, expected) in want {
                let actual = got
                    .iter()
                    .find(|(f, _)| f == field)
                    .map(|(_, v)| v.as_str());
                if actual != Some(*expected) {
                    failures.push(format!("{label}: {field} = {actual:?}, want {expected}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn snapshot_procedure_parse_table() {
        // (label, sql, is_rollback, table, snapshot id)
        let rows: [(&str, &str, bool, &str, i64); 5] = [
            (
                "parses_rollback_to_snapshot",
                "CALL system.rollback_to_snapshot(table => 'ns.t', snapshot_id => 9876543210)",
                true,
                "ns.t",
                9_876_543_210,
            ),
            (
                "parses_set_current_snapshot",
                "CALL system.set_current_snapshot(table => 'ns.t', snapshot_id => 1234567890)",
                false,
                "ns.t",
                1_234_567_890,
            ),
            // Iceberg snapshot ids are i64 and can be negative when generated
            // by hashing. The parser must accept the unary-minus form.
            (
                "snapshot_id_accepts_negative",
                "CALL system.set_current_snapshot(table => 'ns.t', snapshot_id => -42)",
                false,
                "ns.t",
                -42,
            ),
            // Trino sends positional args (schema, table, snapshot_id). SQE folds
            // schema+table into its single `table` ref. See issue #316.
            (
                "positional_rollback_to_snapshot",
                "CALL system.rollback_to_snapshot('default', 'orders', 9876543210)",
                true,
                "default.orders",
                9_876_543_210,
            ),
            // Regression: the named form must keep working unchanged (#316).
            (
                "named_rollback_to_snapshot_still_works",
                "CALL system.rollback_to_snapshot(table => 'ns.t', snapshot_id => 7)",
                true,
                "ns.t",
                7,
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, rollback, want_table, want_id) in rows {
            let call = try_parse_call(&parse_first(sql)).unwrap().expect("match");
            let got = match call {
                ProcedureCall::RollbackToSnapshot { table, snapshot_id } if rollback => {
                    Some((table.as_string(), snapshot_id))
                }
                ProcedureCall::SetCurrentSnapshot { table, snapshot_id } if !rollback => {
                    Some((table.as_string(), snapshot_id))
                }
                _ => None,
            };
            if got != Some((want_table.to_string(), want_id)) {
                failures.push(format!("{label}: got {got:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn destructive_flag_default_table() {
        // The safe default of every destructive flag, and its override. The
        // summary string carries every field the original tests asserted.
        fn summary(call: ProcedureCall) -> String {
            let name = call.name();
            let table_none = call.table().is_none();
            match call {
                ProcedureCall::DropTable { table, purge } => {
                    format!("{name} {} purge={purge}", table.as_string())
                }
                ProcedureCall::PurgeOrphanLocations { namespace, dry_run } => format!(
                    "{name} {} catalog={:?} ns={} dry_run={dry_run} table_none={table_none}",
                    namespace.as_string(),
                    namespace.catalog,
                    namespace.namespace
                ),
                ProcedureCall::RemoveOrphanFiles {
                    older_than,
                    dry_run,
                    ..
                } => format!(
                    "{name} older_than_none={} dry_run={dry_run}",
                    older_than.is_none()
                ),
                other => format!("unexpected: {other:?}"),
            }
        }
        let rows: [(&str, &str, &str); 6] = [
            // purge must default to false (safe)
            (
                "parses_drop_table_defaults_purge_false",
                "CALL system.drop_table(table => 'ns.t')",
                "drop_table ns.t purge=false",
            ),
            (
                "parses_drop_table_with_purge_true",
                "CALL system.drop_table(table => 'ns.t', purge => true)",
                "drop_table ns.t purge=true",
            ),
            // dry_run must default to true
            (
                "parses_purge_orphan_locations_defaults_dry_run_true",
                "CALL system.purge_orphan_locations(namespace => 'dev_silver')",
                "purge_orphan_locations dev_silver catalog=None ns=dev_silver dry_run=true table_none=true",
            ),
            (
                "parses_purge_orphan_locations_with_dry_run_false",
                "CALL system.purge_orphan_locations(namespace => 'main_warehouse.dev_silver', dry_run => false)",
                "purge_orphan_locations main_warehouse.dev_silver catalog=Some(\"main_warehouse\") ns=dev_silver dry_run=false table_none=true",
            ),
            // deleting stays the default
            (
                "parses_remove_orphan_files_defaults",
                "CALL system.remove_orphan_files(table => 'ns.t')",
                "remove_orphan_files older_than_none=true dry_run=false",
            ),
            (
                "parses_remove_orphan_files_dry_run",
                "CALL system.remove_orphan_files(table => 'ns.t', dry_run => true)",
                "remove_orphan_files older_than_none=true dry_run=true",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, want) in rows {
            let call = try_parse_call(&parse_first(sql)).unwrap().expect("match");
            let got = summary(call);
            if got != want {
                failures.push(format!("{label}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn procedure_name_and_table_label_table() {
        // (label, sql, variant prefix of the Debug form ("" = unchecked), name, table)
        let rows: [(&str, &str, &str, &str, &str); 8] = [
            (
                "procedure_name_label_stable",
                "CALL system.rewrite_data_files(table => 'ns.t')",
                "",
                "rewrite_data_files",
                "ns.t",
            ),
            (
                "parses_rewrite_manifests",
                "CALL system.rewrite_manifests(table => 'ns.t')",
                "RewriteManifests",
                "rewrite_manifests",
                "ns.t",
            ),
            (
                "parses_table_health",
                "CALL system.table_health(table => 'ns.t')",
                "TableHealth",
                "table_health",
                "ns.t",
            ),
            (
                "table_health_table_accessor_returns_target",
                "CALL system.table_health(table => 'cat.ns.t')",
                "",
                "table_health",
                "cat.ns.t",
            ),
            (
                "new_procedures_name_label_stable/register_table",
                "CALL system.register_table(table => 'ns.t', metadata_location => 's3://x')",
                "",
                "register_table",
                "ns.t",
            ),
            (
                "new_procedures_name_label_stable/drop_table",
                "CALL system.drop_table(table => 'ns.t')",
                "",
                "drop_table",
                "ns.t",
            ),
            (
                "new_procedures_name_label_stable/set_current_snapshot",
                "CALL system.set_current_snapshot(table => 'ns.t', snapshot_id => 1)",
                "",
                "set_current_snapshot",
                "ns.t",
            ),
            (
                "new_procedures_name_label_stable/rollback_to_snapshot",
                "CALL system.rollback_to_snapshot(table => 'ns.t', snapshot_id => 1)",
                "",
                "rollback_to_snapshot",
                "ns.t",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, variant, name, table) in rows {
            let call = try_parse_call(&parse_first(sql)).unwrap().expect("match");
            if !format!("{call:?}").starts_with(variant) {
                failures.push(format!("{label}: variant {call:?}"));
            }
            if call.name() != name {
                failures.push(format!("{label}: name {}", call.name()));
            }
            let got = call.table().map(|t| t.as_string());
            if got.as_deref() != Some(table) {
                failures.push(format!("{label}: table {got:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn suggest_bloom_filter_columns_parse_table() {
        let rows = [
            (
                "parses_suggest_bloom_filter_columns_bare",
                "CALL system.suggest_bloom_filter_columns(table => 'ns.t')",
                "None",
            ),
            (
                "parses_suggest_bloom_filter_columns_with_limit",
                "CALL system.suggest_bloom_filter_columns(table => 'ns.t', history_limit => 500)",
                "Some(500)",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, want_limit) in rows {
            let call = try_parse_call(&parse_first(sql)).unwrap().expect("match");
            match call {
                ProcedureCall::SuggestBloomFilterColumns {
                    table,
                    history_limit,
                } => {
                    if table.as_string() != "ns.t" || format!("{history_limit:?}") != want_limit {
                        failures.push(format!("{label}: {} {history_limit:?}", table.as_string()));
                    }
                }
                other => failures.push(format!("{label}: unexpected {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn procedure_non_match_table() {
        let rows = [
            (
                "unknown_procedure_returns_none",
                "CALL system.do_something(table => 'ns.t')",
            ),
            (
                "non_system_schema_returns_none",
                "CALL other.rewrite_data_files(table => 'ns.t')",
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql) in rows {
            match try_parse_call(&parse_first(sql)) {
                Ok(None) => {}
                other => failures.push(format!("{label}: got {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn procedure_call_errors_table() {
        // (label, sql, texts the error must contain)
        let rows: [(&str, &str, &[&str]); 18] = [
            (
                "missing_table_is_error",
                "CALL system.rewrite_data_files(retain_last => 5)",
                &["requires a `table =>"],
            ),
            (
                "mixed_named_and_positional_rejected",
                "CALL system.rollback_to_snapshot('default', table => 'orders', 1)",
                &["Named and positional arguments cannot be mixed"],
            ),
            // testRollbackToSnapshotWithNullArgument asserts these exact phrases (#316).
            (
                "positional_rollback_null_args_match_trino_messages/schema",
                "CALL system.rollback_to_snapshot(NULL, 'customer_orders', 8954597067493422955)",
                &["schema cannot be null"],
            ),
            (
                "positional_rollback_null_args_match_trino_messages/table",
                "CALL system.rollback_to_snapshot('testdb', NULL, 8954597067493422955)",
                &["table cannot be null"],
            ),
            (
                "positional_rollback_null_args_match_trino_messages/snapshot_id",
                "CALL system.rollback_to_snapshot('testdb', 'customer_orders', NULL)",
                &["snapshot_id cannot be null"],
            ),
            // A procedure without a verified Trino positional signature stays
            // named-only; the error must name the procedure and point at named args.
            (
                "positional_unsupported_procedure_errors_clearly",
                "CALL system.drop_table('ns', 'orders')",
                &["drop_table", "named arguments"],
            ),
            (
                "purge_orphan_locations_rejects_unknown_arg",
                "CALL system.purge_orphan_locations(namespace => 'ns', force => true)",
                &["force"],
            ),
            (
                "purge_orphan_locations_requires_namespace",
                "CALL system.purge_orphan_locations(dry_run => true)",
                &["namespace"],
            ),
            (
                "register_table_rejects_unknown_arg",
                "CALL system.register_table(table => 'ns.t', metadata_location => 's3://x', \
                 properties => 'foo')",
                &["properties"],
            ),
            (
                "register_table_requires_metadata_location",
                "CALL system.register_table(table => 'ns.t')",
                &["metadata_location"],
            ),
            (
                "reproject_column_tags_rejects_unknown_arg",
                "CALL system.reproject_column_tags(table => 'ns.t', dry_run => true)",
                &["dry_run"],
            ),
            (
                "reproject_column_tags_requires_exactly_one_scope/missing",
                "CALL system.reproject_column_tags()",
                &["exactly one of"],
            ),
            (
                "reproject_column_tags_requires_exactly_one_scope/both",
                "CALL system.reproject_column_tags(table => 'ns.t', catalog => 'c')",
                &["exactly one of"],
            ),
            (
                "set_current_snapshot_requires_snapshot_id",
                "CALL system.set_current_snapshot(table => 'ns.t')",
                &["snapshot_id"],
            ),
            (
                "table_health_rejects_unknown_arg",
                "CALL system.table_health(table => 'ns.t', history_limit => 500)",
                &["history_limit"],
            ),
            (
                "table_health_requires_table",
                "CALL system.table_health()",
                &["requires a `table =>"],
            ),
            (
                "unknown_option_is_error",
                "CALL system.rewrite_data_files(table => 'ns.t', bogus_flag => 'x')",
                &["Unknown argument 'bogus_flag'"],
            ),
            (
                "unnamed_arg_is_error",
                "CALL system.rewrite_data_files('ns.t')",
                &["named arguments"],
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, texts) in rows {
            match try_parse_call(&parse_first(sql)) {
                Err(e) => {
                    let msg = e.to_string();
                    for t in texts {
                        if !msg.contains(t) {
                            failures.push(format!("{label}: error {msg:?} lacks {t:?}"));
                        }
                    }
                }
                other => failures.push(format!("{label}: got {other:?}, want Err")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
