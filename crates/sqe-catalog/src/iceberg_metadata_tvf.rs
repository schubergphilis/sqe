//! Table-valued functions for querying Iceberg table metadata.
//!
//! Registers six TVFs on the [`SessionContext`]:
//!
//! ```sql
//! SELECT * FROM table_snapshots('namespace', 'table_name');
//! SELECT * FROM table_manifests('namespace', 'table_name');
//! SELECT * FROM table_history('namespace', 'table_name');
//! SELECT * FROM table_files('namespace', 'table_name');
//! SELECT * FROM table_partitions('namespace', 'table_name');
//! SELECT * FROM table_refs('namespace', 'table_name');
//! ```
//!
//! Each function is implemented as [`TableFunctionImpl`] — the same pattern
//! as `sqe_tvf::read_parquet::ReadParquetFunction`.
//!
//! An optional third argument names the catalog: the `"t$snapshots"` rewrite
//! turns `cat.ns."t$snapshots"` into `table_snapshots('ns', 't', 'cat')`.
//! Both the coordinator and embedded mode build the functions with
//! `with_catalog_resolver` and read the named catalog; `new` binds one
//! catalog and ignores the argument.
//!
//! ## Authorization (#750)
//!
//! Two gates. `IcebergMetadataProvider::scan` calls
//! `SessionCatalog::load_table` on the *session's* catalog, which carries the
//! caller's own bearer token, so a Polaris principal without `loadTable` on
//! the table gets the catalog's 403 and no metadata. The policy rewriter
//! does not apply here: it keys `TableScan`s by `scan.table_name`, which for
//! a TVF is the function name (`table_files`), not the target table. The
//! coordinator therefore resolves the target via [`metadata_tvf_target_ident`]
//! before the rewrite (`deny_hidden_metadata_tvf_targets` in
//! `query_handler.rs`) and refuses the statement as "table not found" when the
//! policy store denies the caller all access to the target.
//!
//! Column and row policy reach the output through a [`MetadataPolicy`] the
//! coordinator attaches to `table_files` and `table_partitions`: it resolves
//! the caller's effective policy on the target (column tags read from the
//! loaded table's `sqe.column-tags` property). Per-column statistics
//! (value/null counts, column sizes, lower/upper bounds) and partition values
//! of a masked or restricted column are withheld. When a row filter applies,
//! every column is treated as governed and record counts are NULL too, since
//! all of them describe rows the caller cannot see. Residual: the snapshot
//! summary and manifest row counts (`table_snapshots`, `table_manifests`)
//! still carry whole-table totals.
//!
//! ## Removing block_in_place (issue #19)
//!
//! Earlier versions bridged DataFusion's sync `TableFunctionImpl::call` into
//! the async `catalog.load_table()` via `tokio::task::block_in_place` +
//! `Handle::current().block_on(...)`. `block_in_place` requires the multi-
//! threaded runtime and forces the worker thread off the scheduler. Under
//! concurrent metadata-heavy workloads (dbt macros probing `table_files`
//! across many models) each TVF call took a scheduler worker out of rotation
//! for the duration of the Polaris load.
//!
//! This version defers the load and the RecordBatch construction to
//! [`TableProvider::scan`], which is already async. The TVF dispatch path is
//! purely sync: `call()` constructs an [`IcebergMetadataProvider`] capturing
//! `(catalog, ident, kind)` and returns immediately. The async work happens
//! later, on the executor's natural async surface.
//!
//! ## Time travel
//!
//! The RisingWave iceberg-rust fork (pinned to DataFusion 52.x) does not
//! expose `TableScanBuilder::snapshot_id()`. Time-travel scanning is therefore
//! not implemented here and is documented as blocked on the upstream fork.
//! Track progress at: <https://github.com/risingwavelabs/iceberg-rust>

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use arrow_array::builder::{Int32Builder, Int64Builder, StringBuilder};
use arrow_array::{ArrayRef, RecordBatch, TimestampMillisecondArray};
use async_trait::async_trait;
use datafusion::catalog::{Session, TableFunctionImpl, TableProvider};
use datafusion::common::{plan_err, ScalarValue};
use datafusion::datasource::MemTable;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::TableType;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_expr::Expr;
use iceberg::table::Table;
use iceberg::{NamespaceIdent, TableIdent};
use sqe_policy_api::ResolvedPolicy;
use tracing::warn;

use crate::rest_catalog::SessionCatalog;

// ─────────────────────────────────────────────────────────────────────────────
// Caller policy on the target table
// ─────────────────────────────────────────────────────────────────────────────

type PolicyFuture = futures::future::BoxFuture<'static, ResolvedPolicy>;
type PolicyResolverFn = dyn Fn(Option<String>, String, String, HashMap<String, Vec<String>>) -> PolicyFuture
    + Send
    + Sync;

/// Resolves the caller's effective policy on a metadata TVF's target table,
/// given `(catalog, namespace, table, column tags)`. The catalog is the TVF's
/// catalog argument, `None` when the call names none (the session's catalog).
/// Built by the coordinator from its policy store; `sqe-catalog` cannot depend
/// on `sqe-policy`.
#[derive(Clone)]
pub struct MetadataPolicy {
    resolve: Arc<PolicyResolverFn>,
    catalog: Option<String>,
}

impl MetadataPolicy {
    pub fn new<F>(resolve: F) -> Self
    where
        F: Fn(Option<String>, String, String, HashMap<String, Vec<String>>) -> PolicyFuture
            + Send
            + Sync
            + 'static,
    {
        Self {
            resolve: Arc::new(resolve),
            catalog: None,
        }
    }

    /// This policy for a call that names `catalog`: a `catalog_scoped` store
    /// keys the target's policies on it (#919).
    fn for_catalog(&self, catalog: Option<&str>) -> Self {
        Self {
            resolve: Arc::clone(&self.resolve),
            catalog: catalog.map(str::to_string),
        }
    }
}

impl std::fmt::Debug for MetadataPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MetadataPolicy")
    }
}

/// The caller's policy flattened to what the statistics output needs, so no
/// `Expr` is held across an await.
#[derive(Debug, Default)]
struct StatsGovernance {
    /// A row filter applies (or the tag state is unreadable): every column's
    /// statistics describe rows the caller may not see.
    all: bool,
    /// Lowercased names of masked or restricted columns.
    columns: HashSet<String>,
}

impl StatsGovernance {
    fn from_policy(policy: &ResolvedPolicy) -> Self {
        Self {
            all: !policy.row_filters.is_empty(),
            columns: policy
                .column_masks
                .keys()
                .chain(&policy.restricted_columns)
                .map(|c| c.to_lowercase())
                .collect(),
        }
    }

    /// Whether the statistics of the field named `name` (the schema's full
    /// dotted name) must be withheld. A nested field is governed by its
    /// top-level column; a field the current schema no longer names is
    /// withheld whenever any governance applies.
    fn governs(&self, name: Option<&str>) -> bool {
        if self.all {
            return true;
        }
        if self.columns.is_empty() {
            return false;
        }
        match name {
            Some(name) => {
                let name = name.to_lowercase();
                let top = name.split('.').next().unwrap_or(&name);
                self.columns.contains(&name) || self.columns.contains(top)
            }
            None => true,
        }
    }
}

/// Resolve the caller's governance on `table`. No policy = passthrough. An
/// unreadable `sqe.column-tags` property withholds everything (fail closed,
/// as the rewriter does for an unknown tag state).
async fn resolve_governance(
    policy: Option<&MetadataPolicy>,
    ident: &TableIdent,
    table: &Table,
) -> StatsGovernance {
    let Some(policy) = policy else {
        return StatsGovernance::default();
    };
    // Resolved by field id against the current schema (#920), the columns
    // the metadata tables report on.
    let metadata = table.metadata();
    let col_tags = match crate::column_tag_ids::resolve_table_tags(
        metadata.properties(),
        metadata.current_schema(),
    ) {
        Ok(resolved) => sqe_core::column_tags::keys(&resolved.applied),
        Err(_) => {
            return StatsGovernance {
                all: true,
                columns: HashSet::new(),
            }
        }
    };
    let resolved = (policy.resolve)(
        policy.catalog.clone(),
        ident.namespace().as_ref().join("."),
        ident.name().to_string(),
        col_tags,
    )
    .await;
    StatsGovernance::from_policy(&resolved)
}

// ─────────────────────────────────────────────────────────────────────────────
// Lazy provider — async load deferred to scan() so the TVF dispatch is sync.
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy)]
enum MetadataKind {
    Snapshots,
    Manifests,
    History,
    Files,
    Partitions,
    Refs,
}

impl MetadataKind {
    fn fn_name(self) -> &'static str {
        match self {
            Self::Snapshots => "table_snapshots",
            Self::Manifests => "table_manifests",
            Self::History => "table_history",
            Self::Files => "table_files",
            Self::Partitions => "table_partitions",
            Self::Refs => "table_refs",
        }
    }
}

/// TableProvider that defers the Iceberg catalog load + metadata RecordBatch
/// construction to `scan()` — which is already async — so the TVF
/// `call()` site never has to bridge sync-to-async with `block_in_place`.
/// Issue #19.
#[derive(Debug)]
struct IcebergMetadataProvider {
    schema: SchemaRef,
    catalog: Arc<SessionCatalog>,
    /// The catalog the call named and `catalog` was resolved from; `None`
    /// when the call named none, or the function ignores the argument.
    catalog_name: Option<String>,
    ident: TableIdent,
    kind: MetadataKind,
    /// The caller's policy on `ident`; `None` = passthrough.
    policy: Option<MetadataPolicy>,
}

#[async_trait]
impl TableProvider for IcebergMetadataProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    // `async_trait`'s desugared form (compile time, see
    // docs/internal/plans/2026-09-07-compile-time-async-hubs.md): the async
    // block captures no `Expr`, so its `Send` proof does not walk DataFusion's
    // expression graph. `filters` is not forwarded to the `MemTable`: this
    // provider keeps the default `supports_filters_pushdown` (unsupported),
    // so DataFusion never hands it any, and the `MemTable` ignores them.
    fn scan<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        state: &'life1 dyn Session,
        projection: Option<&'life2 [usize]>,
        _filters: &'life3 [Expr],
        limit: Option<usize>,
    ) -> futures::future::BoxFuture<'async_trait, DFResult<Arc<dyn ExecutionPlan>>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let fn_name = self.kind.fn_name();
            let table = self.catalog.load_table(&self.ident).await.map_err(|e| {
                DataFusionError::Plan(format!(
                    "{fn_name}: failed to load table '{}.{}': {e}",
                    self.ident.namespace().as_ref().join("."),
                    self.ident.name()
                ))
            })?;

            // A table the policy engine denied the person `select` on (engine
            // credential identity, #934) answers every metadata function with
            // no rows: the manifests need keys it does not have, and snapshot
            // summaries carry row counts.
            let denied = crate::engine_identity::is_read_denied(&table);
            let batch = match self.kind {
                _ if denied => RecordBatch::new_empty(self.schema.clone()),
                MetadataKind::Snapshots => build_snapshots_batch(&table, &self.schema)?,
                MetadataKind::Manifests => build_manifests_batch(&table, &self.schema).await?,
                MetadataKind::History => build_history_batch(&table, &self.schema)?,
                MetadataKind::Files => {
                    let gov =
                        resolve_governance(self.policy.as_ref(), &self.ident, &table).await;
                    build_files_batch(&table, &self.schema, &gov).await?
                }
                MetadataKind::Partitions => {
                    let gov =
                        resolve_governance(self.policy.as_ref(), &self.ident, &table).await;
                    build_partitions_batch(&table, &self.schema, &gov).await?
                }
                MetadataKind::Refs => build_refs_batch(&table, &self.schema)?,
            };

            // Type-erased before the await: a `MemTable` carries `Expr`
            // (column defaults), and holding one across `scan` would put
            // the expression graph back into this coroutine's `Send` proof.
            let mem: Arc<dyn TableProvider> =
                Arc::new(MemTable::try_new(self.schema.clone(), vec![vec![batch]])?);
            mem.scan(state, projection, &[], limit).await
        })
    }
}

/// Whether `provider` is an Iceberg metadata TVF's (`table_snapshots`,
/// `table_files`, ...). Its output columns are metadata, not the target's
/// columns, so they carry no column tags: the target's tags are applied
/// inside the provider through [`MetadataPolicy`], which withholds the
/// statistics of governed columns and fails closed on unreadable tags. The
/// policy rewriter uses this so it does not refuse the scan for an unknown
/// tag state (#846). The marker is the provider's type, not the scan name.
pub fn is_metadata_table_provider(provider: &dyn TableProvider) -> bool {
    (provider as &dyn std::any::Any)
        .downcast_ref::<IcebergMetadataProvider>()
        .is_some()
}

/// If `provider` is one of the Iceberg metadata TVF providers
/// (`table_files`, `table_snapshots`, `table_manifests`, ...), return the
/// underlying Iceberg table as `(namespace, table)`.
///
/// The query result cache indexes cached results by the table names in the
/// plan's `TableScan` nodes, but a metadata TVF scan carries the function
/// name, not the target table -- so DML writes never invalidated cached TVF
/// results and `table_files()` counts went stale after DELETE/UPDATE/MERGE
/// (#371). The coordinator calls this to index those entries under the real
/// table, and to resolve the target's policy before the rewrite (#750).
pub fn metadata_tvf_target_ident(provider: &dyn TableProvider) -> Option<(String, String)> {
    metadata_tvf_target(provider).map(|(_, ns, table)| (ns, table))
}

/// [`metadata_tvf_target_ident`] plus the catalog the call named
/// (`table_files('ns', 't', 'cat')`), `None` when it named none. The policy
/// rewriter keys a `catalog_scoped` access check on it: the function name
/// resolves in the session's catalog, but the target is read from this one.
pub fn metadata_tvf_target(
    provider: &dyn TableProvider,
) -> Option<(Option<String>, String, String)> {
    (provider as &dyn std::any::Any)
        .downcast_ref::<IcebergMetadataProvider>()
        .map(|p| {
            (
                p.catalog_name.clone(),
                p.ident.namespace().as_ref().join("."),
                p.ident.name().to_string(),
            )
        })
}

fn ident_for(namespace: &str, table_name: &str) -> TableIdent {
    TableIdent::new(
        NamespaceIdent::new(namespace.to_string()),
        table_name.to_string(),
    )
}

// ─────────────────────────────────────────────────────────────────────────────
// Catalog the target table is loaded from
// ─────────────────────────────────────────────────────────────────────────────

/// Picks the catalog a metadata TVF loads its target from, given the
/// optional catalog name the `$snapshots` rewrite passes as a third argument
/// (`cat.ns."t$snapshots"` -> `table_snapshots('ns', 't', 'cat')`).
/// Returns the catalog and the name it is registered under, which can differ
/// from the argument (a case-insensitive match). Policy keys on that name.
pub type MetadataCatalogResolver =
    Arc<dyn Fn(Option<&str>) -> DFResult<(Arc<SessionCatalog>, String)> + Send + Sync>;

#[derive(Clone)]
enum CatalogSource {
    /// One catalog for every call; a catalog argument is ignored.
    Fixed(Arc<SessionCatalog>),
    /// The catalog argument picks one (coordinator and embedded mode).
    Resolver(MetadataCatalogResolver),
}

impl std::fmt::Debug for CatalogSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fixed(_) => f.write_str("CatalogSource::Fixed"),
            Self::Resolver(_) => f.write_str("CatalogSource::Resolver"),
        }
    }
}

impl CatalogSource {
    /// The catalog and table a call names: `(namespace, table)` plus an
    /// optional trailing catalog name. When the name picked the catalog (a
    /// `Fixed` source ignores it), the name that catalog is registered under
    /// is returned with it.
    fn target(&self, fn_name: &str, exprs: &[Expr]) -> DFResult<Target> {
        let (table_args, catalog) = split_catalog_arg(exprs);
        let (namespace, table_name) = parse_two_string_args(fn_name, &table_args)?;
        let (catalog, catalog_name) = match self {
            Self::Fixed(fixed) => (Arc::clone(fixed), None),
            Self::Resolver(resolve) => {
                let (resolved, registered) = resolve(catalog)?;
                (resolved, catalog.map(|_| registered))
            }
        };
        Ok((catalog, catalog_name, ident_for(&namespace, &table_name)))
    }
}

/// What [`CatalogSource::target`] resolves: the catalog, the name the call
/// gave it, and the table.
type Target = (Arc<SessionCatalog>, Option<String>, TableIdent);

// ─────────────────────────────────────────────────────────────────────────────
// Shared argument parsing
// ─────────────────────────────────────────────────────────────────────────────

/// A call's `(namespace, table)` arguments and its optional trailing catalog
/// name.
fn split_catalog_arg(exprs: &[Expr]) -> (Vec<Expr>, Option<&str>) {
    match exprs {
        [ns, table, Expr::Literal(ScalarValue::Utf8(Some(c)) | ScalarValue::LargeUtf8(Some(c)), _)] => {
            (vec![ns.clone(), table.clone()], Some(c.as_str()))
        }
        _ => (exprs.to_vec(), None),
    }
}

/// Parse `(namespace, table_name)` positional string literals from a TVF call.
fn parse_two_string_args(fn_name: &str, exprs: &[Expr]) -> DFResult<(String, String)> {
    let extract = |pos: usize, label: &str| -> DFResult<String> {
        match exprs.get(pos) {
            Some(Expr::Literal(ScalarValue::Utf8(Some(s)), _))
            | Some(Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _)) => Ok(s.clone()),
            Some(_) => plan_err!("{fn_name}: argument {pos} ({label}) must be a non-null string literal"),
            None => plan_err!("{fn_name}: requires exactly 2 arguments (namespace, table_name); argument {pos} ({label}) is missing"),
        }
    };
    if exprs.len() != 2 {
        return plan_err!(
            "{fn_name}: requires exactly 2 arguments (namespace, table_name), got {}",
            exprs.len()
        );
    }
    Ok((extract(0, "namespace")?, extract(1, "table_name")?))
}

// ─────────────────────────────────────────────────────────────────────────────
// table_snapshots
// ─────────────────────────────────────────────────────────────────────────────

/// Schema for `table_snapshots()` output.
///
/// Matches Trino's `$snapshots` metadata table: column names, order, and the
/// `committed_at` timestamp type, so Trino/Iceberg clients that reference
/// `committed_at` / `parent_id` resolve them (#320). The previous schema
/// exposed iceberg-rust's raw field names (`parent_snapshot_id`,
/// `timestamp_ms`) plus engine-internal extras (`sequence_number`,
/// `is_current_snapshot`) that no Trino client expects. Trino types `summary`
/// as `map(varchar, varchar)`; SQE emits a compact JSON string, the one
/// remaining shape difference.
fn snapshots_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new(
            "committed_at",
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            false,
        ),
        Field::new("snapshot_id", DataType::Int64, false),
        Field::new("parent_id", DataType::Int64, true),
        Field::new("operation", DataType::Utf8, false),
        Field::new("manifest_list", DataType::Utf8, false),
        Field::new("summary", DataType::Utf8, false),
    ]))
}

/// DataFusion TVF: `table_snapshots('namespace', 'table_name')`
///
/// Returns one row per Iceberg snapshot for the given table.
#[derive(Debug)]
pub struct TableSnapshotsFunction {
    catalogs: CatalogSource,
}

impl TableSnapshotsFunction {
    pub fn new(session_catalog: Arc<SessionCatalog>) -> Self {
        Self {
            catalogs: CatalogSource::Fixed(session_catalog),
        }
    }

    /// Load the target from the catalog `resolve` picks.
    pub fn with_catalog_resolver(resolve: MetadataCatalogResolver) -> Self {
        Self {
            catalogs: CatalogSource::Resolver(resolve),
        }
    }
}

impl TableFunctionImpl for TableSnapshotsFunction {
    fn call(&self, exprs: &[Expr]) -> DFResult<Arc<dyn TableProvider>> {
        let (catalog, catalog_name, ident) = self.catalogs.target("table_snapshots", exprs)?;
        Ok(Arc::new(IcebergMetadataProvider {
            schema: snapshots_schema(),
            catalog,
            catalog_name,
            ident,
            kind: MetadataKind::Snapshots,
            policy: None,
        }))
    }
}

/// Render a snapshot summary's additional properties as a JSON object.
///
/// Keys are sorted so the output is deterministic (the source is a
/// `HashMap`). `serde_json` escapes quotes, backslashes and control
/// characters, so the result parses for any key and value another writer
/// stored.
fn summary_json(props: &HashMap<String, String>) -> String {
    let sorted: std::collections::BTreeMap<&str, &str> = props
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    // A map of strings always serializes; fall back to `{}` rather than panic.
    serde_json::to_string(&sorted).unwrap_or_else(|_| "{}".to_string())
}

fn build_snapshots_batch(table: &Table, schema: &SchemaRef) -> DFResult<RecordBatch> {
    let metadata = table.metadata();

    // committed_at is built as a Vec of epoch-millis and finished into a
    // timezone-stamped TimestampMillisecondArray to match the schema's UTC tz.
    let mut committed_at_ms: Vec<i64> = Vec::new();
    let mut snapshot_id_b = Int64Builder::new();
    let mut parent_id_b = Int64Builder::new();
    let mut operation_b = StringBuilder::new();
    let mut manifest_list_b = StringBuilder::new();
    let mut summary_b = StringBuilder::new();

    // An open transaction's snapshots stay unlisted until COMMIT (#821).
    let private = crate::txn::txn_private_snapshots(metadata);
    for snap in metadata.snapshots() {
        if private.contains(&snap.snapshot_id()) {
            continue;
        }
        committed_at_ms.push(snap.timestamp_ms());
        snapshot_id_b.append_value(snap.snapshot_id());

        match snap.parent_snapshot_id() {
            Some(pid) => parent_id_b.append_value(pid),
            None => parent_id_b.append_null(),
        }

        operation_b.append_value(snap.summary().operation.as_str());
        manifest_list_b.append_value(snap.manifest_list());

        // Serialize additional_properties as a compact JSON object
        summary_b.append_value(summary_json(&snap.summary().additional_properties));
    }

    let committed_at = TimestampMillisecondArray::from(committed_at_ms).with_timezone("UTC");

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(committed_at) as ArrayRef,
            Arc::new(snapshot_id_b.finish()) as ArrayRef,
            Arc::new(parent_id_b.finish()) as ArrayRef,
            Arc::new(operation_b.finish()) as ArrayRef,
            Arc::new(manifest_list_b.finish()) as ArrayRef,
            Arc::new(summary_b.finish()) as ArrayRef,
        ],
    )?;

    Ok(batch)
}

// ─────────────────────────────────────────────────────────────────────────────
// table_manifests
// ─────────────────────────────────────────────────────────────────────────────

/// Schema for `table_manifests()` output.
fn manifests_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("manifest_path", DataType::Utf8, false),
        Field::new("manifest_length", DataType::Int64, false),
        Field::new("partition_spec_id", DataType::Int64, false),
        Field::new("added_snapshot_id", DataType::Int64, false),
        Field::new("added_data_files_count", DataType::Int64, true),
        Field::new("existing_data_files_count", DataType::Int64, true),
        Field::new("deleted_data_files_count", DataType::Int64, true),
        Field::new("added_rows_count", DataType::Int64, true),
        Field::new("existing_rows_count", DataType::Int64, true),
        Field::new("deleted_rows_count", DataType::Int64, true),
    ]))
}

/// DataFusion TVF: `table_manifests('namespace', 'table_name')`
///
/// Returns one row per manifest file in the current snapshot's manifest list.
/// If the table has no current snapshot the result is empty.
#[derive(Debug)]
pub struct TableManifestsFunction {
    catalogs: CatalogSource,
}

impl TableManifestsFunction {
    pub fn new(session_catalog: Arc<SessionCatalog>) -> Self {
        Self {
            catalogs: CatalogSource::Fixed(session_catalog),
        }
    }

    /// Load the target from the catalog `resolve` picks.
    pub fn with_catalog_resolver(resolve: MetadataCatalogResolver) -> Self {
        Self {
            catalogs: CatalogSource::Resolver(resolve),
        }
    }
}

impl TableFunctionImpl for TableManifestsFunction {
    fn call(&self, exprs: &[Expr]) -> DFResult<Arc<dyn TableProvider>> {
        let (catalog, catalog_name, ident) = self.catalogs.target("table_manifests", exprs)?;
        Ok(Arc::new(IcebergMetadataProvider {
            schema: manifests_schema(),
            catalog,
            catalog_name,
            ident,
            kind: MetadataKind::Manifests,
            policy: None,
        }))
    }
}

async fn build_manifests_batch(table: &Table, schema: &SchemaRef) -> DFResult<RecordBatch> {
    let metadata = table.metadata();

    let mut manifest_path_b = StringBuilder::new();
    let mut manifest_length_b = Int64Builder::new();
    let mut partition_spec_id_b = Int64Builder::new();
    let mut added_snapshot_id_b = Int64Builder::new();
    let mut added_files_b = Int64Builder::new();
    let mut existing_files_b = Int64Builder::new();
    let mut deleted_files_b = Int64Builder::new();
    let mut added_rows_b = Int64Builder::new();
    let mut existing_rows_b = Int64Builder::new();
    let mut deleted_rows_b = Int64Builder::new();

    if let Some(snapshot) = metadata.current_snapshot() {
        match table.manifest_list_reader(snapshot).load().await {
            Ok(manifest_list) => {
                for mf in manifest_list.entries() {
                    manifest_path_b.append_value(&mf.manifest_path);
                    manifest_length_b.append_value(mf.manifest_length);
                    partition_spec_id_b.append_value(mf.partition_spec_id as i64);
                    added_snapshot_id_b.append_value(mf.added_snapshot_id);

                    match mf.added_files_count {
                        Some(c) => added_files_b.append_value(c as i64),
                        None => added_files_b.append_null(),
                    }
                    match mf.existing_files_count {
                        Some(c) => existing_files_b.append_value(c as i64),
                        None => existing_files_b.append_null(),
                    }
                    match mf.deleted_files_count {
                        Some(c) => deleted_files_b.append_value(c as i64),
                        None => deleted_files_b.append_null(),
                    }
                    match mf.added_rows_count {
                        Some(c) => added_rows_b.append_value(c as i64),
                        None => added_rows_b.append_null(),
                    }
                    match mf.existing_rows_count {
                        Some(c) => existing_rows_b.append_value(c as i64),
                        None => existing_rows_b.append_null(),
                    }
                    match mf.deleted_rows_count {
                        Some(c) => deleted_rows_b.append_value(c as i64),
                        None => deleted_rows_b.append_null(),
                    }
                }
            }
            Err(e) => {
                warn!(
                    table = %table.identifier(),
                    error = %e,
                    "table_manifests: failed to load manifest list; returning empty result"
                );
                // Return empty table rather than error — the function signature remains valid.
            }
        }
    }
    // If there is no current snapshot the result is empty (no rows appended).

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(manifest_path_b.finish()) as ArrayRef,
            Arc::new(manifest_length_b.finish()) as ArrayRef,
            Arc::new(partition_spec_id_b.finish()) as ArrayRef,
            Arc::new(added_snapshot_id_b.finish()) as ArrayRef,
            Arc::new(added_files_b.finish()) as ArrayRef,
            Arc::new(existing_files_b.finish()) as ArrayRef,
            Arc::new(deleted_files_b.finish()) as ArrayRef,
            Arc::new(added_rows_b.finish()) as ArrayRef,
            Arc::new(existing_rows_b.finish()) as ArrayRef,
            Arc::new(deleted_rows_b.finish()) as ArrayRef,
        ],
    )?;

    Ok(batch)
}

// ─────────────────────────────────────────────────────────────────────────────
// table_history
// ─────────────────────────────────────────────────────────────────────────────

/// Schema for `table_history()` output.
fn history_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("made_current_at", DataType::Int64, false),
        Field::new("snapshot_id", DataType::Int64, false),
        Field::new("parent_id", DataType::Int64, true),
        Field::new("is_current_ancestor", DataType::Boolean, false),
    ]))
}

/// DataFusion TVF: `table_history('namespace', 'table_name')`
///
/// Returns one row per entry in the Iceberg snapshot log (the history of which
/// snapshot was current at each point in time). Mirrors the output of Trino's
/// `$history` metadata table.
#[derive(Debug)]
pub struct TableHistoryFunction {
    catalogs: CatalogSource,
}

impl TableHistoryFunction {
    pub fn new(session_catalog: Arc<SessionCatalog>) -> Self {
        Self {
            catalogs: CatalogSource::Fixed(session_catalog),
        }
    }

    /// Load the target from the catalog `resolve` picks.
    pub fn with_catalog_resolver(resolve: MetadataCatalogResolver) -> Self {
        Self {
            catalogs: CatalogSource::Resolver(resolve),
        }
    }
}

impl TableFunctionImpl for TableHistoryFunction {
    fn call(&self, exprs: &[Expr]) -> DFResult<Arc<dyn TableProvider>> {
        let (catalog, catalog_name, ident) = self.catalogs.target("table_history", exprs)?;
        Ok(Arc::new(IcebergMetadataProvider {
            schema: history_schema(),
            catalog,
            catalog_name,
            ident,
            kind: MetadataKind::History,
            policy: None,
        }))
    }
}

fn build_history_batch(table: &Table, schema: &SchemaRef) -> DFResult<RecordBatch> {
    let metadata = table.metadata();

    // Build a set of snapshot IDs that are ancestors of the current snapshot.
    // Walk the parent chain from the current snapshot to the root.
    let ancestor_ids: std::collections::HashSet<i64> = {
        let mut ids = std::collections::HashSet::new();
        let mut cursor = metadata.current_snapshot().map(|s| s.snapshot_id());
        while let Some(sid) = cursor {
            ids.insert(sid);
            cursor = metadata
                .snapshot_by_id(sid)
                .and_then(|s| s.parent_snapshot_id());
        }
        ids
    };

    let mut made_current_at_b = Int64Builder::new();
    let mut snapshot_id_b = Int64Builder::new();
    let mut parent_id_b = Int64Builder::new();
    let mut is_current_ancestor_b = arrow_array::builder::BooleanBuilder::new();

    // The snapshot log records when each snapshot became current.
    for log_entry in metadata.history() {
        let sid = log_entry.snapshot_id;
        made_current_at_b.append_value(log_entry.timestamp_ms);
        snapshot_id_b.append_value(sid);

        let parent_id = metadata
            .snapshot_by_id(sid)
            .and_then(|s| s.parent_snapshot_id());
        match parent_id {
            Some(pid) => parent_id_b.append_value(pid),
            None => parent_id_b.append_null(),
        }

        is_current_ancestor_b.append_value(ancestor_ids.contains(&sid));
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(made_current_at_b.finish()) as ArrayRef,
            Arc::new(snapshot_id_b.finish()) as ArrayRef,
            Arc::new(parent_id_b.finish()) as ArrayRef,
            Arc::new(is_current_ancestor_b.finish()) as ArrayRef,
        ],
    )?;

    Ok(batch)
}

// ─────────────────────────────────────────────────────────────────────────────
// table_files
// ─────────────────────────────────────────────────────────────────────────────

/// Schema for `table_files()` output.
fn files_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("file_path", DataType::Utf8, false),
        Field::new("file_format", DataType::Utf8, false),
        // Nullable: withheld when a row filter governs the caller.
        Field::new("record_count", DataType::Int64, true),
        Field::new("file_size_in_bytes", DataType::Int64, false),
        Field::new("column_sizes", DataType::Utf8, true),
        Field::new("value_counts", DataType::Utf8, true),
        Field::new("null_value_counts", DataType::Utf8, true),
        Field::new("partition", DataType::Utf8, false),
        // Per-file column bounds as JSON maps of {field_id: value}. These let a
        // user verify a compaction/sort produced a prunable layout: after a sort
        // compaction the output files should carry disjoint [lower, upper]
        // ranges on the sort column. Values render via Datum's Display, so
        // numbers are bare and strings are quoted (both valid JSON values).
        Field::new("lower_bounds", DataType::Utf8, true),
        Field::new("upper_bounds", DataType::Utf8, true),
        // Iceberg's content type (data_file field 134), as in Spark's `files`
        // and Trino's `$files`: 0 data, 1 position deletes (a V3 deletion
        // vector is a position delete stored in Puffin), 2 equality deletes.
        // The names below follow those tables. Appended, not first as there,
        // so positional readers of the older ten columns keep working.
        Field::new("content", DataType::Int32, false),
        // Delete files only: the data file a position delete or deletion
        // vector applies to, where the writer recorded one.
        Field::new("referenced_data_file", DataType::Utf8, true),
        // Deletion vectors only: the blob's offset and length in the Puffin file.
        Field::new("content_offset", DataType::Int64, true),
        Field::new("content_size_in_bytes", DataType::Int64, true),
        // Equality deletes only: the field ids the delete matches on, as a
        // JSON array.
        Field::new("equality_ids", DataType::Utf8, true),
        // The partition spec `partition` was written under.
        Field::new("spec_id", DataType::Int32, false),
    ]))
}

/// DataFusion TVF: `table_files('namespace', 'table_name')`
///
/// Returns one row per live content file in the current snapshot: data
/// files, position delete files, deletion vectors and equality delete
/// files, told apart by `content` (0, 1, 2). `WHERE content = 0` gives the
/// data files alone. Column-level statistics (sizes, value counts) are
/// serialised as JSON strings.
#[derive(Debug)]
pub struct TableFilesFunction {
    catalogs: CatalogSource,
    policy: Option<MetadataPolicy>,
}

impl TableFilesFunction {
    pub fn new(session_catalog: Arc<SessionCatalog>) -> Self {
        Self {
            catalogs: CatalogSource::Fixed(session_catalog),
            policy: None,
        }
    }

    /// Load the target from the catalog `resolve` picks.
    pub fn with_catalog_resolver(resolve: MetadataCatalogResolver) -> Self {
        Self {
            catalogs: CatalogSource::Resolver(resolve),
            policy: None,
        }
    }

    /// Withhold statistics the caller's policy governs (see module doc).
    pub fn with_policy(mut self, policy: Option<MetadataPolicy>) -> Self {
        self.policy = policy;
        self
    }
}

impl TableFunctionImpl for TableFilesFunction {
    fn call(&self, exprs: &[Expr]) -> DFResult<Arc<dyn TableProvider>> {
        let (catalog, catalog_name, ident) = self.catalogs.target("table_files", exprs)?;
        Ok(Arc::new(IcebergMetadataProvider {
            schema: files_schema(),
            catalog,
            catalog_name,
            ident,
            kind: MetadataKind::Files,
            policy: self
                .policy
                .as_ref()
                .map(|p| p.for_catalog(split_catalog_arg(exprs).1)),
        }))
    }
}

fn u64_to_i64_saturating(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

/// Serialize a `HashMap<i32, u64>` to a compact JSON string like
/// `{"1":100,"2":200}`, keeping only the field ids `keep` accepts.
fn int_map_to_json(map: &HashMap<i32, u64>, keep: impl Fn(i32) -> bool) -> String {
    let pairs: Vec<String> = map
        .iter()
        .filter(|(k, _)| keep(**k))
        .map(|(k, v)| format!("\"{}\":{}", k, v))
        .collect();
    format!("{{{}}}", pairs.join(","))
}

/// Serialise a `{field_id: Datum}` bound map to a JSON object, keeping only
/// the field ids `keep` accepts. Keys are sorted for deterministic output.
fn bounds_map_to_json(
    map: &HashMap<i32, iceberg::spec::Datum>,
    keep: impl Fn(i32) -> bool,
) -> String {
    let mut pairs: Vec<String> = map
        .iter()
        .filter(|(k, _)| keep(**k))
        .map(|(k, v)| format!("\"{}\":{}", k, datum_json(v)))
        .collect();
    pairs.sort();
    format!("{{{}}}", pairs.join(","))
}

/// One bound as a JSON value. Booleans, integers, decimals and finite floats
/// are bare numbers; everything else is a JSON string: string bounds escaped,
/// and date, time, timestamp, UUID, binary (uppercase hex) and NaN / inf
/// bounds in Datum's Display form, which leaves them unquoted.
fn datum_json(d: &iceberg::spec::Datum) -> String {
    use iceberg::spec::{PrimitiveLiteral as L, PrimitiveType as T};
    match (d.data_type(), d.literal()) {
        (_, L::Boolean(_))
        | (T::Int, L::Int(_))
        | (T::Long, L::Long(_))
        | (T::Decimal { .. }, L::Int128(_)) => d.to_string(),
        (_, L::Float(v)) if v.is_finite() => d.to_string(),
        (_, L::Double(v)) if v.is_finite() => d.to_string(),
        (_, L::String(s)) => serde_json::Value::from(s.as_str()).to_string(),
        _ => serde_json::Value::from(d.to_string()).to_string(),
    }
}

/// Render a data file's partition tuple as a JSON array `[v1,v2,...]`, with
/// the value of every partition field with a source column `gov` governs
/// shown as `null`. A multi-argument field (sqe#864) has several sources;
/// any one hides it.
fn partition_key(table: &Table, df: &iceberg::spec::DataFile, gov: &StatsGovernance) -> String {
    let metadata = table.metadata();
    let schema = metadata.current_schema();
    let spec = metadata.partition_spec_by_id(df.partition_spec_id());
    let partition_type = spec.and_then(|s| s.partition_type(schema).ok());
    let parts: Vec<String> = df
        .partition()
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            if partition_field_governed(spec.map(|s| s.as_ref()), i, schema, gov) {
                return "null".to_string();
            }
            let ty = partition_type.as_ref().and_then(|t| t.fields().get(i));
            f.as_ref()
                .map_or("null".to_string(), |v| partition_value_json(v, ty))
        })
        .collect();
    format!("[{}]", parts.join(","))
}

/// One partition value in the Iceberg spec's single-value JSON form (dates
/// as `"2026-10-26"`, binary as hex, decimals as strings). A value whose
/// type is unknown or does not match becomes its Debug form as a JSON string.
fn partition_value_json(
    v: &iceberg::spec::Literal,
    field: Option<&iceberg::spec::NestedFieldRef>,
) -> String {
    field
        .and_then(|f| v.clone().try_into_json(&f.field_type).ok())
        .unwrap_or_else(|| serde_json::Value::from(format!("{v:?}")))
        .to_string()
}

/// Whether `gov` governs a source column of partition field `i` of `spec`.
/// A field missing from the spec has no known source, which `governs` treats
/// as governed whenever any column is.
fn partition_field_governed(
    spec: Option<&iceberg::spec::PartitionSpec>,
    i: usize,
    schema: &iceberg::spec::Schema,
    gov: &StatsGovernance,
) -> bool {
    match spec.and_then(|s| s.fields().get(i).map(|pf| (s, pf))) {
        Some((s, pf)) => s
            .source_ids(pf)
            .into_iter()
            .any(|id| gov.governs(schema.name_by_field_id(id))),
        None => gov.governs(None),
    }
}

async fn build_files_batch(
    table: &Table,
    schema: &SchemaRef,
    gov: &StatsGovernance,
) -> DFResult<RecordBatch> {
    use iceberg::spec::ManifestStatus;

    let metadata = table.metadata();
    let table_schema = metadata.current_schema();
    let keep = |field_id: i32| !gov.governs(table_schema.name_by_field_id(field_id));

    let mut file_path_b = StringBuilder::new();
    let mut file_format_b = StringBuilder::new();
    let mut record_count_b = Int64Builder::new();
    let mut file_size_b = Int64Builder::new();
    let mut column_sizes_b = StringBuilder::new();
    let mut value_counts_b = StringBuilder::new();
    let mut null_value_counts_b = StringBuilder::new();
    let mut partition_b = StringBuilder::new();
    let mut lower_bounds_b = StringBuilder::new();
    let mut upper_bounds_b = StringBuilder::new();
    let mut content_b = Int32Builder::new();
    let mut referenced_data_file_b = StringBuilder::new();
    let mut content_offset_b = Int64Builder::new();
    let mut content_size_b = Int64Builder::new();
    let mut equality_ids_b = StringBuilder::new();
    let mut spec_id_b = Int32Builder::new();

    if let Some(snapshot) = metadata.current_snapshot() {
        match table.manifest_list_reader(snapshot).load().await {
            Ok(manifest_list) => {
                for mf in manifest_list.entries() {
                    match mf.load_manifest(table.file_io()).await {
                        Ok(manifest) => {
                            for entry in manifest.entries() {
                                if entry.status() == ManifestStatus::Deleted {
                                    continue;
                                }
                                let df = entry.data_file();

                                content_b.append_value(df.content_type() as i32);
                                referenced_data_file_b.append_option(df.referenced_data_file());
                                content_offset_b.append_option(df.content_offset());
                                content_size_b.append_option(df.content_size_in_bytes());
                                equality_ids_b.append_option(df.equality_ids().map(|ids| {
                                    let ids: Vec<String> = ids.iter().map(i32::to_string).collect();
                                    format!("[{}]", ids.join(","))
                                }));
                                spec_id_b.append_value(df.partition_spec_id());

                                file_path_b.append_value(df.file_path());
                                file_format_b.append_value(format!("{:?}", df.file_format()));
                                if gov.all {
                                    record_count_b.append_null();
                                } else {
                                    record_count_b
                                        .append_value(u64_to_i64_saturating(df.record_count()));
                                }
                                file_size_b
                                    .append_value(u64_to_i64_saturating(df.file_size_in_bytes()));

                                column_sizes_b
                                    .append_value(int_map_to_json(df.column_sizes(), keep));
                                value_counts_b
                                    .append_value(int_map_to_json(df.value_counts(), keep));
                                null_value_counts_b
                                    .append_value(int_map_to_json(df.null_value_counts(), keep));

                                partition_b.append_value(partition_key(table, df, gov));

                                lower_bounds_b
                                    .append_value(bounds_map_to_json(df.lower_bounds(), keep));
                                upper_bounds_b
                                    .append_value(bounds_map_to_json(df.upper_bounds(), keep));
                            }
                        }
                        Err(e) => {
                            warn!(
                                table = %table.identifier(),
                                error = %e,
                                "table_files: failed to load manifest; skipping"
                            );
                        }
                    }
                }
            }
            Err(e) => {
                warn!(
                    table = %table.identifier(),
                    error = %e,
                    "table_files: failed to load manifest list; returning empty result"
                );
            }
        }
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(file_path_b.finish()) as ArrayRef,
            Arc::new(file_format_b.finish()) as ArrayRef,
            Arc::new(record_count_b.finish()) as ArrayRef,
            Arc::new(file_size_b.finish()) as ArrayRef,
            Arc::new(column_sizes_b.finish()) as ArrayRef,
            Arc::new(value_counts_b.finish()) as ArrayRef,
            Arc::new(null_value_counts_b.finish()) as ArrayRef,
            Arc::new(partition_b.finish()) as ArrayRef,
            Arc::new(lower_bounds_b.finish()) as ArrayRef,
            Arc::new(upper_bounds_b.finish()) as ArrayRef,
            Arc::new(content_b.finish()) as ArrayRef,
            Arc::new(referenced_data_file_b.finish()) as ArrayRef,
            Arc::new(content_offset_b.finish()) as ArrayRef,
            Arc::new(content_size_b.finish()) as ArrayRef,
            Arc::new(equality_ids_b.finish()) as ArrayRef,
            Arc::new(spec_id_b.finish()) as ArrayRef,
        ],
    )?;

    Ok(batch)
}

// ─────────────────────────────────────────────────────────────────────────────
// table_partitions
// ─────────────────────────────────────────────────────────────────────────────

/// Schema for `table_partitions()` output.
fn partitions_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("partition", DataType::Utf8, false),
        // Nullable: withheld when a row filter governs the caller.
        Field::new("record_count", DataType::Int64, true),
        Field::new("file_count", DataType::Int64, false),
        Field::new("total_size", DataType::Int64, false),
    ]))
}

/// DataFusion TVF: `table_partitions('namespace', 'table_name')`
///
/// Returns one row per distinct partition in the current snapshot, with
/// aggregated record count, file count, and total size.
#[derive(Debug)]
pub struct TablePartitionsFunction {
    catalogs: CatalogSource,
    policy: Option<MetadataPolicy>,
}

impl TablePartitionsFunction {
    pub fn new(session_catalog: Arc<SessionCatalog>) -> Self {
        Self {
            catalogs: CatalogSource::Fixed(session_catalog),
            policy: None,
        }
    }

    /// Load the target from the catalog `resolve` picks.
    pub fn with_catalog_resolver(resolve: MetadataCatalogResolver) -> Self {
        Self {
            catalogs: CatalogSource::Resolver(resolve),
            policy: None,
        }
    }

    /// Withhold partition values and counts the caller's policy governs
    /// (see module doc).
    pub fn with_policy(mut self, policy: Option<MetadataPolicy>) -> Self {
        self.policy = policy;
        self
    }
}

impl TableFunctionImpl for TablePartitionsFunction {
    fn call(&self, exprs: &[Expr]) -> DFResult<Arc<dyn TableProvider>> {
        let (catalog, catalog_name, ident) = self.catalogs.target("table_partitions", exprs)?;
        Ok(Arc::new(IcebergMetadataProvider {
            schema: partitions_schema(),
            catalog,
            catalog_name,
            ident,
            kind: MetadataKind::Partitions,
            policy: self
                .policy
                .as_ref()
                .map(|p| p.for_catalog(split_catalog_arg(exprs).1)),
        }))
    }
}

async fn build_partitions_batch(
    table: &Table,
    schema: &SchemaRef,
    gov: &StatsGovernance,
) -> DFResult<RecordBatch> {
    use iceberg::spec::{DataContentType, ManifestStatus};

    let metadata = table.metadata();

    // Aggregate stats per partition key (serialised as string)
    let mut partition_stats: std::collections::BTreeMap<String, (i64, i64, i64)> =
        std::collections::BTreeMap::new(); // key → (record_count, file_count, total_size)

    if let Some(snapshot) = metadata.current_snapshot() {
        match table.manifest_list_reader(snapshot).load().await {
            Ok(manifest_list) => {
                for mf in manifest_list.entries() {
                    match mf.load_manifest(table.file_io()).await {
                        Ok(manifest) => {
                            for entry in manifest.entries() {
                                if entry.status() == ManifestStatus::Deleted {
                                    continue;
                                }
                                let df = entry.data_file();
                                if df.content_type() != DataContentType::Data {
                                    continue;
                                }

                                let entry_stats = partition_stats
                                    .entry(partition_key(table, df, gov))
                                    .or_insert((0, 0, 0));
                                entry_stats.0 = entry_stats
                                    .0
                                    .saturating_add(u64_to_i64_saturating(df.record_count()));
                                entry_stats.1 += 1;
                                entry_stats.2 = entry_stats
                                    .2
                                    .saturating_add(u64_to_i64_saturating(df.file_size_in_bytes()));
                            }
                        }
                        Err(e) => {
                            warn!(
                                table = %table.identifier(),
                                error = %e,
                                "table_partitions: failed to load manifest; skipping"
                            );
                        }
                    }
                }
            }
            Err(e) => {
                warn!(
                    table = %table.identifier(),
                    error = %e,
                    "table_partitions: failed to load manifest list; returning empty result"
                );
            }
        }
    }

    let mut partition_b = StringBuilder::new();
    let mut record_count_b = Int64Builder::new();
    let mut file_count_b = Int64Builder::new();
    let mut total_size_b = Int64Builder::new();

    for (key, (records, files, size)) in &partition_stats {
        partition_b.append_value(key);
        if gov.all {
            record_count_b.append_null();
        } else {
            record_count_b.append_value(*records);
        }
        file_count_b.append_value(*files);
        total_size_b.append_value(*size);
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(partition_b.finish()) as ArrayRef,
            Arc::new(record_count_b.finish()) as ArrayRef,
            Arc::new(file_count_b.finish()) as ArrayRef,
            Arc::new(total_size_b.finish()) as ArrayRef,
        ],
    )?;

    Ok(batch)
}

// ─────────────────────────────────────────────────────────────────────────────
// table_refs
// ─────────────────────────────────────────────────────────────────────────────

/// Schema for `table_refs()` output.
fn refs_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, false),
        Field::new("type", DataType::Utf8, false),
        Field::new("snapshot_id", DataType::Int64, false),
        Field::new("max_reference_age_in_ms", DataType::Int64, true),
    ]))
}

/// DataFusion TVF: `table_refs('namespace', 'table_name')`
///
/// Returns one row per named reference (branch or tag) on the table.
/// Since `refs` is not publicly iterable in this iceberg-rust fork, we
/// expose the well-known reference names by probing `snapshot_for_ref`.
/// At minimum the `main` branch is always reported when it exists.
#[derive(Debug)]
pub struct TableRefsFunction {
    catalogs: CatalogSource,
}

impl TableRefsFunction {
    pub fn new(session_catalog: Arc<SessionCatalog>) -> Self {
        Self {
            catalogs: CatalogSource::Fixed(session_catalog),
        }
    }

    /// Load the target from the catalog `resolve` picks.
    pub fn with_catalog_resolver(resolve: MetadataCatalogResolver) -> Self {
        Self {
            catalogs: CatalogSource::Resolver(resolve),
        }
    }
}

impl TableFunctionImpl for TableRefsFunction {
    fn call(&self, exprs: &[Expr]) -> DFResult<Arc<dyn TableProvider>> {
        let (catalog, catalog_name, ident) = self.catalogs.target("table_refs", exprs)?;
        Ok(Arc::new(IcebergMetadataProvider {
            schema: refs_schema(),
            catalog,
            catalog_name,
            ident,
            kind: MetadataKind::Refs,
            policy: None,
        }))
    }
}

fn build_refs_batch(table: &Table, schema: &SchemaRef) -> DFResult<RecordBatch> {
    let metadata = table.metadata();

    let mut name_b = StringBuilder::new();
    let mut type_b = StringBuilder::new();
    let mut snapshot_id_b = Int64Builder::new();
    let mut max_age_b = Int64Builder::new();

    // The iceberg-rust fork exposes `snapshot_for_ref(name)` which returns
    // Arc<Snapshot> but does not expose the retention policy. We probe well-known
    // ref names and report "BRANCH" for everything (the main use case).
    // Iceberg's default branch is always "main".
    let well_known_refs = ["main", "trunk", "master", "branch-0", "v1", "v2", "latest"];
    let mut found = false;
    for ref_name in &well_known_refs {
        if let Some(snap_ref) = metadata.snapshot_for_ref(ref_name) {
            name_b.append_value(ref_name);
            // We can't distinguish branches from tags without the private `refs` map,
            // so report BRANCH for all named refs (branches are the common case).
            type_b.append_value("BRANCH");
            snapshot_id_b.append_value(snap_ref.snapshot_id());
            max_age_b.append_null();
            found = true;
        }
    }

    // If no refs found from probing, fall back to reporting the current snapshot as "main".
    if !found {
        if let Some(current) = metadata.current_snapshot() {
            name_b.append_value("main");
            type_b.append_value("BRANCH");
            snapshot_id_b.append_value(current.snapshot_id());
            max_age_b.append_null();
        }
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(name_b.finish()) as ArrayRef,
            Arc::new(type_b.finish()) as ArrayRef,
            Arc::new(snapshot_id_b.finish()) as ArrayRef,
            Arc::new(max_age_b.finish()) as ArrayRef,
        ],
    )?;

    Ok(batch)
}

// ─────────────────────────────────────────────────────────────────────────────
// Tests
// ─────────────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::ScalarValue;

    fn str_literal(s: &str) -> Expr {
        Expr::Literal(ScalarValue::Utf8(Some(s.to_string())), None)
    }

    // ── summary_json ─────────────────────────────────────────────────────────

    fn summary_roundtrip(pairs: &[(&str, &str)]) -> (String, HashMap<String, String>) {
        let props: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        let out = summary_json(&props);
        let parsed: HashMap<String, String> =
            serde_json::from_str(&out).unwrap_or_else(|e| panic!("invalid JSON {out}: {e}"));
        (out, parsed)
    }

    #[test]
    fn summary_json_table() {
        // (label, pairs, chars that must not appear raw, exact output if fixed)
        type Row<'a> = (&'a str, Vec<(&'a str, &'a str)>, Vec<char>, Option<&'a str>);
        let rows: Vec<Row> = vec![
            (
                "summary_json_empty_is_empty_object",
                vec![],
                vec![],
                Some("{}"),
            ),
            (
                "summary_json_quotes_and_backslashes_roundtrip",
                vec![("copy.run", r#"C:\load\"x""#), (r#"k"ey\"#, r#"a\"b\\"#)],
                vec![],
                None,
            ),
            (
                "summary_json_control_characters_roundtrip",
                vec![("a", "line1\nline2\ttab\r"), ("b", "\u{1}\u{1f}x\u{0}")],
                vec!['\n', '\u{1}'],
                None,
            ),
            (
                "summary_json_non_ascii_roundtrip",
                vec![("café", "é"), ("lang", "日本語"), ("emoji", "🦀")],
                vec![],
                None,
            ),
            (
                // keys must be in byte order
                "summary_json_keys_are_sorted",
                vec![("zeta", "1"), ("alpha", "2"), ("mid", "3"), ("Beta", "4")],
                vec![],
                Some(r#"{"Beta":"4","alpha":"2","mid":"3","zeta":"1"}"#),
            ),
        ];
        let mut failures = Vec::new();
        for (label, pairs, forbidden, exact) in rows {
            let (out, parsed) = summary_roundtrip(&pairs);
            for c in forbidden {
                if out.contains(c) {
                    failures.push(format!("{label}: raw {c:?} leaked into JSON: {out:?}"));
                }
            }
            if let Some(exact) = exact {
                if out != exact {
                    failures.push(format!("{label}: {out} != {exact}"));
                }
            }
            for (k, v) in &pairs {
                if parsed.get(*k).map(String::as_str) != Some(*v) {
                    failures.push(format!("{label}: key {k:?} did not round-trip"));
                }
            }
            if parsed.len() != pairs.len() {
                failures.push(format!(
                    "{label}: {} keys, expected {}",
                    parsed.len(),
                    pairs.len()
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    // ── parse_two_string_args ────────────────────────────────────────────────

    #[test]
    fn parse_two_string_args_table() {
        // want: Ok((schema, table)) or Err(text the error must hold, if any)
        type Row<'a> = (
            &'a str,
            Vec<Expr>,
            Result<(&'a str, &'a str), Option<&'a str>>,
        );
        let rows: Vec<Row> = vec![
            (
                "test_parse_two_args_ok",
                vec![str_literal("my_schema"), str_literal("my_table")],
                Ok(("my_schema", "my_table")),
            ),
            (
                "test_parse_two_args_missing_second",
                vec![str_literal("only_one")],
                Err(Some("exactly 2 arguments")),
            ),
            (
                "test_parse_two_args_no_args",
                vec![],
                Err(Some("exactly 2 arguments")),
            ),
            (
                "test_parse_two_args_non_string_is_error",
                vec![
                    Expr::Literal(ScalarValue::Int64(Some(42)), None),
                    str_literal("table"),
                ],
                Err(None),
            ),
            (
                "test_parse_two_args_too_many",
                vec![str_literal("ns"), str_literal("tbl"), str_literal("extra")],
                Err(Some("exactly 2 arguments")),
            ),
        ];
        let mut failures = Vec::new();
        for (label, exprs, want) in rows {
            match (parse_two_string_args("test_fn", &exprs), want) {
                (Ok((ns, tbl)), Ok((wns, wtbl))) => {
                    if (ns.as_str(), tbl.as_str()) != (wns, wtbl) {
                        failures.push(format!("{label}: got ({ns}, {tbl})"));
                    }
                }
                (Err(e), Err(Some(needle))) => {
                    if !e.to_string().contains(needle) {
                        failures.push(format!("{label}: `{e}` lacks {needle}"));
                    }
                }
                (Err(_), Err(None)) => {}
                (Ok(_), Err(_)) => failures.push(format!("{label}: expected an error")),
                (Err(e), Ok(_)) => failures.push(format!("{label}: unexpected error {e}")),
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    // ── CatalogSource ────────────────────────────────────────────────────────

    /// A resolver that records the catalog name it was asked for and stops.
    fn recording_source() -> (CatalogSource, Arc<std::sync::Mutex<Vec<Option<String>>>>) {
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = Arc::clone(&seen);
        let source = CatalogSource::Resolver(Arc::new(move |catalog: Option<&str>| {
            record.lock().unwrap().push(catalog.map(str::to_string));
            Err(DataFusionError::Plan("resolver reached".to_string()))
        }));
        (source, seen)
    }

    #[test]
    fn third_argument_names_the_catalog() {
        let (source, seen) = recording_source();
        let exprs = vec![str_literal("ns"), str_literal("t"), str_literal("other")];
        let err = source.target("table_snapshots", &exprs).unwrap_err();
        assert!(err.to_string().contains("resolver reached"), "{err}");
        assert_eq!(*seen.lock().unwrap(), [Some("other".to_string())]);
    }

    #[test]
    fn two_arguments_ask_for_the_default_catalog() {
        let (source, seen) = recording_source();
        let exprs = vec![str_literal("ns"), str_literal("t")];
        source.target("table_snapshots", &exprs).unwrap_err();
        assert_eq!(*seen.lock().unwrap(), [None]);
    }

    /// The provider carries the name the catalog is registered under, which
    /// the policy rewriter keys on: `'sales'` matching catalog `Sales`
    /// case-insensitively records `Sales`. No argument, or a function bound
    /// to one catalog, records none. `call` is DataFusion's deprecated entry
    /// point; `call_with_args` delegates to it.
    #[test]
    #[allow(deprecated)]
    fn provider_records_the_registered_catalog_name() {
        let unconfigured = || {
            Arc::new(SessionCatalog::unconfigured(
                &sqe_core::config::StorageConfig::default(),
                None,
            ))
        };
        let resolver: MetadataCatalogResolver =
            Arc::new(move |_name: Option<&str>| Ok((unconfigured(), "Sales".to_string())));
        let f = TableFilesFunction::with_catalog_resolver(resolver);
        let named = f
            .call(&[str_literal("ns"), str_literal("t"), str_literal("sales")])
            .unwrap();
        assert_eq!(
            metadata_tvf_target(named.as_ref()),
            Some((Some("Sales".to_string()), "ns".to_string(), "t".to_string()))
        );
        let bare = f.call(&[str_literal("ns"), str_literal("t")]).unwrap();
        assert_eq!(metadata_tvf_target(bare.as_ref()).unwrap().0, None);

        let fixed = TableFilesFunction::new(Arc::new(SessionCatalog::unconfigured(
            &sqe_core::config::StorageConfig::default(),
            None,
        )));
        let ignored = fixed
            .call(&[str_literal("ns"), str_literal("t"), str_literal("sales")])
            .unwrap();
        assert_eq!(metadata_tvf_target(ignored.as_ref()).unwrap().0, None);
    }

    #[test]
    fn a_bad_table_argument_fails_before_the_resolver() {
        let (source, seen) = recording_source();
        let exprs = vec![str_literal("ns")];
        let err = source.target("table_snapshots", &exprs).unwrap_err();
        assert!(err.to_string().contains("exactly 2 arguments"), "{err}");
        assert!(seen.lock().unwrap().is_empty());
    }

    // ── snapshots_schema ─────────────────────────────────────────────────────

    #[test]
    fn snapshots_schema_matches_trino() {
        let schema = snapshots_schema();
        let mut failures = Vec::new();
        // Trino's $snapshots column names and order (#320).
        let expected = [
            "committed_at",
            "snapshot_id",
            "parent_id",
            "operation",
            "manifest_list",
            "summary",
        ];
        // test_snapshots_schema_column_count
        if schema.fields().len() != 6 {
            failures.push(format!("column count {}", schema.fields().len()));
        }
        // test_snapshots_schema_matches_trino_columns
        for (i, name) in expected.iter().enumerate() {
            if schema.field(i).name() != name {
                failures.push(format!(
                    "snapshots column {i} is {}",
                    schema.field(i).name()
                ));
            }
        }
        // committed_at is a UTC-stamped millisecond timestamp, matching Trino's
        // timestamp(3) with time zone (not raw epoch millis).
        if schema.field(0).data_type()
            != &DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into()))
        {
            failures.push("committed_at type".to_string());
        }
        // test_snapshots_schema_nullability: committed_at and snapshot_id
        // non-null; parent_id nullable (root snapshots have no parent).
        if schema.field(0).is_nullable() {
            failures.push("committed_at must be non-null".to_string());
        }
        if schema.field(1).is_nullable() {
            failures.push("snapshot_id must be non-null".to_string());
        }
        if !schema.field(2).is_nullable() {
            failures.push("parent_id must be nullable".to_string());
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    // ── manifests_schema ─────────────────────────────────────────────────────

    #[test]
    fn manifests_schema_shape() {
        let schema = manifests_schema();
        let mut failures = Vec::new();
        let expected = [
            "manifest_path",
            "manifest_length",
            "partition_spec_id",
            "added_snapshot_id",
            "added_data_files_count",
            "existing_data_files_count",
            "deleted_data_files_count",
            "added_rows_count",
            "existing_rows_count",
            "deleted_rows_count",
        ];
        // test_manifests_schema_column_count
        if schema.fields().len() != 10 {
            failures.push(format!("column count {}", schema.fields().len()));
        }
        // test_manifests_schema_column_names
        for (i, name) in expected.iter().enumerate() {
            if schema.field(i).name() != name {
                failures.push(format!(
                    "manifests column {i} is {}",
                    schema.field(i).name()
                ));
            }
        }
        // test_manifests_schema_required_columns_non_null: manifest_path,
        // manifest_length, partition_spec_id, added_snapshot_id are always
        // present; count columns are nullable (absent in older Iceberg formats).
        for i in 0..4 {
            if schema.field(i).is_nullable() {
                failures.push(format!("manifests column {i} must be non-null"));
            }
        }
        for i in 4..10 {
            if !schema.field(i).is_nullable() {
                failures.push(format!("manifests column {i} must be nullable"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    // ── policy governance of per-column statistics ───────────────────────────

    fn governed_schema() -> iceberg::spec::Schema {
        use iceberg::spec::{NestedField, PrimitiveType, StructType, Type};
        iceberg::spec::Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long))),
                Arc::new(NestedField::optional(2, "ssn", Type::Primitive(PrimitiveType::String))),
                Arc::new(NestedField::optional(
                    3,
                    "addr",
                    Type::Struct(StructType::new(vec![Arc::new(NestedField::optional(
                        4,
                        "city",
                        Type::Primitive(PrimitiveType::String),
                    ))])),
                )),
            ])
            .build()
            .unwrap()
    }

    fn bounds() -> HashMap<i32, iceberg::spec::Datum> {
        use iceberg::spec::Datum;
        HashMap::from([
            (1, Datum::long(7)),
            (2, Datum::string("123-45-6789")),
            (4, Datum::string("Utrecht")),
            (99, Datum::long(1)), // a dropped column's id
        ])
    }

    fn rendered(gov: &StatsGovernance) -> String {
        let schema = governed_schema();
        bounds_map_to_json(&bounds(), |id| !gov.governs(schema.name_by_field_id(id)))
    }

    #[test]
    fn test_no_policy_keeps_all_bounds() {
        let gov = StatsGovernance::from_policy(&ResolvedPolicy::default());
        let out = rendered(&gov);
        assert!(out.contains("123-45-6789") && out.contains("Utrecht") && out.contains("\"99\""));
        assert!(!gov.governs(None));
    }

    #[test]
    fn test_masked_and_restricted_columns_withhold_bounds_and_counts() {
        let mut policy = ResolvedPolicy::default();
        policy
            .column_masks
            .insert("SSN".to_string(), sqe_policy_api::MaskType::Nullify);
        policy.restricted_columns.push("addr".to_string());
        let gov = StatsGovernance::from_policy(&policy);

        let out = rendered(&gov);
        assert_eq!(out, "{\"1\":7}", "masked, restricted (nested) and unknown ids withheld");

        let schema = governed_schema();
        let counts = HashMap::from([(1, 10u64), (2, 10), (4, 3)]);
        let out = int_map_to_json(&counts, |id| !gov.governs(schema.name_by_field_id(id)));
        assert_eq!(out, "{\"1\":10}");
        assert!(!gov.all);
    }

    #[test]
    fn test_multi_argument_partition_field_governed_by_any_source() {
        // zorder over (id, ssn): ssn is masked, so the field's value is hidden
        // even though its first source, id, is not (sqe#864).
        let spec: iceberg::spec::PartitionSpec = serde_json::from_str(
            r#"{"spec-id":0,"fields":[
                {"source-ids":[1,2],"field-id":1000,"name":"z","transform":"zorder"},
                {"source-id":1,"field-id":1001,"name":"id_part","transform":"identity"}]}"#,
        )
        .unwrap();
        let schema = governed_schema();
        let mut policy = ResolvedPolicy::default();
        policy
            .column_masks
            .insert("ssn".to_string(), sqe_policy_api::MaskType::Nullify);
        let gov = StatsGovernance::from_policy(&policy);
        assert!(partition_field_governed(Some(&spec), 0, &schema, &gov));
        assert!(!partition_field_governed(Some(&spec), 1, &schema, &gov));
        assert!(
            partition_field_governed(Some(&spec), 2, &schema, &gov),
            "unknown field"
        );
        assert!(partition_field_governed(None, 0, &schema, &gov));

        let open = StatsGovernance::from_policy(&ResolvedPolicy::default());
        assert!(!partition_field_governed(Some(&spec), 0, &schema, &open));
    }

    #[test]
    fn test_row_filter_withholds_every_column() {
        let mut policy = ResolvedPolicy::default();
        policy
            .row_filters
            .push(datafusion::logical_expr::col("region").eq(datafusion::logical_expr::lit("NL")));
        let gov = StatsGovernance::from_policy(&policy);
        assert!(gov.all);
        assert_eq!(rendered(&gov), "{}");
        assert!(gov.governs(Some("id")));
    }

    #[test]
    fn test_bounds_json_is_valid_for_every_type() {
        use iceberg::spec::Datum;
        let map = HashMap::from([
            (1, Datum::bool(true)),
            (2, Datum::int(-3)),
            (3, Datum::long(7)),
            (4, Datum::decimal_from_str("-1.50").unwrap()),
            (5, Datum::double(2.5)),
            (6, Datum::double(f64::NAN)),
            (7, Datum::float(f32::NEG_INFINITY)),
            (8, Datum::string("a \"q\" \\ b")),
            (9, Datum::date_from_ymd(2026, 10, 26).unwrap()),
            (10, Datum::time_micros(1_000_000).unwrap()),
            (11, Datum::timestamp_micros(0)),
            (12, Datum::timestamptz_micros(0)),
            (13, Datum::uuid(uuid::Uuid::from_u128(1))),
            (14, Datum::binary([0x00, 0xAB])),
            (15, Datum::fixed([0x01])),
        ]);
        let out = bounds_map_to_json(&map, |_| true);
        let v: serde_json::Value =
            serde_json::from_str(&out).unwrap_or_else(|e| panic!("invalid JSON {out}: {e}"));

        assert_eq!(v["1"], serde_json::json!(true));
        assert_eq!(v["2"], serde_json::json!(-3));
        assert_eq!(v["3"], serde_json::json!(7));
        assert_eq!(v["4"], serde_json::json!(-1.5));
        assert_eq!(v["5"], serde_json::json!(2.5));
        assert_eq!(v["6"], serde_json::json!("NaN"));
        assert_eq!(v["7"], serde_json::json!("-inf"));
        assert_eq!(v["8"], serde_json::json!("a \"q\" \\ b"));
        assert_eq!(v["9"], serde_json::json!("2026-10-26"));
        assert_eq!(v["10"], serde_json::json!("00:00:01"));
        assert!(v["11"].as_str().unwrap().starts_with("1970-01-01"), "{out}");
        assert!(v["12"].as_str().unwrap().starts_with("1970-01-01"), "{out}");
        let uuid = "00000000-0000-0000-0000-000000000001";
        assert_eq!(v["13"], serde_json::json!(uuid));
        assert_eq!(v["14"], serde_json::json!("00AB"));
        assert_eq!(v["15"], serde_json::json!("01"));
        assert!(out.contains("\"4\":-1.50"), "decimal scale kept: {out}");
    }

    #[test]
    fn test_partition_values_render_as_json() {
        use iceberg::spec::{Literal, NestedField, PrimitiveType, Type};
        let field = |ty| Arc::new(NestedField::optional(1000, "p", Type::Primitive(ty)));
        let date = field(PrimitiveType::Date);
        let text = field(PrimitiveType::String);
        let long = field(PrimitiveType::Long);
        let bin = field(PrimitiveType::Binary);

        let json = |v: Literal, f| partition_value_json(&v, f);
        assert_eq!(json(Literal::date(0), Some(&date)), "\"1970-01-01\"");
        assert_eq!(json(Literal::string("a\"b"), Some(&text)), r#""a\"b""#);
        assert_eq!(json(Literal::long(7), Some(&long)), "7");
        assert_eq!(json(Literal::binary([0xAB]), Some(&bin)), "\"ab\"");
        // Unknown or mismatched type: still a JSON string.
        let parse = |s: String| serde_json::from_str::<serde_json::Value>(&s).unwrap();
        assert!(parse(json(Literal::int(3), None)).is_string());
        assert!(parse(json(Literal::int(3), Some(&text))).is_string());
    }

    #[test]
    fn test_record_count_nullable_for_row_filtered_callers() {
        assert!(files_schema()
            .field_with_name("record_count")
            .unwrap()
            .is_nullable());
        assert!(partitions_schema()
            .field_with_name("record_count")
            .unwrap()
            .is_nullable());
    }

    #[test]
    fn test_files_schema_keeps_old_columns_first_and_appends_content() {
        let schema = files_schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            names,
            [
                "file_path",
                "file_format",
                "record_count",
                "file_size_in_bytes",
                "column_sizes",
                "value_counts",
                "null_value_counts",
                "partition",
                "lower_bounds",
                "upper_bounds",
                "content",
                "referenced_data_file",
                "content_offset",
                "content_size_in_bytes",
                "equality_ids",
                "spec_id",
            ]
        );
        assert!(!schema.field_with_name("content").unwrap().is_nullable());
    }

    #[test]
    fn test_content_values_match_the_iceberg_spec() {
        use iceberg::spec::DataContentType;
        assert_eq!(DataContentType::Data as i32, 0);
        assert_eq!(DataContentType::PositionDeletes as i32, 1);
        assert_eq!(DataContentType::EqualityDeletes as i32, 2);
    }
}
