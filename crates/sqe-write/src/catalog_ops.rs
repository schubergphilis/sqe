use std::collections::HashMap;
use std::sync::Arc as StdArc;
use std::sync::Arc;

use iceberg::spec::{
    NestedField, Schema as IcebergSchema, SnapshotReference, SnapshotRetention, MAIN_BRANCH,
};
use iceberg::{Catalog, NamespaceIdent, TableIdent, TableRequirement, TableUpdate};
use sqlparser::ast::{
    AlterColumnOperation, AlterTableOperation, Expr, ObjectName, ObjectType, SchemaName, SqlOption,
    Statement, Value,
};
use tracing::{error, info};

use sqe_catalog::schema_tags::SchemaTagState;
use sqe_catalog::{SessionCatalog, TableMetadataCache};
use sqe_core::json_columns::JsonColumnChange;
use sqe_core::object_tags::TABLE_PROP_KEY;
use sqe_core::{Session, SqeConfig, SqeError, SqeErrorCode};
use sqe_sql::{BranchRetention, IdentifierFieldsDdl, PartitionEvolution, RefDdl, TableRef};
use tracing::instrument;

use crate::ident::{
    catalog_qualifier, fold_unquoted_ident, parse_table_ref, resolve_table_ident,
    schema_catalog_qualifier,
};
use crate::tag_source_impl::{
    applied_column_tag_entries, changed_tag_columns, removed_tag_columns, TagWriteAuth,
    PROP_KEY as TAG_PROP_KEY,
};
use crate::write_handler::trino_props::TrinoTableOptions;
use crate::write_handler::{
    arrow_column_to_iceberg_type, configured_write_target,
    default_to_iceberg_literal as alter_default_to_iceberg_literal, default_write_catalog,
    geospatial_iceberg_type, parse_partition_transform_sql, requested_format_version,
    resolve_target_catalog, sql_type_to_arrow, sql_type_to_arrow_for, unbound_partition_field,
    CatalogDiscovery,
};
use sqe_core::column_tags::{self, ColumnTagMap};
use sqe_policy::tag_conflict_guard::TagConflictGuard;

pub mod object_tags;
pub mod tag_audit;
mod tag_projection;

pub(crate) use tag_projection::table_tag_keys;
use tag_projection::union_tag_keys;
pub use tag_projection::ProcedureDropTags;

/// `format-version` (Iceberg) or `format_version` (Trino).
fn is_format_version_key(key: &str) -> bool {
    key.eq_ignore_ascii_case("format-version") || key.eq_ignore_ascii_case("format_version")
}

/// Per-table async lock used to serialize read-merge-commit sequences (see
/// `keyed_lock`). The outer `std::Mutex` guards only the map; the inner
/// `tokio::Mutex` is the per-table critical-section lock.
pub(crate) type TableLockMap =
    StdArc<std::sync::Mutex<HashMap<String, StdArc<tokio::sync::Mutex<()>>>>>;

/// Handles catalog DDL operations (DROP TABLE, ALTER TABLE RENAME, views).
///
/// These operations go directly through the Iceberg REST catalog API
/// rather than through DataFusion's query engine.
pub struct CatalogOps {
    config: SqeConfig,
    /// Shared global table metadata cache threaded from the coordinator.
    table_cache: Option<TableMetadataCache>,
    /// Per-table async locks serializing read-merge-commit sequences that
    /// cannot be protected by an Iceberg `TableRequirement` (notably the plain
    /// `SetProperties` write in `set_column_tags`). Keyed by the table ident
    /// string. `CatalogOps` is held as a single shared `Arc<QueryHandler>`
    /// across all sessions, so this serializes concurrent writers cluster-wide
    /// for THIS coordinator. The outer `std::Mutex` only guards map lookup and
    /// is never held across an await.
    table_locks: TableLockMap,
    /// Projects column tags into Ranger's tag store so engines other than SQE can
    /// see them. `NoopTagProjector` unless `[policy.ranger] project-tags` is on.
    tag_projector: StdArc<dyn sqe_policy::tag_projector::TagProjector>,
    /// What the load observer (#903) last projected per table. DDL that
    /// projects a table itself forgets it here (#928).
    tag_load_memory: crate::tag_load_observer::TagLoadMemory,
    /// The coordinator's Polaris discovery for a non-default catalog
    /// qualifier, the same hook `WriteHandler` takes. `None` refuses one.
    catalog_discovery: Option<Arc<dyn CatalogDiscovery>>,
    /// Every operation runs against this catalog instead of one built from
    /// the session. The embedded CLI holds its catalogs itself.
    fixed_catalog: Option<Arc<SessionCatalog>>,
    /// Counts Ranger tag projection failures; `None` in tests and the CLI.
    metrics: Option<Arc<sqe_metrics::MetricsRegistry>>,
    /// The projector came from `with_tag_projector`; `with_metrics` keeps it.
    projector_injected: bool,
    /// Told about every committed tag write (`tag_audit`); `None` reports none.
    tag_write_sink: Option<Arc<dyn tag_audit::TagWriteSink>>,
}

/// A table's live `sqe.column-tags`, or why it does not parse as a tag map.
pub type LiveTagMap = Result<ColumnTagMap, serde_json::Error>;

impl CatalogOps {
    pub fn new(config: SqeConfig) -> Self {
        let tag_projector = Self::build_tag_projector(&config, None);
        Self {
            config,
            table_cache: None,
            table_locks: StdArc::new(std::sync::Mutex::new(HashMap::new())),
            tag_projector,
            tag_load_memory: Default::default(),
            catalog_discovery: None,
            fixed_catalog: None,
            metrics: None,
            projector_injected: false,
            tag_write_sink: None,
        }
    }

    /// Count tag projection failures in `metrics`
    /// (`sqe_tag_projection_failures_total`).
    #[must_use = "with_metrics consumes self; bind the returned ops"]
    pub fn with_metrics(mut self, metrics: Arc<sqe_metrics::MetricsRegistry>) -> Self {
        if !self.projector_injected {
            self.tag_projector = Self::build_tag_projector(&self.config, Some(metrics.clone()));
        }
        self.metrics = Some(metrics);
        self
    }

    /// Run every operation against `catalog`, whatever the statement's
    /// catalog qualifier says.
    #[must_use = "with_session_catalog consumes self; bind the returned ops"]
    pub fn with_session_catalog(mut self, catalog: Arc<SessionCatalog>) -> Self {
        self.fixed_catalog = Some(catalog);
        self
    }

    /// Resolve non-default catalog qualifiers through `discovery`.
    #[must_use = "with_catalog_discovery consumes self; bind the returned ops"]
    pub fn with_catalog_discovery(mut self, discovery: Arc<dyn CatalogDiscovery>) -> Self {
        self.catalog_discovery = Some(discovery);
        self
    }

    /// A Ranger tag projector when `project-tags` is on, otherwise a no-op.
    ///
    /// A construction failure degrades to the no-op rather than failing startup: a
    /// broken projector must not stop the engine serving queries. The consequence
    /// is that tags stay SQE-only, which is the pre-projector behaviour, and the
    /// log line says so.
    fn build_tag_projector(
        config: &SqeConfig,
        metrics: Option<Arc<sqe_metrics::MetricsRegistry>>,
    ) -> StdArc<dyn sqe_policy::tag_projector::TagProjector> {
        use sqe_policy::tag_projector::{NoopTagProjector, RangerTagProjector};
        if !config.policy.ranger.project_tags {
            return StdArc::new(NoopTagProjector);
        }
        match RangerTagProjector::new(&config.policy.ranger) {
            Ok(p) => match metrics {
                Some(m) => StdArc::new(p.with_metrics(m)),
                None => StdArc::new(p),
            },
            Err(e) => {
                tracing::error!(
                    error = %e,
                    "project-tags is on but the Ranger tag projector could not be \
                     built; column tags will NOT be visible to other engines"
                );
                StdArc::new(NoopTagProjector)
            }
        }
    }

    /// Inject a projector. Tests use it to drive the rollback path without a live
    /// Ranger, which is the only way to assert it at all.
    #[must_use = "with_tag_projector consumes self; bind the returned ops"]
    pub fn with_tag_projector(
        mut self,
        projector: StdArc<dyn sqe_policy::tag_projector::TagProjector>,
    ) -> Self {
        self.tag_projector = projector;
        self.projector_injected = true;
        self
    }

    fn catalog_scoped(&self) -> bool {
        self.config.policy.ranger.catalog_scoped
    }

    /// The observer that projects a tag change found on table load (#903);
    /// `None` when projection is off.
    pub fn load_tag_observer(
        &self,
    ) -> Option<Arc<dyn sqe_catalog::load_observer::TableLoadObserver>> {
        let projector = self.tag_projector.clone();
        let (locks, memory) = (self.table_locks.clone(), self.tag_load_memory.clone());
        let scoped = self.catalog_scoped();
        let observer =
            crate::tag_load_observer::TagLoadObserver::new(projector, scoped, locks, memory)
                .with_metrics(self.metrics.clone());
        self.tag_projector
            .enabled()
            .then(|| Arc::new(observer) as Arc<_>)
    }

    /// The catalog name the planner resolves `qualifier` to: the qualifier,
    /// else the session's catalog, else the configured default. Not the
    /// warehouse, which can differ.
    fn planner_catalog(&self, session: &Session, qualifier: Option<String>) -> String {
        qualifier
            .or_else(|| session.default_catalog.clone())
            .unwrap_or_else(|| self.config.resolve_default_catalog())
    }

    /// Attach a global table metadata cache so DDL operations invalidate the right entry.
    #[must_use = "with_table_cache consumes self; bind the returned ops"]
    pub fn with_table_cache(mut self, cache: TableMetadataCache) -> Self {
        self.table_cache = Some(cache);
        self
    }

    /// Evict every token's metadata cache entry for `table_ident`.
    ///
    /// See `TableMetadataCache::invalidate_table_all_tokens`. No-op when no
    /// cache is wired (e.g. in unit tests constructed via `CatalogOps::new`).
    async fn invalidate_table_all_tokens(&self, table_ident: &TableIdent) {
        // Every session's table-name snapshot of the namespace, too: a DROP or
        // RENAME is visible to all of them.
        sqe_catalog::schema_provider::invalidate_namespace_listing_all_tokens(
            &table_ident.namespace().as_ref().join("."),
        );
        if let Some(cache) = &self.table_cache {
            let suffix = format!("{}.{}", table_ident.namespace(), table_ident.name());
            cache.invalidate_table_all_tokens(&suffix).await;
        }
    }

    /// Return the per-table async lock for `table_ident`, creating it on first
    /// use. The outer `std::Mutex` guards only the map insert/lookup and is
    /// dropped before the caller awaits the returned per-table lock, so two
    /// callers contending on DIFFERENT tables never block each other and the
    /// std mutex is never held across an await point.
    fn table_lock_for(&self, table_ident: &TableIdent) -> StdArc<tokio::sync::Mutex<()>> {
        let key = format!("{}.{}", table_ident.namespace(), table_ident.name());
        keyed_lock(&self.table_locks, key)
    }

    /// Drop a table via the Iceberg REST catalog.
    ///
    /// Extracts the table name from a `DROP TABLE` statement and calls
    /// the catalog's `drop_table` method. If `IF EXISTS` is specified
    /// and the table is not found, this returns `Ok(())`.
    ///
    /// `PURGE` never reaches here: the query handler resolves it with
    /// [`Self::purge_target`] and runs `system.drop_table(purge => true)`,
    /// because the catalog drop alone leaves every data file in place
    /// (#841). A `PURGE` that arrives anyway is refused before anything is
    /// dropped rather than silently keeping the data.
    #[instrument(skip(self, session, stmt), fields(username = %session.user.username))]
    pub async fn drop_table(&self, session: &Session, stmt: &Statement) -> sqe_core::Result<()> {
        let (names, if_exists) = match stmt {
            Statement::Drop {
                names, purge: true, ..
            } => {
                let table = names.first().map(ToString::to_string).unwrap_or_default();
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!(
                        "DROP TABLE {table} PURGE reached the plain catalog drop, which would \
                         keep its data files. Nothing was dropped."
                    ),
                ));
            }
            Statement::Drop {
                names, if_exists, ..
            } => (names, *if_exists),
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Expected DROP TABLE statement, got: {other}"),
                ));
            }
        };

        // DROP TABLE supports multiple names, but we handle one at a time
        let table_name = names.first().ok_or_else(|| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                "DROP TABLE requires at least one table name".to_string(),
            )
        })?;

        let table_ident = resolve_table_ident(table_name, session)?;

        info!(
            username = %session.user.username,
            table = %table_ident,
            if_exists = if_exists,
            "Dropping table"
        );

        // A one- or two-part name drops from the session catalog (`USE`),
        // as INSERT/CTAS/DELETE resolve it, not from the default warehouse:
        // with IF EXISTS the latter swallowed "not found" and dropped nothing.
        let target = resolve_target_catalog(catalog_qualifier(table_name), session);
        let session_catalog = self.session_catalog_for(session, target.as_deref()).await?;
        // Warm up the REST catalog, as `create_catalog_bridge` does.
        let _ = session_catalog.list_namespaces().await;
        // Read before the drop: afterwards there is nothing to read them from.
        // The table lock keeps a tag write or load projection from landing in
        // between (#928).
        let table_lock = self.table_lock_for(&table_ident);
        let _guard = table_lock.lock().await;
        let tags = self
            .tag_keys_before_ddl(&session_catalog, &table_ident)
            .await;
        let catalog = session_catalog.as_catalog();

        match catalog.drop_table(&table_ident).await {
            Ok(()) => {
                if let Some(tags) = tags {
                    let planner = self.planner_catalog(session, catalog_qualifier(table_name));
                    self.clear_tags_of_gone_table(&planner, &table_ident, &tags)
                        .await;
                }
                Ok(())
            }
            // IF EXISTS only swallows "table missing inside an existing
            // namespace". A missing namespace is a different failure that
            // typically points at an upstream CREATE SCHEMA that didn't
            // land — surfacing it here saves the operator from chasing a
            // mysterious downstream CTAS error.
            Err(e) if if_exists && is_namespace_not_found(&e) => Err(SqeError::Catalog(format!(
                "Failed to drop table {table_ident}: namespace is missing. \
                     IF EXISTS does not cover missing namespaces. \
                     Verify CREATE SCHEMA succeeded. Underlying error: {e}"
            ))),
            Err(e) if if_exists && is_table_not_found(&e) => {
                info!(
                    table = %table_ident,
                    "Table not found, IF EXISTS specified — ignoring"
                );
                Ok(())
            }
            Err(e) => {
                let msg = format!("Failed to drop table: {e}");
                Err(sqe_core::catalog_scope::keep_scope_reason(
                    &e,
                    SqeError::Catalog(msg),
                ))
            }
        }
    }

    /// The `system.drop_table` target for `DROP TABLE ... PURGE` (#841), or
    /// `None` when `IF EXISTS` names a table that is not there.
    ///
    /// Resolves the name as [`Self::drop_table`] does. Without `IF EXISTS`
    /// a missing table is left to the procedure, which fails loading it.
    /// `IF EXISTS` does not cover a missing namespace, as in the plain drop.
    pub async fn purge_target(
        &self,
        session: &Session,
        stmt: &Statement,
    ) -> sqe_core::Result<Option<TableRef>> {
        let Statement::Drop {
            names, if_exists, ..
        } = stmt
        else {
            return Err(SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("Expected DROP TABLE statement, got: {stmt}"),
            ));
        };
        let table_name = names.first().ok_or_else(|| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                "DROP TABLE requires at least one table name".to_string(),
            )
        })?;
        let table_ident = resolve_table_ident(table_name, session)?;
        let catalog_name = resolve_target_catalog(catalog_qualifier(table_name), session);
        let [namespace] = table_ident.namespace().as_ref().as_slice() else {
            return Err(SqeError::with_code(
                SqeErrorCode::NotSupported,
                format!(
                    "DROP TABLE ... PURGE supports a single-level namespace; {table_ident} has \
                 several. Nothing was dropped."
                ),
            ));
        };
        if *if_exists {
            let catalog = self
                .create_catalog_bridge(session, catalog_name.as_deref())
                .await?;
            match catalog.table_exists(&table_ident).await {
                Ok(true) => {}
                Ok(false) => return Ok(None),
                Err(e) if is_namespace_not_found(&e) => {
                    return Err(SqeError::Catalog(format!(
                        "Failed to drop table {table_ident}: namespace is missing. \
                         IF EXISTS does not cover missing namespaces. \
                         Verify CREATE SCHEMA succeeded. Underlying error: {e}"
                    )))
                }
                Err(e) if is_table_not_found(&e) => return Ok(None),
                Err(e) => {
                    let msg = format!("Failed to drop table: {e}");
                    return Err(sqe_core::catalog_scope::keep_scope_reason(
                        &e,
                        SqeError::Catalog(msg),
                    ));
                }
            }
        }
        Ok(Some(TableRef {
            catalog: catalog_name,
            namespace: namespace.clone(),
            name: table_ident.name().to_string(),
        }))
    }
    /// Create a schema (namespace) via the Iceberg REST catalog.
    ///
    /// Maps SQL `CREATE SCHEMA` to Iceberg `create_namespace`.
    #[instrument(skip(self, session, stmt), fields(username = %session.user.username))]
    pub async fn create_schema(&self, session: &Session, stmt: &Statement) -> sqe_core::Result<()> {
        let (schema_name, if_not_exists) = match stmt {
            Statement::CreateSchema {
                schema_name,
                if_not_exists,
                ..
            } => (schema_name, *if_not_exists),
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Expected CREATE SCHEMA statement, got: {other}"),
                ));
            }
        };

        // CREATE SCHEMA `catalog.schema` carries the target catalog as the first
        // part; peel it off so the namespace is just `schema` and route the
        // create to that catalog (mirrors the write path for tables). Without
        // this, dbt's `CREATE SCHEMA ws_team_a.dev_raw` created a `ws_team_a.dev_raw`
        // two-level namespace in the DEFAULT warehouse, so the later CREATE TABLE
        // into the discovered `ws_team_a` catalog failed "namespace does not exist".
        let (explicit_catalog, namespace) = match schema_name {
            SchemaName::Simple(obj) | SchemaName::NamedAuthorization(obj, _) => (
                schema_catalog_qualifier(obj),
                namespace_without_catalog(obj)?,
            ),
            SchemaName::UnnamedAuthorization(ident) => {
                (None, NamespaceIdent::new(ident.value.clone()))
            }
        };
        // An explicit `catalog.schema` wins; otherwise fall back to the session's
        // connection catalog (Trino `catalog=` header / Flight default). A
        // dbt/Trino client sets the catalog once on the connection, so a
        // session-relative CREATE SCHEMA must land there, not the default warehouse.
        let target_catalog = explicit_catalog.or_else(|| session.default_catalog.clone());

        // A namespace of a reserved name in a Polaris catalog `system` would
        // be shadowed by SQE's virtual schema: created, then never reachable
        // (#901). Refuse it before Polaris sees it.
        if let (Some(catalog), Some(first)) =
            (target_catalog.as_deref(), namespace.as_ref().first())
        {
            if sqe_core::system_catalog::is_virtual_system_ref(catalog, first) {
                return Err(SqeError::with_code(
                    SqeErrorCode::InvalidArguments,
                    format!(
                        "schema name `{first}` is reserved in catalog `system` (reserved: {})",
                        sqe_core::system_catalog::RESERVED_SYSTEM_SCHEMAS.join(", ")
                    ),
                ));
            }
        }

        info!(
            username = %session.user.username,
            namespace = ?namespace,
            target_catalog = ?target_catalog,
            if_not_exists = if_not_exists,
            "Creating schema"
        );

        let catalog = self
            .create_catalog_bridge(session, target_catalog.as_deref())
            .await?;

        match catalog.create_namespace(&namespace, HashMap::new()).await {
            Ok(_) => {
                info!(
                    namespace = ?namespace,
                    "Schema created"
                );
                Ok(())
            }
            Err(e) if if_not_exists && is_namespace_already_exists(&e) => {
                info!(
                    namespace = ?namespace,
                    "Schema already exists, IF NOT EXISTS specified — ignoring"
                );
                Ok(())
            }
            Err(e) => Err(SqeError::Catalog(format!("Failed to create schema: {e}"))),
        }
    }

    /// Drop schemas (namespaces) via the Iceberg REST catalog.
    ///
    /// Maps SQL `DROP SCHEMA` to Iceberg `drop_namespace`, one per name, in
    /// order (#895). With `CASCADE`, each schema's views and tables are
    /// dropped first; see [`Self::drop_schema_contents`].
    #[instrument(skip(self, session, stmt), fields(username = %session.user.username))]
    pub async fn drop_schema(&self, session: &Session, stmt: &Statement) -> sqe_core::Result<()> {
        let (names, if_exists, cascade) = match stmt {
            Statement::Drop {
                names,
                if_exists,
                cascade,
                object_type: ObjectType::Schema,
                ..
            } => (names, *if_exists, *cascade),
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Expected DROP SCHEMA statement, got: {other}"),
                ));
            }
        };

        if names.is_empty() {
            return Err(SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                "DROP SCHEMA requires at least one schema name".to_string(),
            ));
        }
        for schema_name_obj in names {
            self.drop_one_schema(session, schema_name_obj, if_exists, cascade)
                .await?;
        }
        Ok(())
    }

    async fn drop_one_schema(
        &self,
        session: &Session,
        schema_name_obj: &ObjectName,
        if_exists: bool,
        cascade: bool,
    ) -> sqe_core::Result<()> {
        let target_catalog =
            schema_catalog_qualifier(schema_name_obj).or_else(|| session.default_catalog.clone());
        let namespace = namespace_without_catalog(schema_name_obj)?;

        info!(
            username = %session.user.username,
            namespace = ?namespace,
            target_catalog = ?target_catalog,
            if_exists = if_exists,
            cascade = cascade,
            "Dropping schema"
        );

        let session_catalog = self
            .session_catalog_for(session, target_catalog.as_deref())
            .await?;
        // Warm up the REST catalog, as `create_catalog_bridge` does.
        let _ = session_catalog.list_namespaces().await;

        if cascade {
            let planner = self.planner_catalog(session, schema_catalog_qualifier(schema_name_obj));
            let found = self
                .drop_schema_contents(&session_catalog, &planner, &namespace)
                .await?;
            if !found {
                if if_exists {
                    info!(namespace = ?namespace, "Schema not found, IF EXISTS specified — ignoring");
                    return Ok(());
                }
                return Err(SqeError::Catalog(format!(
                    "Failed to drop schema: schema {} does not exist",
                    namespace.join(".")
                )));
            }
        }

        let bridge = session_catalog.as_catalog();
        match bridge.drop_namespace(&namespace).await {
            Ok(()) => {
                let planner =
                    self.planner_catalog(session, schema_catalog_qualifier(schema_name_obj));
                self.clear_schema_projection(&planner, &namespace).await;
                Ok(())
            }
            Err(e) if if_exists && is_namespace_not_found(&e) => {
                info!(
                    namespace = ?namespace,
                    "Schema not found, IF EXISTS specified — ignoring"
                );
                Ok(())
            }
            Err(e) if !cascade && is_namespace_not_empty(&e) => Err(SqeError::Catalog(format!(
                "Cannot drop schema {}: it is not empty. DROP SCHEMA ... CASCADE drops \
                 its tables and views too. Underlying error: {e}",
                namespace.join(".")
            ))),
            Err(e) => Err(SqeError::Catalog(format!("Failed to drop schema: {e}"))),
        }
    }

    /// After `DROP SCHEMA`: delete the schema-wide Ranger resource its tags
    /// were projected onto (#935), so a schema created later under the same
    /// name does not inherit them. Ranger is read, not this process's memory,
    /// since another coordinator may have written it. A failure only logs:
    /// the schema is gone, and what is left over-masks, it never unmasks.
    /// Unscoped, the resource is shared with a same-named schema in another
    /// catalog; that schema's next load or tag change writes it back.
    async fn clear_schema_projection(&self, planner: &str, namespace: &NamespaceIdent) {
        use crate::tag_load_observer::{schema_key, schema_lock_key};
        if !self.tag_projector.enabled() {
            return;
        }
        let lock = keyed_lock(&self.table_locks, schema_lock_key(planner, namespace));
        let _guard = lock.lock().await;
        let held = match self.held_schema_keys(planner, namespace).await {
            Ok(held) => held,
            Err(e) => {
                tracing::error!(
                    schema = %namespace.to_url_string(),
                    error = %e,
                    "the schema was dropped but Ranger's schema-wide tags could not be read; \
                     they stay until `CALL system.reproject_column_tags`"
                );
                return;
            }
        };
        if !held.is_empty() {
            if let Err(e) = self
                .project_schema_keys(planner, namespace, &held, &[])
                .await
            {
                tracing::error!(
                    schema = %namespace.to_url_string(),
                    error = %e,
                    "the schema was dropped but Ranger still holds its schema-wide tags"
                );
                return;
            }
        }
        self.tag_load_memory
            .forget_schema(&schema_key(planner, namespace));
    }

    /// The `CASCADE` part of `DROP SCHEMA` (#895): drops every view, then
    /// every table, in `namespace`. Returns `false` when the namespace does
    /// not exist, with nothing dropped.
    ///
    /// Everything is listed before anything is dropped, so a schema that
    /// holds child schemas is refused untouched. Each object is dropped with
    /// the caller's own catalog session, so the catalog checks the drop
    /// privilege per object, as for `DROP TABLE` / `DROP VIEW`. A table drop
    /// never purges data files. The catalog has no multi-object drop, so the
    /// cascade is not atomic: a failure part-way names what was dropped and
    /// what remains. An object that is already gone (a concurrent drop) is
    /// skipped. A dropped table's Ranger tags are cleared as in
    /// [`Self::drop_table`]; `planner` is the catalog name they are keyed by.
    async fn drop_schema_contents(
        &self,
        session_catalog: &Arc<SessionCatalog>,
        planner: &str,
        namespace: &NamespaceIdent,
    ) -> sqe_core::Result<bool> {
        let schema = namespace.join(".");
        let tables = match session_catalog.list_tables(namespace).await {
            Ok(tables) => tables,
            Err(e)
                if e.is_not_found()
                    || is_namespace_not_found_msg(&e.to_string().to_lowercase()) =>
            {
                return Ok(false);
            }
            Err(e) => return Err(e),
        };
        // Views are a REST-catalog feature; other backends have none to drop.
        let views = if session_catalog.is_rest_backend() {
            session_catalog.list_views(namespace).await?
        } else {
            Vec::new()
        };
        let bridge = session_catalog.as_catalog();
        let children = bridge
            .list_namespaces(Some(namespace))
            .await
            .map_err(|e| SqeError::Catalog(format!("Failed to list schemas in {schema}: {e}")))?;
        if !children.is_empty() {
            let names: Vec<String> = children.iter().map(|ns| ns.join(".")).collect();
            return Err(SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!(
                    "Cannot drop schema {schema} with CASCADE: it contains the schemas {}. \
                     Drop them first. Nothing was dropped.",
                    names.join(", ")
                ),
            ));
        }

        // Views first: they hold no data, and a view over a table goes before it.
        let objects: Vec<String> = views
            .iter()
            .map(|v| format!("view {schema}.{v}"))
            .chain(tables.iter().map(|t| format!("table {schema}.{}", t.name)))
            .collect();
        let failed = |at: usize, e: String| {
            let dropped = match &objects[..at] {
                [] => "nothing".to_string(),
                done => done.join(", "),
            };
            SqeError::Catalog(format!(
                "DROP SCHEMA {schema} CASCADE failed on {}: {e}. A cascade is not atomic. \
                 Dropped: {dropped}. Still there: {} and the schema itself.",
                objects[at],
                objects[at..].join(", ")
            ))
        };

        for (at, view) in views.iter().enumerate() {
            match session_catalog.drop_view(namespace, view).await {
                Ok(()) => {}
                Err(e) if e.is_not_found() => {}
                Err(e) => return Err(failed(at, e.to_string())),
            }
            info!(schema = %schema, view = %view, "DROP SCHEMA CASCADE: dropped view");
        }
        for (i, table) in tables.iter().enumerate() {
            let table_lock = self.table_lock_for(table);
            let _guard = table_lock.lock().await;
            let tags = self.tag_keys_before_ddl(session_catalog, table).await;
            match bridge.drop_table(table).await {
                Ok(()) => {
                    if let Some(tags) = tags {
                        self.clear_tags_of_gone_table(planner, table, &tags).await;
                    }
                }
                Err(e) if is_table_not_found(&e) => {}
                Err(e) => return Err(failed(views.len() + i, e.to_string())),
            }
            info!(schema = %schema, table = %table.name(), "DROP SCHEMA CASCADE: dropped table");
        }
        Ok(true)
    }

    /// Rename a table via the Iceberg REST catalog.
    ///
    /// Extracts the source and destination table names from an
    /// `ALTER TABLE ... RENAME TO` statement.
    pub async fn rename_table(&self, session: &Session, stmt: &Statement) -> sqe_core::Result<()> {
        let (source_name, operations) = match stmt {
            Statement::AlterTable(at) => (&at.name, &at.operations),
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Expected ALTER TABLE statement, got: {other}"),
                ));
            }
        };

        // Find the RenameTable operation and extract the destination ObjectName
        let dest_obj_name = operations
            .iter()
            .find_map(|op| match op {
                // sqlparser 0.62 wraps the rename target in RenameTableNameKind
                // (`AS name` / `TO name`); both carry the destination ObjectName.
                AlterTableOperation::RenameTable { table_name } => match table_name {
                    sqlparser::ast::RenameTableNameKind::As(name)
                    | sqlparser::ast::RenameTableNameKind::To(name) => Some(name),
                },
                _ => None,
            })
            .ok_or_else(|| {
                SqeError::Execution(
                    "ALTER TABLE statement does not contain a RENAME TO operation".to_string(),
                )
            })?;

        let src_ident = resolve_table_ident(source_name, session)?;

        // For the destination, if only a bare name is given (1 part), inherit
        // the source namespace so that a simple `RENAME TO new_name` stays in
        // the same namespace.
        let parsed_dest = parse_table_ref(dest_obj_name)?;
        let dest_ident = if dest_obj_name.0.len() == 1 {
            // Inherit source namespace
            TableIdent::new(
                src_ident.namespace().clone(),
                parsed_dest.name().to_string(),
            )
        } else {
            parsed_dest
        };

        // Resolve against the SOURCE catalog. Iceberg REST cannot rename across
        // catalogs, so reject a destination that explicitly names a different
        // one rather than silently renaming within the source. An unqualified
        // source is in the session catalog (`USE`), as DROP TABLE resolves it.
        let target_catalog = resolve_target_catalog(catalog_qualifier(source_name), session);
        let src_catalog = target_catalog
            .as_deref()
            .unwrap_or(self.config.catalog.warehouse.as_str());
        if let Some(dest_catalog) = catalog_qualifier(dest_obj_name) {
            if dest_catalog != src_catalog {
                return Err(SqeError::with_code(
                    SqeErrorCode::NotSupported,
                    format!(
                        "RENAME across catalogs is not supported: source catalog \
                     '{src_catalog}', destination catalog '{dest_catalog}'"
                    ),
                ));
            }
        }

        info!(
            username = %session.user.username,
            src = %src_ident,
            dest = %dest_ident,
            target_catalog = ?target_catalog,
            "Renaming table"
        );

        let session_catalog = self
            .session_catalog_for(session, target_catalog.as_deref())
            .await?;
        // Warm up the REST catalog, as `create_catalog_bridge` does.
        let _ = session_catalog.list_namespaces().await;

        // Both names locked, in a fixed order, so no tag write or load
        // projection lands between the steps below (#928).
        let (src_lock, dest_lock) = (
            self.table_lock_for(&src_ident),
            self.table_lock_for(&dest_ident),
        );
        let (first, second) = match src_ident.to_string() <= dest_ident.to_string() {
            true => (&src_lock, &dest_lock),
            false => (&dest_lock, &src_lock),
        };
        let _first = first.lock().await;
        let _second = match StdArc::ptr_eq(first, second) {
            true => None,
            false => Some(second.lock().await),
        };

        // The new name is tagged in Ranger before the rename and the old one
        // cleared after it, so other engines never see the table untagged. A
        // destination that exists makes the rename fail; its tags are left
        // alone.
        let planner = self.planner_catalog(session, catalog_qualifier(source_name));
        let mut tags = self.tag_keys_before_ddl(&session_catalog, &src_ident).await;
        if tags.is_some() && session_catalog.table_exists(&dest_ident).await? {
            tags = None;
        }
        if let Some(tags) = &tags {
            let tagged = self.project_ddl_tags(&planner, &dest_ident, tags);
            tagged.await.map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!(
                        "could not tag '{dest_ident}' in Ranger before renaming '{src_ident}' \
                         to it ({e}); nothing was renamed"
                    ),
                )
            })?;
        }
        let renamed = session_catalog
            .as_catalog()
            .rename_table(&src_ident, &dest_ident)
            .await;
        if let Some(tags) = &tags {
            let gone = if renamed.is_ok() {
                &src_ident
            } else {
                &dest_ident
            };
            self.clear_tags_of_gone_table(&planner, gone, tags).await;
        }
        renamed.map_err(|e| SqeError::Catalog(format!("Failed to rename table: {e}")))
    }

    /// Create a view via the Polaris REST API.
    ///
    /// Extracts the view name and SELECT query from a `CREATE VIEW` statement,
    /// infers the output schema by planning the SELECT via DataFusion, converts
    /// it to the Iceberg REST API schema format, and calls `SessionCatalog::create_view()`.
    ///
    /// When `or_replace` is `true` (i.e. `CREATE OR REPLACE VIEW`), an existing
    /// view is replaced in a single Iceberg REST `replaceView` commit via
    /// `SessionCatalog::create_or_replace_view()`: no drop/create window, and
    /// the view keeps its UUID and version history (architecture review 311).
    #[instrument(skip(self, session, stmt, schema_json), fields(username = %session.user.username))]
    pub async fn create_view(
        &self,
        session: &Session,
        stmt: &Statement,
        schema_json: &serde_json::Value,
    ) -> sqe_core::Result<()> {
        let (view_name, query, or_replace, properties, drop_dialects) = match stmt {
            Statement::CreateView(cv) => (
                &cv.name,
                &cv.query,
                cv.or_replace,
                view_properties(cv, &session.user.username),
                view_drop_dialects(cv),
            ),
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Expected CREATE VIEW statement, got: {other}"),
                ));
            }
        };

        let view_ident = resolve_table_ident(view_name, session)?;
        let namespace = view_ident.namespace();
        let name = view_ident.name();
        let select_sql = format!("{query}");
        // The schema the body was planned in (the session's, as for any
        // statement), recorded as the version's `default-namespace` so a
        // reader resolves its unqualified names to the same tables
        // (ai-portal-data#357).
        let default_namespace = NamespaceIdent::new(
            session
                .default_schema
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or("default")
                .to_string(),
        );

        info!(
            username = %session.user.username,
            view = %name,
            namespace = ?namespace,
            or_replace = or_replace,
            "Creating view"
        );

        let session_catalog = self
            .session_catalog_for(
                session,
                resolve_target_catalog(catalog_qualifier(view_name), session).as_deref(),
            )
            .await?;

        if or_replace {
            session_catalog
                .create_or_replace_view(
                    namespace,
                    name,
                    &select_sql,
                    &default_namespace,
                    schema_json,
                    &properties,
                    &drop_dialects,
                )
                .await
        } else {
            session_catalog
                .create_view(
                    namespace,
                    name,
                    &select_sql,
                    &default_namespace,
                    schema_json,
                    &properties,
                )
                .await
        }
    }

    /// Drop a view via the Polaris REST API.
    ///
    /// Extracts the view name from a `DROP VIEW` statement and calls
    /// `SessionCatalog::drop_view()`. If `IF EXISTS` is specified and the
    /// view is not found, this returns `Ok(())`.
    #[instrument(skip(self, session, stmt), fields(username = %session.user.username))]
    pub async fn drop_view(&self, session: &Session, stmt: &Statement) -> sqe_core::Result<()> {
        let (names, if_exists) = match stmt {
            Statement::Drop {
                names,
                if_exists,
                object_type: ObjectType::View,
                ..
            } => (names, *if_exists),
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Expected DROP VIEW statement, got: {other}"),
                ));
            }
        };

        let view_name = names.first().ok_or_else(|| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                "DROP VIEW requires at least one view name".to_string(),
            )
        })?;

        let view_ident = resolve_table_ident(view_name, session)?;
        let namespace = view_ident.namespace();
        let name = view_ident.name();

        info!(
            username = %session.user.username,
            view = %name,
            namespace = ?namespace,
            if_exists = if_exists,
            "Dropping view"
        );

        let session_catalog = self
            .session_catalog_for(
                session,
                resolve_target_catalog(catalog_qualifier(view_name), session).as_deref(),
            )
            .await?;

        match session_catalog.drop_view(namespace, name).await {
            Ok(()) => Ok(()),
            Err(e) if if_exists && e.is_not_found() => {
                info!(
                    view = %name,
                    "View not found, IF EXISTS specified — ignoring"
                );
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    /// Evolve a table schema via the Iceberg REST catalog.
    ///
    /// Handles `ALTER TABLE ... ADD/DROP/RENAME COLUMN` and `ALTER COLUMN` operations
    /// by loading the current schema, applying each operation in order, then committing
    /// the new schema via the Iceberg Transaction API.
    #[instrument(skip(self, session, stmt), fields(username = %session.user.username))]
    pub async fn alter_table_schema(
        &self,
        session: &Session,
        stmt: &Statement,
    ) -> sqe_core::Result<()> {
        let (table_name, operations) = match stmt {
            Statement::AlterTable(at) => (&at.name, &at.operations),
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Expected ALTER TABLE statement, got: {other}"),
                ));
            }
        };

        let table_ident = resolve_table_ident(table_name, session)?;

        info!(
            username = %session.user.username,
            table = %table_ident,
            "Evolving table schema"
        );

        // Use SessionCatalog directly so we can call commit_schema_update, which
        // bypasses the crate-private TableCommit::build() method.
        let session_catalog = self
            .session_catalog_for(
                session,
                resolve_target_catalog(catalog_qualifier(table_name), session).as_deref(),
            )
            .await?;

        // Load the table via the catalog bridge (iceberg's load_table returns a Table)
        let catalog = session_catalog.as_catalog();
        let table = catalog
            .load_table(&table_ident)
            .await
            .map_err(|e| SqeError::Catalog(format!("Failed to load table '{table_ident}': {e}")))?;

        let metadata = table.metadata();
        let current_schema = metadata.current_schema();
        let last_assigned_field_id = metadata.last_column_id();
        let current_schema_id = current_schema.schema_id();

        // Get mutable copy of current fields
        let mut fields: Vec<StdArc<NestedField>> = current_schema.as_struct().fields().to_vec();

        // Track the maximum field ID so new fields get unique IDs
        let mut max_field_id = last_assigned_field_id;

        // Column-name changes this statement makes, so the `sqe.column-tags`
        // property can follow them in the SAME commit. The property is keyed by
        // NAME while Iceberg identifies a column by field id, so without this a
        // rename leaves a tag naming a column that is gone: nothing matches, no
        // mask fires, and a governed column comes back RAW in both engines.
        let mut tag_key_changes: Vec<crate::tag_source_impl::TagKeyChange> = Vec::new();
        // The `sqe.json-columns` property is keyed by name too (#848).
        let mut json_changes: Vec<JsonColumnChange> = Vec::new();

        for op in operations {
            match op {
                AlterTableOperation::AddColumn { column_def, .. } => {
                    let not_null = column_def
                        .options
                        .iter()
                        .any(|opt| matches!(opt.option, sqlparser::ast::ColumnOption::NotNull));

                    // A variant column exists only from format-version 3, and
                    // its storage struct is not a plain Iceberg struct. On a
                    // v3 table JSON is a variant too, also nested (#849).
                    let v3 = metadata.format_version() >= iceberg::spec::FormatVersion::V3;
                    let tagged = sqe_core::variant::tag(&arrow_schema::Field::new(
                        column_def.name.value.as_str(),
                        sql_type_to_arrow_for(&column_def.data_type, v3)?,
                        true,
                    ));
                    let arrow_type = tagged.data_type().clone();
                    let is_variant = sqe_core::variant::is_variant_storage(&arrow_type);
                    if !v3 && sqe_core::variant::contains_variant(&tagged) {
                        return Err(SqeError::with_code(SqeErrorCode::NotSupported, format!(
                            "Cannot add VARIANT column '{}': table '{table_ident}' is Iceberg format {}, \
                             and variant needs format v3",
                            column_def.name.value,
                            metadata.format_version()
                        )));
                    }
                    let geo = geospatial_iceberg_type(&column_def.data_type).transpose()?;
                    if !v3 && geo.is_some() {
                        return Err(SqeError::with_code(SqeErrorCode::NotSupported, format!(
                            "Cannot add {} column '{}': table '{table_ident}' is Iceberg format {}, \
                             and geospatial types need format v3",
                            column_def.data_type,
                            column_def.name.value,
                            metadata.format_version()
                        )));
                    }
                    // Nested fields (struct, array, map) take the ids after
                    // the column's own.
                    let column_id = max_field_id + 1;
                    let iceberg_type = if let Some(geo) = geo {
                        max_field_id = column_id;
                        geo
                    } else if is_variant {
                        max_field_id = column_id;
                        iceberg::spec::Type::Variant(iceberg::spec::VariantType)
                    } else {
                        let (ty, last_id) = arrow_column_to_iceberg_type(&tagged, max_field_id)
                            .map_err(|e| {
                                SqeError::with_code(
                                    SqeErrorCode::NotSupported,
                                    format!(
                                        "Cannot convert type for column '{}': {e}",
                                        column_def.name.value
                                    ),
                                )
                            })?;
                        max_field_id = last_id;
                        ty
                    };
                    // Fold the new column name (unquoted -> lowercase) so it is
                    // consistent with CREATE TABLE and query-side folding (#337).
                    let col_name = fold_unquoted_ident(&column_def.name);
                    let mut new_field = if not_null {
                        NestedField::required(column_id, &col_name, iceberg_type.clone())
                    } else {
                        NestedField::optional(column_id, &col_name, iceberg_type.clone())
                    };

                    // Extract a DEFAULT literal, if any, and set both defaults.
                    // `initial_default` fills existing rows retroactively;
                    // `write_default` applies to new inserts.
                    let default_expr = column_def.options.iter().find_map(|o| match &o.option {
                        sqlparser::ast::ColumnOption::Default(e) => Some(e),
                        _ => None,
                    });
                    if let Some(expr) = default_expr {
                        let sql_literal = sqe_sql::extract_default_literal(expr).map_err(|e| {
                            SqeError::with_code(
                                SqeErrorCode::InvalidArguments,
                                format!(
                                    "Invalid DEFAULT for column '{}': {e}",
                                    column_def.name.value
                                ),
                            )
                        })?;
                        match alter_default_to_iceberg_literal(&sql_literal, &iceberg_type) {
                            Ok(Some(lit)) => {
                                new_field = new_field
                                    .with_initial_default(lit.clone())
                                    .with_write_default(lit);
                            }
                            Ok(None) => {}
                            Err(msg) => {
                                return Err(SqeError::with_code(
                                    SqeErrorCode::InvalidArguments,
                                    format!(
                                        "DEFAULT literal for column '{}': {msg}",
                                        column_def.name.value
                                    ),
                                ));
                            }
                        }
                    }

                    // Below v3 a JSON column is stored as a string; the
                    // property keeps it JSON. Any other type clears a stale
                    // entry under the same name.
                    json_changes.push(if !is_variant && is_json_type(&column_def.data_type) {
                        JsonColumnChange::Add(col_name.clone())
                    } else {
                        JsonColumnChange::Remove(col_name.clone())
                    });

                    fields.push(StdArc::new(new_field));
                }

                AlterTableOperation::DropColumn {
                    column_names,
                    if_exists,
                    ..
                } => {
                    // sqlparser 0.62 carries a Vec of column names (the old
                    // single `column_name` field). Drop each in turn, keeping
                    // the same not-found / IF EXISTS semantics per column.
                    for column_name in column_names {
                        let col_folded = fold_unquoted_ident(column_name);
                        let col = col_folded.as_str();
                        let pos = fields.iter().position(|f| f.name == col);
                        match pos {
                            Some(idx) => {
                                fields.remove(idx);
                                tag_key_changes.push(crate::tag_source_impl::TagKeyChange::Drop {
                                    column: col.to_string(),
                                });
                                json_changes.push(JsonColumnChange::Remove(col.to_string()));
                            }
                            None if *if_exists => {}
                            None => {
                                return Err(SqeError::with_code(
                                    SqeErrorCode::ColumnNotFound,
                                    format!("Column '{col}' not found in table '{table_ident}'"),
                                ));
                            }
                        }
                    }
                }

                AlterTableOperation::RenameColumn {
                    old_column_name,
                    new_column_name,
                } => {
                    // Fold both: the source lookup and the destination name (#337).
                    let old_name_folded = fold_unquoted_ident(old_column_name);
                    let old_name = old_name_folded.as_str();
                    let pos = fields
                        .iter()
                        .position(|f| f.name == old_name)
                        .ok_or_else(|| {
                            SqeError::with_code(
                                SqeErrorCode::ColumnNotFound,
                                format!("Column '{old_name}' not found in table '{table_ident}'"),
                            )
                        })?;
                    let old_field = &fields[pos];
                    let renamed = NestedField::new(
                        old_field.id,
                        fold_unquoted_ident(new_column_name),
                        *old_field.field_type.clone(),
                        old_field.required,
                    );
                    fields[pos] = StdArc::new(renamed);
                    tag_key_changes.push(crate::tag_source_impl::TagKeyChange::Rename {
                        old: old_name.to_string(),
                        new: fold_unquoted_ident(new_column_name),
                    });
                    json_changes.push(JsonColumnChange::Rename {
                        old: old_name.to_string(),
                        new: fold_unquoted_ident(new_column_name),
                    });
                }

                AlterTableOperation::AlterColumn { column_name, op } => {
                    let col_folded = fold_unquoted_ident(column_name);
                    let col = col_folded.as_str();
                    let pos = fields.iter().position(|f| f.name == col).ok_or_else(|| {
                        SqeError::with_code(
                            SqeErrorCode::ColumnNotFound,
                            format!("Column '{col}' not found in table '{table_ident}'"),
                        )
                    })?;
                    let old_field = &fields[pos];
                    let new_field = match op {
                        AlterColumnOperation::SetNotNull => NestedField::new(
                            old_field.id,
                            old_field.name.clone(),
                            *old_field.field_type.clone(),
                            true,
                        ),
                        AlterColumnOperation::DropNotNull => NestedField::new(
                            old_field.id,
                            old_field.name.clone(),
                            *old_field.field_type.clone(),
                            false,
                        ),
                        AlterColumnOperation::SetDataType { data_type, .. } => {
                            let arrow_type = sql_type_to_arrow(data_type)?;
                            if !old_field.field_type.is_primitive() || arrow_type.is_nested() {
                                return Err(SqeError::with_code(
                                    SqeErrorCode::NotSupported,
                                    format!(
                                        "Cannot change column '{col}' from {} to {data_type}: \
                                         SET DATA TYPE promotes a primitive column to a \
                                         primitive type",
                                        old_field.field_type
                                    ),
                                ));
                            }
                            let iceberg_type = iceberg::arrow::arrow_type_to_type(&arrow_type)
                                .map_err(|e| {
                                    SqeError::with_code(
                                        SqeErrorCode::NotSupported,
                                        format!("Cannot convert type for column '{col}': {e}"),
                                    )
                                })?;
                            check_type_promotion(col, &old_field.field_type, &iceberg_type)?;
                            // `SET DATA TYPE JSON` on a string column is how a
                            // table written before the property opts in.
                            json_changes.push(if is_json_type(data_type) {
                                JsonColumnChange::Add(col.to_string())
                            } else {
                                JsonColumnChange::Remove(col.to_string())
                            });
                            NestedField::new(
                                old_field.id,
                                old_field.name.clone(),
                                iceberg_type,
                                old_field.required,
                            )
                        }
                        other => {
                            return Err(SqeError::NotImplemented(format!(
                                "ALTER COLUMN operation not supported: {other}"
                            )));
                        }
                    };
                    fields[pos] = StdArc::new(new_field);
                }

                other => {
                    return Err(SqeError::NotImplemented(format!(
                        "ALTER TABLE operation not supported: {other}"
                    )));
                }
            }
        }

        // Build new schema with incremented schema ID
        let new_schema_id = metadata
            .schemas_iter()
            .map(|s| s.schema_id())
            .max()
            .unwrap_or(0)
            + 1;

        let new_schema = IcebergSchema::builder()
            .with_schema_id(new_schema_id)
            .with_fields(fields)
            .with_identifier_field_ids(current_schema.identifier_field_ids())
            .build()
            .map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Failed to build new schema: {e}"),
                )
            })?;

        // Commit via SessionCatalog::commit_schema_update which makes a direct REST
        // POST call. We use this rather than TableCommit::builder().build() because
        // the TypedBuilder `build()` is pub(crate) in the upstream iceberg crate.
        //
        // The catalog reuses a structurally equal schema rather than adding
        // one, and then rejects `SetCurrentSchema { -1 }` ("no schema has been
        // added"). A change that leaves the stored schema as it is (on a V2
        // table `SET DATA TYPE JSON` keeps the column a string, #848) selects
        // the existing schema by id, or skips the schema update when it is
        // already current.
        // The tag ids are recorded from the schema this commit makes current.
        let committed_schema = new_schema.clone();
        let new_ids: std::collections::BTreeSet<i32> = new_schema.identifier_field_ids().collect();
        let same = metadata.schemas_iter().find(|s| {
            s.as_struct() == new_schema.as_struct()
                && s.identifier_field_ids()
                    .collect::<std::collections::BTreeSet<_>>()
                    == new_ids
        });
        let mut updates = match same {
            Some(s) if s.schema_id() == current_schema_id => Vec::new(),
            Some(s) => vec![TableUpdate::SetCurrentSchema {
                schema_id: s.schema_id(),
            }],
            None => vec![
                TableUpdate::AddSchema { schema: new_schema },
                TableUpdate::SetCurrentSchema { schema_id: -1 },
            ],
        };

        // Carry the column tags across the rename/drop in the SAME commit.
        //
        // One commit rather than two on purpose. A separate follow-up write leaves a
        // window in which the schema has the new column name and the tag map still
        // has the old one, which is exactly the state that returns a governed column
        // RAW. If the process dies in that window the table stays unmasked, and
        // nothing reports it. Bundling makes the rename and the classification move
        // atomically or not at all.
        //
        // `rewrite_tag_keys` returns None when nothing changed, so a plain ALTER on
        // an untagged table adds no property write.
        //
        // The rewrite runs on the map resolved by field id against the schema
        // before the change (#920), so it renames the entry of the column the
        // statement names even when another engine renamed it earlier, and
        // the ids come from the schema the commit makes current.
        let live = crate::live_tags::LiveTags::read(metadata).map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("malformed sqe.column-tags JSON on table '{table_ident}': {e}"),
            )
        })?;
        let current_tags = live.applied().clone();
        let rewritten_tags =
            crate::tag_source_impl::rewrite_tag_keys(&current_tags, &tag_key_changes);
        if let Some(ref new_tags) = rewritten_tags {
            let tag_updates = live.record(new_tags, &committed_schema).map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("failed to serialize column tags: {e}"),
                )
            })?;
            updates.extend(tag_updates);
            info!(
                table = %table_ident,
                changes = tag_key_changes.len(),
                "Carrying column tags across a schema change"
            );
        }
        // The JSON column list follows in the same commit, for the same reason.
        if let Some(update) = json_columns_update(metadata.properties(), &json_changes) {
            updates.push(update);
        }
        if updates.is_empty() {
            info!(table = %table_ident, "Schema change leaves the table unchanged");
            return Ok(());
        }
        let requirements = vec![
            TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id,
            },
            TableRequirement::CurrentSchemaIdMatch { current_schema_id },
        ];

        session_catalog
            .commit_schema_update(&table_ident, updates, requirements)
            .await?;

        info!(
            table = %table_ident,
            "Schema evolution committed successfully"
        );

        // Move the association in Ranger's tag store too, or SQE masks the renamed
        // column and every other engine returns it raw.
        //
        // That divergence is strictly better than the bug being fixed here (before,
        // BOTH engines returned it raw) but it is still a fail-open for the other
        // engine, and it is the exact shape the projector exists to close.
        if let Some(new_tags) = rewritten_tags {
            // Other users read tags user-independently from a per-token cache, so the
            // writer's own eviction is not enough: without this they keep resolving
            // the OLD map until TTL, and during that window the renamed column is
            // unmasked for them.
            self.invalidate_table_all_tokens(&table_ident).await;

            if self.tag_projector.enabled() {
                let catalog = self.planner_catalog(session, catalog_qualifier(table_name));
                if let Err(project_err) = self
                    .project_tags(&catalog, &table_ident, &current_tags, &new_tags)
                    .await
                {
                    // Deliberately NOT rolled back. `set_column_tags` reverts its
                    // property on a projection failure because the property write IS
                    // the whole statement there. Here the statement is a schema
                    // change the caller asked for, and undoing a committed rename to
                    // work around Ranger being unreachable is disproportionate: it
                    // would make every ALTER TABLE depend on Ranger's availability.
                    //
                    // So: report it, and say plainly that the schema change stuck, or
                    // an operator re-runs an ALTER that has already happened.
                    error!(
                        table = %table_ident,
                        error = %project_err,
                        "schema change committed but the column-tag projection failed"
                    );
                    return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, format!(
                        "the schema change to '{table_ident}' COMMITTED, and the column                          tags moved with it in SQE, but projecting the association into                          Ranger's tag store failed ({project_err}). Do NOT re-run the                          ALTER: it already applied. Until the projection succeeds, this                          table's renamed column is masked in SQE and RAW in engines that                          read Ranger's tag store. Re-run                          `ALTER TABLE {table_ident} MODIFY COLUMN <column> SET TAG <tag> = 'true'`                          once Ranger is reachable, which is idempotent and re-projects."
                    )));
                }
            }
        }

        Ok(())
    }

    /// Drop a nested struct subfield: `ALTER TABLE t DROP COLUMN a.b[.c]` (#336).
    ///
    /// `path[0]` is the top-level column; `path[1..]` walks into nested structs.
    /// The struct field is rebuilt without the leaf subfield, preserving every
    /// other field's Iceberg id (so the commit is a pure delete). A missing leaf
    /// errors unless `if_exists` is set, in which case it is a no-op.
    #[instrument(skip(self, session, path), fields(username = %session.user.username))]
    pub async fn drop_nested_column(
        &self,
        session: &Session,
        table: &str,
        path: &[String],
        if_exists: bool,
    ) -> sqe_core::Result<()> {
        use iceberg::spec::{NestedField, Type};

        let table_name = parse_object_name(table)?;
        let table_ident = resolve_table_ident(&table_name, session)?;

        let session_catalog = self
            .session_catalog_for(
                session,
                resolve_target_catalog(catalog_qualifier(&table_name), session).as_deref(),
            )
            .await?;
        let catalog = session_catalog.as_catalog();
        let iceberg_table = catalog
            .load_table(&table_ident)
            .await
            .map_err(|e| SqeError::Catalog(format!("Failed to load table '{table_ident}': {e}")))?;

        let metadata = iceberg_table.metadata();
        let current_schema = metadata.current_schema();
        let last_assigned_field_id = metadata.last_column_id();
        let current_schema_id = current_schema.schema_id();
        let mut fields: Vec<StdArc<NestedField>> = current_schema.as_struct().fields().to_vec();

        let dotted = path.join(".");
        let (top, rest) = path.split_first().expect("nested drop path has >= 2 parts");
        let Some(idx) = fields.iter().position(|f| &f.name == top) else {
            if if_exists {
                return Ok(());
            }
            return Err(SqeError::with_code(
                SqeErrorCode::ColumnNotFound,
                format!("Column '{top}' not found in table '{table_ident}'"),
            ));
        };

        let field = &fields[idx];
        let Type::Struct(inner) = &*field.field_type else {
            return Err(SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!("Cannot drop '{dotted}': column '{top}' is not a struct"),
            ));
        };
        match remove_struct_subfield(inner, rest, if_exists)? {
            // Subfield removed: rebuild the struct column, keeping id/required.
            Some(new_inner) => {
                let f = &fields[idx];
                fields[idx] = StdArc::new(NestedField::new(
                    f.id,
                    f.name.clone(),
                    Type::Struct(new_inner),
                    f.required,
                ));
            }
            // Leaf absent + IF EXISTS: nothing to commit.
            None => return Ok(()),
        }

        let new_schema_id = metadata
            .schemas_iter()
            .map(|s| s.schema_id())
            .max()
            .unwrap_or(0)
            + 1;
        let new_schema = IcebergSchema::builder()
            .with_schema_id(new_schema_id)
            .with_fields(fields)
            .with_identifier_field_ids(current_schema.identifier_field_ids())
            .build()
            .map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Failed to build new schema: {e}"),
                )
            })?;

        let updates = vec![
            TableUpdate::AddSchema { schema: new_schema },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ];
        let requirements = vec![
            TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id,
            },
            TableRequirement::CurrentSchemaIdMatch { current_schema_id },
        ];
        session_catalog
            .commit_schema_update(&table_ident, updates, requirements)
            .await?;

        info!(table = %table_ident, column = %dotted, "Nested column dropped");
        Ok(())
    }

    /// Promote a nested struct member, list element or map value:
    /// `ALTER TABLE t ALTER COLUMN a.b[.c] SET DATA TYPE T` (#859), with
    /// `l.element` and `m.value` naming a list element and a map value (#869).
    ///
    /// The same promotions as a top-level column (`check_type_promotion`).
    /// Every field keeps its Iceberg id, so files written before the change
    /// read the member widened.
    #[instrument(skip(self, session, path, data_type), fields(username = %session.user.username))]
    pub async fn alter_nested_column_type(
        &self,
        session: &Session,
        table: &str,
        path: &[String],
        data_type: &sqlparser::ast::DataType,
    ) -> sqe_core::Result<()> {
        use iceberg::spec::NestedField;

        let table_name = parse_object_name(table)?;
        let table_ident = resolve_table_ident(&table_name, session)?;
        let session_catalog = self
            .session_catalog_for(
                session,
                resolve_target_catalog(catalog_qualifier(&table_name), session).as_deref(),
            )
            .await?;
        let iceberg_table = session_catalog
            .as_catalog()
            .load_table(&table_ident)
            .await
            .map_err(|e| SqeError::Catalog(format!("Failed to load table '{table_ident}': {e}")))?;

        let metadata = iceberg_table.metadata();
        let current_schema = metadata.current_schema();
        let last_assigned_field_id = metadata.last_column_id();
        let current_schema_id = current_schema.schema_id();
        let mut fields: Vec<StdArc<NestedField>> = current_schema.as_struct().fields().to_vec();

        let dotted = path.join(".");
        let arrow_type = sql_type_to_arrow(data_type)?;
        if arrow_type.is_nested() {
            return Err(SqeError::with_code(
                SqeErrorCode::NotSupported,
                format!(
                    "Cannot change column '{dotted}' to {data_type}: SET DATA TYPE promotes a \
                 primitive column to a primitive type"
                ),
            ));
        }
        let new_type = iceberg::arrow::arrow_type_to_type(&arrow_type).map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::NotSupported,
                format!("Cannot convert type for column '{dotted}': {e}"),
            )
        })?;

        let (top, rest) = path.split_first().expect("nested path has >= 2 parts");
        let Some(idx) = fields.iter().position(|f| &f.name == top) else {
            return Err(SqeError::with_code(
                SqeErrorCode::ColumnNotFound,
                format!("Column '{top}' not found in table '{table_ident}'"),
            ));
        };
        let f = &fields[idx];
        if f.field_type.is_primitive() {
            return Err(SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!("Cannot change '{dotted}': column '{top}' is not a struct, list or map"),
            ));
        }
        let mut column: NestedField = (**f).clone();
        column.field_type = Box::new(set_nested_type(&f.field_type, rest, &dotted, &new_type)?);
        fields[idx] = StdArc::new(column);

        let new_schema_id = metadata
            .schemas_iter()
            .map(|s| s.schema_id())
            .max()
            .unwrap_or(0)
            + 1;
        let new_schema = IcebergSchema::builder()
            .with_schema_id(new_schema_id)
            .with_fields(fields)
            .with_identifier_field_ids(current_schema.identifier_field_ids())
            .build()
            .map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Failed to build new schema: {e}"),
                )
            })?;
        let updates = vec![
            TableUpdate::AddSchema { schema: new_schema },
            TableUpdate::SetCurrentSchema { schema_id: -1 },
        ];
        let requirements = vec![
            TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id,
            },
            TableRequirement::CurrentSchemaIdMatch { current_schema_id },
        ];
        session_catalog
            .commit_schema_update(&table_ident, updates, requirements)
            .await?;

        info!(table = %table_ident, column = %dotted, "Nested column type changed");
        Ok(())
    }

    /// Set table properties via the Iceberg REST catalog.
    ///
    /// Handles `ALTER TABLE ... SET TBLPROPERTIES (...)` by extracting the
    /// key-value pairs and committing them as `TableUpdate::SetProperties`.
    #[instrument(skip(self, session, stmt), fields(username = %session.user.username))]
    pub async fn set_table_properties(
        &self,
        session: &Session,
        stmt: &Statement,
    ) -> sqe_core::Result<()> {
        self.set_table_properties_guarded(session, stmt, None, None)
            .await
    }

    /// [`Self::set_table_properties`] for a caller that authorised a write of
    /// `sqe.column-tags` for a set of columns only (`tag_authority =
    /// "ranger-delegate"`, #917). With `authorised_tag_columns`, a statement
    /// that sets the key re-reads the live map under the per-table lock that
    /// `set_column_tags` holds, recomputes the changed and the removed columns
    /// (#927), and refuses the write unless each is in its authorised set. That closes the window
    /// between the caller's check and the commit: a concurrent tag write that
    /// changed the map in between fails this statement instead of being
    /// overwritten unauthorised. A live or new value that is not a tag map is
    /// refused too.
    ///
    /// With `conflict_guard` (set whenever a policy store is configured), a
    /// statement that sets the key takes the same lock and refuses a new map
    /// that creates a policy conflict (#918, #931), whoever writes it. A live value that is not a
    /// tag map counts as empty there, so an admin can still repair it.
    #[instrument(skip_all, fields(username = %session.user.username))]
    pub async fn set_table_properties_guarded(
        &self,
        session: &Session,
        stmt: &Statement,
        authorised_tag_columns: Option<&TagWriteAuth>,
        conflict_guard: Option<&TagConflictGuard>,
    ) -> sqe_core::Result<()> {
        let (table_name, operations) = match stmt {
            Statement::AlterTable(at) => (&at.name, &at.operations),
            other => {
                return Err(SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!("Expected ALTER TABLE statement, got: {other}"),
                ));
            }
        };

        let table_ident = resolve_table_ident(table_name, session)?;

        // Extract SET TBLPROPERTIES key-value pairs. The format version
        // (`format-version` or Trino's `format_version`) is not a property:
        // it upgrades the table (#897). Trino's `partitioning` and
        // `sorted_by` evolve the layout; its other keys map to Iceberg
        // properties (`TrinoTableOptions::parse_alter`).
        let mut updates: HashMap<String, String> = HashMap::new();
        let mut requested_version = None;
        let mut layout = Vec::new();
        for op in operations {
            if let AlterTableOperation::SetTblProperties { table_properties } = op {
                let trino = TrinoTableOptions::parse_alter(table_properties)?;
                let table_properties = trino.options();
                if let Some(v) = requested_format_version(table_properties)? {
                    requested_version = Some(v);
                }
                for prop in table_properties {
                    if let SqlOption::KeyValue { key, value } = prop {
                        if is_format_version_key(&key.value) {
                            continue;
                        }
                        let k = key.value.clone();
                        let v = sql_expr_to_string(value);
                        updates.insert(k, v);
                    }
                }
                if trino.changes_layout() {
                    layout.push(trino);
                }
            }
        }

        if updates.is_empty() && requested_version.is_none() && layout.is_empty() {
            return Err(SqeError::Execution(
                "ALTER TABLE SET TBLPROPERTIES: no valid key-value properties found".to_string(),
            ));
        }

        info!(
            username = %session.user.username,
            table = %table_ident,
            num_props = updates.len(),
            "Setting table properties"
        );

        let session_catalog = self
            .session_catalog_for(
                session,
                resolve_target_catalog(catalog_qualifier(table_name), session).as_deref(),
            )
            .await?;

        // Held across the re-check, the commit and the Ranger projection;
        // `set_column_tags` takes the same lock for its read-merge-commit.
        // Taken for any tag key, so the audit sees the tags it replaces.
        // Both maps are read by field id against the schema checked, so the
        // commit pins it (#920).
        let mut checked_schema_id = None;
        let table_tags_after = updates.get(TABLE_PROP_KEY).cloned();
        let column_tags_written = updates.contains_key(TAG_PROP_KEY);
        let tag_lock = match updates.get(TAG_PROP_KEY) {
            raw if raw.is_some() || table_tags_after.is_some() => {
                let table_lock = self.table_lock_for(&table_ident);
                let held = table_lock.lock_owned().await;
                // Only a column tag write is checked; a table tag write takes
                // the lock for the audit's before value alone.
                let guard = authorised_tag_columns.filter(|_| raw.is_some());
                if let Some((store, user, ns)) = guard.and_then(|a| a.schema_use.as_ref()) {
                    // A store error grants nothing.
                    if !store.grants_schema_use(user, ns).await.unwrap_or(false) {
                        return Err(SqeError::Catalog(format!(
                            "403 Forbidden: {TAG_PROP_KEY} on '{table_ident}' requires select (USE) on schema {ns}"
                        )));
                    }
                }
                let table = session_catalog.load_table_for_write(&table_ident).await?;
                let metadata = table.metadata();
                let (properties, schema) = (metadata.properties(), metadata.current_schema());
                checked_schema_id = raw.map(|_| schema.schema_id());
                let live = match applied_column_tag_entries(properties, schema) {
                    Ok(live) => live,
                    Err(_) if guard.is_none() => ColumnTagMap::new(),
                    Err(e) => {
                        return Err(SqeError::Catalog(format!(
                            "403 Forbidden: {TAG_PROP_KEY} on '{table_ident}' is not a tag map \
                             ({e}); only an admin can overwrite it"
                        )))
                    }
                };
                // What applies after the commit: the written map read with the
                // ids the commit leaves, which bind only to the map they were
                // recorded with. A changed map is read by name (#920).
                let mut after = properties.clone();
                after.extend(updates.clone());
                let wanted = match raw.map(|r| {
                    column_tags::parse(r).and_then(|_| applied_column_tag_entries(&after, schema))
                }) {
                    // A table tag write leaves the column tags as they are.
                    None => None,
                    Some(Ok(wanted)) => Some(wanted),
                    // An unrestricted writer may store a value that is not a
                    // tag map; reads of it deny everything (#840), so it
                    // creates no policy conflict to check.
                    Some(Err(_)) if guard.is_none() => None,
                    Some(Err(e)) => {
                        return Err(SqeError::Catalog(format!(
                            "403 Forbidden: {TAG_PROP_KEY} must be a JSON object of column to \
                             tag list ({e})"
                        )))
                    }
                };
                if let (Some(authorised), Some(wanted)) = (guard, &wanted) {
                    let mut unauthorised = changed_tag_columns(&live, wanted);
                    unauthorised.retain(|c| !authorised.changed.contains(c));
                    let mut removed = removed_tag_columns(&live, wanted);
                    removed.retain(|c| !authorised.removed.contains(c));
                    unauthorised.extend(removed);
                    if !unauthorised.is_empty() {
                        return Err(SqeError::Catalog(format!(
                            "403 Forbidden: the tags of '{table_ident}' changed while the \
                             statement was checked; it would also change column(s) {} - retry",
                            Vec::from_iter(unauthorised).join(", ")
                        )));
                    }
                }
                if let (Some(guard), Some(wanted)) = (conflict_guard, &wanted) {
                    let (before, after) = (column_tags::keys(&live), column_tags::keys(wanted));
                    guard.check(&before, &after).await?;
                }
                let table_tags_before = properties.get(TABLE_PROP_KEY).cloned();
                Some((held, live, wanted, table_tags_before))
            }
            _ => None,
        };
        // The tag change Ranger gets (#928): `(before, in flight, after)`. A
        // value that is not a tag map is not projected, as on load.
        let projection = match &tag_lock {
            Some((_, live, Some(wanted), _)) if self.tag_projector.enabled() => {
                let (before, after) = (column_tags::keys(live), column_tags::keys(wanted));
                let during = union_tag_keys(&before, &after);
                Some((before, during, after))
            }
            _ => None,
        };
        let planner = self.planner_catalog(session, catalog_qualifier(table_name));
        // Added tags reach Ranger before the commit, so other engines never
        // mask less than SQE does.
        if let Some((before, during, _)) = projection.as_ref().filter(|(b, d, _)| b != d) {
            let added = self.project_tag_keys(&planner, &table_ident, before, during);
            added.await.map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::ExecutionFailed,
                    format!(
                        "could not project the new column tags of '{table_ident}' into Ranger \
                         ({e}); nothing was committed"
                    ),
                )
            })?;
        }

        let mut table_updates = Vec::new();
        let mut requirements = vec![];
        if let Some(version) = requested_version {
            let table = session_catalog.load_table_for_write(&table_ident).await?;
            let live = table.metadata().format_version();
            if version < live {
                return Err(SqeError::with_code(
                    SqeErrorCode::NotSupported,
                    format!(
                        "ALTER TABLE cannot lower the format version of '{table_ident}' \
                         from {live} to {version}"
                    ),
                ));
            }
            if version > live {
                // Pin the table the version was read from, so a concurrent
                // replace by another table under this name fails the commit.
                requirements.push(TableRequirement::UuidMatch {
                    uuid: table.metadata().uuid(),
                });
                table_updates.push(TableUpdate::UpgradeFormatVersion {
                    format_version: version,
                });
            }
        }
        if !layout.is_empty() {
            let table = session_catalog.load_table_for_write(&table_ident).await?;
            for trino in &layout {
                let (layout_updates, layout_requirements) = trino.alter_updates(&table)?;
                table_updates.extend(layout_updates);
                for requirement in layout_requirements {
                    if !requirements.contains(&requirement) {
                        requirements.push(requirement);
                    }
                }
            }
        }
        if let Some(current_schema_id) = checked_schema_id {
            requirements.push(TableRequirement::CurrentSchemaIdMatch { current_schema_id });
        }
        if !updates.is_empty() {
            table_updates.push(TableUpdate::SetProperties { updates });
        }
        if table_updates.is_empty() {
            info!(table = %table_ident, "Table already as requested; nothing to commit");
            return Ok(());
        }

        let committed = session_catalog
            .commit_schema_update(&table_ident, table_updates, requirements)
            .await;
        if let Some((before, during, after)) = &projection {
            // Committed: Ranger goes from the union to the new tags. Not
            // committed: back to the old ones. Either step only removes tags.
            let target = if committed.is_ok() { after } else { before };
            let removed = match during == target {
                true => Ok(()),
                false => {
                    self.project_tag_keys(&planner, &table_ident, during, target)
                        .await
                }
            };
            // A failure here leaves extra tags only: other engines over-mask.
            if let Err(e) = removed {
                tracing::warn!(
                    table = %table_ident,
                    committed = committed.is_ok(),
                    error = %e,
                    "removing column tags from Ranger failed; other engines mask the columns \
                     that lost a tag until a tag write on them succeeds"
                );
            }
        }
        committed?;
        if let Some((_, live, wanted, table_tags_before)) = &tag_lock {
            let target = tag_audit::TagTarget::table(planner, &table_ident);
            let table_tags = table_tags_after
                .as_deref()
                .map(|a| (table_tags_before.as_deref(), a));
            // Not written: the column tags stay as they were.
            let wanted = if column_tags_written {
                wanted.as_ref()
            } else {
                Some(live)
            };
            let writes = target.property_writes(live, wanted, table_tags);
            self.record_tag_writes(session, &writes, None);
        }
        drop(tag_lock);

        // No metadata-cache eviction here: `commit_schema_update` now evicts
        // every token's entry itself, so the rule that a commit is visible to
        // all principals lives in one place (architecture review 302). This
        // call site used to compensate for the crate evicting only the
        // writer's key.
        //
        // Note: policy-store cache invalidation (Arc<dyn PolicyStore>::invalidate_all)
        // is handled one level up in QueryHandler::handle_statement, which has
        // the policy store in scope. CatalogOps does not hold a PolicyStore.

        info!(
            table = %table_ident,
            "Table properties committed successfully"
        );

        Ok(())
    }

    /// Execute a parsed `RefDdl` (CREATE/DROP BRANCH/TAG) against the catalog.
    ///
    /// Builds the appropriate `TableUpdate::SetSnapshotRef` or `RemoveSnapshotRef`
    /// and commits it via the Iceberg REST API. Rejects DROP BRANCH on main
    /// and CREATE TAG on a duplicate name (unless `CREATE OR REPLACE`).
    #[instrument(skip(self, session, ddl), fields(username = %session.user.username))]
    pub async fn apply_ref_ddl(&self, session: &Session, ddl: &RefDdl) -> sqe_core::Result<()> {
        let (table_ref, ref_name, is_drop) = match ddl {
            RefDdl::CreateBranch { table, name, .. } | RefDdl::CreateTag { table, name, .. } => {
                (table.as_str(), name.as_str(), false)
            }
            RefDdl::DropBranch { table, name, .. } | RefDdl::DropTag { table, name, .. } => {
                (table.as_str(), name.as_str(), true)
            }
        };

        // Transaction branches are the coordinator's alone (#821). DROP is
        // the manual cleanup for a branch a crashed coordinator left.
        if !is_drop {
            sqe_catalog::txn::reject_txn_ref(ref_name)?;
        }

        // Reject drop of the reserved main branch early, before any round-trip.
        if is_drop && ref_name == MAIN_BRANCH {
            return Err(SqeError::Execution(
                "cannot drop the main branch".to_string(),
            ));
        }

        let object_name = parse_object_name(table_ref)?;
        let table_ident = resolve_table_ident(&object_name, session)?;

        let session_catalog = self
            .session_catalog_for(
                session,
                resolve_target_catalog(catalog_qualifier(&object_name), session).as_deref(),
            )
            .await?;

        let table = session_catalog.load_table_for_write(&table_ident).await?;
        let metadata = table.metadata();
        let existing = metadata.reference_by_name(ref_name);

        let updates = match ddl {
            RefDdl::CreateBranch {
                snapshot_id,
                retention,
                ..
            } => {
                let snap_id = resolve_snapshot_id(&table, *snapshot_id)?;
                let retention_spec = branch_retention(retention);
                vec![TableUpdate::SetSnapshotRef {
                    ref_name: ref_name.to_string(),
                    reference: SnapshotReference {
                        snapshot_id: snap_id,
                        retention: retention_spec,
                    },
                }]
            }
            RefDdl::CreateTag {
                snapshot_id,
                create_or_replace,
                max_ref_age_ms,
                ..
            } => {
                if existing.is_some() && !create_or_replace {
                    return Err(SqeError::with_code(
                        SqeErrorCode::InvalidArguments,
                        format!("tag '{ref_name}' already exists (use CREATE OR REPLACE TAG)"),
                    ));
                }
                let snap_id = resolve_snapshot_id(&table, *snapshot_id)?;
                vec![TableUpdate::SetSnapshotRef {
                    ref_name: ref_name.to_string(),
                    reference: SnapshotReference {
                        snapshot_id: snap_id,
                        retention: SnapshotRetention::Tag {
                            max_ref_age_ms: *max_ref_age_ms,
                        },
                    },
                }]
            }
            RefDdl::DropBranch { if_exists, .. } | RefDdl::DropTag { if_exists, .. } => {
                if existing.is_none() {
                    if *if_exists {
                        info!(
                            table = %table_ident,
                            ref_name,
                            "Ref not found; IF EXISTS specified, ignoring"
                        );
                        return Ok(());
                    }
                    return Err(SqeError::with_code(
                        SqeErrorCode::InvalidArguments,
                        format!("reference '{ref_name}' does not exist"),
                    ));
                }
                // If a DropBranch targets a tag (or vice versa), report a helpful error
                // so users don't silently clobber a reference of the wrong kind.
                if let Some(existing) = existing {
                    match (ddl, &existing.retention) {
                        (RefDdl::DropBranch { .. }, SnapshotRetention::Tag { .. }) => {
                            return Err(SqeError::with_code(
                                SqeErrorCode::InvalidArguments,
                                format!("'{ref_name}' is a tag, not a branch; use DROP TAG"),
                            ));
                        }
                        (RefDdl::DropTag { .. }, SnapshotRetention::Branch { .. }) => {
                            return Err(SqeError::with_code(
                                SqeErrorCode::InvalidArguments,
                                format!("'{ref_name}' is a branch, not a tag; use DROP BRANCH"),
                            ));
                        }
                        _ => {}
                    }
                }
                vec![TableUpdate::RemoveSnapshotRef {
                    ref_name: ref_name.to_string(),
                }]
            }
        };

        info!(
            username = %session.user.username,
            table = %table_ident,
            ref_name,
            action = ddl_action_label(ddl),
            "Applying branch/tag DDL"
        );

        session_catalog
            .commit_schema_update(&table_ident, updates, vec![])
            .await?;

        Ok(())
    }

    /// Author column tags (`ALTER TABLE ... SET TAGS / UNSET TAGS` and the
    /// Snowflake column forms). Reads the current `sqe.column-tags` property,
    /// applies merge semantics, and commits the new map as a single
    /// `TableUpdate::SetProperties`.
    ///
    /// `conflict_guard` (set whenever a policy store is configured) runs inside
    /// the table lock on the live map and refuses a change that creates a
    /// policy conflict (#918, #931).
    #[instrument(skip(self, session, stmt, conflict_guard), fields(username = %session.user.username))]
    pub async fn set_column_tags(
        &self,
        session: &Session,
        stmt: &sqe_sql::tags::SetTagsStatement,
        conflict_guard: Option<&TagConflictGuard>,
    ) -> sqe_core::Result<()> {
        let object_name = parse_object_name(&stmt.table)?;
        let table_ident = resolve_table_ident(&object_name, session)?;

        // A bare name lands in the session's catalog, the one the tag gate
        // (`require_tag_authority`) keys its check with (#911).
        let target = resolve_target_catalog(catalog_qualifier(&object_name), session);
        let session_catalog = self.session_catalog_for(session, target.as_deref()).await?;

        // Serialize the read-merge-commit per table. `set_column_tags` does a
        // read-current -> apply_tag_ops -> SetProperties commit. Two concurrent
        // calls read the same base map and the second commit overwrites the
        // first (last-writer-wins), silently dropping a tag change. An Iceberg
        // `TableRequirement` CANNOT protect this: there is no property-CAS
        // variant, and a plain `SetProperties` bumps no checkable assertion, so
        // Polaris returns no 409. The only correct fix is to serialize on the
        // coordinator. Hold the per-table lock across the whole read-modify-
        // write-invalidate sequence; the prior writer's `invalidate_table_all_
        // tokens` (inside the lock) forces the next `load_table` to refetch the
        // post-commit properties, so no update is lost.
        let table_lock = self.table_lock_for(&table_ident);
        let _guard = table_lock.lock().await;

        let table = session_catalog.load_table_metadata(&table_ident).await?;
        // Resolved by field id (#920): the statement names current columns,
        // and the write records their ids from the schema it pins below.
        let live = crate::live_tags::LiveTags::read(table.metadata()).map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!(
                    "malformed sqe.column-tags JSON on table '{table_ident}': {e}; \
                     refusing to apply SET/UNSET TAGS so existing tags are not wiped"
                ),
            )
        })?;
        let current = live.applied().clone();

        let new_map = crate::tag_source_impl::apply_tag_ops(&current, &stmt.ops);
        if let Some(guard) = conflict_guard {
            let (before, after) = (column_tags::keys(&current), column_tags::keys(&new_map));
            guard.check(&before, &after).await?;
        }
        let schema = table.metadata().current_schema();
        let updates = live.record(&new_map, schema).map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("failed to serialize column tags: {e}"),
            )
        })?;

        info!(
            username = %session.user.username,
            table = %table_ident,
            num_cols = new_map.len(),
            "Authoring column tags"
        );

        // The ids are the current schema's: a schema change committed since
        // the load fails this write rather than record ids it did not see.
        let pinned = vec![TableRequirement::CurrentSchemaIdMatch {
            current_schema_id: schema.schema_id(),
        }];
        session_catalog
            .commit_schema_update(&table_ident, updates, pinned)
            .await?;
        // Tags are read user-independently via `properties_for`, which returns
        // the first entry matching `|{ns}.{table}` from ANY token. The single
        // -token `invalidate_table` (done inside commit_schema_update) only
        // evicts the writer's own key, so other users would keep reading the
        // stale tag map until TTL. Evict every token's entry so the new tags
        // are visible to all users immediately. Still under `_guard`, so the
        // next serialized writer's `load_table` sees the fresh map.
        self.invalidate_table_all_tokens(&table_ident).await;
        let catalog = self.planner_catalog(session, catalog_qualifier(&object_name));
        let writes = tag_audit::TagTarget::table(catalog.clone(), &table_ident).column_writes(
            tag_audit::TagSource::Statement,
            &current,
            &new_map,
        );

        // Project into Ranger's tag store so OTHER engines see the association.
        // Still under `_guard`: the rollback below is part of the read-modify-write
        // sequence the lock protects.
        if self.tag_projector.enabled() {
            if let Err(project_err) = self
                .project_tags(&catalog, &table_ident, &current, &new_map)
                .await
            {
                // ROLL BACK the property. Leaving it would mean SQE masks the column
                // while Spark returns it raw, which is precisely the fail-open the
                // projection exists to close, and it would be invisible because the
                // statement reported success. The exact values read go back, so
                // the field ids stay bound to their map (#920).
                match session_catalog
                    .commit_schema_update(&table_ident, live.restore(), vec![])
                    .await
                {
                    Ok(_) => {
                        self.invalidate_table_all_tokens(&table_ident).await;
                        return Err(SqeError::with_code(
                            SqeErrorCode::ExecutionFailed,
                            format!(
                                "could not project column tags into Ranger \
                             ({project_err}); the tag change was rolled back and \
                             nothing was applied"
                            ),
                        ));
                    }
                    Err(revert_err) => {
                        self.invalidate_table_all_tokens(&table_ident).await;
                        // The tags stay committed: audited, as a failure.
                        let err = SqeError::with_code(
                            SqeErrorCode::ExecutionFailed,
                            format!(
                                "column tags were committed, the Ranger projection failed \
                             ({project_err}), and the rollback ALSO failed \
                             ({revert_err}). The Iceberg property and the Ranger tag \
                             store are now inconsistent, so this table's tags apply in \
                             SQE but not in other engines. RE-RUN this statement once \
                             Ranger is reachable: the projection is idempotent and the \
                             property already carries the tag, so a repeat converges."
                            ),
                        );
                        self.record_tag_writes(session, &writes, Some(&err));
                        return Err(err);
                    }
                }
            }
        }
        self.record_tag_writes(session, &writes, None);
        Ok(())
    }

    /// The `column -> [tag keys]` map tag policies match on a table, for the
    /// tag-merge step of `SHOW EFFECTIVE POLICY`: each column's own tags plus
    /// the table's, the schema's and the catalog's when those are inherited
    /// (#924), as enforcement sees them. Loads the table via the
    /// caller's token, so the catalog's own read-access enforcement gates the
    /// call (no extra SQE gate needed). Returns an empty map for a table with
    /// no tags.
    ///
    /// Also returns the resolved `TableIdent` so callers can derive the policy
    /// key without re-parsing the reference.
    #[instrument(skip(self, session), fields(username = %session.user.username))]
    pub async fn load_column_tags(
        &self,
        session: &Session,
        table: &str,
    ) -> sqe_core::Result<(TableIdent, HashMap<String, Vec<String>>)> {
        let object_name = parse_object_name(table)?;
        let table_ident = resolve_table_ident(&object_name, session)?;
        let target = resolve_target_catalog(catalog_qualifier(&object_name), session);
        let session_catalog = self.session_catalog_for(session, target.as_deref()).await?;
        let table = session_catalog.load_table(&table_ident).await?;
        let metadata = table.metadata();
        // Schema tags join the chain when inherited; unreadable means unknown (#924).
        let schema_tags = match session_catalog
            .schema_tag_state(&table_ident.namespace)
            .await
        {
            SchemaTagState::NotInherited => Vec::new(),
            SchemaTagState::Known(tags) => tags,
            SchemaTagState::Unknown => {
                let msg =
                    format!("schema tags of '{table_ident}' could not be read: tag state unknown");
                return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, msg));
            }
        };
        let Some(catalog_tags) = session_catalog.catalog_tag_state().await.into_tags() else {
            let msg =
                format!("catalog tags of '{table_ident}' could not be read: tag state unknown");
            return Err(SqeError::with_code(SqeErrorCode::ExecutionFailed, msg));
        };
        let tags = crate::tag_source_impl::effective_column_tags(
            metadata.properties(),
            metadata.current_schema(),
            &schema_tags,
            &catalog_tags,
        )
        .map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("malformed column or table tags on table '{table_ident}': {e}"),
            )
        })?;
        Ok((table_ident, tags))
    }

    /// [`Self::load_column_tags`] keeping each tag's value and the entries
    /// whose column is gone, for `SHOW TAGS`. Resolved by field id against
    /// the current schema (#920).
    #[instrument(skip(self, session), fields(username = %session.user.username))]
    pub async fn load_column_tag_entries(
        &self,
        session: &Session,
        table: &str,
    ) -> sqe_core::Result<(TableIdent, column_tags::ids::Resolved)> {
        let object_name = parse_object_name(table)?;
        let table_ident = resolve_table_ident(&object_name, session)?;

        let target = resolve_target_catalog(catalog_qualifier(&object_name), session);
        let session_catalog = self.session_catalog_for(session, target.as_deref()).await?;

        let table = session_catalog.load_table(&table_ident).await?;
        let metadata = table.metadata();
        let tags = sqe_catalog::column_tag_ids::resolve_table_tags(
            metadata.properties(),
            metadata.current_schema(),
        )
        .map_err(|e| {
            SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("malformed sqe.column-tags JSON on table '{table_ident}': {e}"),
            )
        })?;
        Ok((table_ident, tags))
    }

    /// The live `sqe.column-tags` of `table` for a tag-authority check (#917):
    /// `None` when the table does not exist (a `CREATE OR REPLACE` that will
    /// create it), the inner `Err` when the live value is not a tag map. Any
    /// other load error is returned as is.
    #[instrument(skip(self, session, table), fields(username = %session.user.username))]
    pub async fn live_column_tags(
        &self,
        session: &Session,
        table: &ObjectName,
    ) -> sqe_core::Result<Option<LiveTagMap>> {
        let table_ident = resolve_table_ident(table, session)?;
        let target = resolve_target_catalog(catalog_qualifier(table), session);
        let session_catalog = self.session_catalog_for(session, target.as_deref()).await?;
        // Existence first, as the CREATE OR REPLACE write decides it: not every
        // catalog reports a missing table as a not-found error.
        if !session_catalog.table_exists(&table_ident).await? {
            return Ok(None);
        }
        let table = session_catalog.load_table(&table_ident).await?;
        let metadata = table.metadata();
        Ok(Some(applied_column_tag_entries(
            metadata.properties(),
            metadata.current_schema(),
        )))
    }

    /// Execute a parsed `PartitionEvolution` (ALTER TABLE ... ADD/DROP/REPLACE
    /// PARTITION FIELD) against the catalog.
    ///
    /// Builds a fresh `UnboundPartitionSpec` derived from the table's current
    /// default spec, applies the requested change, and commits via
    /// `TableUpdate::AddSpec` + `TableUpdate::SetDefaultSpec { spec_id: -1 }`.
    /// `-1` instructs the catalog to set the just-added spec as the default,
    /// matching the convention used by upstream iceberg-rust.
    ///
    /// Field IDs for newly added partition fields start at
    /// `metadata.last_partition_id() + 1`, preserving global field-ID
    /// uniqueness as required by the Iceberg V2 spec.
    #[instrument(skip(self, session, evolution), fields(username = %session.user.username))]
    pub async fn apply_partition_evolution(
        &self,
        session: &Session,
        evolution: &PartitionEvolution,
    ) -> sqe_core::Result<()> {
        use iceberg::spec::{UnboundPartitionField, UnboundPartitionSpec};

        let table_ref = match evolution {
            PartitionEvolution::AddField { table, .. }
            | PartitionEvolution::DropField { table, .. }
            | PartitionEvolution::ReplaceField { table, .. } => table.as_str(),
        };

        let object_name = parse_object_name(table_ref)?;
        let table_ident = resolve_table_ident(&object_name, session)?;

        let session_catalog = self
            .session_catalog_for(
                session,
                resolve_target_catalog(catalog_qualifier(&object_name), session).as_deref(),
            )
            .await?;

        let table = session_catalog.load_table_for_write(&table_ident).await?;
        let metadata = table.metadata();
        let current_spec = metadata.default_partition_spec();
        let current_spec_id = metadata.default_partition_spec_id();
        let mut next_field_id = metadata.last_partition_id() + 1;
        // First-ever partition field on a previously unpartitioned table:
        // start at the standard 1000 to match `build_partition_spec`.
        if next_field_id <= 0 {
            next_field_id = 1000;
        }
        let schema = metadata.current_schema();

        // Carry over the existing fields as the starting point for every
        // operation, then mutate the list in place. Each existing field is
        // converted from `PartitionField` (bound) to `UnboundPartitionField`
        // (the form `UnboundPartitionSpec` accepts).
        let mut fields: Vec<UnboundPartitionField> = current_spec
            .fields()
            .iter()
            .cloned()
            .map(|f| f.into_unbound())
            .collect();

        // Resolve a transform-SQL fragment to `(source_id, target_name, transform)`,
        // verifying the source column exists in the current schema.
        let resolve_transform = |transform_sql: &str| -> sqe_core::Result<UnboundPartitionField> {
            let (source_name, target_name, transform) =
                parse_partition_transform_sql(transform_sql)?;
            let source_id = schema
                    .as_struct()
                    .fields()
                    .iter()
                    .find(|f| f.name == source_name)
                    .map(|f| f.id)
                    .ok_or_else(|| {
                        SqeError::with_code(SqeErrorCode::ColumnNotFound, format!(
                            "ALTER TABLE PARTITION FIELD: column '{source_name}' not found in table schema"
                        ))
                    })?;
            // The field id is assigned below.
            unbound_partition_field(source_id, None, target_name, transform)
        };

        // Locate an existing field by transform-SQL fragment, matching on the
        // canonical Iceberg field name produced by `parse_partition_transform_sql`.
        let find_field_pos = |fields: &[UnboundPartitionField],
                              transform_sql: &str|
         -> sqe_core::Result<usize> {
            let (_src, target_name, _transform) = parse_partition_transform_sql(transform_sql)?;
            fields
                .iter()
                .position(|f| f.name() == target_name)
                .ok_or_else(|| {
                    SqeError::with_code(SqeErrorCode::InvalidArguments, format!(
                        "ALTER TABLE PARTITION FIELD: no existing partition field matches '{transform_sql}'"
                    ))
                })
        };

        let action_label = match evolution {
            PartitionEvolution::AddField { transform_sql, .. } => {
                let new_field = resolve_transform(transform_sql)?;
                if fields.iter().any(|f| f.name() == new_field.name()) {
                    return Err(SqeError::with_code(SqeErrorCode::InvalidArguments, format!(
                        "ALTER TABLE ADD PARTITION FIELD: a partition field named '{}' already exists",
                        new_field.name()
                    )));
                }
                fields.push(new_field.with_field_id(next_field_id));
                "add_partition_field"
            }
            PartitionEvolution::DropField { transform_sql, .. } => {
                let pos = find_field_pos(&fields, transform_sql)?;
                fields.remove(pos);
                "drop_partition_field"
            }
            PartitionEvolution::ReplaceField {
                old_transform_sql,
                new_transform_sql,
                ..
            } => {
                let pos = find_field_pos(&fields, old_transform_sql)?;
                let new_field = resolve_transform(new_transform_sql)?;
                // Reject a no-op REPLACE so the user gets a clear error rather
                // than a silently identical spec.
                if fields[pos].name() == new_field.name() {
                    return Err(SqeError::with_code(SqeErrorCode::InvalidArguments, format!(
                        "ALTER TABLE REPLACE PARTITION FIELD: old and new fields are identical ('{}')",
                        new_field.name()
                    )));
                }
                fields.remove(pos);
                if fields.iter().any(|f| f.name() == new_field.name()) {
                    return Err(SqeError::with_code(
                        SqeErrorCode::InvalidArguments,
                        format!(
                            "ALTER TABLE REPLACE PARTITION FIELD: target field '{}' already exists",
                            new_field.name()
                        ),
                    ));
                }
                fields.push(new_field.with_field_id(next_field_id));
                "replace_partition_field"
            }
        };

        // A field with a transform SQE does not know (a multi-argument one,
        // sqe#864) lost its original name and extra sources in the unbound
        // copy above; carrying it into the new spec would rewrite it as a
        // single-source `unknown` field. Dropping it is fine.
        if let Some(f) = fields
            .iter()
            .find(|f| f.transform() == iceberg::spec::Transform::Unknown)
        {
            let transform = f
                .field_id()
                .and_then(|id| current_spec.unknown_transform(id))
                .map_or("unknown", |u| u.transform.as_str());
            return Err(SqeError::with_code(
                SqeErrorCode::NotSupported,
                format!(
                    "ALTER TABLE PARTITION FIELD: partition field '{}' uses transform '{transform}', \
                     which SQE cannot carry into a new spec; drop that field first",
                    f.name()
                ),
            ));
        }

        let new_spec_id = current_spec_id + 1;
        let new_spec: UnboundPartitionSpec = UnboundPartitionSpec::builder()
            .with_spec_id(new_spec_id)
            .add_partition_fields(fields)
            .map_err(|e| {
                SqeError::with_code(
                    SqeErrorCode::InvalidArguments,
                    format!("Invalid partition spec after evolution: {e}"),
                )
            })?
            .build();

        info!(
            username = %session.user.username,
            table = %table_ident,
            action = action_label,
            new_spec_id,
            "Applying partition evolution"
        );

        // SetDefaultSpec { spec_id: -1 } instructs the catalog to use the
        // just-added spec, matching the upstream iceberg-rust convention.
        let updates = vec![
            TableUpdate::AddSpec { spec: new_spec },
            TableUpdate::SetDefaultSpec { spec_id: -1 },
        ];

        session_catalog
            .commit_schema_update(&table_ident, updates, vec![])
            .await?;

        Ok(())
    }

    /// Execute `ALTER TABLE ... SET | DROP IDENTIFIER FIELDS`: commit a new
    /// schema with the same fields and the new identifier set. The schema
    /// builder enforces the spec rules (required, primitive, not float or
    /// double, not inside a list, map or optional struct).
    pub async fn apply_identifier_fields(
        &self,
        session: &Session,
        ddl: &IdentifierFieldsDdl,
    ) -> sqe_core::Result<()> {
        let verb = if ddl.set { "SET" } else { "DROP" };
        let err = |msg: String| {
            SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!("ALTER TABLE {verb} IDENTIFIER FIELDS: {msg}"),
            )
        };
        let object_name = parse_object_name(&ddl.table)?;
        let table_ident = resolve_table_ident(&object_name, session)?;
        let session_catalog = self
            .session_catalog_for(
                session,
                resolve_target_catalog(catalog_qualifier(&object_name), session).as_deref(),
            )
            .await?;
        let table = session_catalog.load_table_for_write(&table_ident).await?;
        let metadata = table.metadata();
        let current = metadata.current_schema();

        let mut listed = std::collections::BTreeSet::new();
        for name in &ddl.columns {
            let field = current
                .field_by_name(name)
                .ok_or_else(|| err(format!("column '{name}' not found")))?;
            listed.insert(field.id);
        }
        let ids: std::collections::BTreeSet<i32> = if ddl.set {
            listed
        } else {
            let existing: std::collections::BTreeSet<i32> =
                current.identifier_field_ids().collect();
            if let Some(name) = ddl
                .columns
                .iter()
                .zip(&listed)
                .find_map(|(n, id)| (!existing.contains(id)).then_some(n))
            {
                return Err(err(format!("column '{name}' is not an identifier field")));
            }
            existing.difference(&listed).copied().collect()
        };

        // A fresh builder: `with_identifier_field_ids` adds to the set, so
        // it must not start from the current ids.
        let new_schema_id = metadata
            .schemas_iter()
            .map(|s| s.schema_id())
            .max()
            .unwrap_or(0)
            + 1;
        let new_schema = IcebergSchema::builder()
            .with_schema_id(new_schema_id)
            .with_fields(current.as_struct().fields().to_vec())
            .with_identifier_field_ids(ids.iter().copied())
            .build()
            .map_err(|e| err(e.to_string()))?;

        // The catalog reuses a structurally equal schema rather than adding
        // one, and then rejects `SetCurrentSchema { -1 }` ("no schema has
        // been added"; the same server behaviour as #832 for views). So an
        // existing schema with these fields and ids is selected by id.
        let same = metadata.schemas_iter().find(|s| {
            s.as_struct() == new_schema.as_struct()
                && s.identifier_field_ids()
                    .collect::<std::collections::BTreeSet<_>>()
                    == ids
        });
        let updates = match same {
            Some(s) if s.schema_id() == current.schema_id() => return Ok(()),
            Some(s) => vec![TableUpdate::SetCurrentSchema {
                schema_id: s.schema_id(),
            }],
            None => vec![
                TableUpdate::AddSchema { schema: new_schema },
                TableUpdate::SetCurrentSchema { schema_id: -1 },
            ],
        };
        let requirements = vec![
            TableRequirement::LastAssignedFieldIdMatch {
                last_assigned_field_id: metadata.last_column_id(),
            },
            TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: current.schema_id(),
            },
        ];
        info!(
            username = %session.user.username,
            table = %table_ident,
            identifier_field_ids = ?ids,
            "Setting identifier fields"
        );
        session_catalog
            .commit_schema_update(&table_ident, updates, requirements)
            .await?;
        Ok(())
    }

    /// Create a `SessionCatalogBridge` (which implements `iceberg::Catalog`)
    /// for the given session's DDL target.
    ///
    /// `target_warehouse` is the catalog qualifier of the statement's target
    /// (e.g. `ws_team_a` from `DROP TABLE ws_team_a.ns.t` or
    /// `CREATE SCHEMA ws_team_a.s`), or `None` for an unqualified target. When it
    /// names a non-default catalog and `catalog_discovery = polaris-auto` is on,
    /// the bridge is built against THAT catalog -- discovered via Polaris with the
    /// caller's bearer -- instead of the configured default warehouse. Mirrors
    /// `WriteHandler::create_catalog_bridge` (MR !285); without it, DDL on a
    /// workspace catalog silently resolved against the default warehouse.
    async fn create_catalog_bridge(
        &self,
        session: &Session,
        target_warehouse: Option<&str>,
    ) -> sqe_core::Result<Arc<dyn Catalog>> {
        let session_catalog = self.session_catalog_for(session, target_warehouse).await?;

        // Warm up the REST catalog by listing namespaces (RisingWave fork's
        // RestCatalog needs an initial API call before load/commit work).
        let _ = session_catalog.list_namespaces().await;

        Ok(session_catalog.as_catalog())
    }

    /// Resolve the per-session `SessionCatalog` for a DDL/view target's catalog
    /// qualifier, returning the `SessionCatalog` itself (not just the iceberg
    /// `Catalog` bridge) so callers can use REST-only methods (`create_view`,
    /// `commit_schema_update`, ref/partition evolution). Discovers a non-default
    /// catalog via Polaris under `polaris-auto`; otherwise the default warehouse.
    /// `create_catalog_bridge` wraps this for the plain `iceberg::Catalog` path.
    async fn session_catalog_for(
        &self,
        session: &Session,
        target_warehouse: Option<&str>,
    ) -> sqe_core::Result<Arc<SessionCatalog>> {
        if let Some(catalog) = &self.fixed_catalog {
            return Ok(catalog.clone());
        }
        // A `[catalogs.<name>]` entry: its own endpoint, warehouse and auth.
        if let (Some(name), Some(discovery)) = (
            configured_write_target(&self.config, target_warehouse),
            &self.catalog_discovery,
        ) {
            return discovery
                .configured_session_catalog(&name, &self.config, session, self.table_cache.as_ref())
                .await
                .ok_or_else(|| {
                    SqeError::Catalog(format!("Catalog '{name}' did not build for this session"))
                });
        }
        match target_warehouse {
            Some(warehouse)
                if warehouse != self.config.catalog.warehouse
                    && self.config.query.catalog_discovery
                        == sqe_core::config::CatalogDiscovery::PolarisAuto =>
            {
                let discovered = match &self.catalog_discovery {
                    Some(discovery) => {
                        discovery
                            .discover_session_catalog(
                                warehouse,
                                &self.config,
                                session,
                                self.table_cache.as_ref(),
                            )
                            .await
                    }
                    None => None,
                };
                discovered.ok_or_else(|| {
                    SqeError::Catalog(format!(
                        "Unknown catalog '{warehouse}': not resolvable via Polaris \
                         (nonexistent or not authorized for this user)"
                    ))
                })
            }
            _ => Ok(Arc::new(
                SessionCatalog::for_session(
                    &self.config,
                    self.table_cache.clone(),
                    session.access_token().expose(),
                )
                .await?
                .into_write_catalog()
                .scoped_to(
                    session,
                    &default_write_catalog(&self.config, target_warehouse),
                )?,
            )),
        }
    }
}

/// `NamespaceIdent` from a CALL reference's levels (`a.b` -> `["a", "b"]`).
fn nested_namespace(parts: Vec<String>) -> NamespaceIdent {
    NamespaceIdent::from_vec(parts).expect("a dotted name splits into at least one part")
}

fn table_ref_to_ident(table: &TableRef, session: &Session) -> TableIdent {
    let ns = match session.default_schema.as_deref() {
        Some(schema)
            if table.catalog.is_none() && table.namespace == "default" && !schema.is_empty() =>
        {
            NamespaceIdent::new(schema.to_string())
        }
        _ => nested_namespace(table.namespace_parts()),
    };
    TableIdent::new(ns, table.name.clone())
}

/// Convert a sqlparser `Expr` (used as a property value) to a plain String.
///
/// For quoted string literals (single or double quoted) the inner string is
/// returned directly. For everything else the Display representation is used.
fn sql_expr_to_string(expr: &Expr) -> String {
    match expr {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => s.clone(),
            _ => format!("{expr}"),
        },
        other => format!("{other}"),
    }
}

/// Rebuild `struct_type` with the subfield at `path` removed, preserving the
/// Iceberg id/type/required of every retained (and every ancestor) field so the
/// schema change is a pure delete. `path[0]` is a direct field of this struct;
/// deeper paths recurse. Returns `Ok(None)` when the leaf is absent and
/// `if_exists` is set (a no-op the caller skips), otherwise errors on a missing
/// field or a non-struct ancestor. (#336)
fn remove_struct_subfield(
    struct_type: &iceberg::spec::StructType,
    path: &[String],
    if_exists: bool,
) -> sqe_core::Result<Option<iceberg::spec::StructType>> {
    use iceberg::spec::{NestedField, StructType, Type};

    let (head, rest) = path.split_first().expect("path must be non-empty");
    let mut new_fields: Vec<StdArc<NestedField>> = Vec::with_capacity(struct_type.fields().len());
    let mut found = false;

    for f in struct_type.fields() {
        if &f.name != head {
            new_fields.push(f.clone());
            continue;
        }
        found = true;
        if rest.is_empty() {
            // Leaf: drop it by not pushing it.
            continue;
        }
        // Recurse into the nested struct.
        let Type::Struct(inner) = &*f.field_type else {
            return Err(SqeError::with_code(
                SqeErrorCode::InvalidArguments,
                format!("Cannot drop nested column: '{head}' is not a struct"),
            ));
        };
        match remove_struct_subfield(inner, rest, if_exists)? {
            Some(new_inner) => new_fields.push(StdArc::new(NestedField::new(
                f.id,
                f.name.clone(),
                Type::Struct(new_inner),
                f.required,
            ))),
            // Deeper leaf absent + IF EXISTS: whole op is a no-op.
            None => return Ok(None),
        }
    }

    if !found {
        if if_exists {
            return Ok(None);
        }
        return Err(SqeError::with_code(
            SqeErrorCode::ColumnNotFound,
            format!("Nested field '{head}' not found"),
        ));
    }
    Ok(Some(StructType::new(new_fields)))
}

/// Rebuild the nested type `ty` with the field at `path` changed to
/// `new_type`, keeping the id, name and nullability of that field and of
/// every other one. A path step names a struct member, `element` for a list
/// element or `value` for a map value; a map key cannot change type, as in
/// Iceberg. `dotted` names the whole column path in errors. (#859, #869)
fn set_nested_type(
    ty: &iceberg::spec::Type,
    path: &[String],
    dotted: &str,
    new_type: &iceberg::spec::Type,
) -> sqe_core::Result<iceberg::spec::Type> {
    use iceberg::spec::{ListType, MapType, NestedField, NestedFieldRef, StructType, Type};

    let Some((head, rest)) = path.split_first() else {
        if !ty.is_primitive() {
            return Err(SqeError::with_code(
                SqeErrorCode::NotSupported,
                format!(
                    "Cannot change column '{dotted}' from {ty} to {new_type}: SET DATA TYPE \
                     promotes a primitive column to a primitive type"
                ),
            ));
        }
        check_type_promotion(dotted, ty, new_type)?;
        return Ok(new_type.clone());
    };
    // Clone rather than rebuild, so the field keeps its doc and defaults.
    let set = |f: &NestedFieldRef| -> sqe_core::Result<NestedFieldRef> {
        let mut field: NestedField = (**f).clone();
        field.field_type = Box::new(set_nested_type(&f.field_type, rest, dotted, new_type)?);
        Ok(StdArc::new(field))
    };
    match ty {
        Type::Struct(struct_type) => {
            let Some(pos) = struct_type.fields().iter().position(|f| &f.name == head) else {
                return Err(SqeError::with_code(
                    SqeErrorCode::ColumnNotFound,
                    format!("Nested field '{head}' of '{dotted}' not found"),
                ));
            };
            let mut fields = struct_type.fields().to_vec();
            fields[pos] = set(&fields[pos])?;
            Ok(Type::Struct(StructType::new(fields)))
        }
        Type::List(list) if head == "element" => {
            Ok(Type::List(ListType::new(set(&list.element_field)?)))
        }
        Type::Map(map) if head == "value" => Ok(Type::Map(MapType::new(
            StdArc::clone(&map.key_field),
            set(&map.value_field)?,
        ))),
        Type::Map(_) if head == "key" => Err(SqeError::with_code(
            SqeErrorCode::NotSupported,
            format!("Cannot change '{dotted}': Iceberg does not allow a map key to change type"),
        )),
        Type::List(_) | Type::Map(_) => Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            format!(
                "Cannot change '{dotted}': '{head}' is not a field here; a list element is \
                 'element' and a map value is 'value'"
            ),
        )),
        Type::Primitive(_) | Type::Variant(_) => Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            format!(
                "Cannot change '{dotted}': the field before '{head}' is not a struct, list or map"
            ),
        )),
    }
}

/// True for a SQL `JSON` column type.
fn is_json_type(data_type: &sqlparser::ast::DataType) -> bool {
    matches!(data_type, sqlparser::ast::DataType::JSON)
}

/// The property update that carries an ALTER's JSON column changes (#848):
/// `SetProperties` with the new list, `RemoveProperties` when the list
/// becomes empty, `None` when it did not change.
fn json_columns_update(
    properties: &HashMap<String, String>,
    changes: &[JsonColumnChange],
) -> Option<TableUpdate> {
    use sqe_core::json_columns::{apply_changes, encode, json_columns, JSON_COLUMNS_PROP};
    let next = apply_changes(&json_columns(properties), changes)?;
    Some(if next.is_empty() {
        TableUpdate::RemoveProperties {
            removals: vec![JSON_COLUMNS_PROP.to_string()],
        }
    } else {
        TableUpdate::SetProperties {
            updates: HashMap::from([(JSON_COLUMNS_PROP.to_string(), encode(&next))]),
        }
    })
}

/// Refuse a column type change the Iceberg spec does not allow as a
/// promotion. Existing data files keep their old type, so any other change
/// leaves every scan of the table failing. Allowed: the same type, int to
/// long, float to double, a decimal to a wider precision with the same
/// scale, and (V3) unknown to any primitive type.
fn check_type_promotion(
    column: &str,
    from: &iceberg::spec::Type,
    to: &iceberg::spec::Type,
) -> sqe_core::Result<()> {
    use iceberg::spec::{PrimitiveType as P, Type};

    let allowed = match (from, to) {
        _ if from == to => true,
        (Type::Primitive(from), Type::Primitive(to)) => {
            matches!(
                (from, to),
                (P::Unknown, _) | (P::Int, P::Long) | (P::Float, P::Double)
            ) || matches!(
                (from, to),
                (
                    P::Decimal { precision: p, scale: s },
                    P::Decimal { precision: p2, scale: s2 },
                ) if p2 > p && s2 == s
            )
        }
        _ => false,
    };
    if allowed {
        return Ok(());
    }
    Err(SqeError::with_code(
        SqeErrorCode::NotSupported,
        format!(
            "Cannot change column '{column}' from {from} to {to}: Iceberg only allows int to \
         bigint, float to double, a decimal to a wider precision with the same scale, and \
         unknown to a primitive type"
        ),
    ))
}

/// Return the per-key async lock, creating it on first use.
///
/// The `std::Mutex` guards only the map insert/lookup and is dropped before the
/// caller awaits the returned lock, so it is never held across an await point
/// and two callers contending on DIFFERENT keys never block each other. Keys
/// are never removed (tag authoring is rare; the map stays small), so two calls
/// with the same key always return the SAME `Arc<tokio::Mutex>` and therefore
/// serialize.
pub(crate) fn keyed_lock(locks: &TableLockMap, key: String) -> StdArc<tokio::sync::Mutex<()>> {
    let mut map = locks.lock().expect("table_locks mutex poisoned");
    StdArc::clone(map.entry(key).or_default())
}

/// Strip a leading catalog qualifier from a 2-part schema `ObjectName`, yielding
/// the bare namespace. `catalog.schema` -> namespace `schema`; a 1-part name is
/// returned as-is. Used so `CREATE/DROP SCHEMA catalog.schema` creates/drops the
/// `schema` namespace in the resolved catalog rather than a `catalog.schema`
/// two-level namespace in the default warehouse.
fn namespace_without_catalog(name: &ObjectName) -> sqe_core::Result<NamespaceIdent> {
    let parts: Vec<String> = name
        .0
        .iter()
        .filter_map(|p| p.as_ident())
        .map(|i| i.value.clone())
        .collect();
    match parts.as_slice() {
        [_catalog, schema] => Ok(NamespaceIdent::new(schema.clone())),
        _ => parse_namespace_from_object_name(name),
    }
}

/// Parse a sqlparser `ObjectName` into an iceberg `NamespaceIdent`.
///
/// - 1 part  → namespace = name
/// - 2 parts → ignore catalog prefix, namespace = parts[1]
fn parse_namespace_from_object_name(name: &ObjectName) -> sqe_core::Result<NamespaceIdent> {
    let parts: Vec<String> = name
        .0
        .iter()
        .filter_map(|p| p.as_ident())
        .map(|ident| ident.value.clone())
        .collect();

    match parts.len() {
        1 => Ok(NamespaceIdent::new(parts[0].clone())),
        2 => Ok(NamespaceIdent::new(parts[1].clone())),
        n => Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            format!("Invalid schema reference with {n} parts: {name}"),
        )),
    }
}

/// Short label for a RefDdl, used in logs.
fn ddl_action_label(ddl: &RefDdl) -> &'static str {
    match ddl {
        RefDdl::CreateBranch { .. } => "create_branch",
        RefDdl::CreateTag { .. } => "create_tag",
        RefDdl::DropBranch { .. } => "drop_branch",
        RefDdl::DropTag { .. } => "drop_tag",
    }
}

/// Resolve a user-provided snapshot id, falling back to the current snapshot
/// when `given` is None. Fails when the snapshot id does not exist in the
/// table's history, or when the table has no snapshots at all.
fn resolve_snapshot_id(table: &iceberg::table::Table, given: Option<i64>) -> sqe_core::Result<i64> {
    match given {
        Some(id) => {
            // A ref on an open transaction's snapshot would publish it (#821).
            if table.metadata().snapshot_by_id(id).is_none()
                || sqe_catalog::txn::txn_private_snapshots(table.metadata()).contains(&id)
            {
                return Err(SqeError::with_code(
                    SqeErrorCode::InvalidArguments,
                    format!("snapshot id {id} not found in table history"),
                ));
            }
            Ok(id)
        }
        None => table.metadata().current_snapshot_id().ok_or_else(|| {
            SqeError::Execution(
                "cannot create a ref on a table with no snapshots; run INSERT first".to_string(),
            )
        }),
    }
}

fn branch_retention(spec: &BranchRetention) -> SnapshotRetention {
    SnapshotRetention::Branch {
        min_snapshots_to_keep: spec.min_snapshots_to_keep,
        max_snapshot_age_ms: spec.max_snapshot_age_ms,
        max_ref_age_ms: spec.max_ref_age_ms,
    }
}

/// Parse a dotted string like `ns.t` into a sqlparser `ObjectName`.
pub fn parse_object_name(s: &str) -> sqe_core::Result<ObjectName> {
    let idents: Vec<sqlparser::ast::Ident> = s
        .split('.')
        .map(|p| sqlparser::ast::Ident::new(p.trim_matches('"')))
        .collect();
    if idents.is_empty() {
        return Err(SqeError::with_code(
            SqeErrorCode::InvalidArguments,
            format!("invalid table reference: '{s}'"),
        ));
    }
    Ok(ObjectName::from(idents))
}

/// Check if an iceberg error indicates a table was not found.
///
/// Distinct from `is_namespace_not_found`. A "namespace does not exist"
/// error means the schema is missing entirely, which is a different
/// failure class from a missing table inside an existing schema.
/// The two must not both swallow the same error or DROP TABLE IF EXISTS
/// will mask schema-creation failures (see Polaris bench incident
/// 2026-05-06: silent CREATE SCHEMA failure surfaced 37s later as a
/// CATALOG_ERROR on the next CTAS).
fn is_table_not_found(err: &iceberg::Error) -> bool {
    let msg = err.to_string().to_lowercase();

    // Reject namespace errors first so the "does not exist" / "404"
    // generic patterns below cannot match them.
    if is_namespace_not_found_msg(&msg) {
        return false;
    }

    msg.contains("table not found")
        || msg.contains("no such table")
        || msg.contains("table does not exist")
        || msg.contains("not found")
        || msg.contains("does not exist")
        || msg.contains("404")
}

/// Check if an iceberg error indicates a namespace was not found.
///
/// `pub(crate)` so `maintenance_log::append_row` can reuse it: `table_exists`
/// on a missing-namespace state table can surface as an error on some
/// catalog backends rather than a clean `Ok(false)`, and that case is
/// "state table absent" too (see maintenance_log.rs's best-effort skip).
pub fn is_namespace_not_found(err: &iceberg::Error) -> bool {
    is_namespace_not_found_msg(&err.to_string().to_lowercase())
}

/// Internal helper. Matches the namespace-specific phrasings Polaris
/// and other Iceberg REST catalogs return for a missing namespace.
/// Caller must lower-case the message.
fn is_namespace_not_found_msg(msg: &str) -> bool {
    msg.contains("namespace not found")
        || msg.contains("no such namespace")
        || msg.contains("namespace does not exist")
        || msg.contains("under a namespace that does not exist")
        || msg.contains("schema not found")
        || msg.contains("schema does not exist")
}

/// Check if an iceberg error says a namespace still holds tables or views
/// (Polaris answers 409 "Namespace ... is not empty"; SQLite "is not empty").
fn is_namespace_not_empty(err: &iceberg::Error) -> bool {
    let msg = err.to_string().to_lowercase();
    msg.contains("not empty")
}

/// Check if an iceberg error indicates a namespace already exists.
fn is_namespace_already_exists(err: &iceberg::Error) -> bool {
    let msg = err.to_string().to_lowercase();
    msg.contains("already exists") || msg.contains("409") || msg.contains("conflict")
}

/// Collect the Iceberg view `properties` map from a parsed `CREATE VIEW`.
///
/// Trino's `COMMENT` and `SECURITY` clauses reach the AST via
/// `sqe_sql::view_compat`, which folds them into `CreateView::comment` and a
/// `WITH (sqe_view_security = ...)` option. Writing them onto the view means the
/// intent travels with the object in Iceberg metadata instead of being dropped
/// at parse time, the same argument as `sqe.column-tags`.
///
/// `SECURITY DEFINER` is RECORDED, NOT HONOURED, and the warning says so. Trino's
/// DEFINER runs a view with its creator's privileges; SQE has no service account
/// to run as, so views always evaluate as INVOKER. That is stricter than DEFINER
/// asks for (a reader who was meant to be shielded from base-table grants is
/// denied instead of allowed), so it fails closed. The warning exists because the
/// resulting denials are otherwise unexplainable to someone whose view works in
/// Trino.
fn view_properties(cv: &sqlparser::ast::CreateView, username: &str) -> HashMap<String, String> {
    let mut props = HashMap::new();
    if let Some(comment) = &cv.comment {
        props.insert("comment".to_string(), comment.clone());
    }

    for opt in view_options(cv) {
        let SqlOption::KeyValue { key, value } = opt else {
            continue;
        };
        if !key
            .value
            .eq_ignore_ascii_case(sqe_sql::VIEW_SECURITY_OPTION)
        {
            continue;
        }
        let mode = match value {
            Expr::Value(v) => match &v.value {
                Value::SingleQuotedString(s) => s.clone(),
                other => other.to_string(),
            },
            other => other.to_string(),
        };
        props.insert("sqe.view-security".to_string(), mode.clone());
        if mode.eq_ignore_ascii_case("definer") {
            props.insert("sqe.view-definer".to_string(), username.to_string());
            tracing::warn!(
                view = %cv.name,
                definer = %username,
                "SECURITY DEFINER recorded but not enforced: SQE evaluates views with \
                 the querying user's privileges (INVOKER). Readers still need access to \
                 the view's base tables, so a reader without them is denied rather than \
                 shielded. Grant the base tables, or keep the view for users who \
                 already have them."
            );
        }
    }
    props
}

/// The `WITH (...)` / `OPTIONS (...)` list of a `CREATE VIEW`.
fn view_options(cv: &sqlparser::ast::CreateView) -> &[SqlOption] {
    match &cv.options {
        sqlparser::ast::CreateTableOptions::With(opts) => opts,
        sqlparser::ast::CreateTableOptions::Options(opts) => opts,
        _ => &[],
    }
}

/// The `WITH` option that lets `CREATE OR REPLACE VIEW` drop other engines'
/// representations (#900). A statement option, never a view property:
/// [`view_properties`] skips it.
const VIEW_DROP_DIALECTS_OPTION: &str = "drop_dialects";

/// The dialects named in `WITH (drop_dialects = 'spark, trino')`, lowercased.
fn view_drop_dialects(cv: &sqlparser::ast::CreateView) -> Vec<String> {
    let mut out = Vec::new();
    for opt in view_options(cv) {
        let SqlOption::KeyValue { key, value } = opt else {
            continue;
        };
        if !key.value.eq_ignore_ascii_case(VIEW_DROP_DIALECTS_OPTION) {
            continue;
        }
        let list = match value {
            Expr::Value(v) => match &v.value {
                Value::SingleQuotedString(s) => s.clone(),
                other => other.to_string(),
            },
            other => other.to_string(),
        };
        out.extend(
            list.split(',')
                .map(|d| d.trim().to_ascii_lowercase())
                .filter(|d| !d.is_empty()),
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::ast::Ident;

    fn create_view_stmt(sql: &str) -> sqlparser::ast::CreateView {
        let dialect = sqlparser::dialect::GenericDialect {};
        match sqlparser::parser::Parser::parse_sql(&dialect, sql)
            .unwrap()
            .pop()
        {
            Some(Statement::CreateView(cv)) => cv,
            other => panic!("expected CREATE VIEW, got {other:?}"),
        }
    }

    /// #900: the opt-in is read case-insensitively, split on commas and
    /// lowercased, and never persisted as a view property.
    #[test]
    fn view_drop_dialects_is_parsed_and_not_a_property() {
        let cv = create_view_stmt(
            "CREATE OR REPLACE VIEW v WITH (DROP_DIALECTS = 'Spark, trino,') AS SELECT 1 AS x",
        );
        assert_eq!(view_drop_dialects(&cv), ["spark", "trino"]);
        assert!(view_properties(&cv, "alice").is_empty());

        let cv = create_view_stmt("CREATE OR REPLACE VIEW v AS SELECT 1 AS x");
        assert!(view_drop_dialects(&cv).is_empty());
    }

    fn empty_locks() -> TableLockMap {
        StdArc::new(std::sync::Mutex::new(HashMap::new()))
    }

    /// An ALTER rewrites `sqe.json-columns` only when the JSON set moves:
    /// a rename carries the name, a drop or retype removes it, and the last
    /// one removes the property (#848).
    #[test]
    fn json_columns_update_follows_the_alter() {
        use sqe_core::json_columns::JSON_COLUMNS_PROP;
        let props = HashMap::from([(JSON_COLUMNS_PROP.to_string(), r#"["j"]"#.to_string())]);

        assert!(json_columns_update(&props, &[]).is_none());
        assert!(json_columns_update(&props, &[JsonColumnChange::Remove("other".into())]).is_none());
        assert!(
            json_columns_update(&HashMap::new(), &[JsonColumnChange::Remove("x".into())]).is_none(),
            "a plain ALTER on a table without JSON columns writes no property"
        );

        match json_columns_update(
            &props,
            &[JsonColumnChange::Rename {
                old: "j".into(),
                new: "doc".into(),
            }],
        ) {
            Some(TableUpdate::SetProperties { updates }) => {
                assert_eq!(updates[JSON_COLUMNS_PROP], r#"["doc"]"#)
            }
            other => panic!("expected SetProperties, got {other:?}"),
        }

        match json_columns_update(&props, &[JsonColumnChange::Remove("j".into())]) {
            Some(TableUpdate::RemoveProperties { removals }) => {
                assert_eq!(removals, vec![JSON_COLUMNS_PROP.to_string()])
            }
            other => panic!("expected RemoveProperties, got {other:?}"),
        }

        match json_columns_update(&HashMap::new(), &[JsonColumnChange::Add("k".into())]) {
            Some(TableUpdate::SetProperties { updates }) => {
                assert_eq!(updates[JSON_COLUMNS_PROP], r#"["k"]"#)
            }
            other => panic!("expected SetProperties, got {other:?}"),
        }
    }

    #[test]
    fn is_json_type_matches_only_json() {
        assert!(is_json_type(&sqlparser::ast::DataType::JSON));
        assert!(!is_json_type(&sqlparser::ast::DataType::Varchar(None)));
        assert!(!is_json_type(&sqlparser::ast::DataType::JSONB));
    }

    #[test]
    fn remove_struct_subfield_drops_leaf_and_recurses() {
        use iceberg::spec::{NestedField, PrimitiveType, StructType, Type};
        let int_ty = || Type::Primitive(PrimitiveType::Int);
        // struct { a (id 2), b (id 3) }
        let st = StructType::new(vec![
            StdArc::new(NestedField::required(2, "a", int_ty())),
            StdArc::new(NestedField::required(3, "b", int_ty())),
        ]);
        let out = remove_struct_subfield(&st, &["b".to_string()], false)
            .unwrap()
            .unwrap();
        assert_eq!(
            out.fields()
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            vec!["a"]
        );
        assert_eq!(out.fields()[0].id, 2, "retained field keeps its id");

        // Missing leaf: errors without IF EXISTS, no-op (None) with it.
        assert!(remove_struct_subfield(&st, &["z".to_string()], false).is_err());
        assert!(remove_struct_subfield(&st, &["z".to_string()], true)
            .unwrap()
            .is_none());

        // Nested: struct { s: struct { x (6), y (7) } } drop s.y
        let nested = StructType::new(vec![StdArc::new(NestedField::required(
            5,
            "s",
            Type::Struct(StructType::new(vec![
                StdArc::new(NestedField::required(6, "x", int_ty())),
                StdArc::new(NestedField::required(7, "y", int_ty())),
            ])),
        ))]);
        let out2 = remove_struct_subfield(&nested, &["s".to_string(), "y".to_string()], false)
            .unwrap()
            .unwrap();
        let Type::Struct(inner) = &*out2.fields()[0].field_type else {
            panic!("s should still be a struct");
        };
        assert_eq!(
            inner
                .fields()
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            vec!["x"]
        );
        assert_eq!(
            inner.fields()[0].id,
            6,
            "nested retained field keeps its id"
        );
    }

    #[test]
    fn keyed_lock_identity_table() {
        // (label, first key, second key, same lock expected)
        let cases = [
            // Same underlying Mutex => the two callers serialize on it.
            (
                "keyed_lock_same_key_returns_same_arc",
                "sales.orders",
                "sales.orders",
                true,
            ),
            // Different tables get independent locks => no false contention.
            (
                "keyed_lock_different_keys_return_distinct_arcs",
                "sales.orders",
                "sales.customers",
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, first, second, same) in cases {
            let locks = empty_locks();
            let a = keyed_lock(&locks, first.to_string());
            let b = keyed_lock(&locks, second.to_string());
            if StdArc::ptr_eq(&a, &b) != same {
                failures.push(format!("{label}: ptr_eq should be {same}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Two tasks contending on the SAME keyed lock observe mutual exclusion:
    /// the read-merge-commit critical section never interleaves, which is what
    /// prevents the lost-update on concurrent SET TAGS. We model the critical
    /// section with a non-atomic read-modify-write of a shared counter under the
    /// lock; if the lock failed to serialize, the final value would be < the
    /// number of increments.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn keyed_lock_serializes_same_key_critical_section() {
        let locks = empty_locks();
        let counter = StdArc::new(std::sync::Mutex::new(0u64));
        let mut handles = Vec::new();
        for _ in 0..50 {
            let lock = keyed_lock(&locks, "ns.tbl".to_string());
            let counter = StdArc::clone(&counter);
            handles.push(tokio::spawn(async move {
                let _guard = lock.lock().await;
                // Non-atomic RMW across an await: only safe because _guard
                // serializes. Read, yield, write-back.
                let cur = *counter.lock().unwrap();
                tokio::task::yield_now().await;
                *counter.lock().unwrap() = cur + 1;
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        assert_eq!(
            *counter.lock().unwrap(),
            50,
            "serialized critical section must not lose updates"
        );
    }

    // ─── namespace_without_catalog: peel the catalog off catalog.schema ──
    #[test]
    fn namespace_without_catalog_table() {
        // (label, name parts, expected namespace)
        let cases: [(&str, &[&str], &str); 2] = [
            (
                "test_namespace_without_catalog_strips_catalog",
                &["ws_team_a", "dev_raw"],
                "dev_raw",
            ),
            (
                "test_namespace_without_catalog_one_part_unchanged",
                &["dev_raw"],
                "dev_raw",
            ),
        ];
        let mut failures = Vec::new();
        for (label, parts, want) in cases {
            let name = ObjectName::from(parts.iter().map(|p| Ident::new(*p)).collect::<Vec<_>>());
            let ns = namespace_without_catalog(&name).unwrap();
            if ns != NamespaceIdent::new(want.to_string()) {
                failures.push(format!("{label}: got {ns:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // ─── Error discriminator tests ────────────────────────────────
    //
    // The risk these tests guard against: a missing-namespace error
    // getting mis-classified as table-not-found and silently swallowed
    // by DROP TABLE IF EXISTS. That masked an upstream CREATE SCHEMA
    // failure in the Polaris bench on 2026-05-06 (clickbench load).
    //
    // We construct iceberg::Error via the public Error::new API. The
    // Polaris error path uses ErrorKind::Unexpected with a message
    // string, not the typed NamespaceNotFound kind, so the match has
    // to read the message.

    use iceberg::{Error as IcebergError, ErrorKind};

    fn unexpected(msg: &str) -> IcebergError {
        IcebergError::new(ErrorKind::Unexpected, msg)
    }

    #[test]
    fn is_namespace_not_found_table() {
        // (label, message)
        let cases = [
            // Exact wording observed from Polaris in the 2026-05-06 incident.
            (
                "namespace_not_found_recognises_polaris_create_table_phrasing",
                "Failed to create table: Unexpected => \
                 Tried to create a table under a namespace that does not exist",
            ),
            (
                "namespace_not_found_recognises_common_phrasings/namespace_does_not_exist",
                "namespace does not exist",
            ),
            (
                "namespace_not_found_recognises_common_phrasings/namespace_not_found",
                "Namespace not found",
            ),
            (
                "namespace_not_found_recognises_common_phrasings/no_such_namespace",
                "no such namespace: foo",
            ),
            (
                "namespace_not_found_recognises_common_phrasings/schema_does_not_exist",
                "schema does not exist",
            ),
            (
                "namespace_not_found_recognises_common_phrasings/schema_not_found",
                "schema not found",
            ),
        ];
        let mut failures = Vec::new();
        for (label, msg) in cases {
            if !is_namespace_not_found(&unexpected(msg)) {
                failures.push(format!("{label}: should match: {msg}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn table_not_found_does_not_swallow_namespace_errors() {
        // Critical invariant: if we cannot tell table-missing from
        // namespace-missing, DROP TABLE IF EXISTS will swallow a
        // missing-schema condition and the operator will only see the
        // failure on the next CTAS, far from the root cause.
        for msg in [
            "Tried to create a table under a namespace that does not exist",
            "namespace does not exist",
            "no such namespace: foo",
        ] {
            let e = unexpected(msg);
            assert!(
                !is_table_not_found(&e),
                "is_table_not_found must reject namespace-missing message: {msg}"
            );
        }
    }

    #[test]
    fn table_not_found_recognises_real_table_errors() {
        for msg in [
            "table not found: foo.bar",
            "No such table",
            "Table does not exist",
            "404 Not Found",
        ] {
            let e = unexpected(msg);
            assert!(is_table_not_found(&e), "should match: {msg}");
        }
    }

    #[test]
    fn namespace_already_exists_recognises_common_phrasings() {
        for msg in ["namespace already exists", "409 Conflict", "Conflict"] {
            let e = unexpected(msg);
            assert!(is_namespace_already_exists(&e), "should match: {msg}");
        }
    }

    #[test]
    fn table_ref_to_ident_honours_session_schema_for_default_ns() {
        let mut session = Session::new(
            "alice".into(),
            sqe_core::SecretString::new("tok".into()),
            None,
            chrono::Utc::now(),
            vec![],
        );
        session.default_schema = Some("tpch_demo".into());
        let table = TableRef::parse("orders").unwrap();
        let ident = table_ref_to_ident(&table, &session);
        assert_eq!(ident.namespace().to_string(), "tpch_demo");
        assert_eq!(ident.name(), "orders");

        let qualified = TableRef::parse("sales.orders").unwrap();
        let ident = table_ref_to_ident(&qualified, &session);
        assert_eq!(ident.namespace().to_string(), "sales");
    }

    #[test]
    fn a_nested_member_is_promoted_in_place_keeping_every_id() {
        use iceberg::spec::{NestedField, PrimitiveType as P, StructType, Type};
        let leaf =
            |id, name: &str, p| StdArc::new(NestedField::optional(id, name, Type::Primitive(p)));
        let inner = StructType::new(vec![leaf(4, "x", P::Int), leaf(5, "u", P::Unknown)]);
        let outer = StructType::new(vec![
            leaf(2, "a", P::Int),
            StdArc::new(NestedField::required(3, "in", Type::Struct(inner))),
        ]);
        let path = |p: &str| p.split('.').map(str::to_string).collect::<Vec<_>>();

        let outer = Type::Struct(outer);
        let promote = |p: &str, dotted: &str, to: P| match set_nested_type(
            &outer,
            &path(p),
            dotted,
            &Type::Primitive(to),
        ) {
            Ok(Type::Struct(s)) => Ok(s),
            Ok(other) => panic!("{p}: a struct stays a struct, got {other}"),
            Err(e) => Err(e),
        };

        let out = promote("in.x", "s.in.x", P::Long).expect("int -> long");
        let ids: Vec<i32> = out.fields().iter().map(|f| f.id).collect();
        assert_eq!(ids, [2, 3]);
        let Type::Struct(promoted) = &*out.fields()[1].field_type else {
            panic!("in stays a struct");
        };
        assert!(out.fields()[1].required, "nullability kept");
        assert_eq!(promoted.fields()[0].id, 4);
        assert_eq!(*promoted.fields()[0].field_type, Type::Primitive(P::Long));
        assert_eq!(
            *promoted.fields()[1].field_type,
            Type::Primitive(P::Unknown)
        );

        let out = promote("in.u", "s.in.u", P::String).expect("unknown -> string");
        let Type::Struct(promoted) = &*out.fields()[1].field_type else {
            panic!("in stays a struct");
        };
        assert_eq!(promoted.fields()[1].id, 5);
        assert_eq!(*promoted.fields()[1].field_type, Type::Primitive(P::String));

        for (p, to) in [
            ("a", P::String),
            ("in", P::Long),
            ("nope", P::Long),
            ("a.x", P::Long),
        ] {
            let err = promote(p, p, to).expect_err(p);
            // "nope" is absent; the others are present but not promotable.
            let want = if p == "nope" {
                SqeErrorCode::ColumnNotFound
            } else if p == "a.x" {
                SqeErrorCode::InvalidArguments
            } else {
                SqeErrorCode::NotSupported
            };
            assert_eq!(err.error_code(), want, "{p}: {err}");
            assert!(err.to_string().contains(p), "{p}: {err}");
        }
    }

    /// `l.element` and `m.value` promote a list element and a map value in
    /// place; every id stays, the map key cannot change (#869).
    #[test]
    fn a_list_element_and_a_map_value_are_promoted_keeping_every_id() {
        use iceberg::spec::{ListType, MapType, NestedField, PrimitiveType as P, StructType, Type};
        let leaf =
            |id, name: &str, p| StdArc::new(NestedField::optional(id, name, Type::Primitive(p)));
        let path = |p: &str| p.split('.').map(str::to_string).collect::<Vec<_>>();

        let list = Type::List(ListType::new(StdArc::new(NestedField::required(
            2,
            "element",
            Type::Primitive(P::Int),
        ))));
        let Type::List(out) = set_nested_type(
            &list,
            &path("element"),
            "l.element",
            &Type::Primitive(P::Long),
        )
        .expect("int -> long") else {
            panic!("a list stays a list");
        };
        assert_eq!(out.element_field.id, 2);
        assert!(out.element_field.required, "nullability kept");
        assert_eq!(*out.element_field.field_type, Type::Primitive(P::Long));

        let map = Type::Map(MapType::new(
            StdArc::new(NestedField::required(3, "key", Type::Primitive(P::Int))),
            StdArc::new(NestedField::optional(
                4,
                "value",
                Type::Struct(StructType::new(vec![leaf(5, "f", P::Float)])),
            )),
        ));
        let Type::Map(out) = set_nested_type(
            &map,
            &path("value.f"),
            "m.value.f",
            &Type::Primitive(P::Double),
        )
        .expect("float -> double") else {
            panic!("a map stays a map");
        };
        assert_eq!((out.key_field.id, out.value_field.id), (3, 4));
        assert_eq!(*out.key_field.field_type, Type::Primitive(P::Int));
        let Type::Struct(value) = &*out.value_field.field_type else {
            panic!("the value stays a struct");
        };
        assert_eq!(value.fields()[0].id, 5);
        assert_eq!(*value.fields()[0].field_type, Type::Primitive(P::Double));

        for (ty, p, to) in [
            (&map, "key", P::Long),
            (&map, "value", P::Long),
            (&list, "item", P::Long),
            (&list, "element", P::String),
            (&list, "element.x", P::Long),
        ] {
            let dotted = format!("c.{p}");
            let err =
                set_nested_type(ty, &path(p), &dotted, &Type::Primitive(to)).expect_err(&dotted);
            // A map key cannot change type, the map value is a struct and
            // int -> string is no promotion; `item` and a path past the leaf
            // are not steps this shape has.
            let want = if matches!(p, "key" | "value" | "element") {
                SqeErrorCode::NotSupported
            } else {
                SqeErrorCode::InvalidArguments
            };
            assert_eq!(err.error_code(), want, "{dotted}: {err}");
            assert!(err.to_string().contains(&dotted), "{dotted}: {err}");
        }
    }

    #[test]
    fn type_promotion_follows_the_iceberg_spec() {
        use iceberg::spec::{PrimitiveType as P, Type};
        let t = |p: P| Type::Primitive(p);
        let dec = |precision, scale| t(P::Decimal { precision, scale });
        let allowed = [
            (t(P::Int), t(P::Long)),
            (t(P::Float), t(P::Double)),
            (dec(10, 2), dec(12, 2)),
            (t(P::Unknown), t(P::String)),
            (t(P::Unknown), t(P::Int)),
            (t(P::String), t(P::String)),
        ];
        for (from, to) in allowed {
            assert!(
                check_type_promotion("c", &from, &to).is_ok(),
                "{from} -> {to}"
            );
        }
        let refused = [
            (t(P::String), t(P::Int)),
            (t(P::Long), t(P::Int)),
            (t(P::Int), t(P::String)),
            (t(P::Double), t(P::Float)),
            (dec(10, 2), dec(8, 2)),
            (dec(10, 2), dec(12, 3)),
            (t(P::Date), t(P::Timestamp)),
            (t(P::Int), t(P::Unknown)),
        ];
        for (from, to) in refused {
            let err = check_type_promotion("c", &from, &to).expect_err("refused");
            assert_eq!(err.error_code(), SqeErrorCode::NotSupported, "{err}");
            assert!(
                err.to_string().contains("Cannot change column 'c'"),
                "{err}"
            );
        }
    }
}
