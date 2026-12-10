use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use datafusion::catalog::SchemaProvider;
use datafusion::common::tree_node::Transformed;
use datafusion::common::TableReference;
use datafusion::datasource::ViewTable;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::logical_expr::{LogicalPlan, SubqueryAlias, TableScanBuilder};
use datafusion::prelude::SessionContext;
use iceberg::NamespaceIdent;
use moka::sync::Cache as SyncCache;
use tracing::{debug, error, info, warn};

use sqe_core::config::StorageConfig;

use crate::catalog_provider::SqeCatalogProvider;
use crate::iceberg_scan::ScanTuning;
use crate::rest_catalog::SessionCatalog;
use crate::table_provider::SqeTableProvider;

/// Refresh interval for a namespace's table-name snapshot. A snapshot older
/// than this is re-listed by the next async pre-plan refresh, so DDL by other
/// writers becomes visible within a few seconds without any planning lookup
/// paying a REST round trip.
const TABLE_NAMES_TTL_SECS: u64 = 5;

/// Last known table + view names of one namespace for one principal
/// (architecture review 806).
///
/// `SchemaProvider::table_names()` is synchronous and has no error channel.
/// It used to bridge onto the network from inside a DataFusion hook and turn
/// a Polaris 503 into "this schema has no tables". It now serves this
/// snapshot, which is refreshed by [`refresh_namespace_listing`] from the
/// coordinator's async pre-plan path. A failed refresh keeps the previous
/// `names` and records why in `stale_error`, so readers can tell "empty"
/// from "unavailable".
#[derive(Debug, Clone)]
pub struct NamespaceListing {
    /// Tables then views, as of the last successful refresh.
    pub names: Vec<String>,
    /// The subset of `names` that are views, so `table_type` can answer
    /// `information_schema.tables` without loading every table.
    pub views: Vec<String>,
    /// When the last refresh (successful or not) was attempted.
    pub checked_at: Instant,
    /// Error text of the most recent failed refresh, or `None` when `names`
    /// reflects the catalog as of `checked_at`.
    pub stale_error: Option<String>,
    /// True when `stale_error` came from an authorization failure rather
    /// than an outage. Denied is a legitimate (empty) answer; unavailable
    /// is not.
    pub denied: bool,
    /// Set when a commit touched the namespace after (or while) these names
    /// were listed (#890). The names are still served, because they are the
    /// best answer there is, but the next pre-plan refresh re-lists, and
    /// `table_exist` treats them as unknown rather than as fact.
    pub invalidated: bool,
}

impl NamespaceListing {
    /// True when a refresh should run before the next planning pass.
    pub fn needs_refresh(&self) -> bool {
        self.invalidated || self.checked_at.elapsed() >= Duration::from_secs(TABLE_NAMES_TTL_SECS)
    }

    /// True when the snapshot is stale because the catalog could not be
    /// reached (not because the principal was denied).
    pub fn unavailable(&self) -> bool {
        self.stale_error.is_some() && !self.denied
    }
}

/// Process-global table-name snapshots keyed
/// `{token_fingerprint}|{warehouse}|{namespace}`. Global rather than per
/// provider because the coordinator builds a fresh `SessionContext` (and so
/// fresh providers) per query; a per-provider cache never survived to the
/// next statement, which is why the old 5 s TTL was "only within a single
/// provider instance's lifetime" (review 307). The principal is part of the
/// key so one user's visible names never serve another.
static TABLE_NAMES_SNAPSHOTS: LazyLock<SyncCache<String, Arc<NamespaceListing>>> =
    LazyLock::new(|| {
        SyncCache::builder()
            .max_capacity(20_000)
            .time_to_idle(Duration::from_secs(3600))
            .build()
    });

fn listing_key(catalog: &SessionCatalog, warehouse: &str, namespace: &str) -> String {
    format!("{}|{warehouse}|{namespace}", catalog.token_fingerprint())
}

/// Snapshot for `(catalog principal, warehouse, namespace)`, if any.
pub fn cached_namespace_listing(
    catalog: &SessionCatalog,
    warehouse: &str,
    namespace: &str,
) -> Option<Arc<NamespaceListing>> {
    TABLE_NAMES_SNAPSHOTS.get(&listing_key(catalog, warehouse, namespace))
}

/// Bumped by every invalidation, before it marks any snapshot (#890). A
/// refresh reads it before listing and again after storing: if it moved, a
/// commit may have landed after the listing was taken, so the stored
/// snapshot is marked invalidated instead of passing as fresh for a TTL.
/// Process-wide rather than per key, because a refresh in flight for a
/// principal with no snapshot yet has no entry to carry a flag; the cost is
/// an occasional extra re-list of an untouched namespace.
static LISTING_EPOCH: AtomicU64 = AtomicU64::new(0);

/// Mark one snapshot invalidated, keeping its names.
fn mark_invalidated(key: &str) {
    if let Some(listing) = TABLE_NAMES_SNAPSHOTS.get(key) {
        if !listing.invalidated {
            let marked = NamespaceListing {
                invalidated: true,
                ..(*listing).clone()
            };
            TABLE_NAMES_SNAPSHOTS.insert(key.to_string(), Arc::new(marked));
        }
    }
}

/// Mark every principal's snapshot of `namespace` (in any warehouse)
/// invalidated so the next pre-plan refresh of each session re-lists it.
///
/// A table created, dropped or renamed by one session is visible to all of
/// them, but snapshots are keyed per token: marking only the writer's left
/// every other session (a parallel dbt model with its own connection, another
/// user) answering `table_exist` and `information_schema.tables` from the
/// pre-DDL list until the TTL. Matching on the namespace alone over-marks a
/// same-named namespace in another warehouse, which only costs it a re-list.
///
/// The snapshot is marked, not deleted (#890): a reader that planned between
/// the refresh and this call would otherwise find no names at all and answer
/// `information_schema.columns` with zero rows for tables nobody touched.
pub fn invalidate_namespace_listing_all_tokens(namespace: &str) {
    LISTING_EPOCH.fetch_add(1, Ordering::SeqCst);
    let suffix = format!("|{namespace}");
    let keys: Vec<Arc<String>> = TABLE_NAMES_SNAPSHOTS
        .iter()
        .filter(|(key, _)| key.ends_with(&suffix))
        .map(|(key, _)| key)
        .collect();
    for key in keys {
        mark_invalidated(key.as_str());
    }
}

/// Mark the snapshot for one namespace invalidated so the next pre-plan
/// refresh re-lists it. Call after DDL that creates or drops a table/view.
pub fn invalidate_namespace_listing(catalog: &SessionCatalog, warehouse: &str, namespace: &str) {
    LISTING_EPOCH.fetch_add(1, Ordering::SeqCst);
    mark_invalidated(&listing_key(catalog, warehouse, namespace));
}

/// Fold one refresh outcome into the previous snapshot: success replaces the
/// names, failure keeps them and records the error. Pure so it is testable
/// without a catalog; `a_bridge_failure_keeps_previous_snapshot` in
/// `catalog_provider.rs` is the same rule for namespaces.
pub(crate) fn merge_listing(
    previous: Option<&NamespaceListing>,
    outcome: Result<Vec<String>, (String, bool)>,
) -> NamespaceListing {
    match outcome {
        Ok(names) => NamespaceListing {
            names,
            views: Vec::new(),
            checked_at: Instant::now(),
            stale_error: None,
            denied: false,
            invalidated: false,
        },
        Err((error, denied)) => NamespaceListing {
            names: previous.map(|p| p.names.clone()).unwrap_or_default(),
            views: previous.map(|p| p.views.clone()).unwrap_or_default(),
            checked_at: Instant::now(),
            stale_error: Some(error),
            denied,
            invalidated: previous.is_some_and(|p| p.invalidated),
        },
    }
}

/// List tables and views of `namespace` with the caller's bearer and store
/// the result as the namespace's snapshot. On failure the previous names are
/// kept and the error recorded; the error is also returned so an async caller
/// can decide whether to surface it.
///
/// This is the only place the table-name snapshot touches the network, and
/// it is `async`: call it from the coordinator's pre-plan path
/// (`refresh_referenced_namespaces`) or from `SqeCatalogProvider::refresh_namespace`.
pub async fn refresh_namespace_listing(
    catalog: &SessionCatalog,
    warehouse: &str,
    namespace: &str,
) -> sqe_core::Result<Arc<NamespaceListing>> {
    let key = listing_key(catalog, warehouse, namespace);
    let epoch = LISTING_EPOCH.load(Ordering::SeqCst);
    let previous = TABLE_NAMES_SNAPSHOTS.get(&key);
    let ns_ident = NamespaceIdent::new(namespace.to_string());

    let mut view_names: Vec<String> = Vec::new();
    let outcome = match catalog.list_tables(&ns_ident).await {
        Ok(tables) => {
            let mut names: Vec<String> = tables.iter().map(|t| t.name().to_string()).collect();
            // Views are additive: a failed view listing degrades to
            // tables-only rather than failing the whole snapshot, as before.
            match catalog.list_views(&ns_ident).await {
                Ok(views) => {
                    view_names = views.clone();
                    names.extend(views);
                }
                Err(e) => {
                    warn!(namespace = %namespace, error = %e, "Failed to list views; snapshot carries tables only");
                }
            }
            Ok(names)
        }
        Err(e) => {
            let denied = matches!(
                e.error_code(),
                sqe_core::SqeErrorCode::AccessDenied | sqe_core::SqeErrorCode::AuthenticationFailed
            );
            Err((e.to_string(), denied, e))
        }
    };

    let (merged, err) = match outcome {
        Ok(names) => {
            let mut merged = merge_listing(previous.as_deref(), Ok(names));
            merged.views = view_names;
            (merged, None)
        }
        Err((text, denied, e)) => (
            merge_listing(previous.as_deref(), Err((text, denied))),
            Some(e),
        ),
    };
    // A commit that landed while we listed may be missing from `names`.
    // Store the listing either way (it is the newest there is), marked so
    // the next statement re-lists. Checked again after the insert: an
    // invalidation that bumped the epoch after the first check marks the
    // entry itself, because its mark runs after its bump, which is after
    // this insert.
    let mut merged = merged;
    merged.invalidated |= LISTING_EPOCH.load(Ordering::SeqCst) != epoch;
    let merged = Arc::new(merged);
    TABLE_NAMES_SNAPSHOTS.insert(key.clone(), Arc::clone(&merged));
    if LISTING_EPOCH.load(Ordering::SeqCst) != epoch {
        mark_invalidated(&key);
    }
    match err {
        Some(e) => {
            error!(namespace = %namespace, error = %e, kept = merged.names.len(), "Failed to list tables; keeping previous snapshot");
            Err(e)
        }
        None => Ok(merged),
    }
}

/// Refresh the snapshots a statement is about to plan against, off the async
/// path (review 806). Refreshes the session default schema plus every
/// schema-qualified reference in `sql` that targets `warehouse`; schemas
/// whose snapshot is younger than [`TABLE_NAMES_TTL_SECS`] are skipped, so the
/// steady-state cost is two catalog calls per namespace per window, not per
/// query. Refresh failures are recorded in the snapshot, never propagated:
/// planning proceeds and `table()` reports the precise error for the table
/// it actually needs.
pub async fn refresh_referenced_namespaces(
    catalog: &SessionCatalog,
    warehouse: &str,
    sql: &str,
    default_schema: Option<&str>,
) {
    let mut namespaces: Vec<String> = Vec::new();
    if let Some(ns) = default_schema {
        namespaces.push(ns.to_string());
    }
    for (cat, schema) in sqe_sql::extract_schema_qualifiers_from_sql(sql) {
        if cat.as_deref().is_none_or(|c| c == warehouse) && !namespaces.contains(&schema) {
            namespaces.push(schema);
        }
    }
    for ns in namespaces {
        if ns.eq_ignore_ascii_case("information_schema") {
            continue;
        }
        let fresh =
            cached_namespace_listing(catalog, warehouse, &ns).is_some_and(|l| !l.needs_refresh());
        if fresh {
            continue;
        }
        // Errors are already folded into the snapshot with their reason.
        let _ = refresh_namespace_listing(catalog, warehouse, &ns).await;
    }
}

/// Return true if `name` is present in the namespace's table/view name set.
///
/// Pulled out of [`SqeSchemaProvider::table_exist`] so the existence check is
/// unit-testable without constructing a live `SessionCatalog` (which would
/// require a running Polaris). Issue #238.
fn name_exists_in(names: &[String], name: &str) -> bool {
    names.iter().any(|n| n == name)
}

/// A view lookup is valid only when the catalog confirms the table is absent.
/// Authorization and infrastructure failures must reach the client unchanged.
fn should_try_view_after_table_error(error: &sqe_core::SqeError) -> bool {
    error.error_code() == sqe_core::SqeErrorCode::TableNotFound
}

/// A catalog that answers 400 to loading a name it listed is saying the name
/// is not an Iceberg table: Unity Catalog lists its Delta tables in the
/// Iceberg REST namespace and refuses to load them ("not an Iceberg
/// compatible table"). Such a name resolves to no table, as an absent one
/// does. Raised instead, it failed every `information_schema.columns` read
/// of the catalog, because DataFusion loads every listed table for it and
/// stops at the first error. 401/403 and 5xx are not this case.
fn table_error_is_not_iceberg(error: &sqe_core::SqeError) -> bool {
    matches!(error, sqe_core::SqeError::CatalogHttp { status: 400, .. })
}

/// DataFusion `SchemaProvider` that maps an Iceberg namespace to a DataFusion schema.
///
/// Tables are loaded lazily when `table()` is called (async, so it may talk
/// to the catalog). `table_names()` is synchronous and serves the namespace's
/// last known snapshot; see [`NamespaceListing`].
#[derive(Debug)]
pub struct SqeSchemaProvider {
    session_catalog: Arc<SessionCatalog>,
    namespace: String,
    storage_config: StorageConfig,
    warehouse: String,
    prom_metrics: Option<Arc<sqe_metrics::MetricsRegistry>>,
    /// The scan tuning knobs, handed unchanged to every `SqeTableProvider`
    /// (#575).
    tuning: ScanTuning,
    /// Namespace names the owning `SqeCatalogProvider` already resolved for
    /// this session. `plan_view` builds its planning catalog from these
    /// instead of re-listing Polaris (review 307).
    known_namespaces: Vec<String>,
    /// Set when the most recent `table_names()` served no fresh snapshot
    /// (none yet, or stale after a failed refresh) so `table_exist` does not
    /// treat an outage as "table missing".
    listing_failed: AtomicBool,
    /// The session's name for this catalog when it is not the warehouse
    /// name; see [`SqeCatalogProvider::with_catalog_name`].
    catalog_name: Option<String>,
}

impl SqeSchemaProvider {
    /// Create a new schema provider for the given namespace.
    pub fn new(
        session_catalog: Arc<SessionCatalog>,
        namespace: String,
        storage_config: StorageConfig,
        warehouse: String,
    ) -> Self {
        Self {
            session_catalog,
            namespace,
            storage_config,
            warehouse,
            prom_metrics: None,
            tuning: ScanTuning::default(),
            known_namespaces: Vec::new(),
            listing_failed: AtomicBool::new(false),
            catalog_name: None,
        }
    }

    /// The session's name for this catalog, registered next to the
    /// warehouse when a view body is planned (#833).
    #[must_use = "with_catalog_name consumes self; bind the returned provider"]
    pub fn with_catalog_name(mut self, name: String) -> Self {
        self.catalog_name = (name != self.warehouse).then_some(name);
        self
    }

    /// Drop the cached `table_names()` snapshot for this namespace. Call after
    /// DDL that creates or drops a table/view so the next pre-plan refresh
    /// re-lists instead of waiting for the TTL.
    pub fn invalidate_table_names(&self) {
        invalidate_namespace_listing(&self.session_catalog, &self.warehouse, &self.namespace);
    }

    /// Re-list this namespace now (async). See [`refresh_namespace_listing`].
    pub async fn refresh_table_names(&self) -> sqe_core::Result<Arc<NamespaceListing>> {
        refresh_namespace_listing(&self.session_catalog, &self.warehouse, &self.namespace).await
    }

    /// The current snapshot, if one exists.
    pub fn cached_listing(&self) -> Option<Arc<NamespaceListing>> {
        cached_namespace_listing(&self.session_catalog, &self.warehouse, &self.namespace)
    }

    /// True when there is no snapshot or it is older than the TTL.
    pub fn needs_refresh(&self) -> bool {
        self.cached_listing().is_none_or(|l| l.needs_refresh())
    }

    /// Namespace names already resolved by the owning catalog provider, used
    /// by `plan_view` to avoid a fresh namespace listing.
    #[must_use = "with_known_namespaces consumes self; bind the returned provider"]
    pub fn with_known_namespaces(mut self, namespaces: Vec<String>) -> Self {
        self.known_namespaces = namespaces;
        self
    }

    /// Replace every scan tuning knob at once (#575), handed unchanged to
    /// each table provider this schema builds.
    #[must_use = "with_tuning consumes self; bind the returned provider"]
    pub fn with_tuning(mut self, tuning: ScanTuning) -> Self {
        self.tuning = tuning.normalized();
        self
    }

    /// The tuning every table provider of this namespace is built with.
    pub fn tuning(&self) -> &ScanTuning {
        &self.tuning
    }

    /// Set the prefetch concurrency propagated to every table provider's
    /// direct-read fast path. Sourced from `[storage] prefetch_concurrency`.
    pub fn with_prefetch_concurrency(mut self, concurrency: usize) -> Self {
        self.tuning.prefetch_concurrency = concurrency.max(1);
        self
    }

    /// Attach Prometheus metrics to propagate to table providers.
    #[must_use = "with_metrics consumes self; bind the returned provider"]
    pub fn with_metrics(mut self, metrics: Arc<sqe_metrics::MetricsRegistry>) -> Self {
        self.prom_metrics = Some(metrics);
        self
    }
}

#[async_trait]
impl SchemaProvider for SqeSchemaProvider {
    // `SchemaProvider::table_names()` is synchronous by design (returns
    // `Vec<String>`, not a `Future`) and has no error channel. It serves the
    // namespace's last known snapshot and never touches the network: the
    // snapshot is refreshed by `refresh_namespace_listing` from the
    // coordinator's async pre-plan path (review 806). A stale snapshot is
    // served with a warning; `listing_failed` lets `table_exist` treat it as
    // unknown rather than "absent".
    fn table_names(&self) -> Vec<String> {
        match self.cached_listing() {
            Some(listing) => {
                if let Some(err) = &listing.stale_error {
                    warn!(
                        namespace = %self.namespace,
                        error = %err,
                        denied = listing.denied,
                        age_secs = listing.checked_at.elapsed().as_secs(),
                        known = listing.names.len(),
                        "Serving last known table list; catalog listing is stale"
                    );
                }
                // An invalidated snapshot is served (#890) but is not proof
                // of absence, as a deleted one was not before it.
                let unknown = listing.stale_error.is_some() || listing.invalidated;
                self.listing_failed.store(unknown, Ordering::Relaxed);
                listing.names.clone()
            }
            None => {
                debug!(
                    namespace = %self.namespace,
                    "No table-name snapshot yet; refresh_namespace_listing has not run for this namespace"
                );
                self.listing_failed.store(true, Ordering::Relaxed);
                Vec::new()
            }
        }
    }

    /// DataFusion's `information_schema.tables` asks every listed name for its
    /// type, and the trait default answers by loading the table: one catalog
    /// round trip per table per metadata query, which dbt issues constantly
    /// (#664 follow-up). The snapshot already separates views from tables,
    /// so a name it knows is answered without the network. A name it does not
    /// know, or no usable snapshot at all, takes the loading path so the
    /// answer is never a guess.
    async fn table_type(&self, name: &str) -> DFResult<Option<TableType>> {
        if let Some(listing) = self.cached_listing() {
            if name_exists_in(&listing.names, name) {
                return Ok(Some(if name_exists_in(&listing.views, name) {
                    TableType::View
                } else {
                    TableType::Base
                }));
            }
        }
        self.table(name).await.map(|o| o.map(|t| t.table_type()))
    }

    fn table_exist(&self, name: &str) -> bool {
        // Issue #238: derive existence from the cached `table_names()` set
        // instead of issuing a fresh `table_exists()` + `load_view_sql` round
        // trip per call. The snapshot is process-global and refreshed off the
        // async path, so repeated existence probes during one planning pass
        // (and across the statements of a dbt run) cost zero REST calls.
        let names = self.table_names();
        if self.listing_failed.load(Ordering::Relaxed) {
            // No usable snapshot must not look like "table does not exist".
            // Treat existence as unknown-true so DROP/CREATE IF EXISTS hit the
            // catalog and surface the real error instead of no-op.
            return true;
        }
        name_exists_in(&names, name)
    }

    /// A name the namespace's snapshot lists but the catalog does not find
    /// is retried a few times before it is left out (#890): `CREATE OR
    /// REPLACE` that changes the schema stages, drops and renames, so a
    /// reader can catch the table missing for a moment, and
    /// `information_schema.columns` then answered zero rows for it. A name
    /// that is not listed, or that stays missing (dropped elsewhere; the
    /// next refresh drops it from the list), costs nothing extra or at most
    /// the backoff below.
    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        let mut delay = LISTED_NAME_RETRY_DELAY;
        for attempt in 0..=LISTED_NAME_RETRIES {
            match self.load_table_or_view(name).await? {
                Lookup::Found(provider) => return Ok(Some(provider)),
                Lookup::NotIceberg => return Ok(None),
                Lookup::Absent => {
                    let listed = self
                        .cached_listing()
                        .is_some_and(|l| name_exists_in(&l.names, name));
                    if !listed || attempt == LISTED_NAME_RETRIES {
                        return Ok(None);
                    }
                    debug!(
                        namespace = %self.namespace,
                        table = name,
                        attempt,
                        "Listed name not found; retrying (a concurrent replace may be swapping it)"
                    );
                    tokio::time::sleep(delay).await;
                    delay *= 2;
                }
            }
        }
        Ok(None)
    }
}

/// Retries for a listed name the catalog does not find, and the first
/// backoff (doubled each time: 25 + 50 + 100 ms at most). See
/// [`SqeSchemaProvider::table`].
const LISTED_NAME_RETRIES: u32 = 3;
const LISTED_NAME_RETRY_DELAY: Duration = Duration::from_millis(25);

/// What one catalog lookup of a name found.
enum Lookup {
    Found(Arc<dyn TableProvider>),
    /// The catalog lists the name but it is not an Iceberg table (a Delta
    /// table in Unity Catalog); resolves to no table without a retry.
    NotIceberg,
    Absent,
}

impl SqeSchemaProvider {
    /// The scan provider for a loaded table. The schema's and the catalog's
    /// tags are read in the same step as the table, with the caller's token
    /// (#924), and the load is reported with the schema's, which projects a
    /// tag committed outside SQE into Ranger (#903, #935).
    async fn table_provider(
        &self,
        table: iceberg::table::Table,
        table_ident: &iceberg::TableIdent,
    ) -> sqe_core::Result<SqeTableProvider> {
        let session = &self.session_catalog;
        // Both reads are independent calls with the caller's token.
        let (schema_tags, catalog_tags) = tokio::join!(
            session.schema_tag_state(table_ident.namespace()),
            session.catalog_tag_state()
        );
        let catalog = self.catalog_name.as_deref().unwrap_or(&self.warehouse);
        // Only the schema's tags go to the observer: catalog tags are never
        // projected to Ranger (#924).
        session.notify_table_loaded(catalog, table_ident, &table, &schema_tags);
        SqeTableProvider::try_new(table, schema_tags, catalog_tags).await
    }

    /// Load `name` as an Iceberg table, else as an Iceberg view.
    async fn load_table_or_view(&self, name: &str) -> DFResult<Lookup> {
        debug!(
            namespace = %self.namespace,
            table = name,
            "Loading table/view via SqeSchemaProvider"
        );

        let ns_ident = NamespaceIdent::new(self.namespace.clone());
        let table_ident = iceberg::TableIdent::new(ns_ident.clone(), name.to_string());

        // First: try loading as a regular Iceberg table
        let loaded = self.session_catalog.load_table(&table_ident).await;
        match loaded {
            Ok(table) => match self.table_provider(table, &table_ident).await {
                Ok(provider) => {
                    let provider = match self.prom_metrics {
                        Some(ref m) => provider.with_metrics(Arc::clone(m)),
                        None => provider,
                    };
                    let provider = provider
                        .with_tuning(self.tuning.clone())
                        .with_reloader(self.session_catalog.table_reloader(table_ident.clone()));
                    return Ok(Lookup::Found(Arc::new(provider)));
                }
                Err(e) => {
                    // The table exists; SQE cannot read its schema. Falling
                    // through to the view lookup answered "table not found"
                    // to a SELECT and left the table out of
                    // `information_schema` without a word (#890).
                    error!(table = name, error = %e, "Failed to create table provider");
                    return Err(DataFusionError::External(Box::new(e)));
                }
            },
            Err(e) if should_try_view_after_table_error(&e) => {
                // Info, not debug: when no view answers either, this line
                // holds the catalog's own reason behind the planner's
                // "table not found" (a 404 from loadTable, or from the
                // authorization HEAD on a cache hit). The namespace
                // listing's state goes with it: a lookup does not depend on
                // the listing, but a failing listing points at the same
                // cause (token, grant, catalog).
                let listing = self.cached_listing();
                let listing_state = match &listing {
                    None => "none",
                    Some(l) if l.stale_error.is_some() => "failed",
                    Some(_) => "ok",
                };
                let listing_error = listing
                    .as_ref()
                    .and_then(|l| l.stale_error.clone())
                    .unwrap_or_default();
                let listed = listing
                    .as_ref()
                    .is_some_and(|l| name_exists_in(&l.names, name));
                info!(
                    catalog = self.catalog_name.as_deref().unwrap_or(&self.warehouse),
                    warehouse = %self.warehouse,
                    namespace = %self.namespace,
                    table = name,
                    error = %e,
                    listing = listing_state,
                    listing_error = %listing_error,
                    listed,
                    "catalog answered table not found; trying view"
                );
            }
            Err(e) if table_error_is_not_iceberg(&e) => {
                debug!(table = name, error = %e, "Listed name is not an Iceberg table");
                crate::file_tvf_prepare::note_not_iceberg(&self.namespace, name);
                return Ok(Lookup::NotIceberg);
            }
            Err(e) => {
                // Swallowing a Polaris 403 here turns AccessDenied into
                // DataFusion's misleading "table not found" response.
                return Err(DataFusionError::External(Box::new(e)));
            }
        }

        // Second: try loading as an Iceberg view. Views are a REST-only
        // surface; other backends have no view endpoint to consult.
        if !self.session_catalog.is_rest_backend() {
            return Ok(Lookup::Absent);
        }
        match self.session_catalog.load_view_body(&ns_ident, name).await {
            Ok(Some(body)) => {
                debug!(
                    view = name,
                    sql = %body.sql,
                    default_schema = %body.default_schema,
                    "Loaded view SQL, planning..."
                );
                let view = self.plan_view(name, body).await?;
                return Ok(view.map_or(Lookup::Absent, Lookup::Found));
            }
            Ok(None) => {}
            Err(e) if e.is_not_found() => {
                debug!(view = name, error = %e, "View not found");
            }
            Err(e) => {
                // Same rule as the table path above: a 403, a 5xx, an open
                // breaker or an unsupported view dialect must reach the user
                // as itself, not as DataFusion's "table not found"
                // (architecture review 311).
                return Err(DataFusionError::External(Box::new(e)));
            }
        }

        Ok(Lookup::Absent)
    }
}

/// The schema a view body's unqualified table names resolve in when its
/// version names no `default-namespace`.
pub(crate) const VIEW_DEFAULT_SCHEMA: &str = "default";

/// Name every table scan in a view body by the table it actually resolved
/// to (`catalog.schema.table`). The scan keeps the name as written, and the
/// policy rewriter fills a missing schema from the QUERYING session's scope,
/// so an unqualified `orders` in a view would otherwise be governed as
/// whatever `orders` means after the reader's `USE`. A `SubqueryAlias` under
/// the written name keeps the column qualifiers the rest of the body uses.
///
/// `catalog` is the session's name for this catalog, the name a direct query
/// is governed by. A scan that names one of `aliases` (the warehouse, when the
/// config registers the catalog under another name) is renamed to it too: a
/// `catalog_scoped` policy store keys on the catalog, and a policy written for
/// the session's name must not miss the same table read through a view (#835).
fn qualify_view_scans(
    plan: LogicalPlan,
    catalog: &str,
    schema: &str,
    aliases: &[&str],
) -> DFResult<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| {
        let LogicalPlan::TableScan(scan) = &node else {
            return Ok(Transformed::no(node));
        };
        let full: TableReference = match &scan.table_name {
            TableReference::Full {
                catalog: named,
                schema: s,
                table,
            } if aliases.contains(&named.as_ref()) => {
                TableReference::full(catalog, Arc::clone(s), Arc::clone(table))
            }
            TableReference::Full { .. } => return Ok(Transformed::no(node)),
            written => written.clone().resolve(catalog, schema).into(),
        };
        let qualified = TableScanBuilder::new(full, scan.source.clone())
            .with_projection(scan.projection.clone())
            .with_filters(scan.filters.clone())
            .with_fetch(scan.fetch)
            .with_statistics_requests(scan.statistics_requests.as_ref().clone())
            .build()?;
        let alias = SubqueryAlias::try_new(
            Arc::new(LogicalPlan::TableScan(qualified)),
            scan.table_name.clone(),
        )?;
        Ok(Transformed::yes(LogicalPlan::SubqueryAlias(alias)))
    })
    .map(|t| t.data)
}

impl SqeSchemaProvider {
    /// A catalog provider for view planning built from the calling session's
    /// already-resolved namespace list and scan settings: zero namespace
    /// probes (review 307). Reused for the same warehouse and for siblings
    /// (with their own session catalog and namespace list).
    fn planning_catalog_provider(
        &self,
        session_catalog: Arc<SessionCatalog>,
        warehouse: String,
        namespaces: Vec<String>,
    ) -> SqeCatalogProvider {
        let mut provider = SqeCatalogProvider::with_namespaces(
            session_catalog,
            self.storage_config.clone(),
            warehouse,
            namespaces,
        )
        .with_tuning(self.tuning.clone());
        if let Some(m) = &self.prom_metrics {
            provider = provider.with_metrics(Arc::clone(m));
        }
        if let Some(name) = &self.catalog_name {
            provider = provider.with_catalog_name(name.clone());
        }
        provider
    }

    /// Plan a view's SQL and wrap it in a DataFusion ViewTable.
    ///
    /// Creates a minimal SessionContext with the calling session's catalog
    /// (same `SessionCatalog`, same namespace snapshot) registered so the
    /// view's SQL can reference tables in the same warehouse without a
    /// single `list_namespaces` call. Sibling warehouses named by the view
    /// body are registered lazily, only when planning fails to resolve a
    /// reference.
    ///
    /// Boxed at the definition (compile time, see
    /// docs/internal/plans/2026-09-07-compile-time-async-hubs.md): the
    /// coroutine holds a `DataFrame` (a `LogicalPlan`) across its awaits, and
    /// proving that `Send` walks DataFusion's whole plan graph. Done once
    /// here instead of again inside `SchemaProvider::table`.
    fn plan_view<'a>(
        &'a self,
        name: &'a str,
        body: crate::rest_catalog::ViewBody,
    ) -> futures::future::BoxFuture<'a, DFResult<Option<Arc<dyn TableProvider>>>> {
        Box::pin(plan_view_guarded(
            &self.warehouse,
            &self.namespace,
            name,
            self.plan_view_inner(name, body),
        ))
    }

    async fn plan_view_inner(
        &self,
        name: &str,
        body: crate::rest_catalog::ViewBody,
    ) -> DFResult<Option<Arc<dyn TableProvider>>> {
        let crate::rest_catalog::ViewBody {
            sql,
            default_schema,
        } = body;
        let catalog_name = &self.warehouse;
        let mini_ctx = view_planning_context(catalog_name, &default_schema)?;

        // The view's own namespace and the one its body was written against
        // are always resolvable, even when the owning provider's list was
        // built before they existed.
        let mut namespaces = self.known_namespaces.clone();
        for ns in [&self.namespace, &default_schema] {
            if !namespaces.contains(ns) {
                namespaces.push(ns.clone());
            }
        }
        let planning_catalog: Arc<dyn datafusion::catalog::CatalogProvider> =
            Arc::new(self.planning_catalog_provider(
                self.session_catalog.clone(),
                self.warehouse.clone(),
                namespaces,
            ));
        mini_ctx.register_catalog(catalog_name, Arc::clone(&planning_catalog));
        // A view body written in a session names this catalog the way that
        // session does (`iceberg.ns.t`), not by its warehouse (#833).
        if let Some(alias) = &self.catalog_name {
            mini_ctx.register_catalog(alias, planning_catalog);
        }

        let plan_err = |e: DataFusionError| {
            DataFusionError::External(format!("Failed to plan view '{name}' SQL: {e}").into())
        };

        let df = match crate::file_tvf_prepare::plan_sql(&mini_ctx, &sql).await {
            Ok(df) => df,
            Err(first_err) => {
                // A view body may reference tables in OTHER catalogs (e.g. a
                // workspace ontology view in `ws_team_a.ontology` selecting
                // from `team_a_data.public.events`). Register every sibling
                // warehouse the view's SQL names, using the same user token
                // (Polaris/OPA still enforce access), and plan once more.
                // Failures are logged and skipped so the planner reports the
                // precise unresolved reference.
                let siblings: Vec<String> = sqe_sql::extract_catalog_qualifiers_from_sql(&sql)
                    .into_iter()
                    .filter(|s| s != catalog_name && Some(s) != self.catalog_name.as_ref())
                    .collect();
                if siblings.is_empty() {
                    return Err(plan_err(first_err));
                }
                for sibling in siblings {
                    match self.session_catalog.for_sibling_warehouse(&sibling).await {
                        Ok(sc) => {
                            match SqeCatalogProvider::try_new(
                                Arc::new(sc),
                                self.storage_config.clone(),
                                sibling.clone(),
                            )
                            .await
                            {
                                Ok(p) => {
                                    mini_ctx.register_catalog(&sibling, Arc::new(p));
                                    tracing::info!(
                                        view = %name,
                                        catalog = %sibling,
                                        "view planning: registered sibling catalog referenced by view body"
                                    );
                                }
                                Err(e) => tracing::warn!(
                                    view = %name,
                                    catalog = %sibling,
                                    error = %e,
                                    "view planning: failed to build sibling catalog provider"
                                ),
                            }
                        }
                        Err(e) => tracing::warn!(
                            view = %name,
                            catalog = %sibling,
                            error = %e,
                            "view planning: failed to open sibling warehouse session"
                        ),
                    }
                }
                crate::file_tvf_prepare::plan_sql(&mini_ctx, &sql).await.map_err(plan_err)?
            }
        };

        let view = match &self.catalog_name {
            Some(session_name) => view_table(
                df,
                name,
                sql,
                session_name,
                &default_schema,
                &[catalog_name],
            )?,
            None => view_table(df, name, sql, catalog_name, &default_schema, &[])?,
        };
        Ok(Some(view))
    }
}

/// The `SessionContext` a view body is planned in, with `catalog.schema` as
/// the default for its unqualified names, `schema` being the version's
/// `default-namespace`. The engine's flags, rules and functions, as a user
/// statement plans with: under a bare `SessionConfig` `year()` and `if()` did
/// not resolve, lambdas did not parse and `0.06` was a DOUBLE
/// (ai-portal-data#357, #359). The caller registers the catalogs the body
/// may name.
pub(crate) fn view_planning_context(catalog: &str, schema: &str) -> DFResult<SessionContext> {
    crate::session_tuning::view_planning_context(catalog, schema)
}

tokio::task_local! {
    /// The views this task is planning, outermost first, as folded
    /// `warehouse.namespace.view` keys. A view body naming a view already on
    /// the stack would plan forever.
    static VIEWS_IN_PLANNING: Vec<String>;
}

/// Deepest chain of views over views a query may plan.
const MAX_VIEW_DEPTH: usize = 32;

/// Run `plan`, the planning of view `warehouse.namespace.name`, refusing a
/// view whose body reaches itself (`CREATE OR REPLACE VIEW v AS SELECT *
/// FROM v`, or `a` over `b` over `a`). A view body plans in the reading task,
/// so the task-local stack sees every nested view load.
pub(crate) async fn plan_view_guarded<T>(
    warehouse: &str,
    namespace: &str,
    name: &str,
    plan: impl std::future::Future<Output = DFResult<T>>,
) -> DFResult<T> {
    let key = format!("{warehouse}.{namespace}.{name}").to_ascii_lowercase();
    let mut stack = VIEWS_IN_PLANNING.try_with(Clone::clone).unwrap_or_default();
    if let Some(start) = stack.iter().position(|k| *k == key) {
        let mut cycle = stack[start..].to_vec();
        cycle.push(key);
        return Err(DataFusionError::Plan(format!(
            "view {} references itself through {}",
            cycle[0],
            cycle.join(" -> ")
        )));
    }
    if stack.len() >= MAX_VIEW_DEPTH {
        return Err(DataFusionError::Plan(format!(
            "view {key} nests more than {MAX_VIEW_DEPTH} views deep"
        )));
    }
    stack.push(key);
    VIEWS_IN_PLANNING.scope(stack, plan).await
}

/// The `ViewTable` for view `name`, from its body planned in a
/// [`view_planning_context`]: scans named by the table they resolved to
/// ([`qualify_view_scans`], `session_name` being the catalog's name in the
/// reading session, `schema` the one the body was planned in and `aliases`
/// the catalog's other names), then optimized. `schema` must be the planning
/// context's default schema: the policy rewriter governs a scan by the name
/// this gives it, so naming `t` from `marts` as `default.t` would apply the
/// wrong table's policies.
pub(crate) fn view_table(
    df: datafusion::dataframe::DataFrame,
    name: &str,
    sql: String,
    session_name: &str,
    schema: &str,
    aliases: &[&str],
) -> DFResult<Arc<dyn TableProvider>> {
    let (state, plan) = df.into_parts();
    let plan = qualify_view_scans(plan, session_name, schema, aliases)?;
    let plan = state.optimize(&plan).map_err(|e| {
        DataFusionError::External(format!("Failed to optimize view '{name}' plan: {e}").into())
    })?;
    Ok(Arc::new(ViewTable::new(plan, Some(sql))))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Plan view `views[0]`, whose body names `views[1]`, and so on.
    fn plan_chain(
        views: &'static [&'static str],
    ) -> futures::future::BoxFuture<'static, DFResult<()>> {
        Box::pin(plan_view_guarded("WH", "ns", views[0], async move {
            match views.get(1) {
                Some(_) => plan_chain(&views[1..]).await,
                None => Ok(()),
            }
        }))
    }

    #[tokio::test]
    async fn view_planning_refuses_a_view_that_reaches_itself() {
        let err = plan_chain(&["v", "V"]).await.unwrap_err().to_string();
        assert!(
            err.contains("view wh.ns.v references itself through wh.ns.v -> wh.ns.v"),
            "{err}"
        );
        let err = plan_chain(&["a", "b", "a"]).await.unwrap_err().to_string();
        assert!(err.contains("wh.ns.a -> wh.ns.b -> wh.ns.a"), "{err}");

        // A view used twice side by side is no cycle, and the stack does
        // not outlive the planning that pushed it.
        plan_chain(&["a", "b"]).await.unwrap();
        plan_chain(&["a", "b"]).await.unwrap();
        static DEEP: [&str; 40] = [
            "v0", "v1", "v2", "v3", "v4", "v5", "v6", "v7", "v8", "v9", "v10", "v11", "v12", "v13",
            "v14", "v15", "v16", "v17", "v18", "v19", "v20", "v21", "v22", "v23", "v24", "v25",
            "v26", "v27", "v28", "v29", "v30", "v31", "v32", "v33", "v34", "v35", "v36", "v37",
            "v38", "v39",
        ];
        let err = plan_chain(&DEEP).await.unwrap_err().to_string();
        assert!(err.contains("more than 32 views deep"), "{err}");
    }

    /// DDL is visible to every session, so it marks every principal's
    /// snapshot of the namespace for a re-list, and only that namespace's.
    /// The names stay served until then (#890).
    #[test]
    fn ddl_invalidation_marks_every_tokens_listing_of_the_namespace() {
        let tag = uuid::Uuid::new_v4().to_string();
        let ns = format!("cbs_silver_{}", &tag[..8]);
        let other = format!("x.{ns}");
        let keys = [
            format!("tokA|wh|{ns}"),
            format!("tokB|wh|{ns}"),
            format!("tokA|other_wh|{ns}"),
            format!("tokA|wh|{other}"),
        ];
        for key in &keys {
            TABLE_NAMES_SNAPSHOTS.insert(
                key.clone(),
                Arc::new(merge_listing(None, Ok(vec!["t".to_string()]))),
            );
        }
        invalidate_namespace_listing_all_tokens(&ns);
        for key in &keys[..3] {
            let listing = TABLE_NAMES_SNAPSHOTS.get(key).expect("names are kept");
            let marked = listing.invalidated && listing.needs_refresh();
            assert!(marked, "{key} not marked");
            assert_eq!(listing.names, ["t"], "{key}");
        }
        let other = TABLE_NAMES_SNAPSHOTS.get(&keys[3]);
        let other = other.expect("other namespace");
        assert!(!other.invalidated, "`x.{ns}` is a different namespace");
    }

    /// A successful refresh clears the mark; a failed one keeps it, so the
    /// next statement tries again.
    #[test]
    fn refresh_outcome_decides_whether_the_mark_stays() {
        let marked = NamespaceListing {
            invalidated: true,
            ..merge_listing(None, Ok(vec!["t".to_string()]))
        };
        assert!(!merge_listing(Some(&marked), Ok(vec![])).invalidated);
        let failed = merge_listing(Some(&marked), Err(("503".to_string(), false)));
        assert!(failed.invalidated && failed.needs_refresh());
        assert_eq!(failed.names, ["t"]);
    }

    /// A view body's scans carry the table they resolved to, so the policy
    /// rewriter never fills their schema from the reader's session scope.
    #[test]
    fn view_scans_are_named_by_the_table_they_resolved_to() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::logical_expr::builder::table_scan;
        use datafusion::prelude::col;

        let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let orders = table_scan(Some("orders"), &schema, None).unwrap().build().unwrap();
        let plan = table_scan(Some(TableReference::partial("me", "x")), &schema, None)
            .unwrap()
            .cross_join(orders)
            .unwrap()
            .project(vec![col("orders.id")])
            .unwrap()
            .build()
            .unwrap();

        let qualified = qualify_view_scans(plan.clone(), "wh", "default", &[]).unwrap();

        assert_eq!(scan_names(&qualified), ["wh.default.orders", "wh.me.x"]);
        assert_eq!(
            qualified.schema(),
            plan.schema(),
            "the body's output is unchanged"
        );
    }

    /// Under an aliased config catalog, a view body's scans carry the
    /// session's name for the catalog, the key a direct query is governed by,
    /// whether the body left the catalog out or named the warehouse (#835).
    /// Another catalog's scan keeps its name.
    #[test]
    fn view_scans_take_the_sessions_catalog_name() {
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::logical_expr::builder::table_scan;
        use datafusion::prelude::col;

        let schema = Schema::new(vec![Field::new("id", DataType::Int64, true)]);
        let scan = |name: TableReference| {
            table_scan(Some(name), &schema, None)
                .unwrap()
                .build()
                .unwrap()
        };
        let plan = datafusion::logical_expr::LogicalPlanBuilder::from(scan(TableReference::bare(
            "orders",
        )))
        .cross_join(scan(TableReference::full("test_warehouse", "ns", "t")))
        .unwrap()
        .cross_join(scan(TableReference::full("other", "ns", "u")))
        .unwrap()
        .project(vec![
            col("orders.id"),
            col("test_warehouse.ns.t.id"),
            col("other.ns.u.id"),
        ])
        .unwrap()
        .build()
        .unwrap();

        let qualified =
            qualify_view_scans(plan.clone(), "iceberg", "default", &["test_warehouse"]).unwrap();

        assert_eq!(
            scan_names(&qualified),
            ["iceberg.default.orders", "iceberg.ns.t", "other.ns.u"]
        );
        assert_eq!(
            qualified.schema(),
            plan.schema(),
            "the body's output is unchanged"
        );
    }

    fn scan_names(plan: &LogicalPlan) -> Vec<String> {
        use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
        let mut names = Vec::new();
        plan.apply(|n| {
            if let LogicalPlan::TableScan(s) = n {
                names.push(s.table_name.to_string());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        names.sort();
        names
    }

    #[test]
    fn name_exists_in_matches_tables_and_views() {
        let names = vec![
            "orders".to_string(),
            "customers".to_string(),
            "sales_view".to_string(),
        ];
        assert!(name_exists_in(&names, "orders"));
        assert!(name_exists_in(&names, "sales_view"));
        assert!(!name_exists_in(&names, "missing"));
        // Existence is case-sensitive and exact, mirroring catalog identifiers.
        assert!(!name_exists_in(&names, "Orders"));
        assert!(!name_exists_in(&[], "orders"));
    }

    #[test]
    fn view_fallback_is_limited_to_a_genuine_table_miss() {
        let missing =
            sqe_core::SqeError::Catalog("Failed to load table: HTTP 404 Not Found: orders".into());
        let denied = sqe_core::SqeError::sourced(
            sqe_core::SqeErrorCode::AccessDenied,
            "Access denied: Failed to load table",
            std::io::Error::new(std::io::ErrorKind::PermissionDenied, "403 Forbidden"),
        );

        assert!(should_try_view_after_table_error(&missing));
        assert!(!should_try_view_after_table_error(&denied));
    }

    #[test]
    fn only_a_bad_request_marks_a_listed_name_as_not_iceberg() {
        let http = |status| sqe_core::SqeError::CatalogHttp {
            status,
            op: sqe_core::CatalogOp::Other,
            body: "Failed to load table".into(),
        };
        assert!(table_error_is_not_iceberg(&http(400)));
        for status in [401, 403, 404, 500, 503] {
            assert!(!table_error_is_not_iceberg(&http(status)), "{status}");
        }
    }

    /// Review 806: a failed refresh keeps the previous names and records the
    /// reason, so `SHOW TABLES` on a warm session during an outage answers
    /// with the last known list plus a warning, never with zero rows.
    #[test]
    fn failed_refresh_keeps_previous_names_and_records_error() {
        let previous = merge_listing(None, Ok(vec!["orders".into(), "customers".into()]));
        assert!(previous.stale_error.is_none());
        assert!(!previous.unavailable());

        let stale = merge_listing(
            Some(&previous),
            Err(("503 service unavailable".to_string(), false)),
        );
        assert_eq!(stale.names, vec!["orders", "customers"]);
        assert_eq!(
            stale.stale_error.as_deref(),
            Some("503 service unavailable")
        );
        assert!(stale.unavailable(), "non-auth failure is 'unavailable'");

        let denied = merge_listing(Some(&previous), Err(("403 forbidden".to_string(), true)));
        assert!(denied.denied);
        assert!(
            !denied.unavailable(),
            "denied is a legitimate answer, not an outage"
        );
    }

    /// A cold snapshot that fails on first refresh carries no names but is
    /// still distinguishable from an empty namespace.
    #[test]
    fn cold_failed_refresh_is_empty_but_flagged() {
        let l = merge_listing(None, Err(("timeout".to_string(), false)));
        assert!(l.names.is_empty());
        assert!(l.unavailable());
    }

    /// A freshly refreshed snapshot is inside the TTL; an old one is not.
    #[test]
    fn needs_refresh_follows_ttl() {
        let mut l = merge_listing(None, Ok(vec![]));
        assert!(!l.needs_refresh());
        l.checked_at = Instant::now() - Duration::from_secs(TABLE_NAMES_TTL_SECS + 1);
        assert!(l.needs_refresh());
    }
}
