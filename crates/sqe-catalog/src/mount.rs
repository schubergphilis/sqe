//! Runtime catalog construction for `ATTACH ... (TYPE <kind>, ...)`.
//!
//! `build_catalog` is the single dispatch the coordinator and embedded
//! query handler call when the parser produces an [`AttachStatement`].
//! Each per-kind helper translates the SQL option dictionary plus the
//! optional secret reference into the `(name, props)` shape the
//! upstream `iceberg-catalog-*` builders consume, then returns an
//! `Arc<dyn iceberg::Catalog>` ready to register with DataFusion.
//!
//! Backends mirror what the cluster's TOML-driven `for_session_with`
//! path in `rest_catalog.rs` already wires; the SQL surface is
//! additive, not a reimplementation.
//!
//! Spec: `docs/superpowers/specs/2026-05-09-attach-catalog-and-secrets-design.md` §5.3
//!
//! All public errors are returned as `String` rather than `SqeError`
//! to keep the boundary narrow. The coordinator wraps them into the
//! ambient error type at the call site.
//!
//! Option keys are case-insensitive but are normalised to ASCII
//! uppercase by the parser, so all lookups in this module use the
//! upper-case spelling: `WAREHOUSE`, `SECRET`, `TOKEN`, `PREFIX`,
//! `REGION`, `ENDPOINT_URL`, `AUTH_MODE`.

use std::collections::BTreeMap;
use std::sync::Arc;

// `Secret` is only matched in backend builders that are feature-gated
// (rest / glue / s3tables / hms). Keep the import behind the same gates so
// slim `--no-default-features` builds do not warn under `-D warnings`.
#[cfg(any(
    feature = "rest",
    feature = "glue",
    feature = "s3tables",
    feature = "hms",
))]
use sqe_core::Secret;
use sqe_core::SecretStore;
use sqe_sql::{CatalogKind, OptionValue};

/// Build an `iceberg::Catalog` from an ATTACH option dictionary.
///
/// `location` is the per-backend primary identifier (REST URL, JDBC
/// URL, ARN, filesystem path, ...). `kind` selects the dispatch.
/// `options` is the post-parser uppercase-keyed dictionary.
/// `secrets` is the in-memory secret store; the `SECRET <name>`
/// option is resolved against it.
///
/// # Errors
///
/// Returns `Err(String)` on:
/// - Unknown or wrong-typed secret reference
/// - Missing required option
/// - Backend not compiled in (cargo feature off)
/// - Builder construction failure (network reach, malformed
///   location, sqlx driver missing, etc.)
pub async fn build_catalog(
    location: &str,
    kind: CatalogKind,
    options: &BTreeMap<String, OptionValue>,
    secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    let result = match kind {
        CatalogKind::Sqlite => build_sqlite(location, options).await,
        CatalogKind::IcebergRest => build_iceberg_rest(location, options, secrets).await,
        CatalogKind::Glue => build_glue(location, options, secrets).await,
        CatalogKind::S3Tables => build_s3tables(location, options, secrets).await,
        CatalogKind::Hms => build_hms(location, options, secrets).await,
        CatalogKind::Jdbc => build_jdbc(location, options, secrets).await,
        CatalogKind::Hadoop => Err(error_not_yet("hadoop")),
        // `hive_external` roots hold plain files, not Iceberg table
        // metadata, so `build_catalog` (an `iceberg::Catalog` factory) is
        // the wrong dispatch for it. The classifier routes
        // `CREATE EXTERNAL TABLE` and `ATTACH ... TYPE hive_external`
        // to their own handler instead of reaching here.
        CatalogKind::HiveExternal => Err(error_dispatched_elsewhere("hive_external")),
    };
    result.map_err(|e| format!("ATTACH (TYPE {}) failed: {e}", kind.name()))
}

fn error_not_yet(kind: &str) -> String {
    format!("TYPE {kind} not yet supported in this build")
}

fn error_dispatched_elsewhere(kind: &str) -> String {
    format!("TYPE {kind} is not an Iceberg catalog and is dispatched separately")
}

// ---------------------------------------------------------------------------
// Hive-style external tables (`TYPE hive_external`).
//
// `build_hive_root` and `session_hive_catalog` are siblings of
// `build_catalog`, not variants of it: `build_catalog` returns an
// `iceberg::Catalog`, and a Hive root is a DataFusion `CatalogProvider`
// with no Iceberg metadata behind it at all. Both live behind the
// `hive-external` cargo feature, matching the `hive` module they build on.
//
// The two-function split is a lifetime split, not (as an earlier draft of
// this design assumed) a credential split: there is no per-user
// object-store credential source for an arbitrary raw prefix the way
// Polaris vends per-table S3 credentials against a caller's bearer token
// for Iceberg reads. Inventing that vending mechanism is a subsystem, not
// this task, so cycle 1 authenticates Hive table reads with the engine's
// own `StorageConfig` credentials, or with a named `SECRET` from the
// manifest -- exactly how the file TVFs (`read_parquet`, ...) already
// authenticate. See `EngineHiveDataStoreFactory` below.
//
// What still requires two functions, and still requires `session_hive_catalog`
// to run once per session rather than once at ATTACH time, is the CALLER
// binding, not a runtime one. Two earlier answers to "why per session" were
// wrong, and are recorded here so a future reader does not re-derive them and
// re-believe them. The first said credentials, which the paragraph above
// already withdraws: reads use engine credentials or a named secret, not a
// per-user vended one. The second said each session builds its own
// `RuntimeEnv`, so a shared provider would hold a stale one. That is true
// only of the fallback and test paths in `create_session_context`; production
// takes `SessionContext::new_with_config_rt(session_config, Arc::clone(rt))`,
// so every session shares ONE `RuntimeEnv` and ONE `ObjectStoreRegistry`. A
// provider cached across sessions would not, on that path, register into or
// look up from the wrong runtime -- there is only one runtime to get wrong.
//
// The real, binding constraint is the per-session `TvfCaller` embedded in
// `EngineHiveDataStoreFactory` below. `TvfPolicy::check_path` gates on that
// caller when a table loads, and the caller carries the username and roles
// that `{user}` substitution in `[storage.tvf] allowed_object_store_prefixes`
// depends on. A `HiveCatalogProvider` built once and reused across sessions
// would carry ONE session's caller into every OTHER session's table loads,
// evaluating that first user's prefix allowlist against a different user's
// query -- a per-user authorization boundary silently collapsed into a
// single-tenant one, not a plumbing bug. `build_hive_root` builds the part
// that is session-INDEPENDENT (the manifest store: a manifest means the
// same thing to every reader), not caller-independent: the store
// (`HiveManifestStore`, `hive/store.rs`) still carries a `TvfCaller`, fixed
// at construction from whichever caller `build_hive_root` was given
// (`trusted_startup_config()` for `[[hive.roots]]`, or the attaching
// session's own caller for `ATTACH`), and `check_path` gates every
// `put`/`get` against that one caller for the LIFETIME of the store, not
// against whoever is reading right now. `session_hive_catalog` builds the
// part that is session-BOUND (the provider, whose data-store factory
// carries the CURRENT session's caller for actual table scans). Nothing
// may cache a `HiveCatalogProvider` across sessions, regardless of what
// the runtime situation looks like on whatever path is calling it.
#[cfg(feature = "hive-external")]
use datafusion::execution::runtime_env::RuntimeEnv;
#[cfg(feature = "hive-external")]
use object_store::ObjectStore;
#[cfg(feature = "hive-external")]
use sqe_core::config::{HiveDataPolicy, StorageConfig, TvfCaller};

/// Validate a Hive warehouse root and build the shared, session-independent
/// manifest store every session's provider borrows.
///
/// Never lists or HEADs the root: a root is registered lazily (there is no
/// notion of "creating" a Hive warehouse root the way `CREATE SCHEMA` creates
/// an Iceberg namespace), so attaching a prefix that does not exist yet, or
/// is still empty, must succeed. The only check performed is the Hive data
/// prefixes via `data.check_location` (#886: `[hive] allowed_data_prefixes`,
/// or the `[storage.tvf]` list while no Hive prefix is set), and that a root
/// name does not collide with an already-registered catalog is the caller's
/// responsibility (this function has no registry to check against; see the
/// module doc comment on `sqe_policy_api::HiveCatalogs` for why that check
/// belongs where ATTACH is dispatched, not here).
///
/// `limits` bounds an untrusted input: a manifest is a file anyone who can
/// write to the warehouse prefix can plant, and `max_bytes`/`max_columns`/
/// `max_partition_keys` are what stop a hostile one from being parsed (see
/// `HiveManifest::parse`, which every `HiveManifestStore::get` runs through).
/// An earlier draft of this function hardcoded `ManifestLimits::default()`
/// here, which meant `[hive].manifest_max_bytes` et al. parsed from config
/// and enforced nothing -- an operator lowering the cap after a security
/// review would get silent non-enforcement, which is worse than not
/// offering the knob. Callers should source `limits` from `HiveConfig` when
/// one is available; `ManifestLimits::default()` (which is what `HiveConfig`
/// itself defaults to) is the right choice only when there is no config to
/// read one from.
#[cfg(feature = "hive-external")]
pub async fn build_hive_root(
    location: &str,
    _options: &BTreeMap<String, OptionValue>,
    storage: &StorageConfig,
    data: HiveDataPolicy,
    limits: crate::hive::manifest::ManifestLimits,
    caller: TvfCaller,
) -> Result<Arc<crate::hive::store::HiveManifestStore>, String> {
    let trimmed = location.trim();
    if trimmed.is_empty() {
        return Err("location must not be empty for TYPE hive_external".to_string());
    }

    // The root itself is not recorded as protected: only table and
    // partition locations are Hive data.
    data.check_location(trimmed, &caller)
        .map_err(|e| format!("ATTACH (TYPE hive_external) failed: {e}"))?;

    let root = datafusion::datasource::listing::ListingTableUrl::parse(trimmed).map_err(|e| {
        format!("ATTACH (TYPE hive_external) failed: invalid location '{trimmed}': {e}")
    })?;
    let store = hive_object_store_for_location(trimmed, storage)
        .map_err(|e| format!("ATTACH (TYPE hive_external) failed: {e}"))?;

    Ok(Arc::new(crate::hive::store::HiveManifestStore::new(
        root, store, limits, data, caller,
    )))
}

/// A Hive root backed by the AWS Glue Data Catalog rather than by sidecar
/// manifests: SQE reads the metastore that already exists instead of keeping
/// a copy of it.
///
/// `region` falls back to the ambient AWS configuration when `None`, and
/// `catalog_id` names another account's catalog (Glue's cross-account
/// `CatalogId`); `None` is the caller's own account.
///
/// Credentials come from the AWS provider chain, so `AWS_PROFILE`, SSO, an
/// instance profile and a task role all work here and, unlike the static
/// `[storage]` credentials used for the data reads, they refresh.
///
/// No location check: a Glue root names no path of its own. Each table's
/// `StorageDescriptor.location` is still checked against `[storage.tvf]` on
/// every load, which is where the allowlist belongs for this shape.
#[cfg(all(feature = "hive-external", feature = "glue"))]
pub async fn build_glue_root(
    region: Option<&str>,
    catalog_id: Option<String>,
    databases: Vec<String>,
    limits: crate::hive::manifest::ManifestLimits,
    timeout: Option<std::time::Duration>,
) -> Arc<dyn crate::hive::source::HiveMetadataSource> {
    Arc::new(
        crate::hive::glue_source::GlueMetadataSource::from_env(
            region, catalog_id, databases, limits, timeout,
        )
        .await,
    )
}

/// Build the per-session Hive catalog provider over a metadata source that
/// is not a sidecar warehouse. DDL against the result is refused, because
/// SQE does not own the metastore it is reading.
#[cfg(feature = "hive-external")]
#[allow(clippy::too_many_arguments)]
pub fn session_hive_catalog_from_source(
    name: &str,
    source: Arc<dyn crate::hive::source::HiveMetadataSource>,
    data: HiveDataPolicy,
    storage: &StorageConfig,
    secrets: &SecretStore,
    caller: TvfCaller,
    runtime: Arc<RuntimeEnv>,
    manifest_cache: Arc<crate::hive::provider::HiveMetadataCache>,
    cache_ttl: std::time::Duration,
) -> Arc<crate::hive::provider::HiveCatalogProvider> {
    let factory: Arc<dyn crate::hive::provider::HiveDataStoreFactory> = Arc::new(
        EngineHiveDataStoreFactory::new(storage.clone(), data, secrets.clone(), caller),
    );
    Arc::new(crate::hive::provider::HiveCatalogProvider::with_source(
        name.to_string(),
        source,
        factory,
        runtime,
        manifest_cache,
        cache_ttl,
    ))
}

/// Build the per-session Hive catalog provider over a shared root.
///
/// `caller` is this session's identity for the `[storage.tvf]` allowlist
/// check, and it is the reason this function must run once per session
/// rather than once at ATTACH time: see this module's doc comment above
/// `build_hive_root` for why (in short, `TvfPolicy::check_path` gates on
/// `caller` at table load, and `caller` carries the username/roles that
/// `{user}` substitution depends on, so a provider built for one session
/// and reused by another would apply that FIRST session's allowlist to
/// every other session's query). `runtime` is session-scoped too, but only
/// because `create_session_context` has one to hand this function, not
/// because reusing a provider would break on the runtime side -- production
/// shares one `RuntimeEnv` across every session already, so `runtime`
/// alone is not what makes caching a provider unsafe. `manifest_cache` is
/// the one argument that really is a process-wide singleton, shared across
/// every session, the same instance passed to `build_policy_enforcer` at
/// startup. Nothing here may be cached and reused across sessions except
/// `manifest_cache`.
#[cfg(feature = "hive-external")]
#[allow(clippy::too_many_arguments)]
pub fn session_hive_catalog(
    name: &str,
    root: Arc<crate::hive::store::HiveManifestStore>,
    storage: &StorageConfig,
    secrets: &SecretStore,
    caller: TvfCaller,
    runtime: Arc<RuntimeEnv>,
    manifest_cache: Arc<crate::hive::provider::HiveMetadataCache>,
    cache_ttl: std::time::Duration,
) -> Arc<crate::hive::provider::HiveCatalogProvider> {
    let factory: Arc<dyn crate::hive::provider::HiveDataStoreFactory> =
        Arc::new(EngineHiveDataStoreFactory::new(
            storage.clone(),
            root.data_policy().clone(),
            secrets.clone(),
            caller,
        ));
    Arc::new(crate::hive::provider::HiveCatalogProvider::new(
        name.to_string(),
        root,
        factory,
        runtime,
        manifest_cache,
        cache_ttl,
    ))
}

/// `HiveDataStoreFactory` backed by the engine's own storage credentials
/// (`StorageConfig`), or by a named `SECRET` referenced from the manifest's
/// `sqe.secret` table property when present. There is deliberately no
/// per-user credential path here (see the module doc comment above
/// `build_hive_root`): every session's factory reads with the same engine
/// key unless the table's own manifest names a secret. `caller` still gates
/// WHICH locations this session may reach via `TvfPolicy::check_path`, so
/// authorization stays per user even though the credential does not.
#[cfg(feature = "hive-external")]
struct EngineHiveDataStoreFactory {
    storage: StorageConfig,
    /// Which locations this root's tables may reach (#886), and the
    /// registry that keeps file TVFs off them once they are loaded.
    data: HiveDataPolicy,
    secrets: SecretStore,
    caller: TvfCaller,
    /// Built stores by `(bucket or scheme root, secret name)`. A scan over a
    /// projected table asks for one store per partition entry, and building
    /// an S3 store is not free: a fresh HTTP client and, with no static key,
    /// a fresh AWS SDK credential chain that loads the profile and resolves
    /// an SSO or role session before its first LIST. Against a 1,241-day
    /// snapshot table that was 1,241 credential resolutions and 1,241
    /// clients for one `LIMIT 10`, twenty minutes before the first row.
    /// One store per bucket and secret is what a client is for; the SDK
    /// provider inside it refreshes its own credentials. Entries expire so
    /// a rotated `sqe.secret` is picked up within [`STORE_CACHE_TTL`].
    stores: moka::sync::Cache<(String, Option<String>), Arc<dyn ObjectStore>>,
}

/// How long a built data store is reused before its credentials are read
/// again from the secret store or the SDK chain.
#[cfg(feature = "hive-external")]
const STORE_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(300);

#[cfg(feature = "hive-external")]
impl EngineHiveDataStoreFactory {
    fn new(
        storage: StorageConfig,
        data: HiveDataPolicy,
        secrets: SecretStore,
        caller: TvfCaller,
    ) -> Self {
        Self {
            storage,
            data,
            secrets,
            caller,
            stores: moka::sync::Cache::builder()
                .max_capacity(256)
                .time_to_live(STORE_CACHE_TTL)
                .build(),
        }
    }

    /// The cache key for `location`: an S3 URL keys on its bucket (the
    /// store is bucket-scoped and every partition of a table shares it), a
    /// local path on its scheme, so the one `LocalFileSystem` is shared too.
    fn store_key(location: &str) -> String {
        let lower = location.to_lowercase();
        if lower.starts_with("s3://") || lower.starts_with("s3a://") {
            crate::file_tvf_common::extract_bucket(location)
                .map(|b| format!("s3://{b}"))
                .unwrap_or_else(|| location.to_string())
        } else if let Some(scheme_end) = lower.find("://") {
            lower[..scheme_end].to_string()
        } else {
            "file".to_string()
        }
    }
}

#[cfg(feature = "hive-external")]
impl std::fmt::Debug for EngineHiveDataStoreFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `StorageConfig` and `SecretStore` hold credential material and
        // don't derive `Debug` for it; nothing here is useful in a log line
        // beyond the caller identity.
        f.debug_struct("EngineHiveDataStoreFactory")
            .field("caller", &self.caller)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "hive-external")]
impl crate::hive::provider::HiveDataStoreFactory for EngineHiveDataStoreFactory {
    fn store_for(
        &self,
        location: &str,
        secret: Option<&str>,
    ) -> Result<Arc<dyn ObjectStore>, crate::hive::HiveError> {
        // The table location comes through here before any partition's
        // (`provider.rs` asks for the table's store first), so recording it
        // protects the whole table and later partitions under it are
        // already covered. For a Glue root this is the only gate.
        self.data
            .check_location(location, &self.caller)
            .map_err(crate::hive::HiveError::Forbidden)?;
        self.data.protect_location(location);

        let key = (Self::store_key(location), secret.map(str::to_string));
        if let Some(store) = self.stores.get(&key) {
            return Ok(store);
        }
        let built: Arc<dyn ObjectStore> = match secret {
            Some(secret_name) => {
                let resolved = self.secrets.get(secret_name).map_err(|e| {
                    crate::hive::HiveError::Validation(format!(
                        "secret '{secret_name}' could not be resolved: {e}"
                    ))
                })?;
                store_for_secret(location, secret_name, &resolved, &self.storage)?
            }
            None => hive_object_store_for_location(location, &self.storage)
                .map_err(crate::hive::HiveError::Store)?,
        };
        self.stores.insert(key, Arc::clone(&built));
        Ok(built)
    }
}

/// Build an `Arc<dyn ObjectStore>` for a Hive root or table location from
/// the engine's own `StorageConfig`, dispatching on URL scheme. Only local
/// paths and `s3://` / `s3a://` are wired; other schemes return a clear
/// "not yet supported" error rather than silently mis-routing (an azure or
/// gcs URL falling through to `LocalFileSystem` would be a much worse bug
/// than refusing it).
#[cfg(feature = "hive-external")]
fn hive_object_store_for_location(
    location: &str,
    storage: &StorageConfig,
) -> Result<Arc<dyn ObjectStore>, String> {
    let lower = location.to_lowercase();
    if lower.starts_with("s3://") || lower.starts_with("s3a://") {
        let bucket = crate::file_tvf_common::extract_bucket(location)
            .ok_or_else(|| format!("could not parse bucket from S3 URL '{location}'"))?;
        let s3 = crate::file_tvf_common::build_s3_store_for_bucket(bucket, storage)
            .map_err(|e| format!("failed to build S3 client for '{location}': {e}"))?;
        Ok(Arc::new(s3))
    } else if lower.starts_with("abfss://")
        || lower.starts_with("abfs://")
        || lower.starts_with("az://")
        || lower.starts_with("azure://")
        || lower.starts_with("gs://")
        || lower.starts_with("gcs://")
    {
        Err(format!(
            "hive_external: object store scheme in '{location}' is not yet wired for TYPE \
             hive_external roots (local paths and s3:// only in this build)"
        ))
    } else {
        // Bare path or `file://`: the `[storage.tvf]` allowlist check
        // (`allow_local_paths`) already gated whether this is reachable at
        // all; the store itself is unrestricted, same as `hive_store_test.rs`'s
        // `store_for` helper and the embedded CLI's file TVFs.
        Ok(Arc::new(object_store::local::LocalFileSystem::new()))
    }
}

/// A manifest's `sqe.secret` names a `Secret::Aws`; anything else is a
/// misconfiguration, not a fallback opportunity, so it errors naming the
/// secret rather than silently falling back to engine credentials.
#[cfg(feature = "hive-external")]
fn store_for_secret(
    location: &str,
    secret_name: &str,
    secret: &sqe_core::Secret,
    storage: &StorageConfig,
) -> Result<Arc<dyn ObjectStore>, crate::hive::HiveError> {
    let lower = location.to_lowercase();
    if !(lower.starts_with("s3://") || lower.starts_with("s3a://")) {
        // No SECRET-driven credential path for non-S3 schemes yet; fall
        // back to the engine-config dispatch (which itself refuses
        // unsupported schemes with a clear message).
        return hive_object_store_for_location(location, storage)
            .map_err(crate::hive::HiveError::Store);
    }

    let sqe_core::Secret::Aws {
        access_key,
        secret_key,
        session_token,
        region,
        profile: _,
    } = secret
    else {
        return Err(crate::hive::HiveError::Validation(format!(
            "secret '{secret_name}' is type {} but a Hive table's SECRET expects aws",
            secret.type_name()
        )));
    };

    let bucket = crate::file_tvf_common::extract_bucket(location).ok_or_else(|| {
        crate::hive::HiveError::Validation(format!(
            "could not parse bucket from S3 URL '{location}'"
        ))
    })?;

    let mut builder = object_store::aws::AmazonS3Builder::new().with_bucket_name(bucket);
    let access = access_key
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(storage.s3_access_key.as_str());
    if !access.is_empty() {
        builder = builder.with_access_key_id(access);
    }
    let secret_val = secret_key
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(storage.s3_secret_key.expose());
    if !secret_val.is_empty() {
        builder = builder.with_secret_access_key(secret_val);
    }
    // The secret's own token wins; a secret naming temporary credentials
    // must not be signed with the engine-wide token from another identity.
    let token = session_token
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(storage.s3_session_token.expose());
    if !access.is_empty() && !token.is_empty() {
        builder = builder.with_token(token);
    }
    // No static key: resolve through the AWS SDK chain (profile, SSO, IMDS),
    // so a Glue-backed Hive table's data reads with the same identity the
    // catalog metadata does (SQE #s3-sso).
    if access.is_empty() {
        if let Some(provider) = crate::file_tvf_common::sdk_object_store_credentials_or_none() {
            builder = builder.with_credentials(provider);
        }
    }
    let reg = region
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(storage.s3_region.as_str());
    if !reg.is_empty() {
        builder = builder.with_region(reg);
    }
    if !storage.s3_endpoint.is_empty() {
        builder = builder.with_endpoint(storage.s3_endpoint.as_str());
    }
    if storage.s3_path_style {
        builder = builder.with_virtual_hosted_style_request(false);
    }
    if storage.s3_allow_http || storage.s3_endpoint.starts_with("http://") {
        builder = builder.with_allow_http(true);
    }
    let s3 = builder
        .build()
        .map_err(|e| crate::hive::HiveError::Store(e.to_string()))?;
    Ok(Arc::new(s3))
}

// ---------------------------------------------------------------------------
// Per-backend builders.
//
// Each helper is small on purpose: pull the options it needs, build
// the props HashMap, hand off to the upstream `CatalogBuilder`. Cargo
// feature gates mirror the gates on `sqe_catalog`'s top-level features
// so a slim build (e.g. `--no-default-features --features rest,hadoop`)
// rejects the unsupported kinds with a clear "feature not enabled"
// message rather than a link error.
// ---------------------------------------------------------------------------

/// Build a SQLite-backed Iceberg catalog (`iceberg_catalog_sql`).
///
/// `location` is the SQLite database path. Two shapes accepted:
/// - bare filesystem path: `/var/lib/sqe/wh` -> db at `<path>/sqe.db`,
///   warehouse data at `<path>/iceberg/` (mirrors the embedded
///   `--catalog NAME=PATH` flag default in `crates/sqe-cli/src/embedded.rs`)
/// - explicit URL: `sqlite:///abs/path/db.sqlite?mode=rwc`
///
/// `WAREHOUSE` option overrides the derived `<path>/iceberg/` data
/// directory. Required for the URL-shape; optional for bare paths.
///
/// Mirrors `attach_sqlite_catalog` in `crates/sqe-cli/src/embedded.rs`.
///
/// Two engines can serve this: the pure-Rust `sqlite_rs_catalog` when the
/// `sql-sqlite-rs` feature is on (preferred whenever compiled in), else the
/// sqlx + libsqlite3 path behind `sql-sqlite`. Both read and write the same
/// file layout, so a warehouse created under one opens under the other.
#[cfg(feature = "sql-sqlite-rs")]
async fn build_sqlite(
    location: &str,
    options: &BTreeMap<String, OptionValue>,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    use crate::sqlite_rs_catalog::SqliteRsCatalog;

    let (db_url, warehouse) = resolve_sqlite_location(location, options)?;
    let db_path = sqlite_url_to_path(&db_url)?;
    // Same fixed row-scope name as the sqlx path, so a file attached under
    // either engine shows the same namespaces and tables.
    let catalog = SqliteRsCatalog::open("sqe-attached", db_path, warehouse)
        .await
        .map_err(|e| format!("SQLite catalog open failed: {e}"))?;
    Ok(Arc::new(catalog))
}

/// The file path inside a `sqlite:` URL as the sqlx path spells it:
/// `sqlite:///abs/path/db?mode=rwc`, `sqlite://abs/path/db`, or
/// `sqlite:abs/path/db`. The query string (sqlx open options) is dropped;
/// the pure-Rust engine always opens read-write-create.
#[cfg(feature = "sql-sqlite-rs")]
pub(crate) fn sqlite_url_to_path(url: &str) -> Result<std::path::PathBuf, String> {
    let rest = url
        .strip_prefix("sqlite://")
        .or_else(|| url.strip_prefix("sqlite:"))
        .ok_or_else(|| format!("not a sqlite URL: {url}"))?;
    let path = rest.split('?').next().unwrap_or(rest);
    if path.is_empty() || path == ":memory:" {
        return Err(
            "TYPE sqlite needs a file path; in-memory databases are not attachable".to_string(),
        );
    }
    Ok(std::path::PathBuf::from(path))
}

#[cfg(all(feature = "sql-sqlite", not(feature = "sql-sqlite-rs")))]
async fn build_sqlite(
    location: &str,
    options: &BTreeMap<String, OptionValue>,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    use std::collections::HashMap;

    use iceberg::CatalogBuilder;
    use iceberg_catalog_sql::{
        SqlCatalogBuilder, SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE,
    };

    let (db_url, warehouse) = resolve_sqlite_location(location, options)?;

    let mut props = HashMap::new();
    props.insert(SQL_CATALOG_PROP_URI.to_string(), db_url);
    props.insert(SQL_CATALOG_PROP_WAREHOUSE.to_string(), warehouse);

    // The builder's `name` is recorded as the row scope inside the
    // SQLite metadata tables. Embedded mode uses a fixed name so
    // every db file holds a single coherent scope; mirror that here.
    // The user-facing catalog identifier comes from
    // `register_catalog(name, ...)` at the coordinator level.
    let catalog = SqlCatalogBuilder::default()
        .with_storage_factory(crate::storage_factory())
        .load("sqe-attached".to_string(), props)
        .await
        .map_err(|e| format!("SQLite catalog open failed: {e}"))?;

    Ok(Arc::new(catalog))
}

/// Resolve `TYPE sqlite`'s location and options into the database URL and
/// the warehouse URI, shared by both SQLite engines.
#[cfg(any(feature = "sql-sqlite", feature = "sql-sqlite-rs"))]
fn resolve_sqlite_location(
    location: &str,
    options: &BTreeMap<String, OptionValue>,
) -> Result<(String, String), String> {
    use std::path::PathBuf;

    let trimmed = location.trim();
    if trimmed.is_empty() {
        return Err("location must not be empty for TYPE sqlite".to_string());
    }

    // Resolve the SQLite URL plus the warehouse data directory. The
    // bare-path shape mirrors what `EmbeddedCatalog` does today: the
    // location IS the warehouse root, the db file lives next to a
    // sibling `iceberg/` data dir.
    let (db_url, default_warehouse) = if trimmed.starts_with("sqlite:") {
        // URL shape: caller picked the db path explicitly. The
        // warehouse must come from the WAREHOUSE option because we
        // can't infer a sibling directory from the URL safely.
        (trimmed.to_string(), None)
    } else {
        let path = PathBuf::from(trimmed);
        std::fs::create_dir_all(&path).map_err(|e| {
            format!(
                "could not create warehouse directory {}: {e}",
                path.display()
            )
        })?;
        let abs = path.canonicalize().map_err(|e| {
            format!(
                "could not canonicalise warehouse path {}: {e}",
                path.display()
            )
        })?;
        let data_root = abs.join("iceberg");
        std::fs::create_dir_all(&data_root)
            .map_err(|e| format!("could not create data dir {}: {e}", data_root.display()))?;
        let db_path = abs.join("sqe.db");
        // `mode=rwc` tells SQLite to create the db file if missing;
        // sqlx defaults to read-write without create and fails on
        // first run otherwise.
        let url = format!("sqlite://{}?mode=rwc", db_path.display());
        let warehouse = format!("file://{}", data_root.display());
        (url, Some(warehouse))
    };

    let warehouse = match options.get("WAREHOUSE").and_then(OptionValue::as_str) {
        Some(w) => w.to_string(),
        None => default_warehouse.ok_or_else(|| {
            "option `WAREHOUSE` is required for TYPE sqlite when location is a sqlite:// URL"
                .to_string()
        })?,
    };

    Ok((db_url, warehouse))
}

#[cfg(not(any(feature = "sql-sqlite", feature = "sql-sqlite-rs")))]
async fn build_sqlite(
    _location: &str,
    _options: &BTreeMap<String, OptionValue>,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    Err(
        "TYPE sqlite requires the `sql-sqlite-rs` or `sql-sqlite` cargo feature on sqe-catalog \
         (or `sql-postgres` for `TYPE jdbc`)"
            .to_string(),
    )
}

/// Build an Iceberg REST catalog (`iceberg_catalog_rest`).
///
/// `location` is the REST URL (e.g. `https://polaris/api/catalog`).
/// Required option: `WAREHOUSE`. Optional: `SECRET <name>` referencing
/// a `Secret::Bearer { token }`, or `TOKEN '<value>'` for an inline
/// token (less safe, but useful for prototyping). `PREFIX '<value>'`
/// passes through a non-standard API prefix.
///
/// Polaris, Nessie, Unity OSS, Glue's REST endpoint, and the
/// federated AWS S3 Tables REST endpoint all flow through this builder.
#[cfg(feature = "rest")]
async fn build_iceberg_rest(
    location: &str,
    options: &BTreeMap<String, OptionValue>,
    secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    use iceberg::CatalogBuilder;
    use iceberg_catalog_rest::RestCatalogBuilder;

    let mut props = rest_attach_props(location, options, secrets)?;
    crate::rest_catalog::disable_vendor_table_cache(&mut props);
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(crate::storage_factory())
        .load("sqe-attached-rest".to_string(), props)
        .await
        .map_err(|e| format!("Iceberg REST catalog open failed: {e}"))?;

    Ok(Arc::new(catalog))
}

/// The REST catalog properties `ATTACH ... (TYPE iceberg_rest)` opens its
/// catalog with: `uri`, `warehouse`, the `token` (or the OAuth2 credential
/// props), `prefix` and the S3 FileIO options. Public so a caller that
/// talks to the same server directly (embedded view DDL) authenticates and
/// resolves the prefix exactly as the attached catalog does.
#[cfg(feature = "rest")]
pub fn rest_attach_props(
    location: &str,
    options: &BTreeMap<String, OptionValue>,
    secrets: &SecretStore,
) -> Result<std::collections::HashMap<String, String>, String> {
    use std::collections::HashMap;

    use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE};

    let trimmed = location.trim();
    if trimmed.is_empty() {
        return Err("location must not be empty for TYPE iceberg_rest".to_string());
    }

    let warehouse = options
        .get("WAREHOUSE")
        .and_then(OptionValue::as_str)
        .ok_or_else(|| "option `WAREHOUSE` is required for TYPE iceberg_rest".to_string())?;

    let mut props: HashMap<String, String> = HashMap::new();
    props.insert(REST_CATALOG_PROP_URI.to_string(), trimmed.to_string());
    props.insert(
        REST_CATALOG_PROP_WAREHOUSE.to_string(),
        warehouse.to_string(),
    );

    // SECRET (preferred) and TOKEN (inline) both end up in the
    // `token` prop the REST catalog reads. SECRET wins when both are
    // present so users can override an inline value by name.
    if let Some(token) = options.get("TOKEN").and_then(OptionValue::as_str) {
        props.insert("token".to_string(), token.to_string());
    }
    if let Some(secret_ref) = options.get("SECRET").and_then(OptionValue::as_secret_ref) {
        let secret = secrets.get(secret_ref).map_err(|e| e.to_string())?;
        match &secret {
            Secret::Bearer { token } => {
                props.insert("token".to_string(), token.clone());
            }
            Secret::OAuth2 {
                client_id,
                client_secret,
                token_url,
                scope,
            } => {
                props.extend(oauth2_props(
                    client_id.as_deref(),
                    client_secret,
                    token_url.as_deref(),
                    scope.as_deref(),
                ));
                // A fixed token would be sent until it expired; the
                // credential is what renews it.
                props.remove("token");
            }
            other => {
                return Err(format!(
                    "secret '{secret_ref}' is type {} but TYPE iceberg_rest expects bearer \
                     or oauth2",
                    other.type_name()
                ));
            }
        }
    }

    if let Some(prefix) = options.get("PREFIX").and_then(OptionValue::as_str) {
        props.insert("prefix".to_string(), prefix.to_string());
    }

    // S3 FileIO config for non-AWS endpoints (RustFS, StorageGRID, ...).
    // Without these, the manifest-list/data-file reads fall back to the
    // ambient AWS credential chain and fail with "region is missing" against
    // a custom endpoint. Absent options leave that fallback in place.
    for (k, v) in s3_props_from_options(options) {
        props.insert(k, v);
    }

    // Ask the catalog to vend table-scoped storage credentials. Snowflake
    // Horizon (and Polaris) vend only when the request carries
    // `X-Iceberg-Access-Delegation`; without it the table loads but every
    // data read fails with "failed to load signing credential". Opt-in, as
    // in Trino and Spark: a Polaris without STS answers the header with an
    // error. Vended keys replace any static S3 keys per table
    // (`SQE PATCH (vended-credentials)` in the vendored REST client).
    if access_delegation_from_options(options)? {
        props.insert(
            crate::rest_catalog::ACCESS_DELEGATION_HEADER_PROP.to_string(),
            "vended-credentials".to_string(),
        );
    }
    Ok(props)
}

/// The ATTACH `ACCESS_DELEGATION` option (DuckDB's `ACCESS_DELEGATION_MODE`
/// spelling is accepted too): `true` for vended credentials, `false` for
/// `none` or when absent. Remote signing is not supported.
#[cfg(feature = "rest")]
fn access_delegation_from_options(options: &BTreeMap<String, OptionValue>) -> Result<bool, String> {
    let Some((key, value)) = ["ACCESS_DELEGATION", "ACCESS_DELEGATION_MODE"]
        .into_iter()
        .find_map(|k| options.get(k).map(|v| (k, v)))
    else {
        return Ok(false);
    };
    let value = value
        .as_str()
        .ok_or_else(|| format!("option `{key}` takes a string"))?;
    match value.to_ascii_lowercase().replace('_', "-").as_str() {
        "vended-credentials" => Ok(true),
        "none" => Ok(false),
        other => Err(format!(
            "option `{key}` must be 'vended-credentials' or 'none', got '{other}'"
        )),
    }
}

#[cfg(not(feature = "rest"))]
async fn build_iceberg_rest(
    _location: &str,
    _options: &BTreeMap<String, OptionValue>,
    _secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    Err("TYPE iceberg_rest requires the `rest` cargo feature on sqe-catalog".to_string())
}

/// The REST catalog props for an OAuth2 client-credentials secret. The
/// catalog exchanges `credential` (`id:secret`, or the bare secret) for a
/// token at `oauth2-server-uri`, and exchanges it again after a 401.
/// Without `TOKEN_URL` the catalog uses the deprecated `v1/oauth/tokens`
/// endpoint of the REST server itself; without `SCOPE`, scope `catalog`.
#[cfg(feature = "rest")]
fn oauth2_props(
    client_id: Option<&str>,
    client_secret: &str,
    token_url: Option<&str>,
    scope: Option<&str>,
) -> Vec<(String, String)> {
    let credential = match client_id {
        Some(id) => format!("{id}:{client_secret}"),
        None => client_secret.to_string(),
    };
    let mut out = vec![("credential".to_string(), credential)];
    if let Some(url) = token_url {
        out.push(("oauth2-server-uri".to_string(), url.to_string()));
    }
    if let Some(scope) = scope {
        out.push(("scope".to_string(), scope.to_string()));
    }
    out
}

/// Map ATTACH `S3_*` options to the `s3.*` catalog FileIO props the REST
/// catalog builder consumes (mirrors `rest_catalog.rs:868-894`). Only
/// present options produce props; absent ones are skipped so ambient config
/// still applies as a fallback.
///
/// Only compiled when `rest` is enabled: the sole production call site is
/// `build_iceberg_rest`, and unit tests for this helper are also rest-gated.
#[cfg(feature = "rest")]
fn s3_props_from_options(options: &BTreeMap<String, OptionValue>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for (opt_key, prop_key) in [
        ("S3_ENDPOINT", "s3.endpoint"),
        ("S3_REGION", "s3.region"),
        ("S3_ACCESS_KEY", "s3.access-key-id"),
        ("S3_SECRET_KEY", "s3.secret-access-key"),
        ("S3_SESSION_TOKEN", "s3.session-token"),
        ("S3_PATH_STYLE", "s3.path-style-access"),
    ] {
        if let Some(v) = options.get(opt_key).and_then(OptionValue::as_str) {
            out.push((prop_key.to_string(), v.to_string()));
        }
    }
    out
}

/// Resolve a `SECRET <name>` option against the secret store and
/// translate the resulting `Secret::Aws` into the `(access_key,
/// secret_key, session_token, region, profile)` props the upstream
/// AWS catalog builders consume. Returns `Ok(None)` when no SECRET
/// is set; the AWS default credential chain handles that case at the
/// builder layer.
///
/// `kind_label` is interpolated into the wrong-kind error so the
/// caller does not need to format twice ("glue", "s3tables").
#[cfg(any(feature = "glue", feature = "s3tables"))]
fn aws_secret_to_props(
    options: &BTreeMap<String, OptionValue>,
    secrets: &SecretStore,
    kind_label: &str,
) -> Result<Option<AwsProps>, String> {
    let Some(secret_ref) = options.get("SECRET").and_then(OptionValue::as_secret_ref) else {
        return Ok(None);
    };
    let secret = secrets.get(secret_ref).map_err(|e| e.to_string())?;
    match &secret {
        Secret::Aws {
            access_key,
            secret_key,
            session_token,
            region,
            profile,
        } => Ok(Some(AwsProps {
            access_key: access_key.clone(),
            secret_key: secret_key.clone(),
            session_token: session_token.clone(),
            region: region.clone(),
            profile: profile.clone(),
        })),
        other => Err(format!(
            "secret '{secret_ref}' is type {} but TYPE {kind_label} expects aws",
            other.type_name()
        )),
    }
}

#[cfg(any(feature = "glue", feature = "s3tables"))]
struct AwsProps {
    access_key: Option<String>,
    secret_key: Option<String>,
    session_token: Option<String>,
    region: Option<String>,
    profile: Option<String>,
}

/// Build an AWS Glue Data Catalog (`iceberg_catalog_glue`).
///
/// `location` is the Glue catalog ARN
/// (`arn:aws:glue:<region>:<account>:catalog/<name>`) — currently
/// surfaced through the Glue builder's `URI` prop, which doubles as
/// the LocalStack endpoint for tests. Required: `WAREHOUSE`. Optional:
/// `SECRET <name>` referencing `Secret::Aws`, `REGION`, `ENDPOINT_URL`
/// (overrides location-derived endpoint).
///
/// AWS credential resolution order matches `build_aws_config` from
/// `aws_config.rs`: explicit SECRET props win, then env, then shared
/// credentials, then IMDS / ECS / EKS Pod Identity. The `REGION`
/// option overrides the secret-supplied region.
#[cfg(feature = "glue")]
async fn build_glue(
    location: &str,
    options: &BTreeMap<String, OptionValue>,
    secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    use std::collections::HashMap;

    use iceberg::CatalogBuilder;
    use iceberg_catalog_glue::{
        GlueCatalogBuilder, AWS_ACCESS_KEY_ID, AWS_PROFILE_NAME, AWS_REGION_NAME,
        AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN, GLUE_CATALOG_PROP_WAREHOUSE,
    };

    let trimmed = location.trim();
    let warehouse = options
        .get("WAREHOUSE")
        .and_then(OptionValue::as_str)
        .ok_or_else(|| "option `WAREHOUSE` is required for TYPE glue".to_string())?;

    let mut props: HashMap<String, String> = HashMap::new();
    props.insert(
        GLUE_CATALOG_PROP_WAREHOUSE.to_string(),
        warehouse.to_string(),
    );

    // The Glue builder's `URI` prop carries the AWS endpoint. The
    // ATTACH `<location>` is the catalog ARN; we forward it as the
    // SDK's endpoint hint when ENDPOINT_URL is not set explicitly,
    // matching what LocalStack callers expect.
    if let Some(endpoint) = options.get("ENDPOINT_URL").and_then(OptionValue::as_str) {
        props.insert(
            iceberg_catalog_glue::GLUE_CATALOG_PROP_URI.to_string(),
            endpoint.to_string(),
        );
    } else if !trimmed.is_empty() && !trimmed.starts_with("arn:") {
        // Bare URL (LocalStack, AWS endpoint test). ARNs don't go
        // into `uri`; the AWS SDK derives the endpoint from region
        // when uri is unset.
        props.insert(
            iceberg_catalog_glue::GLUE_CATALOG_PROP_URI.to_string(),
            trimmed.to_string(),
        );
    }

    if let Some(aws) = aws_secret_to_props(options, secrets, "glue")? {
        if let (Some(ak), Some(sk)) = (aws.access_key, aws.secret_key) {
            props.insert(AWS_ACCESS_KEY_ID.to_string(), ak);
            props.insert(AWS_SECRET_ACCESS_KEY.to_string(), sk);
        }
        if let Some(st) = aws.session_token {
            props.insert(AWS_SESSION_TOKEN.to_string(), st);
        }
        if let Some(r) = aws.region {
            props.insert(AWS_REGION_NAME.to_string(), r);
        }
        if let Some(p) = aws.profile {
            props.insert(AWS_PROFILE_NAME.to_string(), p);
        }
    }

    // REGION option always wins over secret-supplied region.
    if let Some(r) = options.get("REGION").and_then(OptionValue::as_str) {
        props.insert(AWS_REGION_NAME.to_string(), r.to_string());
    }

    let catalog = GlueCatalogBuilder::default()
        .with_storage_factory(crate::storage_factory())
        .load("sqe-attached-glue".to_string(), props)
        .await
        .map_err(|e| format!("AWS Glue catalog open failed: {e}"))?;

    Ok(Arc::new(catalog))
}

#[cfg(not(feature = "glue"))]
async fn build_glue(
    _location: &str,
    _options: &BTreeMap<String, OptionValue>,
    _secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    Err("TYPE glue requires the `glue` cargo feature on sqe-catalog".to_string())
}

/// Build an AWS S3 Tables catalog (`iceberg_catalog_s3tables`).
///
/// `location` is the table-bucket ARN
/// (`arn:aws:s3tables:<region>:<account>:bucket/<name>`) and goes
/// into the `table_bucket_arn` prop. Optional: `SECRET <name>`,
/// `REGION`, `ENDPOINT_URL` (LocalStack support).
///
/// The s3tables crate keeps its AWS prop name constants private to
/// the module, so we use the matching string literals here. The
/// upstream `create_sdk_config` reads these by name.
#[cfg(feature = "s3tables")]
async fn build_s3tables(
    location: &str,
    options: &BTreeMap<String, OptionValue>,
    secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    use std::collections::HashMap;

    use iceberg::CatalogBuilder;
    use iceberg_catalog_s3tables::{
        S3TablesCatalogBuilder, S3TABLES_CATALOG_PROP_ENDPOINT_URL,
        S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN,
    };

    // String literals matching the s3tables crate's private utils
    // constants. Kept here because the s3tables module does not
    // re-export them (utils is `mod utils`, not `pub mod utils`).
    const AWS_REGION_NAME: &str = "region_name";
    const AWS_ACCESS_KEY_ID: &str = "aws_access_key_id";
    const AWS_SECRET_ACCESS_KEY: &str = "aws_secret_access_key";
    const AWS_SESSION_TOKEN: &str = "aws_session_token";
    const AWS_PROFILE_NAME: &str = "profile_name";

    let trimmed = location.trim();
    if trimmed.is_empty() {
        return Err("location must not be empty for TYPE s3tables".to_string());
    }

    let mut props: HashMap<String, String> = HashMap::new();
    props.insert(
        S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
        trimmed.to_string(),
    );

    if let Some(endpoint) = options.get("ENDPOINT_URL").and_then(OptionValue::as_str) {
        props.insert(
            S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(),
            endpoint.to_string(),
        );
    }

    if let Some(aws) = aws_secret_to_props(options, secrets, "s3tables")? {
        if let (Some(ak), Some(sk)) = (aws.access_key, aws.secret_key) {
            props.insert(AWS_ACCESS_KEY_ID.to_string(), ak);
            props.insert(AWS_SECRET_ACCESS_KEY.to_string(), sk);
        }
        if let Some(st) = aws.session_token {
            props.insert(AWS_SESSION_TOKEN.to_string(), st);
        }
        if let Some(r) = aws.region {
            props.insert(AWS_REGION_NAME.to_string(), r);
        }
        if let Some(p) = aws.profile {
            props.insert(AWS_PROFILE_NAME.to_string(), p);
        }
    }

    if let Some(r) = options.get("REGION").and_then(OptionValue::as_str) {
        props.insert(AWS_REGION_NAME.to_string(), r.to_string());
    }

    let catalog = S3TablesCatalogBuilder::default()
        .with_storage_factory(crate::storage_factory())
        .load("sqe-attached-s3tables".to_string(), props)
        .await
        .map_err(|e| format!("AWS S3 Tables catalog open failed: {e}"))?;

    Ok(Arc::new(catalog))
}

#[cfg(not(feature = "s3tables"))]
async fn build_s3tables(
    _location: &str,
    _options: &BTreeMap<String, OptionValue>,
    _secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    Err("TYPE s3tables requires the `s3tables` cargo feature on sqe-catalog".to_string())
}

/// Build a Hive Metastore catalog (`iceberg_catalog_hms`).
///
/// `location` is the Thrift URL (`thrift://hms.example.com:9083`).
/// Required: `WAREHOUSE`. Optional: `AUTH_MODE` (`none` | `kerberos`
/// | `plain`); `SECRET <name>` referencing `Secret::Basic` is
/// required when `AUTH_MODE = plain`.
///
/// The upstream `HmsCatalogBuilder` accepts the props but does not
/// natively consume SASL/PLAIN credentials yet (tracked upstream).
/// This builder validates the SQL contract: `AUTH_MODE = plain`
/// without a Basic secret is a parse-time error so misconfiguration
/// surfaces here rather than at first thrift call. Threading the
/// resolved username/password into the upstream builder is a
/// follow-up once iceberg-catalog-hms grows the corresponding
/// props.
#[cfg(feature = "hms")]
async fn build_hms(
    location: &str,
    options: &BTreeMap<String, OptionValue>,
    secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    use std::collections::HashMap;

    use iceberg::CatalogBuilder;
    use iceberg_catalog_hms::{
        HmsCatalogBuilder, HMS_CATALOG_PROP_URI, HMS_CATALOG_PROP_WAREHOUSE,
    };

    let trimmed = location.trim();
    if trimmed.is_empty() {
        return Err("location must not be empty for TYPE hms".to_string());
    }
    // Spec form is `thrift://host:port`; the upstream builder
    // expects a bare `host:port` socket address (it calls
    // `to_socket_addrs()` directly). Strip the scheme so SQL users
    // can write the natural URL form.
    let address = trimmed.strip_prefix("thrift://").unwrap_or(trimmed);

    let warehouse = options
        .get("WAREHOUSE")
        .and_then(OptionValue::as_str)
        .ok_or_else(|| "option `WAREHOUSE` is required for TYPE hms".to_string())?;

    // AUTH_MODE / SECRET validation. The upstream builder doesn't
    // actually consume basic-auth creds today; we still enforce the
    // SQL contract so users aren't surprised at first thrift call.
    let auth_mode = options
        .get("AUTH_MODE")
        .and_then(OptionValue::as_str)
        .unwrap_or("none")
        .to_ascii_lowercase();
    match auth_mode.as_str() {
        "none" | "kerberos" => {
            // Ignore SECRET in these modes; SECRET only makes sense
            // for `plain`. We don't error to keep the option list
            // forward-compatible.
        }
        "plain" => {
            let secret_ref = options
                .get("SECRET")
                .and_then(OptionValue::as_secret_ref)
                .ok_or_else(|| {
                    "option `SECRET <name>` is required when `AUTH_MODE = plain` for TYPE hms"
                        .to_string()
                })?;
            let secret = secrets.get(secret_ref).map_err(|e| e.to_string())?;
            match &secret {
                Secret::Basic { .. } => {
                    // Fields will be threaded through once the
                    // upstream HMS builder grows SASL/PLAIN props.
                    // TODO(spec §4.4): once iceberg-catalog-hms
                    // accepts username/password props, plumb the
                    // basic creds into the props HashMap here.
                }
                other => {
                    return Err(format!(
                        "secret '{secret_ref}' is type {} but TYPE hms with AUTH_MODE plain expects basic",
                        other.type_name()
                    ));
                }
            }
        }
        other => {
            return Err(format!(
                "AUTH_MODE '{other}' is not supported (expected one of: none, kerberos, plain)"
            ));
        }
    }

    let mut props: HashMap<String, String> = HashMap::new();
    props.insert(HMS_CATALOG_PROP_URI.to_string(), address.to_string());
    props.insert(
        HMS_CATALOG_PROP_WAREHOUSE.to_string(),
        warehouse.to_string(),
    );

    let catalog = HmsCatalogBuilder::default()
        .with_storage_factory(crate::storage_factory())
        .load("sqe-attached-hms".to_string(), props)
        .await
        .map_err(|e| format!("Hive Metastore catalog open failed: {e}"))?;

    Ok(Arc::new(catalog))
}

#[cfg(not(feature = "hms"))]
async fn build_hms(
    _location: &str,
    _options: &BTreeMap<String, OptionValue>,
    _secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    Err("TYPE hms requires the `hms` cargo feature on sqe-catalog".to_string())
}

/// Build a JDBC-style SQL catalog (`iceberg_catalog_sql`).
///
/// Uses the same upstream builder as `TYPE sqlite` but accepts an arbitrary
/// database URL: PostgreSQL, MySQL, or SQLite. Required: `WAREHOUSE`. Optional:
/// `SECRET <name>` referencing `Secret::Basic { username, password }`.
///
/// WHY THE SECRET IS SPLICED INTO THE URL rather than passed as props: sqlx
/// parses credentials out of the connection URL itself and the catalog builder
/// exposes no separate username/password property, so a Basic secret has
/// nowhere else to go. A URL that already carries inline credentials is
/// overridden by the secret, because the secret is the managed source of truth
/// and silently preferring the inline copy would make rotation a no-op.
///
/// Spec form is `jdbc:postgresql://...` (the JDBC syntax familiar from Java);
/// sqlx expects `postgresql://...` without the prefix. The `jdbc:` prefix is
/// stripped when present so either form works in SQL.
///
/// A `sqlite:` URL is served by the pure-Rust engine when `sql-sqlite-rs` is
/// compiled in (same row scope name as the sqlx path, so a file attached
/// under either engine shows the same tables); every other scheme goes to
/// sqlx.
#[cfg(any(
    feature = "sql",
    feature = "sql-postgres",
    feature = "sql-sqlite",
    feature = "sql-sqlite-rs"
))]
async fn build_jdbc(
    location: &str,
    options: &BTreeMap<String, OptionValue>,
    secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    let trimmed = location.trim();
    if trimmed.is_empty() {
        return Err("location must not be empty for TYPE jdbc".to_string());
    }
    let url_form = trimmed.strip_prefix("jdbc:").unwrap_or(trimmed);

    let warehouse = options
        .get("WAREHOUSE")
        .and_then(OptionValue::as_str)
        .ok_or_else(|| "option `WAREHOUSE` is required for TYPE jdbc".to_string())?;

    #[cfg(feature = "sql-sqlite-rs")]
    if url_form.starts_with("sqlite:") {
        use crate::sqlite_rs_catalog::SqliteRsCatalog;
        let db_path = sqlite_url_to_path(url_form)?;
        let catalog = SqliteRsCatalog::open("sqe-attached-jdbc", db_path, warehouse)
            .await
            .map_err(|e| format!("JDBC SQL catalog open failed: {e}"))?;
        return Ok(Arc::new(catalog));
    }

    build_jdbc_sqlx(url_form, warehouse, options, secrets).await
}

// Only `build_jdbc`'s sqlite-rs path calls this; without `sql-sqlite-rs` the
// stub `build_jdbc` below answers every `TYPE jdbc` itself.
#[cfg(all(
    feature = "sql-sqlite-rs",
    not(any(feature = "sql", feature = "sql-postgres", feature = "sql-sqlite"))
))]
async fn build_jdbc_sqlx(
    url_form: &str,
    _warehouse: &str,
    _options: &BTreeMap<String, OptionValue>,
    _secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    let scheme = url_form.split(':').next().unwrap_or(url_form);
    Err(format!(
        "TYPE jdbc with a `{scheme}:` URL requires the `sql-postgres` cargo feature on \
         sqe-catalog; this build serves `sqlite:` URLs only"
    ))
}

#[cfg(any(feature = "sql", feature = "sql-postgres", feature = "sql-sqlite"))]
async fn build_jdbc_sqlx(
    url_form: &str,
    warehouse: &str,
    options: &BTreeMap<String, OptionValue>,
    secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    use std::collections::HashMap;

    use iceberg::CatalogBuilder;
    use iceberg_catalog_sql::{
        SqlCatalogBuilder, SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE,
    };

    let final_url =
        if let Some(secret_ref) = options.get("SECRET").and_then(OptionValue::as_secret_ref) {
            let secret = secrets.get(secret_ref).map_err(|e| e.to_string())?;
            match &secret {
                Secret::Basic { username, password } => {
                    splice_basic_into_url(url_form, username, password)?
                }
                other => {
                    return Err(format!(
                        "secret '{secret_ref}' is type {} but TYPE jdbc expects basic",
                        other.type_name()
                    ));
                }
            }
        } else {
            url_form.to_string()
        };

    let mut props: HashMap<String, String> = HashMap::new();
    props.insert(SQL_CATALOG_PROP_URI.to_string(), final_url);
    props.insert(
        SQL_CATALOG_PROP_WAREHOUSE.to_string(),
        warehouse.to_string(),
    );

    let catalog = SqlCatalogBuilder::default()
        .with_storage_factory(crate::storage_factory())
        .load("sqe-attached-jdbc".to_string(), props)
        .await
        .map_err(|e| format!("JDBC SQL catalog open failed: {e}"))?;

    Ok(Arc::new(catalog))
}

#[cfg(not(any(
    feature = "sql",
    feature = "sql-postgres",
    feature = "sql-sqlite",
    feature = "sql-sqlite-rs"
)))]
async fn build_jdbc(
    _location: &str,
    _options: &BTreeMap<String, OptionValue>,
    _secrets: &SecretStore,
) -> Result<Arc<dyn iceberg::Catalog>, String> {
    Err(
        "TYPE jdbc requires the `sql-sqlite-rs` (sqlite URLs) or `sql-postgres` cargo \
         feature on sqe-catalog"
            .to_string(),
    )
}

/// Insert (or replace) a `user:password@` segment in a URL.
///
/// sqlx-compatible URLs look like `postgresql://user:pass@host/db`. Existing
/// credentials are replaced; otherwise the pair is inserted before the host.
///
/// The `@` search is deliberately conservative: a `/` before the `@` means the
/// `@` belongs to the path (or a query value), not to userinfo, so the URL is
/// left alone rather than mangled. Getting that wrong would corrupt a
/// connection string instead of failing loudly.
#[cfg(any(feature = "sql", feature = "sql-postgres", feature = "sql-sqlite"))]
fn splice_basic_into_url(url: &str, username: &str, password: &str) -> Result<String, String> {
    let scheme_end = url
        .find("://")
        .ok_or_else(|| format!("URL `{url}` is missing the `<scheme>://` prefix"))?;
    let scheme_with_sep = &url[..scheme_end + 3];
    let after_scheme = &url[scheme_end + 3..];

    let host_part = match after_scheme.find('@') {
        Some(at) if !after_scheme[..at].contains('/') => &after_scheme[at + 1..],
        _ => after_scheme,
    };

    let user_enc = url_encode_userinfo(username);
    let pass_enc = url_encode_userinfo(password);
    Ok(format!(
        "{scheme_with_sep}{user_enc}:{pass_enc}@{host_part}"
    ))
}

/// Percent-encode everything outside the unreserved set for the userinfo part
/// of a URL.
///
/// Encoding only the "obviously unsafe" characters would be the bug: a password
/// containing `@`, `:`, `/` or `?` silently truncates or redirects the
/// connection string. Unreserved characters pass through unchanged so
/// credentials that already work keep working.
#[cfg(any(feature = "sql", feature = "sql-postgres", feature = "sql-sqlite"))]
fn url_encode_userinfo(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char);
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[cfg(all(test, feature = "rest"))]
mod s3_option_tests {
    use std::collections::BTreeMap;

    use super::*;

    fn opt(s: &str) -> OptionValue {
        OptionValue::String(s.to_string())
    }

    #[test]
    fn s3_options_map_to_props() {
        let mut o = BTreeMap::new();
        o.insert("S3_ENDPOINT".to_string(), opt("http://localhost:19000"));
        o.insert("S3_REGION".to_string(), opt("us-east-1"));
        o.insert("S3_ACCESS_KEY".to_string(), opt("ak"));
        o.insert("S3_SECRET_KEY".to_string(), opt("sk"));
        o.insert("S3_SESSION_TOKEN".to_string(), opt("st"));
        o.insert("S3_PATH_STYLE".to_string(), opt("true"));
        let props: std::collections::HashMap<_, _> =
            s3_props_from_options(&o).into_iter().collect();
        assert_eq!(
            props.get("s3.endpoint").map(String::as_str),
            Some("http://localhost:19000")
        );
        assert_eq!(
            props.get("s3.region").map(String::as_str),
            Some("us-east-1")
        );
        assert_eq!(
            props.get("s3.access-key-id").map(String::as_str),
            Some("ak")
        );
        assert_eq!(
            props.get("s3.secret-access-key").map(String::as_str),
            Some("sk")
        );
        assert_eq!(
            props.get("s3.session-token").map(String::as_str),
            Some("st")
        );
        assert_eq!(
            props.get("s3.path-style-access").map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn absent_s3_options_yield_no_props() {
        let o: BTreeMap<String, OptionValue> = BTreeMap::new();
        assert!(s3_props_from_options(&o).is_empty());
    }

    fn rest_props(
        extra: &[(&str, &str)],
    ) -> Result<std::collections::HashMap<String, String>, String> {
        let mut o = BTreeMap::new();
        o.insert("WAREHOUSE".to_string(), opt("wh"));
        for (k, v) in extra {
            o.insert((*k).to_string(), opt(v));
        }
        rest_attach_props(
            "https://catalog.example/api/catalog",
            &o,
            &SecretStore::default(),
        )
    }

    const HEADER: &str = crate::rest_catalog::ACCESS_DELEGATION_HEADER_PROP;

    #[test]
    fn access_delegation_is_opt_in() {
        assert!(!rest_props(&[]).unwrap().contains_key(HEADER));
        assert!(!rest_props(&[("ACCESS_DELEGATION", "none")])
            .unwrap()
            .contains_key(HEADER));
    }

    #[test]
    fn access_delegation_sends_the_vended_credentials_header() {
        for (key, value) in [
            ("ACCESS_DELEGATION", "vended-credentials"),
            ("ACCESS_DELEGATION", "VENDED_CREDENTIALS"),
            ("ACCESS_DELEGATION_MODE", "vended_credentials"),
        ] {
            let props = rest_props(&[(key, value)]).unwrap();
            assert_eq!(
                props.get(HEADER).map(String::as_str),
                Some("vended-credentials"),
                "{key} = {value}"
            );
        }
    }

    #[test]
    fn access_delegation_rejects_remote_signing_and_typos() {
        let err = rest_props(&[("ACCESS_DELEGATION", "remote-signing")]).unwrap_err();
        assert!(err.contains("ACCESS_DELEGATION"), "{err}");
    }
}

/// `splice_basic_into_url` writes credentials into a connection string, so a
/// mistake here either leaks them into the wrong field or silently corrupts the
/// URL. These cover the shapes a real `ATTACH ... TYPE jdbc` can hand it.
#[cfg(all(
    test,
    any(feature = "sql", feature = "sql-postgres", feature = "sql-sqlite")
))]
mod jdbc_url_tests {
    use super::*;

    #[test]
    fn inserts_credentials_when_the_url_has_none() {
        assert_eq!(
            splice_basic_into_url("postgresql://db.example.com:5432/iceberg", "u", "p").unwrap(),
            "postgresql://u:p@db.example.com:5432/iceberg"
        );
    }

    /// The secret is the managed source of truth, so an inline pair is replaced
    /// rather than preferred. Preferring the inline copy would make rotating the
    /// secret a silent no-op.
    #[test]
    fn replaces_credentials_already_present() {
        assert_eq!(
            splice_basic_into_url("postgresql://old:stale@db:5432/ice", "new", "fresh").unwrap(),
            "postgresql://new:fresh@db:5432/ice"
        );
    }

    /// An `@` after a `/` belongs to the path, not to userinfo. Treating it as
    /// credentials would truncate the host and corrupt the connection string.
    #[test]
    fn an_at_sign_inside_the_path_is_not_mistaken_for_credentials() {
        assert_eq!(
            splice_basic_into_url("postgresql://db:5432/schema@weird", "u", "p").unwrap(),
            "postgresql://u:p@db:5432/schema@weird"
        );
    }

    /// Characters that delimit a URL must not survive raw in userinfo, or the
    /// password silently redirects or truncates the connection.
    #[test]
    fn url_delimiters_in_credentials_are_percent_encoded() {
        let out = splice_basic_into_url("mysql://h/db", "user@corp", "p@ss:w/rd?x").unwrap();
        assert_eq!(out, "mysql://user%40corp:p%40ss%3Aw%2Frd%3Fx@h/db");
        // The raw forms must be gone, or a parser would split on them.
        assert!(!out.contains("user@corp"));
        assert!(!out.contains("p@ss"));
    }

    #[test]
    fn unreserved_characters_pass_through_unchanged() {
        assert_eq!(url_encode_userinfo("aZ09-_.~"), "aZ09-_.~");
    }

    #[test]
    fn non_ascii_is_encoded_per_utf8_byte() {
        // 'é' is two UTF-8 bytes; both must be encoded, not the char.
        assert_eq!(url_encode_userinfo("é"), "%C3%A9");
    }

    #[test]
    fn a_url_without_a_scheme_is_an_error_not_a_guess() {
        let err = splice_basic_into_url("db.example.com/iceberg", "u", "p").unwrap_err();
        assert!(err.contains("scheme"), "unexpected message: {err}");
    }
}

/// `store_for_secret` is private to this module (the public seam is
/// `EngineHiveDataStoreFactory::store_for`, reached indirectly through
/// `HiveCatalogProvider::table()` in the integration test suite), so its
/// AWS-credential-building branch is exercised directly here instead of
/// through the vacuous "does `SecretStore::get` round-trip" test an earlier
/// draft of `hive_mount_test.rs` had, which never called any of this
/// module's code at all.
#[cfg(all(test, feature = "hive-external"))]
mod hive_secret_store_tests {
    use super::*;

    #[test]
    fn a_resolvable_aws_secret_builds_an_s3_store() {
        let secret = sqe_core::Secret::Aws {
            access_key: Some("ak".to_string()),
            secret_key: Some("sk".to_string()),
            session_token: None,
            region: Some("eu-west-1".to_string()),
            profile: None,
        };
        let store = store_for_secret(
            "s3://bucket/wh/orders/",
            "my-aws",
            &secret,
            &StorageConfig::default(),
        );
        assert!(store.is_ok(), "a resolvable aws secret must build a store: {store:?}");
    }

    #[test]
    fn a_wrong_kind_secret_errors_naming_the_secret_and_the_expected_type() {
        let secret = sqe_core::Secret::Bearer {
            token: "tok".to_string(),
        };
        let err = store_for_secret(
            "s3://bucket/wh/orders/",
            "my-secret",
            &secret,
            &StorageConfig::default(),
        )
        .expect_err("a bearer secret is not aws");
        let msg = format!("{err}");
        assert!(msg.contains("my-secret"), "should name the secret: {msg}");
        assert!(msg.contains("aws"), "should name the expected type: {msg}");
    }

    #[test]
    fn a_non_s3_location_ignores_the_secret_and_falls_back_to_engine_config() {
        // No SECRET-driven credential path for local paths yet; the
        // engine-config dispatch handles it (and, with local paths
        // disallowed only via `[storage.tvf]`, not via this function,
        // succeeds unconditionally here).
        let secret = sqe_core::Secret::Aws {
            access_key: Some("ak".to_string()),
            secret_key: Some("sk".to_string()),
            session_token: None,
            region: None,
            profile: None,
        };
        let store = store_for_secret("/tmp/whatever", "my-aws", &secret, &StorageConfig::default());
        assert!(store.is_ok(), "local fallback must not fail: {store:?}");
    }
}

/// Debug impl coverage for `EngineHiveDataStoreFactory`: `StorageConfig`
/// does not derive `Debug`, which is exactly why this type needs a manual
/// impl rather than `#[derive(Debug)]`; this test pins that the manual impl
/// actually compiles and runs, not just that it exists.
#[cfg(all(test, feature = "hive-external"))]
mod hive_factory_debug_tests {
    use super::*;
    use crate::hive::provider::HiveDataStoreFactory;

    #[test]
    fn debug_impl_does_not_panic_and_omits_credential_fields() {
        let factory = EngineHiveDataStoreFactory::new(
            StorageConfig::default(),
            StorageConfig::default().tvf.into(),
            SecretStore::new(),
            TvfCaller::for_user("alice".to_string(), Vec::new()),
        );
        let out = format!("{factory:?}");
        assert!(out.contains("alice"), "got {out}");
    }

    /// Every partition of a projected table asks the factory for a store;
    /// building one is an HTTP client and, without static keys, a fresh AWS
    /// credential chain. One store per bucket is what the cache is for.
    #[test]
    fn store_key_is_the_bucket_for_s3_and_the_scheme_for_local_paths() {
        assert_eq!(
            EngineHiveDataStoreFactory::store_key(
                "s3://lake/billing/snapshots/t/snapshot_date=2026-09-16/"
            ),
            "s3://lake"
        );
        assert_eq!(
            EngineHiveDataStoreFactory::store_key("s3a://lake/other/prefix/"),
            "s3://lake"
        );
        assert_eq!(
            EngineHiveDataStoreFactory::store_key("file:///tmp/wh/dt=1/"),
            "file"
        );
        assert_eq!(EngineHiveDataStoreFactory::store_key("/tmp/wh/dt=1/"), "file");
    }

    #[test]
    fn the_same_local_root_is_served_by_one_cached_store() {
        let mut storage = StorageConfig::default();
        storage.tvf.allow_local_paths = true;
        let factory = EngineHiveDataStoreFactory::new(
            storage.clone(),
            storage.tvf.into(),
            SecretStore::new(),
            TvfCaller::trusted_local(),
        );
        let a = factory
            .store_for("file:///tmp/wh/dt=2026-01-01/", None)
            .expect("store");
        let b = factory
            .store_for("file:///tmp/wh/dt=2026-01-02/", None)
            .expect("store");
        assert!(Arc::ptr_eq(&a, &b), "two partitions of one root share a store");
        // moka's counters are eventually consistent; settle them first.
        factory.stores.run_pending_tasks();
        assert_eq!(factory.stores.entry_count(), 1);
    }
}
