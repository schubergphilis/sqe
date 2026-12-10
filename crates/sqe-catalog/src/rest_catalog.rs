use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use dashmap::DashMap;
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableIdent, TableRequirement, TableUpdate};
use iceberg_catalog_rest::RestCatalog;
use moka::future::Cache as MokaCache;
use tracing::{debug, error, info, instrument, warn, Instrument};
use uuid::Uuid;

use sqe_core::config::{CatalogConfig, SqeConfig, StorageConfig};
use sqe_core::{SqeError, SqeErrorCode};
use sqe_metrics::propagation::trace_context_http_headers;

use crate::circuit_breaker::CircuitBreaker;
use sqe_core::config::BreakerFailureClass;

/// Build the reqwest client every Polaris request goes through.
///
/// Both deadlines come from `[catalog]` (`request_timeout_secs`,
/// `connect_timeout_secs`). A default-built client has neither, so a Polaris
/// pod that accepts TCP and then goes silent (GC pause, half-open LB
/// connection) used to park every planning call forever, and the circuit
/// breaker never saw a failure to record (architecture review 300). Zero is
/// clamped to one second: "no deadline" is the bug this exists to remove.
pub fn build_catalog_http_client(
    request_timeout_secs: u64,
    connect_timeout_secs: u64,
) -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(connect_timeout_secs.max(1)))
        .timeout(std::time::Duration::from_secs(request_timeout_secs.max(1)))
        .build()
        .unwrap_or_else(|e| {
            // Builder failure means a broken TLS backend, not bad input; the
            // process cannot talk to any catalog either way.
            panic!("failed to build catalog HTTP client: {e}")
        })
}

/// The process-wide client every SessionCatalog shares, so each
/// authenticated session does not open a fresh connection pool and a fresh
/// TLS slow-start. It serves SQE's own HEAD/GET path and is handed to the
/// vendored `RestCatalogBuilder::with_client`, so iceberg-rust's own requests
/// (`list_namespaces`, `load_table`, `update_table`) carry the same deadlines.
struct CatalogHttpClients {
    raw: reqwest::Client,
}

impl CatalogHttpClients {
    fn build(request_timeout_secs: u64, connect_timeout_secs: u64) -> Self {
        Self {
            raw: build_catalog_http_client(request_timeout_secs, connect_timeout_secs),
        }
    }
}

/// Initialised once from the first `CatalogConfig` seen by
/// [`shared_http_client_for`]; callers that never carry a config
/// ([`SessionCatalog::unconfigured`], tests) fall back to the defaults from
/// `CatalogConfig` (30 s request, 5 s connect).
static SHARED_HTTP_CLIENTS: std::sync::OnceLock<CatalogHttpClients> = std::sync::OnceLock::new();

fn shared_http_clients_with_defaults() -> &'static CatalogHttpClients {
    SHARED_HTTP_CLIENTS.get_or_init(|| {
        CatalogHttpClients::build(
            sqe_core::config::default_catalog_request_timeout_secs(),
            sqe_core::config::default_catalog_connect_timeout_secs(),
        )
    })
}

/// Shared client, built with `catalog`'s deadlines if nothing built it yet.
///
/// The client is process-wide, so the first catalog's deadlines win; a later
/// `[catalogs.*]` entry with different values is logged and ignored.
pub fn shared_http_client_for(catalog: &CatalogConfig) -> reqwest::Client {
    let mut built_here = false;
    let clients = SHARED_HTTP_CLIENTS.get_or_init(|| {
        built_here = true;
        CatalogHttpClients::build(catalog.request_timeout_secs, catalog.connect_timeout_secs)
    });
    if !built_here {
        debug!(
            request_timeout_secs = catalog.request_timeout_secs,
            connect_timeout_secs = catalog.connect_timeout_secs,
            "shared catalog HTTP client already built; per-catalog deadlines are process-wide"
        );
    }
    clients.raw.clone()
}

/// Shared raw client with the `CatalogConfig` default deadlines when no
/// config has reached [`shared_http_client_for`] yet.
fn shared_http_client() -> reqwest::Client {
    shared_http_clients_with_defaults().raw.clone()
}

/// Idle window after which a per-user breaker is dropped. Matches the
/// `REST_CATALOG_CACHE` TTL: a token that has not touched the catalog for
/// this long has no failure budget worth remembering.
const USER_CIRCUIT_BREAKER_IDLE: std::time::Duration = std::time::Duration::from_secs(300);

/// Hard cap on live per-user breakers. Bounds the registry against a login
/// storm inside one idle window; the same order of magnitude as
/// `REST_CATALOG_CACHE_MAX_CAPACITY`.
const USER_CIRCUIT_BREAKER_MAX_CAPACITY: u64 = 10_000;

/// Registry of per-(token, catalog) circuit breakers.
///
/// A single global breaker blast-radiused one user's bad token (rapid
/// retries on an expired bearer count as failures) into "no user can talk to
/// Polaris until the recovery timeout". Keying by token fingerprint isolates
/// each user's failure budget. Keying on the token alone let one unreachable
/// catalog take out every other catalog the same user could reach, so the key
/// is `(fingerprint, catalog)`: a breaker exists to stop hammering an upstream
/// that is down, and that argument is per upstream.
///
/// The old `DashMap` never dropped an entry. OIDC tokens rotate on every dbt
/// run and every login, so the map grew with logins over process lifetime,
/// not with concurrent users (architecture review 301). Entries now expire
/// after [`USER_CIRCUIT_BREAKER_IDLE`] without a lookup and the registry is
/// capped at [`USER_CIRCUIT_BREAKER_MAX_CAPACITY`].
pub(crate) struct UserCircuitBreakers {
    cache: moka::sync::Cache<String, Arc<CircuitBreaker>>,
}

impl UserCircuitBreakers {
    pub(crate) fn new(idle: std::time::Duration, max_capacity: u64) -> Self {
        Self {
            cache: moka::sync::Cache::builder()
                .max_capacity(max_capacity)
                .time_to_idle(idle)
                .build(),
        }
    }

    fn key(token_fingerprint: &str, catalog: &str) -> String {
        format!("{token_fingerprint}|{catalog}")
    }

    /// Breaker for one `(token, catalog)` pair, created on first use.
    ///
    /// The breaker's *name* still carries the fingerprint because it is only
    /// ever written to logs, where per-user diagnosis is the point. It must
    /// never become a metric label (see [`SessionCatalog::record_catalog_call`]).
    pub(crate) fn get_or_create(
        &self,
        token_fingerprint: &str,
        catalog: &str,
    ) -> Arc<CircuitBreaker> {
        self.get_or_create_for(token_fingerprint, catalog, token_fingerprint)
    }

    /// [`Self::get_or_create`], naming the token's `subject` for the log line
    /// written when the breaker opens.
    pub(crate) fn get_or_create_for(
        &self,
        token_fingerprint: &str,
        catalog: &str,
        subject: &str,
    ) -> Arc<CircuitBreaker> {
        self.cache
            .entry(Self::key(token_fingerprint, catalog))
            .or_insert_with(|| {
                Arc::new(
                    CircuitBreaker::new(
                        format!("polaris-user-{token_fingerprint}-{catalog}"),
                        5,
                        std::time::Duration::from_secs(30),
                    )
                    .with_subject(subject),
                )
            })
            .into_value()
    }

    /// Drop every breaker built for one bearer fingerprint. Called alongside
    /// `REST_CATALOG_CACHE` invalidation so an expired token releases both.
    pub(crate) fn evict_token(&self, token_fingerprint: &str) -> usize {
        if token_fingerprint.is_empty() {
            return 0;
        }
        let prefix = format!("{token_fingerprint}|");
        let keys: Vec<String> = self
            .cache
            .iter()
            .filter(|(k, _)| k.starts_with(&prefix))
            .map(|(k, _)| (*k).clone())
            .collect();
        for key in &keys {
            self.cache.invalidate(key);
        }
        keys.len()
    }

    /// Roll every breaker on `catalog` up into `(max_state_code, open_count)`.
    ///
    /// This is what the Prometheus gauges export: one series per catalog, not
    /// one per token. The pass is bounded by the registry capacity and costs
    /// atomic loads only; every caller has just paid a network round trip.
    pub(crate) fn aggregate_for_catalog(&self, catalog: &str) -> (u8, u64) {
        let suffix = format!("|{catalog}");
        let mut max_state = 0u8;
        let mut open = 0u64;
        for (key, breaker) in self.cache.iter() {
            if !key.ends_with(&suffix) {
                continue;
            }
            let code = breaker.state_code();
            max_state = max_state.max(code);
            if code == 2 {
                open += 1;
            }
        }
        (max_state, open)
    }

    /// Flush pending moka maintenance (expiry, capacity eviction) so a test
    /// can observe `entry_count` deterministically.
    #[cfg(test)]
    pub(crate) fn run_pending_tasks(&self) {
        self.cache.run_pending_tasks();
    }

    #[cfg(test)]
    pub(crate) fn entry_count(&self) -> u64 {
        self.cache.entry_count()
    }
}

static USER_CIRCUIT_BREAKERS: std::sync::LazyLock<UserCircuitBreakers> =
    std::sync::LazyLock::new(|| {
        UserCircuitBreakers::new(USER_CIRCUIT_BREAKER_IDLE, USER_CIRCUIT_BREAKER_MAX_CAPACITY)
    });

/// One breaker per (user, catalog); see [`UserCircuitBreakers`].
fn user_circuit_breaker(token_fingerprint: &str, catalog: &str) -> Arc<CircuitBreaker> {
    USER_CIRCUIT_BREAKERS.get_or_create(token_fingerprint, catalog)
}

/// [`user_circuit_breaker`] labelled with the bearer's subject.
fn user_circuit_breaker_for(bearer_token: &str, token_fingerprint: &str, catalog: &str) -> Arc<CircuitBreaker> {
    let subject = token_subject_for_logs(bearer_token).unwrap_or_else(|| token_fingerprint.to_string());
    USER_CIRCUIT_BREAKERS.get_or_create_for(token_fingerprint, catalog, &subject)
}

/// `sub` (else `preferred_username`) from a JWT bearer's payload, for log
/// lines only. Not verified: authentication happened upstream, and the value
/// never decides anything. `None` for opaque tokens.
fn token_subject_for_logs(bearer_token: &str) -> Option<String> {
    use base64::Engine;
    let payload = bearer_token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    ["sub", "preferred_username"]
        .iter()
        .find_map(|k| claims.get(k).and_then(|v| v.as_str()).map(str::to_string))
}

/// REST catalog properties that switch the vendored client to SigV4 on the
/// client side.
///
/// AWS's REST endpoints (Glue, S3 Tables) advertise `rest.sigv4-enabled`
/// plus the signing name and region in their `/v1/config`, and the client
/// picks that up on its own; with `auth = { type = "aws" }` and no fields
/// set this returns nothing and that path is unchanged. A catalog that
/// requires SigV4 without advertising it (RustFS S3 Tables answers
/// `/v1/config` with no `rest.*` keys and rejects unsigned requests with
/// 403 "Signature is required") needs `signing_name` in the config; the
/// region defaults to `[storage] s3_region`, which is also what the
/// object-store side signs with.
pub fn client_side_sigv4_props(
    catalog: &sqe_core::config::CatalogConfig,
    storage: &StorageConfig,
) -> HashMap<String, String> {
    let mut props = HashMap::new();
    if let Some(sqe_core::config::CatalogAuthConfig::Aws {
        signing_name: Some(name),
        signing_region,
    }) = catalog.auth.as_ref()
    {
        let region = signing_region
            .as_deref()
            .filter(|r| !r.trim().is_empty())
            .unwrap_or(storage.s3_region.as_str());
        props.insert("rest.sigv4-enabled".to_string(), "true".to_string());
        props.insert("rest.signing-name".to_string(), name.clone());
        props.insert("rest.signing-region".to_string(), region.to_string());
    }
    props
}

/// REST catalog property that makes the vendored client send
/// `X-Iceberg-Access-Delegation` on every request (`header.*` props become
/// request headers).
pub const ACCESS_DELEGATION_HEADER_PROP: &str = "header.X-Iceberg-Access-Delegation";

/// REST catalog properties that ask the catalog to vend table-scoped
/// storage credentials, per `[catalog] access_delegation` (or implied by
/// `require_vended_credentials`). Empty when no delegation is configured,
/// which keeps static-key mode byte-for-byte unchanged.
pub fn access_delegation_props(
    catalog: &sqe_core::config::CatalogConfig,
) -> HashMap<String, String> {
    catalog
        .effective_access_delegation()
        .header_value()
        .map(|v| HashMap::from([(ACCESS_DELEGATION_HEADER_PROP.to_string(), v.to_string())]))
        .unwrap_or_default()
}

/// SigV4 signer for SQE's own raw HTTP calls to the catalog (the HEAD
/// authorization check, ETag revalidation, the view and commit endpoints).
/// Built from the same `rest.*` and `s3.*` properties the vendored client
/// receives, so both paths sign with one identity.
#[cfg(feature = "rest-sigv4")]
type RawSigner = iceberg_catalog_rest::SigV4Signer;

/// Stand-in when SigV4 is compiled out. Never constructed:
/// [`raw_sigv4_signer`] returns `None` without the feature.
#[cfg(not(feature = "rest-sigv4"))]
struct RawSigner;

#[cfg(not(feature = "rest-sigv4"))]
impl RawSigner {
    async fn sign_headers(
        &self,
        _method: &str,
        _url: &str,
        _headers: &mut reqwest::header::HeaderMap,
        _body: &[u8],
    ) -> iceberg::Result<()> {
        Ok(())
    }
}

/// The raw-path signer for a catalog whose configured properties turn on
/// client-side SigV4 (see [`client_side_sigv4_props`]). Static `s3.*` keys
/// take precedence over the AWS SDK provider chain, mirroring the vendored
/// client. SigV4 that a server only advertises through `/v1/config` is not
/// visible here; those catalogs keep the bearer on the raw path as before.
fn raw_sigv4_signer(props: &HashMap<String, String>) -> Option<Arc<RawSigner>> {
    #[cfg(feature = "rest-sigv4")]
    {
        let enabled = props
            .get("rest.sigv4-enabled")
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        if !enabled {
            return None;
        }
        let name = props.get("rest.signing-name")?;
        let region = props.get("rest.signing-region")?;
        let signer = RawSigner::new(region.clone(), name.clone());
        let signer = match (
            props.get("s3.access-key-id"),
            props.get("s3.secret-access-key"),
        ) {
            (Some(access_key), Some(secret_key))
                if !access_key.is_empty() && !secret_key.is_empty() =>
            {
                signer.with_static_credentials(
                    access_key.clone(),
                    secret_key.clone(),
                    props.get("s3.session-token").cloned(),
                )
            }
            _ => signer,
        };
        Some(Arc::new(signer))
    }
    #[cfg(not(feature = "rest-sigv4"))]
    {
        let _ = props;
        None
    }
}

/// Attach SQE's catalog identity to a raw request: a SigV4 signature when
/// the catalog is signed, otherwise the session bearer. The body must
/// already be set, because the signature covers its bytes.
async fn authenticate_raw_request(
    req: reqwest::RequestBuilder,
    sigv4: Option<&RawSigner>,
    bearer_token: &str,
) -> sqe_core::Result<reqwest::Request> {
    let build_err = |e: reqwest::Error| {
        SqeError::catalog_src(format!("Failed to build catalog request: {e}"), e)
    };
    let Some(signer) = sigv4 else {
        // An anonymous catalog (an embedded ATTACH without TOKEN) gets no
        // `Authorization` header, not an empty `Bearer `.
        if bearer_token.is_empty() {
            return req.build().map_err(build_err);
        }
        return req.bearer_auth(bearer_token).build().map_err(build_err);
    };
    let mut req = req.build().map_err(build_err)?;
    let body = req
        .body()
        .and_then(|b| b.as_bytes())
        .map(<[u8]>::to_vec)
        .unwrap_or_default();
    let url = req.url().to_string();
    let method = req.method().as_str().to_string();
    signer
        .sign_headers(&method, &url, req.headers_mut(), &body)
        .await
        .map_err(|e| SqeError::catalog_src(format!("Failed to sign catalog request: {e}"), e))?;
    Ok(req)
}

fn insert_s3_location_props(props: &mut HashMap<String, String>, storage: &StorageConfig) {
    if !storage.s3_endpoint.is_empty() {
        props.insert("s3.endpoint".to_string(), storage.s3_endpoint.clone());
    }
    if !storage.s3_region.is_empty() {
        props.insert("s3.region".to_string(), storage.s3_region.clone());
    }
    if storage.s3_path_style {
        props.insert("s3.path-style-access".to_string(), "true".to_string());
    }
}

fn insert_s3_credential_props(props: &mut HashMap<String, String>, storage: &StorageConfig) {
    if !storage.s3_access_key.is_empty() {
        props.insert(
            "s3.access-key-id".to_string(),
            storage.s3_access_key.clone(),
        );
    }
    if !storage.s3_secret_key.is_empty() {
        props.insert(
            "s3.secret-access-key".to_string(),
            storage.s3_secret_key.expose().to_string(),
        );
    }
}

/// Block env / profile / IRSA / IMDSv2 so FileIO cannot pick up the
/// coordinator identity when vended STS is missing (#395 hold).
fn insert_s3_vended_isolation_props(props: &mut HashMap<String, String>) {
    props.insert(
        iceberg::io::S3_DISABLE_CONFIG_LOAD.to_string(),
        "true".to_string(),
    );
    props.insert(
        iceberg::io::S3_DISABLE_EC2_METADATA.to_string(),
        "true".to_string(),
    );
}

/// Turn off the vendored REST client's own table cache.
///
/// SQE's `TableMetadataCache` already revalidates per user with ETag / 304
/// and is invalidated on every write. A second cache below it would hold
/// each table twice and answer from state those invalidations never reach.
/// (Tables carrying vended keys are kept out of the vendored cache either
/// way, `SQE PATCH (vended-credentials)`.)
pub(crate) fn disable_vendor_table_cache(props: &mut HashMap<String, String>) {
    props.insert(
        iceberg_catalog_rest::REST_CATALOG_PROP_TABLE_CACHE_MAX_ENTRIES.to_string(),
        "0".to_string(),
    );
}

/// Apply a catalog RPC outcome to the breaker.
///
/// Auth answers (401/403) mean Polaris is reachable. Record success so a
/// Half-Open probe cannot latch. Real faults still trip the breaker.
fn record_catalog_breaker_outcome<T>(cb: &CircuitBreaker, result: &sqe_core::Result<T>) {
    match result {
        Ok(_) => cb.record_success(),
        Err(e) => record_breaker_class(cb, BreakerFailureClass::of_error(e)),
    }
}

/// Failure classes that count toward opening a per-user breaker; `None`
/// until [`configure_breaker_failure_classes`] runs, which means the default
/// ([`BreakerFailureClass::DEFAULT_COUNTED`]).
static COUNTED_BREAKER_CLASSES: std::sync::RwLock<Option<Vec<BreakerFailureClass>>> =
    std::sync::RwLock::new(None);

/// Set which failure classes open the catalog circuit breakers, from
/// `[catalog] circuit_breaker_failure_classes`. Called once at startup;
/// unknown names are rejected (config validation already refuses them).
pub fn configure_breaker_failure_classes(names: &[String]) -> Result<(), String> {
    let classes = names
        .iter()
        .map(|n| BreakerFailureClass::parse(n))
        .collect::<Result<Vec<_>, _>>()?;
    *COUNTED_BREAKER_CLASSES.write().unwrap_or_else(|e| e.into_inner()) = Some(classes);
    Ok(())
}

fn breaker_counts(class: BreakerFailureClass) -> bool {
    match &*COUNTED_BREAKER_CLASSES.read().unwrap_or_else(|e| e.into_inner()) {
        Some(classes) => classes.contains(&class),
        None => BreakerFailureClass::DEFAULT_COUNTED.contains(&class),
    }
}

/// Apply one classified catalog outcome to a breaker.
///
/// A counted class records a failure, with the class as the logged reason.
/// Anything else where the catalog answered (an authorization denial, a
/// missing object, another client error) is a normal response from a healthy
/// upstream: it records success, so a client probing for objects it cannot
/// see or that do not exist never locks its own token out, and a Half-Open
/// probe answered that way closes the breaker. An uncounted timeout or
/// connection failure records nothing: the upstream did not answer.
fn record_breaker_class(cb: &CircuitBreaker, class: BreakerFailureClass) {
    apply_breaker_class(cb, class, breaker_counts(class));
}

fn apply_breaker_class(cb: &CircuitBreaker, class: BreakerFailureClass, counted: bool) {
    if counted {
        cb.record_failure_with_reason(class.as_str());
    } else if !matches!(class, BreakerFailureClass::Timeout | BreakerFailureClass::Connection) {
        cb.record_success();
    }
}

/// Classify a transport-level `reqwest` failure (no HTTP answer).
fn transport_failure_class(e: &reqwest::Error) -> BreakerFailureClass {
    if e.is_timeout() {
        BreakerFailureClass::Timeout
    } else {
        BreakerFailureClass::Connection
    }
}

/// Largest fraction by which [`TableMetadataCache`] shortens one key's soft
/// TTL, so entries cached together do not all go stale together (#816).
const SOFT_TTL_JITTER: f64 = 0.2;

/// A cached table entry holding metadata, an optional ETag, and the time it was
/// last validated against Polaris.
#[derive(Clone)]
struct CachedTableEntry {
    table: Table,
    etag: Option<String>,
    /// When this entry was last confirmed fresh (inserted or revalidated via 304).
    validated_at: Instant,
    /// When the catalog-vended credentials in `table`'s FileIO stop being
    /// served from the cache (refresh margin before their expiry). `None`
    /// for static or non-expiring credentials. A 304 revalidation proves
    /// the metadata unchanged, not the keys, so it does not move this.
    credentials_usable_until: Option<std::time::SystemTime>,
}

impl CachedTableEntry {
    fn new(table: Table, etag: Option<String>, validated_at: Instant) -> Self {
        let now = std::time::SystemTime::now();
        let credentials_usable_until = crate::vended_credentials::table_credential_expiry(&table)
            .map(|expires_at| crate::vended_credentials::refresh_deadline(expires_at, now));
        Self {
            table,
            etag,
            validated_at,
            credentials_usable_until,
        }
    }

    fn credentials_usable(&self) -> bool {
        self.credentials_usable_until
            .is_none_or(|until| std::time::SystemTime::now() < until)
    }
}

/// Global table metadata cache shared across all sessions.
///
/// Cache keys are scoped per user via the session's token fingerprint
/// (`"{token_fingerprint}|{warehouse}|{namespace}.{table}"`). The warehouse
/// component prevents identically named tables in separate Polaris catalogs
/// from sharing metadata. The cached `Table` carries a
/// `FileIO` configured with vended S3 credentials returned by Polaris in the
/// `LoadTableResponse.config` block; those credentials are per-user STS, so
/// sharing a cache slot across users would silently hand User A's STS creds to
/// User B on every cache hit. Issue #49.
///
/// When a cached entry's soft TTL expires, the cache performs an ETag-based
/// conditional request (`If-None-Match`) to Polaris. If Polaris returns
/// `304 Not Modified`, the cached metadata is reused without re-downloading.
/// This avoids the full metadata fetch (~50-200 KB JSON) when only a freshness
/// check is needed.
///
/// The cache is created once at coordinator startup and passed into every
/// `SessionCatalog` via [`SessionCatalog::new`]. Each session falls through to
/// Polaris on a miss and populates the shared cache on success.
///
/// Use [`TableMetadataCache::invalidate`] after any DDL/DML that changes table
/// structure (DROP TABLE, ALTER TABLE, INSERT, MERGE, DELETE).
///
/// Process-global cache of `RestCatalog` instances, keyed by
/// `{catalog_url}-{warehouse}-{token_fingerprint}`. Each entry holds an
/// `Arc<RestCatalog>` that bakes in the bearer token at construction
/// time, so when Polaris-side token expiry crosses the 5-minute TTL boundary
/// the cached entry returns 401 on every subsequent call. Issue #20 covers
/// the symptom (dbt models 401'ing partway through a run). The query
/// handler now calls [`invalidate_rest_catalog_cache_for_token`] on
/// `AuthenticationFailed` / `AccessDenied` so one expired bearer does not
/// evict every other tenant (issue #410). [`invalidate_rest_catalog_cache_all`]
/// stays for the admin-gated catalog-refresh hook.
///
/// The cached value used to be `Arc<RwLock<RestCatalog>>` but every caller
/// only ever took the lock for read — `RestCatalog` is `Send + Sync` and
/// stateless per call. The lock plus its yield point were pure overhead
/// (~100-500 ns per dispatch, compounding on metadata fan-out). Issue #18.
/// Max number of cached `RestCatalog` instances. Keyed per
/// `catalog_url + warehouse + token_fingerprint`, so the bound is really
/// "distinct concurrent user-token-warehouse triples". At 100 the 101st
/// concurrent user evicted someone else's entry, and each rebuild costs a
/// `/v1/config` round trip (~250ms) plus a `list_namespaces` on the next
/// catalog-provider build. Raised to 2000 so a few thousand concurrent users
/// stop thrashing; the 300s TTL still bounds memory by expiring idle entries.
/// Entries are `Arc<RestCatalog>`, so the per-entry cost is small. Issue #240.
pub(crate) const REST_CATALOG_CACHE_MAX_CAPACITY: u64 = 2000;

pub(crate) static REST_CATALOG_CACHE: std::sync::LazyLock<
    moka::future::Cache<String, Arc<RestCatalog>>,
> = std::sync::LazyLock::new(|| {
    moka::future::Cache::builder()
        .max_capacity(REST_CATALOG_CACHE_MAX_CAPACITY)
        .time_to_live(std::time::Duration::from_secs(300))
        .build()
});

/// Drop every cached `RestCatalog` entry.
///
/// Reserved for the admin-gated catalog-refresh hook. Auth-failure recovery
/// must use [`invalidate_rest_catalog_cache_for_token`] so one expired
/// bearer does not evict every other user's catalog (issue #410).
pub async fn invalidate_rest_catalog_cache_all() {
    REST_CATALOG_CACHE.invalidate_all();
    REST_CATALOG_CACHE.run_pending_tasks().await;
    debug!("REST_CATALOG_CACHE invalidated (admin catalog refresh)");
}

/// SHA-256 prefix used as the last segment of a `REST_CATALOG_CACHE` key.
///
/// Must stay in lockstep with `SessionCatalog::new`
/// (`{url}-{warehouse}-vended{n}-deleg{n}-{fp}`: fingerprint last).
/// Do not use [`sqe_core::Session::token_fingerprint`]: that string also
/// prefixes the username and will not match these keys. An OAuth2 catalog
/// (no bearer) is fingerprinted from [`oauth2_identity`] instead, so read a
/// session's value from `SessionCatalog::token_fingerprint`.
pub fn rest_catalog_token_fingerprint(bearer: &str) -> String {
    use sha2::{Digest, Sha256};
    let hash = hex::encode(Sha256::digest(bearer.as_bytes()));
    hash[..16].to_string()
}

/// The identity of a catalog that exchanges an OAuth2 `credential` for its
/// own tokens (no session bearer): the credential plus where and for what it
/// is exchanged. It stands in for the empty bearer in the fingerprint, so two
/// credentials never share a cached catalog, table entries or a breaker.
fn oauth2_identity(bearer_token: &str, props: &HashMap<String, String>) -> Option<String> {
    if !bearer_token.is_empty() {
        return None;
    }
    let credential = props.get("credential")?;
    // Every prop the vendored client sends with the exchange.
    let prop = |k: &str| props.get(k).map(String::as_str).unwrap_or_default();
    Some(format!(
        "oauth2\n{credential}\n{}\n{}\n{}\n{}",
        prop("oauth2-server-uri"),
        prop("scope"),
        prop("audience"),
        prop("resource")
    ))
}

/// Keys whose last `-` segment equals `token_fingerprint`.
fn rest_catalog_keys_for_token(
    keys: impl IntoIterator<Item = String>,
    token_fingerprint: &str,
) -> Vec<String> {
    if token_fingerprint.is_empty() {
        return Vec::new();
    }
    let suffix = format!("-{token_fingerprint}");
    keys.into_iter().filter(|k| k.ends_with(&suffix)).collect()
}

/// Drop only the `RestCatalog` entries built with this bearer fingerprint.
///
/// Called from the query handler on `AuthenticationFailed` / `AccessDenied`
/// so the next query rebuilds that identity's catalog. Other tenants stay
/// cached (issue #410).
pub async fn invalidate_rest_catalog_cache_for_token(token_fingerprint: &str) {
    let keys = rest_catalog_keys_for_token(
        REST_CATALOG_CACHE.iter().map(|(k, _)| (*k).clone()),
        token_fingerprint,
    );
    let dropped = keys.len();
    for key in keys {
        REST_CATALOG_CACHE.invalidate(&key).await;
    }
    REST_CATALOG_CACHE.run_pending_tasks().await;
    // The same token's circuit breakers go with it: an expired bearer must
    // not keep a failure budget alive once its catalog handle is gone.
    let breakers_dropped = USER_CIRCUIT_BREAKERS.evict_token(token_fingerprint);
    debug!(
        token_fingerprint,
        dropped, breakers_dropped, "REST_CATALOG_CACHE invalidated for one token"
    );
}

/// A monotonic snapshot of every invalidation counter that can evict one cache
/// key, taken *before* a network fetch and checked again before the result is
/// stored.
///
/// Three counters, because three eviction scopes exist and a cold load has no
/// entry in the cache for the eviction to hit: `invalidate_all` bumps `global`,
/// `invalidate_table_all_tokens` bumps the counter for `{ns}.{table}`, and
/// `invalidate` bumps the counter for one full cache key. A reader that was
/// already awaiting the REST `GET` when any of the three fired must not store
/// what it fetched: the writer's eviction found nothing to evict, so an
/// unfenced insert would resurrect pre-commit metadata and mark it fresh for a
/// whole soft TTL (architecture review 304).
///
/// Generation values come from one process-monotonic counter and are never
/// reused, so a pruned (absent) entry can never compare equal to a generation
/// some in-flight reader is holding — there is no ABA window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheGeneration {
    /// `{namespace_display}.{table_name}` — the key tail every token's entry
    /// for this table shares, i.e. what `invalidate_table_all_tokens` bumps.
    table_suffix: String,
    global: u64,
    table: u64,
    key: u64,
}

/// Cap on the per-key/per-table generation maps. Entries are only created by
/// an actual invalidation, so this is reached only by a coordinator that has
/// written to tens of thousands of distinct tables; past it the maps are
/// dropped and every absent key reads the prune floor instead, which is
/// strictly newer than any generation an in-flight reader can hold (so pruning
/// can only refuse an insert, never admit a stale one).
const GENERATION_MAP_MAX_KEYS: usize = 10_000;

/// Global table metadata cache shared by every session.
///
/// # Invalidation invariant
///
/// **Any commit evicts all tokens; only authorization failures evict one.**
///
/// Entries are keyed `{token_fingerprint}|{warehouse}|{ns}.{table}` because a
/// cached `Table` carries per-user vended S3 credentials (issue #49), but the
/// *metadata* it wraps is a property of the table, not of the principal. So
/// every path that commits — `create_table`, `drop_table`, `rename_table`
/// (source and destination), `register_table`, `update_table`,
/// `commit_schema_update` — must call
/// [`TableMetadataCache::invalidate_table_all_tokens`]. Evicting only the
/// writer's own key leaves every other principal planning against pre-commit
/// metadata until the soft TTL: the user who ran `ALTER TABLE ADD COLUMN` sees
/// the column and everyone else gets "column not found" (architecture review
/// 302).
///
/// [`TableMetadataCache::invalidate`] — single key — is reserved for
/// `SessionCatalog::authorize_table_access`, where dropping exactly the
/// no-longer-authorized principal's vended credentials *is* the point and
/// evicting other principals would be a denial of service.
///
/// Callers that populate the cache after a network fetch must fence the insert
/// with [`CacheGeneration`]; see [`TableMetadataCache::insert_if_generation`].
#[derive(Clone)]
pub struct TableMetadataCache {
    /// Long-lived cache (1 hour hard TTL) holding table metadata + ETag.
    /// Soft freshness is checked via `CachedTableEntry::validated_at`.
    inner: MokaCache<String, CachedTableEntry>,
    /// Soft TTL: entries older than this are revalidated via conditional GET.
    soft_ttl: std::time::Duration,
    /// Last successful `HEAD loadTable` per cache key (same
    /// `{token_fingerprint}|{warehouse}|{ns}.{table}` shape as `inner`, so the
    /// principal is part of the key and a new bearer is always re-checked).
    /// A fresh metadata hit used to pay one HEAD per lookup; within
    /// `authorization_recheck` the check is served from here instead
    /// (architecture review 307).
    authorization: MokaCache<String, Instant>,
    /// How long a successful authorization check is reused. `ZERO` re-checks
    /// on every lookup. Sourced from `catalog.authorization_recheck_secs`.
    authorization_recheck: std::time::Duration,
    /// Check a fresh entry against the catalog the first time each statement
    /// loads it (#903). Sourced from `catalog.revalidate_each_statement`.
    statement_revalidation: bool,
    /// Optional Prometheus metrics for catalog roundtrip + circuit
    /// breaker state. Threaded through the cache so every
    /// `SessionCatalog` clone shares the same handle without changing
    /// the constructor signature.
    metrics: Option<std::sync::Arc<sqe_metrics::MetricsRegistry>>,
    /// Source of generation stamps. Shared by all three scopes so a stamp is
    /// unique cache-wide and never reused.
    generation_counter: Arc<std::sync::atomic::AtomicU64>,
    /// Generation of the last `invalidate_all`.
    global_generation: Arc<std::sync::atomic::AtomicU64>,
    /// Generation of the last `invalidate_table_all_tokens`, per
    /// `{ns}.{table}`.
    table_generations: Arc<DashMap<String, u64>>,
    /// Generation of the last single-key `invalidate`, per full cache key.
    key_generations: Arc<DashMap<String, u64>>,
    /// Highest stamp issued when the generation maps were last pruned. An
    /// absent map entry reads as this value, which is newer than anything a
    /// reader that snapshotted before the prune can hold.
    prune_floor: Arc<std::sync::atomic::AtomicU64>,
    /// Told about every table a schema provider loads (#903).
    load_observer: crate::load_observer::LoadObserverSlot,
}

impl TableMetadataCache {
    /// Create a global table metadata cache with the given TTL.
    ///
    /// `ttl_secs` is the *soft* TTL — after this period, cached entries are
    /// revalidated via `If-None-Match`. The *hard* TTL (moka eviction) is set
    /// to 1 hour to keep stale entries available for conditional revalidation.
    ///
    /// Pass `ttl_secs = 0` to disable the cache (entries are never stored).
    pub fn new(ttl_secs: u64) -> Self {
        let (inner, soft_ttl) = if ttl_secs == 0 {
            (
                MokaCache::builder().max_capacity(0).build(),
                std::time::Duration::ZERO,
            )
        } else {
            (
                MokaCache::builder()
                    .max_capacity(1000)
                    // Hard TTL: keep entries for 1 hour so ETag revalidation can work
                    // even if the soft TTL is much shorter (e.g. 30s).
                    .time_to_live(std::time::Duration::from_secs(3600))
                    .build(),
                std::time::Duration::from_secs(ttl_secs),
            )
        };
        Self {
            inner,
            soft_ttl,
            authorization: MokaCache::builder()
                .max_capacity(10_000)
                .time_to_live(std::time::Duration::from_secs(3600))
                .build(),
            authorization_recheck: std::time::Duration::ZERO,
            statement_revalidation: false,
            metrics: None,
            generation_counter: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            global_generation: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            table_generations: Arc::new(DashMap::new()),
            key_generations: Arc::new(DashMap::new()),
            prune_floor: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            load_observer: Default::default(),
        }
    }

    /// Install the observer every clone of this cache reports table loads
    /// to; false when one is already installed.
    pub fn set_load_observer(
        &self,
        observer: Arc<dyn crate::load_observer::TableLoadObserver>,
    ) -> bool {
        self.load_observer.set(observer)
    }

    /// Attach a metrics registry. Every `SessionCatalog` clone of this
    /// cache will see the same handle and report catalog roundtrip
    /// latency + circuit breaker state into it.
    #[must_use = "with_metrics consumes self; bind the returned cache"]
    pub fn with_metrics(mut self, metrics: std::sync::Arc<sqe_metrics::MetricsRegistry>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Returns the attached metrics registry, if any.
    pub fn metrics(&self) -> Option<&std::sync::Arc<sqe_metrics::MetricsRegistry>> {
        self.metrics.as_ref()
    }

    /// Reuse a successful `HEAD loadTable` authorization for `secs` seconds
    /// per `(token, table)` before asking Polaris again. `0` re-checks on
    /// every lookup (the pre-307 behaviour). Ranger / Polaris revokes are
    /// observed within this window; see
    /// `CatalogConfig::authorization_recheck_secs`.
    #[must_use = "with_authorization_recheck consumes self; bind the returned cache"]
    pub fn with_authorization_recheck(mut self, secs: u64) -> Self {
        self.authorization_recheck = std::time::Duration::from_secs(secs);
        self
    }

    /// Revalidate a fresh REST entry once per statement: the first load of a
    /// table in a statement sends a conditional `GET loadTable` instead of
    /// trusting the soft TTL, so a property another engine committed (a
    /// column tag) is seen by the next statement (#903). Later loads in the
    /// same statement hit the cache. Outside a statement scope every load
    /// checks. See `CatalogConfig::revalidate_each_statement`.
    #[must_use = "with_statement_revalidation consumes self; bind the returned cache"]
    pub fn with_statement_revalidation(mut self, on: bool) -> Self {
        self.statement_revalidation = on;
        self
    }

    /// Override the soft TTL with a sub-second value. Test seam only: the
    /// freshness clock is `std::time::Instant`, which `tokio::time::pause()`
    /// does not advance, so a state-machine test that must cross the soft TTL
    /// either sleeps for real or shortens the TTL. Production reads
    /// `catalog.metadata_cache_ttl_secs` through [`Self::new`].
    #[doc(hidden)]
    #[must_use = "with_soft_ttl consumes self; bind the returned cache"]
    pub fn with_soft_ttl(mut self, soft_ttl: std::time::Duration) -> Self {
        self.soft_ttl = soft_ttl;
        self
    }

    /// True when `key` was authorized less than `authorization_recheck` ago.
    /// Always false when the recheck window is zero.
    pub async fn authorization_fresh(&self, key: &str) -> bool {
        if self.authorization_recheck.is_zero() {
            return false;
        }
        match self.authorization.get(key).await {
            Some(at) => at.elapsed() < self.authorization_recheck,
            None => false,
        }
    }

    /// Record a successful authorization check for `key`. No-op when the
    /// recheck window is zero so a disabled cache stores nothing.
    pub async fn mark_authorized(&self, key: &str) {
        if self.authorization_recheck.is_zero() {
            return;
        }
        self.authorization
            .insert(key.to_string(), Instant::now())
            .await;
    }

    /// Issue the next cache-wide generation stamp. Strictly increasing and
    /// never reused, which is what lets an absent map entry stand in for "older
    /// than everything" without an ABA hazard.
    fn next_generation(&self) -> u64 {
        self.generation_counter
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1
    }

    /// Read one generation map, treating an absent key as the prune floor.
    fn lookup_generation(&self, map: &DashMap<String, u64>, key: &str) -> u64 {
        map.get(key).map_or_else(
            || self.prune_floor.load(std::sync::atomic::Ordering::SeqCst),
            |g| *g,
        )
    }

    /// Stamp `key` in `map` with a fresh generation, pruning the map first if
    /// it has grown past [`GENERATION_MAP_MAX_KEYS`].
    fn bump_generation(&self, map: &DashMap<String, u64>, key: &str) {
        let stamp = self.next_generation();
        if map.len() >= GENERATION_MAP_MAX_KEYS {
            // Raise the floor BEFORE clearing: between the clear and the store,
            // an absent key must not read as an older generation than it did a
            // moment ago, or a fenced insert could wrongly conclude nothing
            // changed.
            self.prune_floor
                .store(stamp, std::sync::atomic::Ordering::SeqCst);
            map.clear();
        }
        map.insert(key.to_string(), stamp);
    }

    /// Snapshot the invalidation generations that govern `key`, whose table
    /// tail is `ns_table_suffix` (`"{namespace_display}.{table_name}"`, the
    /// same string [`Self::invalidate_table_all_tokens`] takes).
    ///
    /// Take this BEFORE the network fetch whose result you intend to cache,
    /// then hand it to [`Self::insert_if_generation`], [`Self::revalidate`] or
    /// [`Self::update_etag`].
    pub fn generation(&self, key: &str, ns_table_suffix: &str) -> CacheGeneration {
        CacheGeneration {
            table_suffix: ns_table_suffix.to_string(),
            global: self
                .global_generation
                .load(std::sync::atomic::Ordering::SeqCst),
            table: self.lookup_generation(&self.table_generations, ns_table_suffix),
            key: self.lookup_generation(&self.key_generations, key),
        }
    }

    /// True when any invalidation touched `key` since `snapshot` was taken.
    fn generation_changed(&self, key: &str, snapshot: &CacheGeneration) -> bool {
        self.generation(key, &snapshot.table_suffix) != *snapshot
    }

    /// The soft TTL of `key`: `soft_ttl` shortened by up to
    /// [`SOFT_TTL_JITTER`], by an amount fixed per key (#816).
    ///
    /// Entries loaded together (a dashboard opening twenty tables, a burst
    /// after a deploy) would otherwise all go stale at the same instant and
    /// revalidate against the catalog together. The jitter only ever
    /// shortens: the policy-tag path reads fresh entries alone, and a longer
    /// TTL would widen the window in which a tag set by another engine is
    /// not seen (architecture review 303).
    fn soft_ttl_for(&self, key: &str) -> std::time::Duration {
        use std::hash::{Hash, Hasher};
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        key.hash(&mut hasher);
        let unit = (hasher.finish() % 10_000) as f64 / 10_000.0;
        self.soft_ttl.mul_f64(1.0 - SOFT_TTL_JITTER * unit)
    }

    /// Whether `entry`, cached under `key`, is inside its soft TTL.
    fn is_fresh(&self, key: &str, entry: &CachedTableEntry) -> bool {
        entry.validated_at.elapsed() < self.soft_ttl_for(key)
    }

    /// Get a cached entry if it exists and is still fresh (within soft TTL).
    /// Returns `None` if no entry exists or if the entry has expired.
    pub async fn get_fresh(&self, key: &str) -> Option<Table> {
        let entry = self.usable_entry(key).await?;
        if self.is_fresh(key, &entry) {
            Some(entry.table)
        } else {
            None
        }
    }

    /// Get a stale cached entry for conditional revalidation.
    /// Returns the table and its ETag if the entry exists (regardless of soft TTL).
    ///
    /// Never an entry whose vended credentials are within the refresh margin
    /// of expiry: a 304 would hand those dead keys back as current.
    pub async fn get_stale(&self, key: &str) -> Option<(Table, Option<String>)> {
        let entry = self.usable_entry(key).await?;
        Some((entry.table, entry.etag))
    }

    /// The entry for `key`, dropped instead when its vended credentials are
    /// due for refresh, so the caller reloads the table (and gets new keys)
    /// rather than serving FileIO that will fail mid-scan.
    async fn usable_entry(&self, key: &str) -> Option<CachedTableEntry> {
        let entry = self.inner.get(key).await?;
        if entry.credentials_usable() {
            return Some(entry);
        }
        debug!(cache_key = %key, "Vended credentials due for refresh; dropping cached table");
        // Only this principal's entry: the keys were vended to it alone.
        self.inner.invalidate(key).await;
        None
    }

    /// Refresh the soft TTL on an existing entry (called after a 304 revalidation).
    ///
    /// Fenced by `snapshot`, taken before the conditional `GET` that produced
    /// the 304: a `get`-then-`insert` pair whose two halves straddle an
    /// invalidation would otherwise put the evicted entry back and stamp it
    /// fresh (architecture review 304).
    pub async fn revalidate(&self, key: &str, snapshot: &CacheGeneration) {
        if self.generation_changed(key, snapshot) {
            return;
        }
        if let Some(mut entry) = self.inner.get(key).await {
            entry.validated_at = Instant::now();
            self.inner.insert(key.to_string(), entry).await;
            self.undo_if_raced(key, snapshot).await;
        }
    }

    /// Backwards-compatible `get` — returns fresh entries only.
    pub async fn get(&self, key: &str) -> Option<Table> {
        self.get_fresh(key).await
    }

    pub async fn insert(&self, key: String, table: Table) {
        self.insert_with_etag(key, table, None).await;
    }

    /// Insert a table with an optional ETag from the response headers.
    ///
    /// Unfenced: only safe when nothing could have been invalidated since the
    /// value was produced. Anything that awaits the catalog before inserting
    /// must use [`Self::insert_if_generation`].
    pub async fn insert_with_etag(&self, key: String, table: Table, etag: Option<String>) {
        self.inner
            .insert(key, CachedTableEntry::new(table, etag, Instant::now()))
            .await;
    }

    /// Insert `table` only if no invalidation touched `key`, its table, or the
    /// whole cache since `snapshot` was taken. Returns whether the entry was
    /// stored.
    ///
    /// The fence is lock-free because the two sides run their steps in
    /// opposite orders: every `invalidate*` bumps its generation BEFORE it
    /// evicts, and this checks the generation both before and after its own
    /// insert. So for any interleaving either the eviction runs after the
    /// insert and removes it, or the bump is already visible to the post-check
    /// and this call removes what it just wrote. The moka cache offers no
    /// compare-and-swap, and holding a lock across the insert would serialise
    /// every session on one table.
    pub async fn insert_if_generation(
        &self,
        key: String,
        snapshot: &CacheGeneration,
        table: Table,
        etag: Option<String>,
    ) -> bool {
        if self.generation_changed(&key, snapshot) {
            debug!(
                cache_key = %key,
                "Dropping table metadata fetched before an invalidation (pre-check)"
            );
            return false;
        }
        self.inner
            .insert(
                key.clone(),
                CachedTableEntry::new(table, etag, Instant::now()),
            )
            .await;
        !self.undo_if_raced(&key, snapshot).await
    }

    /// Evict `key` when an invalidation raced the write that just stored it.
    /// Returns whether the entry was rolled back.
    async fn undo_if_raced(&self, key: &str, snapshot: &CacheGeneration) -> bool {
        if self.generation_changed(key, snapshot) {
            self.inner.invalidate(key).await;
            debug!(
                cache_key = %key,
                "Rolled back a table metadata insert that raced an invalidation"
            );
            return true;
        }
        false
    }

    /// Insert an entry whose freshness clock is already `age` old. Test-only:
    /// lets the soft-TTL rules be exercised without sleeping.
    #[cfg(test)]
    pub(crate) async fn insert_aged(&self, key: String, table: Table, age: std::time::Duration) {
        self.inner
            .insert(
                key,
                CachedTableEntry::new(table, None, Instant::now() - age),
            )
            .await;
    }

    /// Attach an ETag to an existing cache entry without changing the cached
    /// table or refreshing the soft-TTL clock. Used by the background HEAD
    /// path so the ETag becomes available for future conditional revalidation
    /// without blocking the cold load_table().
    ///
    /// Fenced by `snapshot`, taken before the `HEAD`: the task runs
    /// fire-and-forget and can land after a commit invalidated the entry, at
    /// which point re-inserting it would resurrect pre-commit metadata
    /// (architecture review 304).
    pub async fn update_etag(&self, key: &str, snapshot: &CacheGeneration, etag: Option<String>) {
        if self.generation_changed(key, snapshot) {
            return;
        }
        if let Some(mut entry) = self.inner.get(key).await {
            entry.etag = etag;
            self.inner.insert(key.to_string(), entry).await;
            self.undo_if_raced(key, snapshot).await;
        }
    }

    /// Evict ONE principal's entry.
    ///
    /// Reserved for `SessionCatalog::authorize_table_access`; commits must use
    /// [`Self::invalidate_table_all_tokens`]. See the type-level invariant.
    pub async fn invalidate(&self, key: &str) {
        // Bump before evicting: a reader awaiting a fetch for this key has no
        // entry here to remove, so the generation is the only thing that can
        // stop it from storing what it read.
        self.bump_generation(&self.key_generations, key);
        self.inner.invalidate(key).await;
        // A denial is exactly the moment the cached authorization is wrong.
        self.authorization.invalidate(key).await;
    }

    /// Evict EVERY cached table entry, across all token fingerprints and
    /// tables. Called from the admin-gated `POST /api/v1/catalogs/refresh`
    /// handler so a catalog created or rebound out-of-band is visible on the
    /// immediate next read instead of surviving the 1 hour hard TTL.
    ///
    /// Process-global, like [`invalidate_rest_catalog_cache_all`]: SQE keeps no
    /// `username -> token_fingerprint` reverse index, so per-user scoping is not
    /// possible here without a side-band map. Because it clears every tenant's
    /// entries, it must stay behind the admin gate -- never wire it into the
    /// self-scoped `CALL system.refresh_catalog_cache()` path.
    pub async fn invalidate_all(&self) {
        // Bump before evicting, and bump the scope that also covers keys with
        // no entry yet: an in-flight load must not repopulate the cache the
        // refresh just cleared.
        let stamp = self.next_generation();
        self.global_generation
            .store(stamp, std::sync::atomic::Ordering::SeqCst);
        self.inner.invalidate_all();
        self.authorization.invalidate_all();
        self.inner.run_pending_tasks().await;
        self.authorization.run_pending_tasks().await;
        debug!("TableMetadataCache invalidated (catalog refresh)");
    }

    /// Evict EVERY cache entry for `(namespace, table)` regardless of which
    /// token fingerprint it was cached under.
    ///
    /// Cache keys are `{token_fingerprint}|{warehouse}|{ns}.{table}`.
    /// `invalidate` (via `SessionCatalog::invalidate_table`) only evicts the
    /// caller's OWN token key, but `properties_for` reads an entry matching the
    /// suffix from ANY token. After a tag/property write, that leaves other
    /// users reading the stale tag map until TTL. This scans for every key
    /// ending in `|{ns}.{table}` and evicts each so the write is visible to all
    /// users immediately.
    ///
    /// `ns_table_suffix` must be the key tail WITHOUT the leading `|`, i.e.
    /// `"{namespace_display}.{table_name}"` (same shape as
    /// `table_ident.namespace()` + `.` + `table_ident.name()`).
    pub async fn invalidate_table_all_tokens(&self, ns_table_suffix: &str) {
        // Bump before evicting. The scan below can only remove entries that
        // already exist; a session whose `load_table` is still awaiting Polaris
        // has no entry to find, and the generation is what stops it from
        // storing the pre-commit metadata it is about to receive.
        self.bump_generation(&self.table_generations, ns_table_suffix);
        // Collect first, then invalidate, to avoid mutating the map mid-iter.
        let keys = select_keys_for_suffix(
            self.inner.iter().map(|(k, _)| (*k).clone()),
            ns_table_suffix,
        );
        for key in keys {
            self.inner.invalidate(&key).await;
        }
    }

    /// Number of entries currently held in the cache.
    pub fn entry_count(&self) -> u64 {
        self.inner.entry_count()
    }

    /// Return the table properties for `(namespace, table_name)` if ANY user's
    /// entry is present in the cache.
    ///
    /// Cache keys are scoped by
    /// `{token_fingerprint}|{warehouse}|{ns}.{table}` to prevent per-user S3
    /// vended credentials from crossing user boundaries (issue #49). Table
    /// *properties* (e.g. `sqe.column-tags`) are user-independent within one
    /// warehouse: they live in the Iceberg table metadata, not in the vended
    /// FileIO credentials.
    ///
    /// The scan is synchronous via `moka::future::Cache::iter()`, which
    /// exposes the current snapshot of the cache without blocking on async I/O.
    /// Returns `None` when no entry with a matching identity suffix exists.
    ///
    /// When `warehouse` is supplied, the exact suffix is
    /// `"|{warehouse}|{namespace_display}.{table_name}"`. Without it, this
    /// returns properties only when all matching entries belong to the same
    /// warehouse. Multiple users normally create multiple token-scoped cache
    /// entries for that warehouse and are not ambiguous; matches from distinct
    /// warehouses fail closed. Entries past the soft TTL are ignored, so a
    /// stale copy held under another principal's token never decides masking.
    ///
    /// The `ends_with` scan is O(entries), but `entries` is bounded by the
    /// cache `max_capacity` (1000) and this runs once per table per query, so
    /// the cost is microseconds -- noise versus the catalog HTTP round-trips it
    /// replaces. A suffix-to-key index is only worth adding if `max_capacity`
    /// is ever raised by orders of magnitude.
    pub fn properties_for(
        &self,
        warehouse: Option<&str>,
        namespace_display: &str,
        table_name: &str,
    ) -> Option<std::collections::HashMap<String, String>> {
        self.metadata_for(warehouse, namespace_display, table_name)
            .map(|metadata| metadata.properties().clone())
    }

    /// [`Self::properties_for`] returning the whole table metadata, so the
    /// tag source can resolve column tags by field id against its schema.
    pub fn metadata_for(
        &self,
        warehouse: Option<&str>,
        namespace_display: &str,
        table_name: &str,
    ) -> Option<iceberg::spec::TableMetadataRef> {
        let table_suffix = format!("|{}.{}", namespace_display, table_name);
        let exact_suffix = warehouse.map(|warehouse| format!("|{warehouse}{table_suffix}"));
        // Only entries still inside the soft TTL may decide column masking.
        // The data path revalidates a stale entry with an ETag before using
        // it; the policy path has no such step, so a stale entry here would
        // mean a tag added by another engine is ignored until the 1h hard
        // TTL (architecture review 303). No fresh entry => `None`, which the
        // tag source treats as UNKNOWN and the rewriter fails closed on.
        //
        // Several principals can each hold a fresh entry for the table; the
        // most recently validated one carries the newest tags (#903), so it
        // wins rather than whichever the iterator yields first.
        if let Some(exact_suffix) = exact_suffix {
            let newest = self
                .inner
                .iter()
                .filter(|(key, entry)| key.ends_with(&exact_suffix) && self.is_fresh(key, entry))
                .max_by_key(|(_, entry)| entry.validated_at);
            if let Some((_, entry)) = newest {
                return Some(entry.table.metadata_ref());
            }
        }

        let mut fallback: Option<CachedTableEntry> = None;
        let mut fallback_warehouse = None;
        for (key, entry) in self.inner.iter() {
            if key.ends_with(&table_suffix) {
                if !self.is_fresh(&key, &entry) {
                    continue;
                }
                let warehouse = key
                    .strip_suffix(&table_suffix)
                    .and_then(|prefix| prefix.rsplit_once('|'))
                    .map(|(_, warehouse)| warehouse);
                let Some(warehouse) = warehouse else {
                    // A malformed key must not make an unqualified policy
                    // lookup less restrictive.
                    return None;
                };
                if fallback_warehouse
                    .as_deref()
                    .is_some_and(|cached| cached != warehouse)
                {
                    return None;
                }
                fallback_warehouse = Some(warehouse.to_string());
                if fallback
                    .as_ref()
                    .is_none_or(|kept| kept.validated_at < entry.validated_at)
                {
                    fallback = Some(entry);
                }
            }
        }
        fallback.map(|entry| entry.table.metadata_ref())
    }
}

/// Select every cache key belonging to `(ns, table)` regardless of token
/// fingerprint, i.e. every key ending in `|{ns_table_suffix}`.
///
/// Cache keys are `{token_fingerprint}|{warehouse}|{ns}.{table}`. The final
/// `|` boundary is included in the match so a table named `foo` never matches
/// a key for a table named `barfoo` in the same namespace. Pure (no cache access) so the
/// cross-token eviction contract is unit-testable without an iceberg `Table`
/// fixture.
fn select_keys_for_suffix<I>(keys: I, ns_table_suffix: &str) -> Vec<String>
where
    I: IntoIterator<Item = String>,
{
    let suffix = format!("|{ns_table_suffix}");
    keys.into_iter().filter(|k| k.ends_with(&suffix)).collect()
}

/// Backend handle inside `SessionCatalog`.
///
/// REST keeps an `Arc<RestCatalog>` because the per-session
/// `REST_CATALOG_CACHE` (keyed by URL + token fingerprint) hands out
/// the same Arc to every session that authenticates with the same
/// token. The earlier `Arc<RwLock<RestCatalog>>` shape had zero
/// `.write()` callers anywhere in the codebase — every dispatch
/// took `read().await`, which is purely a futex acquisition plus an
/// extra scheduler yield point. `RestCatalog` is `Send + Sync` and
/// stateless per call, so the lock was overhead.
///
/// Non-REST backends construct their iceberg::Catalog implementation
/// once during `for_session` and store it directly as a trait
/// object; there is no equivalent shared cache today (HMS / Glue /
/// JDBC catalog construction is cheap and idempotent).
pub(crate) enum CatalogHandle {
    Rest(Arc<RestCatalog>),
    Other(Arc<dyn iceberg::Catalog>),
}

impl std::fmt::Debug for CatalogHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rest(_) => f.debug_tuple("Rest").field(&"<RestCatalog>").finish(),
            Self::Other(c) => f.debug_tuple("Other").field(c).finish(),
        }
    }
}

/// Match on a `CatalogHandle` and run the same iceberg::Catalog
/// trait method against either variant. Macro because each method
/// signature is different and async closures aren't stable.
///
/// Usage:
/// ```ignore
/// dispatch_catalog!(self.inner, list_namespaces(parent))
/// ```
/// Expands to a match that acquires the REST read lock when needed
/// and returns the awaited iceberg::Catalog method result. Used by
/// every `SessionCatalog` and `SessionCatalogBridge` method that
/// only needs the standard trait surface.
macro_rules! dispatch_catalog {
    ($handle:expr, $method:ident($($args:expr),* $(,)?)) => {
        match &$handle {
            $crate::rest_catalog::CatalogHandle::Rest(rest) => {
                // No `.read().await` here: `RestCatalog` is `Send + Sync`
                // and stateless per call, so the previous `RwLock` was
                // pure overhead. Issue #18.
                rest.$method($($args),*).await
            }
            $crate::rest_catalog::CatalogHandle::Other(catalog) => {
                catalog.$method($($args),*).await
            }
        }
    };
}
// Re-export the macro for use within this module. `pub(crate) use`
// is the documented idiom even though the import looks self-referential.
#[allow(unused_imports)]
pub(crate) use dispatch_catalog;

mod catalog_properties;
mod config_probe;
mod engine_credentials;
pub use config_probe::warehouse_config_prefix;
pub use engine_credentials::VendedKeys;

/// Per-session Iceberg REST catalog wrapper.
///
/// Each authenticated user session gets its own `SessionCatalog` instance
/// configured with the user's bearer token. The token is passed directly to
/// the Polaris REST catalog so that table-level authorization is enforced by
/// the catalog server.
///
/// A single `reqwest::Client` and `CircuitBreaker` are shared across all
/// sessions (passed in at construction time) to ensure:
/// * **Connection reuse**: one hyper connection pool, no per-session teardown.
/// * **Fault isolation**: when Polaris is unavailable the circuit opens and
///   subsequent requests fail fast without wasting threads / connections.
pub struct SessionCatalog {
    /// Backend handle. The REST variant holds an `Arc<RestCatalog>`
    /// (previously `Arc<RwLock<RestCatalog>>`; the lock was removed
    /// in issue #18 because every dispatch only ever did a read).
    /// Non-REST variants hold the iceberg trait object directly.
    /// REST-specific methods on `SessionCatalog` (view DDL, raw
    /// `commit_schema_update`, ETag revalidation in `load_table`)
    /// match on this and error out when the backend isn't REST.
    inner: CatalogHandle,
    catalog_url: String,
    warehouse: String,
    bearer_token: String,
    token_fingerprint: String,
    storage_config: StorageConfig,
    http_client: reqwest::Client,
    /// Signer for the raw REST path when the catalog is configured for
    /// client-side SigV4; `None` means the raw path sends the bearer.
    sigv4: Option<Arc<RawSigner>>,
    /// Extra catalog properties this session was built with (the
    /// client-side SigV4 set), carried over to sibling warehouses.
    extra_props: HashMap<String, String>,
    /// Shared circuit breaker for Polaris REST calls.
    circuit_breaker: Arc<CircuitBreaker>,
    /// When true, catalog FileIO must use Polaris-vended credentials.
    /// Configured `[storage]` access/secret keys are not injected (#395).
    require_vended_credentials: bool,
    /// Shared table metadata cache.
    ///
    /// When a global `TableMetadataCache` is provided at construction time it is
    /// used directly (shared across all sessions). Otherwise a private per-session
    /// cache is created as a fallback (used in tests / when the caller passes `None`).
    ///
    /// Cache is keyed by `"{token_fingerprint}|{namespace}.{table_name}"` so vended
    /// per-user S3 credentials baked into the cached `Table` never cross sessions
    /// (issue #49). TTL and capacity are configured when the global cache is created
    /// (see `TableMetadataCache::new`).
    table_cache: TableMetadataCache,
    /// The session's signed catalog scope and this catalog's SQL name
    /// (#908). `None` outside a scoped session. With a scope, every mutation
    /// refuses unless the scope marks the catalog `read_write`, and a sibling
    /// warehouse outside the scope is not found: the backstop behind the
    /// checks where writes resolve their target.
    scope_guard: Option<ScopeGuard>,
    /// `policy.inherit_schema_tags` (#924): every table load that builds a
    /// scan provider also reads the namespace's `sqe.schema-tags`, through
    /// [`Self::schema_tag_state`]. Off by default; set with
    /// [`Self::with_inherit_schema_tags`].
    inherit_schema_tags: bool,
    /// `policy.inherit_catalog_tags` (#924): every table load that builds a
    /// scan provider also reads the catalog's `sqe.catalog-tags`, through
    /// [`Self::catalog_tag_state`]. Off by default; set with
    /// [`Self::with_inherit_catalog_tags`]. Independent of the schema flag.
    inherit_catalog_tags: bool,
    /// Engine credential identity (#934): the token source, select gate and
    /// audit sink of a catalog that reads with the engine's keys. `None`
    /// for every other catalog. See `engine_credentials`.
    engine: Option<crate::engine_identity::EngineIdentity>,
    /// In engine mode, the second client: it sends the delegation header as
    /// the person and serves writes and DDL. `inner` then holds no vended
    /// keys of the person's. `None` outside engine mode.
    write_inner: Option<CatalogHandle>,
    /// Suffix of the table cache's warehouse segment: empty for reads,
    /// `#write` for the write view of an engine-mode catalog.
    cache_tag: &'static str,
}

#[derive(Clone)]
struct ScopeGuard {
    scope: Arc<sqe_core::catalog_scope::CatalogScope>,
    catalog: String,
}

/// Local placeholder used when a deployment has no Iceberg catalog.
///
/// The coordinator still carries a `SessionCatalog` through a handful of
/// legacy write and metadata-TVF APIs. Making all of those APIs optional would
/// spread the absence check across the whole query layer. This catalog keeps
/// that compatibility handle local and fail-fast without constructing a REST
/// client or touching `/v1/config`.
#[derive(Debug)]
struct UnconfiguredCatalog;

fn unconfigured_catalog_error() -> iceberg::Error {
    iceberg::Error::new(
        iceberg::ErrorKind::Unexpected,
        "no Iceberg catalog is configured; configure catalog.catalog_url or a named Iceberg catalog",
    )
}

#[async_trait::async_trait]
impl iceberg::Catalog for UnconfiguredCatalog {
    async fn list_namespaces(
        &self,
        _parent: Option<&iceberg::NamespaceIdent>,
    ) -> iceberg::Result<Vec<iceberg::NamespaceIdent>> {
        Err(unconfigured_catalog_error())
    }

    async fn create_namespace(
        &self,
        _namespace: &iceberg::NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        Err(unconfigured_catalog_error())
    }

    async fn get_namespace(
        &self,
        _namespace: &iceberg::NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        Err(unconfigured_catalog_error())
    }

    async fn namespace_exists(
        &self,
        _namespace: &iceberg::NamespaceIdent,
    ) -> iceberg::Result<bool> {
        Err(unconfigured_catalog_error())
    }

    async fn update_namespace(
        &self,
        _namespace: &iceberg::NamespaceIdent,
        _properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        Err(unconfigured_catalog_error())
    }

    async fn drop_namespace(&self, _namespace: &iceberg::NamespaceIdent) -> iceberg::Result<()> {
        Err(unconfigured_catalog_error())
    }

    async fn list_tables(
        &self,
        _namespace: &iceberg::NamespaceIdent,
    ) -> iceberg::Result<Vec<iceberg::TableIdent>> {
        Err(unconfigured_catalog_error())
    }

    async fn create_table(
        &self,
        _namespace: &iceberg::NamespaceIdent,
        _creation: iceberg::TableCreation,
    ) -> iceberg::Result<iceberg::table::Table> {
        Err(unconfigured_catalog_error())
    }

    async fn load_table(
        &self,
        _table: &iceberg::TableIdent,
    ) -> iceberg::Result<iceberg::table::Table> {
        Err(unconfigured_catalog_error())
    }

    async fn drop_table(&self, _table: &iceberg::TableIdent) -> iceberg::Result<()> {
        Err(unconfigured_catalog_error())
    }

    async fn purge_table(&self, _table: &iceberg::TableIdent) -> iceberg::Result<()> {
        Err(unconfigured_catalog_error())
    }

    async fn table_exists(&self, _table: &iceberg::TableIdent) -> iceberg::Result<bool> {
        Err(unconfigured_catalog_error())
    }

    async fn rename_table(
        &self,
        _src: &iceberg::TableIdent,
        _dest: &iceberg::TableIdent,
    ) -> iceberg::Result<()> {
        Err(unconfigured_catalog_error())
    }

    async fn register_table(
        &self,
        _table: &iceberg::TableIdent,
        _metadata_location: String,
    ) -> iceberg::Result<iceberg::table::Table> {
        Err(unconfigured_catalog_error())
    }

    async fn update_table(
        &self,
        _commit: iceberg::TableCommit,
    ) -> iceberg::Result<iceberg::table::Table> {
        Err(unconfigured_catalog_error())
    }
}

impl std::fmt::Debug for SessionCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionCatalog")
            .field("catalog_url", &self.catalog_url)
            .field("warehouse", &self.warehouse)
            .field("token_fingerprint", &self.token_fingerprint)
            .field("circuit_breaker", &self.circuit_breaker.state_label())
            .field("table_cache_entries", &self.table_cache.entry_count())
            .finish()
    }
}

/// CAT-02: emit the shared-identity warning at most once per backend variant
/// per process. Non-REST catalog backends do not forward the user's bearer to
/// the catalog or to cloud storage, so per-user identity is not enforced below
/// the in-engine policy layer. `for_session_other_backend_with` runs once per
/// session-catalog build; a plain `warn!` there would log on every login, so we
/// dedup by backend kind.
fn warn_shared_backend_identity_once(backend: &sqe_core::config::CatalogBackend) {
    use sqe_core::config::CatalogBackend;
    use std::sync::Once;

    let (once, kind): (&'static Once, &'static str) = match backend {
        CatalogBackend::Rest => return, // REST forwards the user bearer; no warning.
        CatalogBackend::Glue { .. } => {
            static W: Once = Once::new();
            (&W, "glue")
        }
        CatalogBackend::Hms { .. } => {
            static W: Once = Once::new();
            (&W, "hms")
        }
        CatalogBackend::Jdbc { .. } => {
            static W: Once = Once::new();
            (&W, "jdbc")
        }
        CatalogBackend::S3tables { .. } => {
            static W: Once = Once::new();
            (&W, "s3tables")
        }
    };

    once.call_once(|| {
        warn!(
            backend = kind,
            "Catalog backend `{kind}` uses the coordinator's shared service \
             identity (IAM role / AWS_PROFILE / HMS connection), NOT the \
             authenticated user. Per-user identity is enforced only by SQE's \
             in-engine policy layer; catalog and cloud-storage access are shared \
             across all users. Use the REST/Polaris backend for per-user bearer \
             passthrough to catalog + S3."
        );
    });
}

/// Detect a Forbidden answer across both error shapes iceberg-rust's REST
/// client produces:
///
/// 1. The typed catalog `ErrorResponse`/`ErrorModel` path, rendered as
///    `Error::new(DataInvalid, message).with_context("code", "403")` (the
///    message usually also says Forbidden / NotAuthorized).
/// 2. The raw wrapped HTTP status path,
///    `Error::new(Unexpected, "Received response with unexpected status
///    code").with_context("status", "403 Forbidden")`.
///
/// Both shapes only surface the status through the rendered context, and
/// `iceberg::Error`'s kind cannot distinguish 403 from 500, so matching on
/// the Debug rendering is the only detection that covers both. Timeouts,
/// 5xx, and auth-refresh failures contain neither marker and therefore
/// read as NOT forbidden — visibility probes must fail the listing on
/// those rather than leak the namespace name (#401).
pub(crate) fn iceberg_error_is_forbidden(e: &iceberg::Error) -> bool {
    e.http_status() == Some(403)
}

fn table_metadata_cache_key(
    token_fingerprint: &str,
    warehouse: &str,
    table_ident: &TableIdent,
) -> String {
    format!(
        "{token_fingerprint}|{warehouse}|{}.{}",
        table_ident.namespace(),
        table_ident.name()
    )
}

/// The `{namespace_display}.{table_name}` tail every token's cache key for this
/// table shares. This is both the eviction scope of
/// [`TableMetadataCache::invalidate_table_all_tokens`] and the scope a fenced
/// insert snapshots, so the two must be built the same way — hence one helper
/// rather than two `format!`s that could drift.
fn table_metadata_cache_suffix(table_ident: &TableIdent) -> String {
    format!("{}.{}", table_ident.namespace(), table_ident.name())
}

/// Wrap an Iceberg catalog failure, classifying a Forbidden (403) answer as
/// [`sqe_core::SqeErrorCode::AccessDenied`] even when the status surfaces only
/// in the error's Debug rendering (the Display string the message-based
/// classifier sees can omit it). This is used for both listings and table loads:
/// callers must distinguish an absent table from one Polaris refused.
fn classify_iceberg_catalog_error(context: &str, e: iceberg::Error) -> SqeError {
    if let Some(status) = e.http_status() {
        let body = format!("{context}: {e}");
        return SqeError::CatalogHttp {
            status,
            op: sqe_core::CatalogOp::Other,
            body,
        };
    }
    match e.kind() {
        iceberg::ErrorKind::TableNotFound => SqeError::sourced(
            sqe_core::SqeErrorCode::TableNotFound,
            format!("{context}: {e}"),
            e,
        ),
        iceberg::ErrorKind::NamespaceNotFound => SqeError::sourced(
            sqe_core::SqeErrorCode::SchemaNotFound,
            format!("{context}: {e}"),
            e,
        ),
        iceberg::ErrorKind::TableAlreadyExists | iceberg::ErrorKind::NamespaceAlreadyExists => {
            SqeError::sourced(
                sqe_core::SqeErrorCode::DuplicateTable,
                format!("{context}: {e}"),
                e,
            )
        }
        iceberg::ErrorKind::CatalogCommitConflicts => {
            SqeError::IcebergCommitConflict(format!("{context}: {e}"))
        }
        iceberg::ErrorKind::DataInvalid => SqeError::sourced(
            sqe_core::SqeErrorCode::TypeMismatch,
            format!("{context}: {e}"),
            e,
        ),
        iceberg::ErrorKind::FeatureUnsupported => SqeError::sourced(
            sqe_core::SqeErrorCode::NotSupported,
            format!("{context}: {e}"),
            e,
        ),
        iceberg::ErrorKind::PreconditionFailed | iceberg::ErrorKind::Unexpected => {
            SqeError::catalog_src(format!("{context}: {e}"), e)
        }
        _ => SqeError::catalog_src(format!("{context}: {e}"), e),
    }
}

/// True when a catalog listing error means the principal is not authorized to
/// see that catalog/namespace (a 403). Enumerators skip such namespaces
/// quietly; any other error is still surfaced/logged.
pub(crate) fn listing_error_is_forbidden(e: &SqeError) -> bool {
    e.error_code() == sqe_core::SqeErrorCode::AccessDenied
}

/// Classify a `get_namespace` visibility-probe outcome without a live catalog.
///
/// * `Ok(true)`  — probe succeeded; the name is visible
/// * `Ok(false)` — 403/Forbidden; hide the name
/// * `Err`       — timeout, 5xx, or other failure; caller must fail the listing
pub(crate) fn namespace_visible_from_probe<T>(
    result: Result<T, iceberg::Error>,
) -> sqe_core::Result<bool> {
    match result {
        Ok(_) => Ok(true),
        Err(e) if iceberg_error_is_forbidden(&e) => Ok(false),
        Err(e) => Err(classify_iceberg_catalog_error(
            "Namespace visibility probe failed",
            e,
        )),
    }
}

impl SessionCatalog {
    /// Construct the compatibility handle for a deployment with no Iceberg
    /// catalog. No network client or backend catalog is created.
    pub fn unconfigured(
        storage_config: &StorageConfig,
        table_cache: Option<TableMetadataCache>,
    ) -> Self {
        Self {
            inner: CatalogHandle::Other(Arc::new(UnconfiguredCatalog)),
            catalog_url: String::new(),
            warehouse: String::new(),
            bearer_token: String::new(),
            token_fingerprint: "unconfigured".to_string(),
            storage_config: storage_config.clone(),
            http_client: shared_http_client(),
            sigv4: None,
            extra_props: HashMap::new(),
            circuit_breaker: user_circuit_breaker("unconfigured", "unconfigured"),
            require_vended_credentials: false,
            table_cache: table_cache.unwrap_or_else(|| TableMetadataCache::new(0)),
            scope_guard: None,
            inherit_schema_tags: false,
            inherit_catalog_tags: false,
            engine: None,
            write_inner: None,
            cache_tag: "",
        }
    }

    /// Wrap a catalog the embedded CLI opened itself (a local SQLite
    /// warehouse, an attached catalog) so the `sqe-write` DML handlers can
    /// load and commit through it. There is no user token: the local user
    /// owns the catalog and the files, as for every other embedded statement.
    pub fn local(
        inner: Arc<dyn iceberg::Catalog>,
        warehouse: &str,
        storage_config: &StorageConfig,
    ) -> Self {
        Self {
            inner: CatalogHandle::Other(inner),
            catalog_url: String::new(),
            warehouse: warehouse.to_string(),
            bearer_token: String::new(),
            token_fingerprint: "local".to_string(),
            storage_config: storage_config.clone(),
            http_client: shared_http_client(),
            sigv4: None,
            extra_props: HashMap::new(),
            circuit_breaker: user_circuit_breaker("local", warehouse),
            require_vended_credentials: false,
            table_cache: TableMetadataCache::new(0),
            scope_guard: None,
            inherit_schema_tags: false,
            inherit_catalog_tags: false,
            engine: None,
            write_inner: None,
            cache_tag: "",
        }
    }

    /// Create a new per-session catalog configured with the user's bearer token.
    ///
    /// The `bearer_token` is set as the `token` property in the REST catalog config,
    /// which causes iceberg-rust to send it as a Bearer token in the Authorization header.
    ///
    /// A token fingerprint (last 8 chars) is included in the session identifier to
    /// ensure that token refreshes invalidate the iceberg-rust internal REST session cache.
    ///
    /// `http_client` and `circuit_breaker` should be shared across all sessions (created
    /// once at startup) so that TCP connections and failure state are pooled globally.
    /// Pass `None` for either to fall back to per-instance defaults (suitable for tests).
    ///
    /// `table_cache` is the shared global `TableMetadataCache` created once at coordinator
    /// startup. When `Some`, all sessions share the same cache so cache misses are amortised
    /// across users. When `None` a private cache is built locally (used in tests).
    /// Build a `SessionCatalog` from the coordinator's `SqeConfig` plus
    /// the user's bearer token. Optional shared table cache is forwarded
    /// to `Self::new`.
    ///
    /// This is the helper every `*_handler.rs` should use; it keeps the
    /// 8-arg `new()` constructor available for the rare callers (tests)
    /// that need to wire a custom HTTP client or circuit breaker. The
    /// 13 coordinator call sites that all pass the same `(config,
    /// session.access_token, table_cache, None, None)` tuple should go
    /// through this single entry point so changes to the catalog
    /// construction path don't have to touch each handler.
    ///
    /// Phase O+ step 2: dispatches on `config.catalog.backend`. The
    /// REST variant (default) goes through `Self::new` and gives back
    /// the legacy `CatalogHandle::Rest` shape so view DDL and
    /// `commit_schema_update` keep working. HMS / Glue / JDBC build
    /// the matching iceberg::Catalog through the per-backend
    /// constructor in `crates/sqe-catalog/src/backends/` and store
    /// it as `CatalogHandle::Other`. REST-only methods on
    /// SessionCatalog return an error under non-REST handles.
    pub async fn for_session(
        config: &SqeConfig,
        table_cache: Option<TableMetadataCache>,
        bearer_token: &str,
    ) -> sqe_core::Result<Self> {
        Ok(
            Self::for_session_with(&config.catalog, &config.storage, table_cache, bearer_token)
                .await?
                .with_inherit_schema_tags(config.policy.inherit_schema_tags)
                .with_inherit_catalog_tags(config.policy.inherit_catalog_tags),
        )
    }

    /// Per-catalog variant of `for_session`. Takes a single
    /// `CatalogConfig` rather than reaching into `SqeConfig.catalog`,
    /// so the multi-catalog cluster path can build one
    /// `SessionCatalog` per entry in `[catalogs.*]`. The `storage`
    /// argument is shared across all catalogs because S3 credentials
    /// today are a coordinator-wide concern (per-catalog credential
    /// scoping is a future change).
    pub async fn for_session_with(
        catalog: &sqe_core::config::CatalogConfig,
        storage: &sqe_core::config::StorageConfig,
        table_cache: Option<TableMetadataCache>,
        bearer_token: &str,
    ) -> sqe_core::Result<Self> {
        match &catalog.backend {
            sqe_core::config::CatalogBackend::Rest => {
                let mut extra_props = client_side_sigv4_props(catalog, storage);
                if catalog.credentials.is_some() {
                    // Engine identity (#934): the read client sends no
                    // delegation header; keys come from the engine.
                    extra_props.insert(
                        engine_credentials::ENGINE_READ_MODE_PROP.to_string(),
                        "true".to_string(),
                    );
                    if catalog.engine_write {
                        extra_props.insert(
                            engine_credentials::ENGINE_WRITE_ENABLED_PROP.to_string(),
                            "true".to_string(),
                        );
                    }
                } else {
                    extra_props.extend(access_delegation_props(catalog));
                }
                Self::new_with_props(
                    &catalog.catalog_url,
                    &catalog.warehouse,
                    bearer_token,
                    storage,
                    table_cache,
                    Some(shared_http_client_for(catalog)),
                    None,
                    catalog.require_vended_credentials,
                    extra_props,
                )
                .await
            }
            other => {
                Self::for_session_other_backend_with(
                    catalog,
                    storage,
                    bearer_token,
                    table_cache.unwrap_or_else(|| TableMetadataCache::new(0)),
                    other,
                )
                .await
            }
        }
    }

    /// Per-catalog variant. Same logic as `for_session_other_backend`
    /// but scoped to a single `CatalogConfig` so the multi-catalog
    /// path can iterate over `[catalogs.*]` entries.
    ///
    /// (See the free function [`client_side_sigv4_props`] for the REST
    /// arm's SigV4 switch.)
    ///
    /// `catalog`, `storage`, `bearer_token`, and `table_cache` are consumed
    /// only when one of the optional backend features (`hms`, `glue`,
    /// `sql-postgres`, `s3tables`) is enabled; the default REST-only build
    /// uses the early `unreachable!` arm for `Rest`.
    #[allow(unused_variables, unreachable_code)]
    async fn for_session_other_backend_with(
        catalog: &sqe_core::config::CatalogConfig,
        storage: &sqe_core::config::StorageConfig,
        bearer_token: &str,
        table_cache: TableMetadataCache,
        backend: &sqe_core::config::CatalogBackend,
    ) -> sqe_core::Result<Self> {
        let inner: Arc<dyn iceberg::Catalog> = Self::build_backend_catalog(backend).await?;
        Ok(Self::from_backend_catalog(
            inner,
            catalog,
            storage,
            bearer_token,
            table_cache,
            backend,
        ))
    }

    /// Wrap an already-built non-REST `iceberg::Catalog` as a session catalog.
    ///
    /// The tail of [`Self::for_session_other_backend_with`] after the backend
    /// is constructed, split out so the `CatalogHandle::Other` dispatch arms
    /// can be driven by an in-process `iceberg::Catalog` mock under plain
    /// `cargo test` (architecture review 313). The live backends stay behind
    /// [`Self::build_backend_catalog`].
    pub(crate) fn from_backend_catalog(
        inner: Arc<dyn iceberg::Catalog>,
        catalog: &sqe_core::config::CatalogConfig,
        storage: &sqe_core::config::StorageConfig,
        bearer_token: &str,
        table_cache: TableMetadataCache,
        backend: &sqe_core::config::CatalogBackend,
    ) -> Self {
        let token_fingerprint = rest_catalog_token_fingerprint(bearer_token);

        info!(
            backend = ?backend,
            token_fingerprint = %token_fingerprint,
            "Creating SessionCatalog over non-REST backend"
        );

        // CAT-02: SQE's identity model is "no service account; every query runs
        // as the authenticated user." That holds for REST/Polaris, where the
        // user's bearer is forwarded to the catalog and S3 (rest_catalog
        // `new(...)`). Non-REST backends (Glue / HMS / JDBC / S3 Tables) build a
        // catalog from `[catalog.backend]` props alone; the bearer is stored for
        // cache-keying and logging only (`bearer_token` above) and is NOT passed
        // to the backend. Catalog + cloud-storage access therefore runs under
        // the pod's single shared identity (IAM role / `AWS_PROFILE` / HMS
        // connection), not the user's. Surface that to operators loudly, once
        // per process, mirroring the ClientCredentials warning in sqe-auth.
        warn_shared_backend_identity_once(backend);

        let circuit_breaker =
            user_circuit_breaker_for(bearer_token, &token_fingerprint, &catalog.warehouse);
        Self {
            inner: CatalogHandle::Other(inner),
            catalog_url: String::new(),
            warehouse: catalog.warehouse.clone(),
            bearer_token: bearer_token.to_string(),
            token_fingerprint,
            storage_config: storage.clone(),
            http_client: shared_http_client(),
            sigv4: None,
            extra_props: HashMap::new(),
            circuit_breaker,
            require_vended_credentials: catalog.require_vended_credentials,
            table_cache,
            scope_guard: None,
            inherit_schema_tags: false,
            inherit_catalog_tags: false,
            engine: None,
            write_inner: None,
            cache_tag: "",
        }
    }

    // (helper defined as a free function below `impl`; see
    // `warn_shared_backend_identity_once`)

    /// Build a bare `iceberg::Catalog` for a non-REST backend.
    ///
    /// Shared by the coordinator's per-session catalog
    /// (`for_session_other_backend_with`) and the embedded CLI, which
    /// attaches the result through `iceberg-datafusion`'s read-only
    /// catalog provider. Each backend translates its typed config into
    /// the upstream loader's `(catalog_type, props)` shape; the loader
    /// picks the matching `CatalogBuilder` and returns the catalog.
    /// Backend support is gated by the same cargo features as the rest
    /// of `sqe-catalog`. See `vendor/iceberg-rust/README.md` and
    /// `docs/site/book/src/getting-started/catalogs.md` for the supported prop keys per backend.
    pub async fn build_backend_catalog(
        backend: &sqe_core::config::CatalogBackend,
    ) -> sqe_core::Result<Arc<dyn iceberg::Catalog>> {
        use sqe_core::config::CatalogBackend;

        let (catalog_type, name, props): (&str, &str, HashMap<String, String>) = match backend {
            CatalogBackend::Rest => {
                return Err(SqeError::Catalog(
                    "build_backend_catalog is for non-REST backends; REST is built via for_session"
                        .to_string(),
                ));
            }

            #[cfg(feature = "hms")]
            CatalogBackend::Hms { uri, warehouse } => {
                use iceberg_catalog_hms::{HMS_CATALOG_PROP_URI, HMS_CATALOG_PROP_WAREHOUSE};
                let mut p = HashMap::new();
                p.insert(HMS_CATALOG_PROP_URI.to_string(), uri.clone());
                p.insert(HMS_CATALOG_PROP_WAREHOUSE.to_string(), warehouse.clone());
                ("hms", "sqe-hms-session", p)
            }
            #[cfg(not(feature = "hms"))]
            CatalogBackend::Hms { .. } => {
                return Err(SqeError::Catalog(
                    "HMS backend requires the `hms` cargo feature on sqe-catalog".to_string(),
                ));
            }

            #[cfg(feature = "glue")]
            CatalogBackend::Glue {
                region,
                warehouse,
                endpoint,
            } => {
                use iceberg_catalog_glue::GLUE_CATALOG_PROP_WAREHOUSE;
                let mut p = HashMap::new();
                p.insert(GLUE_CATALOG_PROP_WAREHOUSE.to_string(), warehouse.clone());
                // The Glue builder reads `region` and `endpoint` via
                // the AWS SDK shared config layer; pass them through
                // as standard AWS keys so LocalStack and custom
                // endpoints work.
                p.insert("aws.region".to_string(), region.clone());
                if let Some(ep) = endpoint {
                    p.insert("aws.endpoint_url".to_string(), ep.clone());
                }
                ("glue", "sqe-glue-session", p)
            }
            #[cfg(not(feature = "glue"))]
            CatalogBackend::Glue { .. } => {
                return Err(SqeError::Catalog(
                    "Glue backend requires the `glue` cargo feature on sqe-catalog".to_string(),
                ));
            }

            // A `sqlite:` URL is served by the pure-Rust engine, with the
            // same row-scope name the sqlx path used, so a file created
            // under either engine reads the same under the other.
            #[cfg(feature = "sql-sqlite-rs")]
            CatalogBackend::Jdbc { url, warehouse } if url.trim().starts_with("sqlite:") => {
                use crate::sqlite_rs_catalog::SqliteRsCatalog;
                let db_path =
                    crate::mount::sqlite_url_to_path(url.trim()).map_err(SqeError::Catalog)?;
                let catalog = SqliteRsCatalog::open("sqe-jdbc-session", db_path, warehouse)
                    .await
                    .map_err(|e| {
                        SqeError::catalog_src(format!("SQLite catalog build failed: {e}"), e)
                    })?;
                return Ok(Arc::new(catalog));
            }
            #[cfg(feature = "sql-postgres")]
            CatalogBackend::Jdbc { url, warehouse } => {
                use iceberg_catalog_sql::{SQL_CATALOG_PROP_URI, SQL_CATALOG_PROP_WAREHOUSE};
                let mut p = HashMap::new();
                p.insert(SQL_CATALOG_PROP_URI.to_string(), url.clone());
                p.insert(SQL_CATALOG_PROP_WAREHOUSE.to_string(), warehouse.clone());
                ("sql", "sqe-jdbc-session", p)
            }
            #[cfg(not(feature = "sql-postgres"))]
            CatalogBackend::Jdbc { .. } => {
                return Err(SqeError::Catalog(
                    "JDBC backend with a non-sqlite URL requires the `sql-postgres` cargo \
                     feature on sqe-catalog (`sqlite:` URLs need `sql-sqlite-rs`)"
                        .to_string(),
                ));
            }

            #[cfg(feature = "s3tables")]
            CatalogBackend::S3tables {
                table_bucket_arn,
                endpoint_url,
            } => {
                use iceberg_catalog_s3tables::{
                    S3TABLES_CATALOG_PROP_ENDPOINT_URL, S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN,
                };
                let mut p = HashMap::new();
                p.insert(
                    S3TABLES_CATALOG_PROP_TABLE_BUCKET_ARN.to_string(),
                    table_bucket_arn.clone(),
                );
                if let Some(ep) = endpoint_url {
                    p.insert(S3TABLES_CATALOG_PROP_ENDPOINT_URL.to_string(), ep.clone());
                }
                ("s3tables", "sqe-s3tables-session", p)
            }
            #[cfg(not(feature = "s3tables"))]
            CatalogBackend::S3tables { .. } => {
                return Err(SqeError::Catalog(
                    "S3 Tables backend requires the `s3tables` cargo feature on sqe-catalog"
                        .to_string(),
                ));
            }
        };

        // In a default-features build every backend arm above is a
        // `return Err(feature not enabled)`, so rustc proves this tail
        // unreachable and warns; with any backend feature enabled the arms
        // return `(catalog_type, name, props)` and this is the live path.
        // The allow silences the feature-combination-dependent warning only.
        #[allow(unreachable_code)]
        {
            iceberg_catalog_loader::load(catalog_type)
                .map_err(|e| {
                    SqeError::catalog_src(
                        format!("Catalog loader rejected type `{catalog_type}`: {e}"),
                        e,
                    )
                })?
                .with_storage_factory(crate::storage_factory())
                .load(name.to_string(), props)
                .await
                .map_err(|e| {
                    SqeError::catalog_src(format!("Catalog `{catalog_type}` build failed: {e}"), e)
                })
        }
    }

    /// Build a `SessionCatalog` over an arbitrary `iceberg::Catalog`.
    ///
    /// Test hook, in the same spirit as `TableMetadataCache::insert_aged`: it
    /// lets the cache-invalidation and cache-fencing paths be driven with a
    /// backend that can block or succeed on demand, without a live Polaris and
    /// without a mock server per DDL verb. `catalog_url` points at a closed
    /// port so any background HTTP the paths under test fire is refused
    /// immediately rather than reaching a real host.
    #[cfg(test)]
    pub(crate) fn for_test_with_backend(
        backend: Arc<dyn iceberg::Catalog>,
        table_cache: TableMetadataCache,
        token_fingerprint: &str,
    ) -> Self {
        Self {
            inner: CatalogHandle::Other(backend),
            catalog_url: "http://127.0.0.1:1".to_string(),
            warehouse: "test-warehouse".to_string(),
            bearer_token: "test-token".to_string(),
            token_fingerprint: token_fingerprint.to_string(),
            storage_config: StorageConfig::default(),
            http_client: shared_http_client(),
            sigv4: None,
            extra_props: HashMap::new(),
            circuit_breaker: user_circuit_breaker(token_fingerprint, "http://127.0.0.1:1"),
            require_vended_credentials: false,
            table_cache,
            scope_guard: None,
            inherit_schema_tags: false,
            inherit_catalog_tags: false,
            engine: None,
            write_inner: None,
            cache_tag: "",
        }
    }

    /// Build a `SessionCatalog` for a SIBLING warehouse on the same Polaris
    /// endpoint, reusing this session's bearer token, storage config, shared
    /// HTTP client, circuit breaker, and table cache.
    ///
    /// Used by the view planner: a view body may reference tables in a
    /// different catalog than the one the view lives in (e.g. a workspace
    /// ontology view in `ws_team_a.ontology` selecting from
    /// `team_a_data.public.events`). Authorization is unchanged — the same
    /// user token is presented, so Polaris/OPA still decide access.
    pub async fn for_sibling_warehouse(&self, warehouse: &str) -> sqe_core::Result<Self> {
        // A scoped session reaches only its catalogs, through a view body
        // as much as directly (#908).
        let scope = self.scope_guard.as_ref().map(|g| g.scope.clone());
        if let Some(scope) = &scope {
            if scope.access(warehouse).is_none() {
                return Err(sqe_core::catalog_scope::catalog_not_found(warehouse));
            }
        }
        if self.engine_mode().is_some() {
            // The select and update gates are bound to this catalog's policy keys; it
            // cannot judge a table in another warehouse.
            return Err(SqeError::Execution(format!(
                "cannot reach warehouse {warehouse} from a catalog that reads with the engine \
                 credential identity"
            )));
        }
        let sibling = Self::new_with_props(
            &self.catalog_url,
            warehouse,
            &self.bearer_token,
            &self.storage_config,
            Some(self.table_cache.clone()),
            Some(self.http_client.clone()),
            Some(self.circuit_breaker.clone()),
            self.require_vended_credentials,
            self.extra_props.clone(),
        )
        .await?;
        Ok(sibling
            .with_catalog_scope(scope, warehouse)
            .with_inherit_schema_tags(self.inherit_schema_tags)
            .with_inherit_catalog_tags(self.inherit_catalog_tags))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        catalog_url: &str,
        warehouse: &str,
        bearer_token: &str,
        storage_config: &StorageConfig,
        table_cache: Option<TableMetadataCache>,
        http_client: Option<reqwest::Client>,
        circuit_breaker: Option<Arc<CircuitBreaker>>,
        require_vended_credentials: bool,
    ) -> sqe_core::Result<Self> {
        Self::new_with_props(
            catalog_url,
            warehouse,
            bearer_token,
            storage_config,
            table_cache,
            http_client,
            circuit_breaker,
            require_vended_credentials,
            HashMap::new(),
        )
        .await
    }

    /// [`Self::new`] plus caller-supplied REST catalog properties, merged
    /// last so they win over the derived ones. Used for the client-side
    /// SigV4 switch (see [`client_side_sigv4_props`]).
    #[allow(clippy::too_many_arguments)]
    pub async fn new_with_props(
        catalog_url: &str,
        warehouse: &str,
        bearer_token: &str,
        storage_config: &StorageConfig,
        table_cache: Option<TableMetadataCache>,
        http_client: Option<reqwest::Client>,
        circuit_breaker: Option<Arc<CircuitBreaker>>,
        require_vended_credentials: bool,
        extra_props: HashMap<String, String>,
    ) -> sqe_core::Result<Self> {
        let token_fingerprint = match oauth2_identity(bearer_token, &extra_props) {
            Some(identity) => rest_catalog_token_fingerprint(&identity),
            None => rest_catalog_token_fingerprint(bearer_token),
        };

        info!(
            catalog_url = catalog_url,
            warehouse = warehouse,
            token_fingerprint = %token_fingerprint,
            "Creating per-session REST catalog"
        );

        let mut props = HashMap::new();
        // Set the bearer token; iceberg-rust's RestCatalog reads the "token" prop
        // and uses it in the Authorization: Bearer header.
        //
        // Per `crates/sqe-auth/src/per_catalog.rs`, an empty bearer is the
        // documented signal for "no Authorization header" (Anonymous / Aws
        // catalogs, sessions before OIDC has issued a token). Inserting
        // "token" -> "" makes iceberg-rust treat the catalog as authenticated
        // with an empty bearer, which the recent defensive guard in
        // `HttpClient::authenticate` correctly rejects, but only at request
        // time. We refuse it here at construction time so the misconfiguration
        // surfaces with a clearer call stack and never reaches the wire.
        if !bearer_token.is_empty() {
            props.insert("token".to_string(), bearer_token.to_string());
        }

        // Set the REST catalog URI and warehouse
        props.insert("uri".to_string(), catalog_url.to_string());
        props.insert("warehouse".to_string(), warehouse.to_string());

        // Endpoint / region / path-style are location, not identity.
        // Access keys are the engine-wide fallback. When vended-only,
        // also disable opendal config/IMDS load so FileIO cannot fall
        // back to AWS_ACCESS_KEY_ID, ~/.aws/config, IRSA, or IMDSv2.
        insert_s3_location_props(&mut props, storage_config);
        let engine_mode = extra_props.contains_key(engine_credentials::ENGINE_READ_MODE_PROP);
        props.extend(
            extra_props
                .iter()
                .filter(|(k, _)| !engine_credentials::is_internal_engine_prop(k))
                .map(|(k, v)| (k.clone(), v.clone())),
        );
        if engine_mode && !require_vended_credentials {
            return Err(SqeError::Config(
                "the engine credential identity needs require_vended_credentials = true"
                    .to_string(),
            ));
        }
        if require_vended_credentials {
            // Vended-only: ask for credentials, and leave nothing static
            // for FileIO to fall back to. In engine mode the read client
            // asks for none: its keys come from the engine, and a second
            // client below keeps the delegation header for writes.
            if !engine_mode {
                props.insert(
                    ACCESS_DELEGATION_HEADER_PROP.to_string(),
                    "vended-credentials".to_string(),
                );
            }
            insert_s3_vended_isolation_props(&mut props);
        } else {
            // Static keys stay the fallback. With `access_delegation` on,
            // the vendored client lets any vended set replace them per
            // table (`SQE PATCH (vended-credentials)`).
            insert_s3_credential_props(&mut props, storage_config);
        }
        let delegated = props.contains_key(ACCESS_DELEGATION_HEADER_PROP);
        // SQE's raw HEAD/GET/POST calls bypass the vendored client's
        // authenticator, so they need their own signer for a SigV4 catalog.
        let sigv4 = raw_sigv4_signer(&props);

        // RisingWave fork uses CatalogBuilder::load(name, props) pattern.
        // Storage factory (OpenDAL S3) is configured automatically from the s3.*
        // properties in the props HashMap — no explicit with_storage_factory() needed.
        //
        // Include the warehouse in the cache key. The cache stores one
        // `RestCatalog` per key, and a `RestCatalog`'s `context()` (which calls
        // `/v1/config?warehouse=...`) is memoized in a `OnceCell` on first use.
        // Without the warehouse in the key, a second warehouse at the same
        // `catalog_url`+token would reuse the first warehouse's cached context
        // and silently resolve to the wrong warehouse. Issue: lazy Polaris
        // catalog discovery + static multi-warehouse-same-URL configs.
        // Include the FileIO identity mode. A catalog built with static
        // keys must not be reused when a later session asks for vended-only
        // FileIO (same URL, warehouse, and bearer).
        // Likewise the delegation header: a catalog built without it never
        // receives vended keys, so it must not serve a delegated session.
        // The fingerprint stays the LAST segment: per-token eviction
        // (`rest_catalog_keys_for_token`) matches on the `-{fp}` suffix, and
        // the earlier `{fp}-vended{n}` order never matched it.
        let catalog_key = format!(
            "{}-{}-vended{}-deleg{}-{}",
            catalog_url,
            warehouse,
            require_vended_credentials as u8,
            delegated as u8,
            token_fingerprint
        );
        // iceberg-rust's own calls (list_namespaces, load_table, update_table)
        // get a client with the same deadlines as SQE's raw HEAD/GET path.
        // Left to its default, the vendored client has no timeout at all
        // (review 300). It is a separate reqwest 0.12 object only because the
        // vendored crate has not moved to 0.13 yet.
        let http_client = http_client.unwrap_or_else(shared_http_client);
        // Engine mode (#934): a second, delegated client serves writes. Its
        // key differs from the read client's in `deleg`, so the two never
        // share a cached `RestCatalog`.
        // With `engine_write` the person's own client (no delegation header)
        // serves writes too, so there is no second client.
        let engine_write = extra_props.contains_key(engine_credentials::ENGINE_WRITE_ENABLED_PROP);
        let write_inner = if engine_mode && !engine_write {
            let write_key = format!("{catalog_url}-{warehouse}-vended1-deleg1-{token_fingerprint}");
            let write_props = engine_credentials::delegated_write_props(&props);
            Some(CatalogHandle::Rest(
                engine_credentials::cached_rest_catalog(write_key, &token_fingerprint, write_props)
                    .await?,
            ))
        } else {
            None
        };
        let inner =
            engine_credentials::cached_rest_catalog(catalog_key, &token_fingerprint, props).await?;

        let circuit_breaker = circuit_breaker.unwrap_or_else(|| {
            user_circuit_breaker_for(bearer_token, &token_fingerprint, catalog_url)
        });

        // Use the shared global cache when provided; fall back to a private
        // per-session cache (disabled — max_capacity 0) so that call sites that
        // pass `None` (tests, one-shot DDL helpers) don't pollute a global state.
        let table_cache = table_cache.unwrap_or_else(|| TableMetadataCache::new(0));

        Ok(Self {
            inner: CatalogHandle::Rest(inner),
            catalog_url: catalog_url.to_string(),
            warehouse: warehouse.to_string(),
            bearer_token: bearer_token.to_string(),
            token_fingerprint,
            storage_config: storage_config.clone(),
            http_client,
            sigv4,
            extra_props,
            circuit_breaker,
            require_vended_credentials,
            table_cache,
            scope_guard: None,
            inherit_schema_tags: false,
            inherit_catalog_tags: false,
            engine: None,
            write_inner,
            cache_tag: "",
        })
    }

    /// Bind this catalog to the session's signed catalog scope under its SQL
    /// name `catalog` (#908). `None` leaves it unrestricted.
    pub fn with_catalog_scope(
        mut self,
        scope: Option<Arc<sqe_core::catalog_scope::CatalogScope>>,
        catalog: &str,
    ) -> Self {
        self.scope_guard = scope.map(|scope| ScopeGuard {
            scope,
            catalog: catalog.to_string(),
        });
        self
    }

    /// Read the schema tags of every table this catalog loads for a scan
    /// (`policy.inherit_schema_tags`, #924).
    pub fn with_inherit_schema_tags(mut self, on: bool) -> Self {
        self.inherit_schema_tags = on;
        self
    }

    /// The schema tag state a scan provider for a table in `namespace` is
    /// built with: [`SchemaTagState::NotInherited`] without a catalog call
    /// when the flag is off, else one `get_namespace` with this session's
    /// token (no cache); any error, a 403 included, is `Unknown`.
    pub async fn schema_tag_state(
        &self,
        namespace: &NamespaceIdent,
    ) -> crate::schema_tags::SchemaTagState {
        use crate::schema_tags::SchemaTagState;
        if !self.inherit_schema_tags {
            return SchemaTagState::NotInherited;
        }
        match self.get_namespace(namespace).await {
            Ok(ns) => SchemaTagState::from_namespace_properties(ns.properties()),
            Err(e) => {
                debug!(error = %e, namespace = ?namespace, "cannot read the schema's tags, schema tag state UNKNOWN (fail closed)");
                SchemaTagState::Unknown
            }
        }
    }

    /// Read the catalog's tags for every table this catalog loads for a scan
    /// (`policy.inherit_catalog_tags`, #924).
    pub fn with_inherit_catalog_tags(mut self, on: bool) -> Self {
        self.inherit_catalog_tags = on;
        self
    }

    /// The catalog tag state a scan provider for a table of this catalog is
    /// built with: [`CatalogTagState::NotInherited`] without a catalog call
    /// when the flag is off, else one management-API read of the catalog
    /// entity with this session's token (no cache). A 403, any error or a
    /// malformed value is `Unknown`; a catalog that is not Polaris REST has no
    /// catalog tags (`Known` and empty).
    pub async fn catalog_tag_state(&self) -> crate::catalog_tags::CatalogTagState {
        use crate::catalog_tags::CatalogTagState;
        if !self.inherit_catalog_tags {
            return CatalogTagState::NotInherited;
        }
        CatalogTagState::from_properties_result(self.catalog_properties().await)
    }

    /// Bind this catalog to `session`'s catalog scope under the SQL name
    /// `catalog`, refusing it as "not found" when the scope hides it. A
    /// no-op for an unscoped session; an error when the session's scope
    /// check fails (#908).
    pub fn scoped_to(self, session: &sqe_core::Session, catalog: &str) -> sqe_core::Result<Self> {
        session.check_catalog_read(catalog)?;
        Ok(self.with_catalog_scope(session.catalog_scope_arc(), catalog))
    }

    /// Refuse a mutation unless the session's scope (if any) marks this
    /// catalog `read_write`.
    pub fn ensure_writable(&self) -> sqe_core::Result<()> {
        let Some(guard) = &self.scope_guard else {
            return Ok(());
        };
        match guard.scope.access(&guard.catalog) {
            Some(sqe_core::catalog_scope::CatalogAccess::ReadWrite) => Ok(()),
            Some(sqe_core::catalog_scope::CatalogAccess::ReadOnly) => {
                Err(sqe_core::catalog_scope::catalog_read_only(&guard.catalog))
            }
            None => Err(sqe_core::catalog_scope::catalog_not_found(&guard.catalog)),
        }
    }

    /// Returns the token fingerprint for this session (last 8 chars of the bearer token).
    pub fn token_fingerprint(&self) -> &str {
        &self.token_fingerprint
    }

    /// Returns the storage config used for fallback S3 credentials.
    pub fn storage_config(&self) -> &StorageConfig {
        &self.storage_config
    }

    /// Returns the REST catalog URL.
    pub fn catalog_url(&self) -> &str {
        &self.catalog_url
    }

    /// Returns the warehouse name.
    pub fn warehouse(&self) -> &str {
        &self.warehouse
    }

    /// Record a catalog-call outcome on the circuit breaker.
    ///
    /// A 401/403 is not a catalog fault: counting it as failure would open
    /// the breaker and turn later authorized calls into CircuitBreakerOpen
    /// errors. But it is still a completed RPC, so a Half-Open probe must
    /// resolve. Treating auth as success closes the probe without tripping
    /// the breaker. Only 5xx / network / timeout trip it. (#5, #427)
    fn record_breaker_outcome<T>(&self, result: &sqe_core::Result<T>) {
        record_catalog_breaker_outcome(&self.circuit_breaker, result);
    }

    /// List all namespaces in the catalog.
    #[instrument(name = "sqe.catalog", skip(self), fields(op = "list_namespaces", warehouse = %self.warehouse))]
    pub async fn list_namespaces(&self) -> sqe_core::Result<Vec<NamespaceIdent>> {
        debug!(token_fingerprint = %self.token_fingerprint, "Listing namespaces");
        self.circuit_breaker
            .check()
            .map_err(sqe_core::SqeError::Catalog)?;
        let started = Instant::now();
        let result = dispatch_catalog!(self.inner, list_namespaces(None))
            .map_err(|e| classify_iceberg_catalog_error("Failed to list namespaces", e));
        self.record_breaker_outcome(&result);
        self.record_catalog_call("list_namespaces", started, result.is_ok());
        result
    }

    /// Get a namespace by its identifier.
    ///
    /// Returns the `Namespace` object which includes namespace properties.
    pub async fn get_namespace(
        &self,
        namespace: &NamespaceIdent,
    ) -> sqe_core::Result<iceberg::Namespace> {
        debug!(
            token_fingerprint = %self.token_fingerprint,
            namespace = ?namespace,
            "Getting namespace"
        );
        dispatch_catalog!(self.inner, get_namespace(namespace))
            .map_err(|e| classify_iceberg_catalog_error("Failed to get namespace", e))
    }

    /// Set the given namespace properties, leaving every other key alone.
    /// Refused for a catalog the session's scope marks read-only (#908).
    pub async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> sqe_core::Result<()> {
        self.ensure_writable()?;
        dispatch_catalog!(self.inner, update_namespace(namespace, properties))
            .map_err(|e| classify_iceberg_catalog_error("Failed to update namespace", e))
    }

    /// True when the backend is the REST/Polaris variant — the only backend
    /// that forwards the caller's bearer per request and can therefore
    /// answer per-caller visibility probes. Single-identity backends
    /// (Glue/HMS/JDBC/Hadoop) have no caller to scope a namespace list to.
    pub fn is_rest_backend(&self) -> bool {
        matches!(self.inner, CatalogHandle::Rest(_))
    }

    /// The vendored client when it exchanges an OAuth2 credential for its
    /// own tokens: no session bearer, no SigV4, a `credential` property.
    fn oauth2_client(&self) -> Option<&RestCatalog> {
        match &self.inner {
            CatalogHandle::Rest(rest)
                if self.sigv4.is_none()
                    && oauth2_identity(&self.bearer_token, &self.extra_props).is_some() =>
            {
                Some(rest)
            }
            _ => None,
        }
    }

    /// The bearer SQE's raw HEAD/GET/POST calls carry: the session token,
    /// or for an OAuth2 catalog the token its client exchanged (cached in
    /// the client; exchanged on first use).
    async fn raw_bearer(&self) -> sqe_core::Result<String> {
        let Some(rest) = self.oauth2_client() else {
            return Ok(self.bearer_token.clone());
        };
        rest.bearer_token()
            .await
            .map(Option::unwrap_or_default)
            .map_err(|e| classify_iceberg_catalog_error("OAuth2 token exchange failed", e))
    }

    /// Send a raw catalog request with [`Self::raw_bearer`]. An OAuth2
    /// token the server rejects with 401 (expired) is dropped from the
    /// client and the request is sent once more with a fresh one, as the
    /// vendored client does for its own calls. The outer error is a request
    /// that could not be built or authenticated; the inner one a transport
    /// failure, left to the caller to classify.
    async fn execute_raw(
        &self,
        req: reqwest::RequestBuilder,
    ) -> sqe_core::Result<Result<reqwest::Response, reqwest::Error>> {
        // Only an OAuth2 catalog can retry; the bearer and SigV4 paths stay
        // one send with no copy.
        let retry = self.oauth2_client().and_then(|_| req.try_clone());
        let token = self.raw_bearer().await?;
        let sent = authenticate_raw_request(req, self.sigv4.as_deref(), &token).await?;
        let resp = match self.http_client.execute(sent).await {
            Ok(resp) => resp,
            Err(e) => return Ok(Err(e)),
        };
        if resp.status() != reqwest::StatusCode::UNAUTHORIZED || token.is_empty() {
            return Ok(Ok(resp));
        }
        let (Some(rest), Some(retry)) = (self.oauth2_client(), retry) else {
            return Ok(Ok(resp));
        };
        if !rest.bearer_token_rejected(&token).await.unwrap_or(false) {
            return Ok(Ok(resp));
        }
        let token = self.raw_bearer().await?;
        let sent = authenticate_raw_request(retry, None, &token).await?;
        Ok(self.http_client.execute(sent).await)
    }

    /// Probe whether this session's caller may see `namespace` at all.
    ///
    /// Issues `get_namespace` (Polaris `LOAD_NAMESPACE_METADATA`) on the
    /// session bearer.
    ///
    /// * `Ok(true)`  — probe succeeded; the name is visible
    /// * `Ok(false)` — Forbidden/403: Polaris+OPA denied this caller, so
    ///   the NAME must be hidden from metadata listings
    /// * `Err`       — timeout, 5xx, expired token, or other failure.
    ///   Callers (`list_visible_namespace_names` /
    ///   `filter_visible_namespaces`) must fail the listing as catalog
    ///   unavailable rather than leak the name. (#401)
    pub async fn namespace_visible(&self, namespace: &NamespaceIdent) -> sqe_core::Result<bool> {
        let decision =
            namespace_visible_from_probe(dispatch_catalog!(self.inner, get_namespace(namespace)));
        match &decision {
            Ok(false) => debug!(
                namespace = ?namespace,
                "Namespace hidden from listings: visibility probe was denied (403)"
            ),
            Err(e) => debug!(
                namespace = ?namespace,
                error = %e,
                "Namespace visibility probe failed; failing the listing"
            ),
            Ok(true) => {}
        }
        decision
    }

    /// List all tables in the given namespace.
    #[instrument(name = "sqe.catalog", skip(self), fields(op = "list_tables", namespace = ?namespace, warehouse = %self.warehouse))]
    pub async fn list_tables(
        &self,
        namespace: &NamespaceIdent,
    ) -> sqe_core::Result<Vec<TableIdent>> {
        debug!(
            token_fingerprint = %self.token_fingerprint,
            namespace = ?namespace,
            "Listing tables"
        );
        self.circuit_breaker
            .check()
            .map_err(sqe_core::SqeError::Catalog)?;
        let started = Instant::now();
        let result = dispatch_catalog!(self.inner, list_tables(namespace))
            .map_err(|e| classify_iceberg_catalog_error("Failed to list tables", e));
        self.record_breaker_outcome(&result);
        self.record_catalog_call("list_tables", started, result.is_ok());
        result
    }

    /// Cache key for the table metadata cache.
    ///
    /// Scoped to the session's token fingerprint so vended S3 credentials baked
    /// into the cached `Table` (per-user STS creds returned by Polaris) never
    /// leak across users. Issue #49.
    fn table_cache_key(&self, table_ident: &TableIdent) -> String {
        self.table_cache_key_tagged(self.cache_tag, table_ident)
    }

    /// [`Self::table_cache_key`] for an explicit purpose tag (`""` read,
    /// `#write` write). The tag sits in the warehouse segment, so eviction
    /// by `{fp}|` prefix or `|{ns}.{name}` suffix still reaches both.
    fn table_cache_key_tagged(&self, tag: &str, table_ident: &TableIdent) -> String {
        table_metadata_cache_key(
            &self.token_fingerprint,
            &format!("{}{tag}", self.warehouse),
            table_ident,
        )
    }

    /// Load a table by its identifier.
    ///
    /// The returned `Table` includes metadata and a FileIO configured with
    /// vended credentials (if Polaris provides them) or static S3 config.
    ///
    /// Results are cached in the shared global `TableMetadataCache` (passed at construction
    /// time). When a cached entry's soft TTL expires, the cache sends a conditional
    /// `If-None-Match` request using the stored ETag. If Polaris returns 304, the
    /// cached metadata is reused without re-downloading.
    ///
    /// Use [`invalidate_table`] to evict an entry after DDL/DML.
    ///
    /// Returns a boxed future on purpose (compile time, see
    /// docs/internal/plans/2026-09-07-compile-time-async-hubs.md): this is
    /// the catalog's busiest async hub, awaited from a dozen `async_trait`
    /// methods (`SchemaProvider::table`, `information_schema`, the metadata
    /// TVFs), and each of those re-proved the concrete future `Send` under
    /// its own parameter environment. Boxing here proves it once.
    pub fn load_table<'a>(
        &'a self,
        table_ident: &'a TableIdent,
    ) -> futures::future::BoxFuture<'a, sqe_core::Result<Table>> {
        Box::pin(async move {
            let table = self.load_table_inner(table_ident).await?;
            self.pin_to_txn_branch(table_ident, table).await
        })
    }

    /// Inside a transaction that wrote this table, read it at the
    /// transaction's branch (#821). Only the returned value is pinned: the
    /// shared metadata cache keeps the real table, which other sessions of
    /// the same principal read.
    async fn pin_to_txn_branch(
        &self,
        table_ident: &TableIdent,
        table: Table,
    ) -> sqe_core::Result<Table> {
        use crate::txn::{pin, Pin};
        match pin(table) {
            Pin::Unpinned(table) | Pin::Pinned(table) => return Ok(table),
            Pin::Stale { .. } => {}
        }
        // A cached copy from before the branch existed. Never read `main`
        // in its place: that would drop the transaction's own writes.
        match pin(self.load_table_uncached(table_ident).await?) {
            Pin::Unpinned(table) | Pin::Pinned(table) => Ok(table),
            Pin::Stale { branch } => Err(sqe_core::SqeError::with_code(
                sqe_core::SqeErrorCode::TransactionConflict,
                format!(
                    "transaction branch {branch} of {table_ident} is gone; \
                     the transaction was rolled back"
                ),
            )),
        }
    }

    /// Report a table loaded for planning to the shared cache's observer
    /// (#903). `catalog` is the planner's name for this catalog;
    /// `schema_tags` is what [`Self::schema_tag_state`] read for the load.
    pub fn notify_table_loaded(
        &self,
        catalog: &str,
        ident: &TableIdent,
        table: &Table,
        schema_tags: &crate::schema_tags::SchemaTagState,
    ) {
        let observer = &self.table_cache.load_observer;
        observer.notify(catalog, ident, table, schema_tags);
    }

    /// A [`crate::vended_credentials::TableReloader`] for `table_ident` that
    /// reloads through this session (same bearer, same catalog) with
    /// [`Self::load_table_uncached`].
    pub fn table_reloader(
        self: &Arc<Self>,
        table_ident: TableIdent,
    ) -> crate::vended_credentials::TableReloader {
        let catalog = Arc::clone(self);
        crate::vended_credentials::TableReloader::new(move || {
            let catalog = Arc::clone(&catalog);
            let table_ident = table_ident.clone();
            Box::pin(async move {
                let table = catalog.load_table_uncached(&table_ident).await?;
                catalog.pin_to_txn_branch(&table_ident, table).await
            })
        })
    }

    /// Load `table_ident` from the catalog as this session's principal,
    /// bypassing the metadata cache in both directions (nothing read from
    /// it, nothing written to it).
    ///
    /// For the credential-refresh path: a distributed scan whose vended keys
    /// near expiry needs a fresh `loadTable` answer (new keys) for the same
    /// user, not whatever the cache holds. The catalog authorizes the call
    /// again, so a revoked user gets an error, not keys.
    pub fn load_table_uncached<'a>(
        &'a self,
        table_ident: &'a TableIdent,
    ) -> futures::future::BoxFuture<'a, sqe_core::Result<Table>> {
        Box::pin(async move {
            self.circuit_breaker
                .check()
                .map_err(sqe_core::SqeError::Catalog)?;
            let started = Instant::now();
            let result = dispatch_catalog!(self.inner, load_table(table_ident))
                .map_err(|e| classify_iceberg_catalog_error("Failed to reload table", e));
            // Engine mode (#934): the reload fetches fresh engine keys, after
            // the gate; a revoked person gets a keyless table.
            let result = match result {
                Ok(table) => self.engine_load_table(table_ident, table).await,
                err => err,
            };
            match &result {
                Ok(_) => self.circuit_breaker.record_success(),
                Err(e) => {
                    record_breaker_class(&self.circuit_breaker, BreakerFailureClass::of_error(e))
                }
            }
            self.record_catalog_call("load_table", started, result.is_ok());
            result
        })
    }

    #[instrument(name = "sqe.catalog", skip(self), fields(op = "load_table", table = %table_ident, warehouse = %self.warehouse))]
    async fn load_table_inner(&self, table_ident: &TableIdent) -> sqe_core::Result<Table> {
        let cache_key = self.table_cache_key(table_ident);
        // Snapshot the invalidation generations BEFORE any fetch below. Every
        // insert on this path is fenced with it, so a commit by another session
        // that lands while we are awaiting Polaris discards what we read
        // instead of being overwritten by it (architecture review 304).
        let generation = self
            .table_cache
            .generation(&cache_key, &table_metadata_cache_suffix(table_ident));

        // CAT-04: when the ETag revalidation GET below fetches a changed
        // metadata document (non-304), its response carries a fresh `ETag`
        // header. Capture it here so the post-reload path can store it directly
        // instead of firing a second fire-and-forget HEAD request to Polaris.
        let mut etag_from_revalidation: Option<String> = None;

        // #903: the first load of a table in each statement asks the catalog
        // whether it changed (the conditional GET below), so a tag another
        // engine committed masks the next query rather than one after the
        // soft TTL. Later loads in the statement serve the cache.
        let check_now = self.table_cache.statement_revalidation
            && matches!(self.inner, CatalogHandle::Rest(_))
            && crate::file_tvf_prepare::first_check_in_statement(&cache_key);

        // Fast path: return cached table that is still within the soft TTL.
        let fresh = self
            .table_cache
            .get_fresh(&cache_key)
            .await
            .filter(|_| !check_now);
        // Engine mode (#934): a cached table carries engine keys, so the
        // gate decides again on every hit. A person denied since the entry
        // was cached takes the full load below, which returns a keyless table.
        let fresh = match fresh {
            Some(t) if !self.engine_cached_still_readable(table_ident, &t).await? => None,
            other => other,
        };
        if let Some(cached) = fresh {
            // A metadata cache hit must not be an authorization cache hit.
            // Polaris/Ranger grants can change out-of-band while the user's
            // bearer token and this cache key stay unchanged. Re-check the
            // cheap HEAD form of loadTable before handing back metadata whose
            // FileIO may still carry previously vended credentials.
            //
            // Within `authorization_recheck_secs` of the last successful check
            // for this (token, table) the HEAD is skipped: a burst of lookups
            // inside one query or one dbt step pays one round trip, and a
            // revoke is observed once the window lapses (review 307).
            if !self.table_cache.authorization_fresh(&cache_key).await {
                self.authorize_table_access(table_ident).await?;
            }
            debug!(
                token_fingerprint = %self.token_fingerprint,
                table = ?table_ident,
                "Table cache hit (fresh)"
            );
            return Ok(cached);
        }

        // Check for a stale entry with an ETag for conditional revalidation.
        if let Some((stale_table, Some(etag))) = self.table_cache.get_stale(&cache_key).await {
            debug!(
                token_fingerprint = %self.token_fingerprint,
                table = ?table_ident,
                etag = %etag,
                "Table cache stale, attempting ETag revalidation"
            );

            // Conditional GET on the loadTable endpoint through the shared
            // REST helper (breaker check, trace headers, metrics, breaker
            // outcome). The helper treats 304 as success.
            let url = self.table_url(table_ident).await;
            match self
                .rest_request(
                    sqe_core::CatalogOp::LoadTable,
                    reqwest::Method::GET,
                    &url,
                    None,
                    &[("If-None-Match", etag.as_str())],
                )
                .await
            {
                Ok(resp) => {
                    let status = resp.status();
                    if status == reqwest::StatusCode::NOT_MODIFIED
                        && self
                            .engine_cached_still_readable(table_ident, &stale_table)
                            .await?
                    {
                        // 304: metadata unchanged, refresh the soft TTL.
                        debug!(
                            table = ?table_ident,
                            "ETag revalidation: 304 Not Modified, reusing cached metadata"
                        );
                        self.table_cache.revalidate(&cache_key, &generation).await;
                        // The GET is `loadTable` itself, authorized like the
                        // HEAD, so the 304 also renews the access check.
                        self.table_cache.mark_authorized(&cache_key).await;
                        return Ok(stale_table);
                    }
                    // Non-304: fall through to the full load path below.
                    // The response body from this GET could in theory be parsed,
                    // but the Polaris loadTable response is complex (includes
                    // credential vending, FileIO config, etc.) and is best handled
                    // by iceberg-rust's RestCatalog. So we discard the body and
                    // let the normal path reload it -- but we DO keep this
                    // response's `ETag` header (CAT-04) so the reload below can
                    // store the fresh ETag without an extra HEAD round-trip.
                    etag_from_revalidation = resp
                        .headers()
                        .get("etag")
                        .and_then(|v| v.to_str().ok())
                        .map(|s| s.to_string());
                    debug!(
                        table = ?table_ident,
                        status = %status,
                        "ETag revalidation: metadata changed, performing full reload"
                    );
                }
                Err(e) if e.error_code() == sqe_core::SqeErrorCode::CircuitBreakerOpen => {
                    return Err(e);
                }
                Err(e) => {
                    // Network or HTTP error during revalidation: fall through to
                    // the normal load, which decides whether the table is gone.
                    warn!(
                        table = ?table_ident,
                        error = %e,
                        "ETag revalidation request failed, falling back to full load"
                    );
                }
            }
        } else {
            debug!(
                token_fingerprint = %self.token_fingerprint,
                table = ?table_ident,
                "Loading table (cache miss)"
            );
        }

        // Full load via the configured catalog backend (REST or
        // any iceberg::Catalog). Non-REST backends skip the ETag
        // capture below since they do not expose REST headers.
        self.circuit_breaker
            .check()
            .map_err(sqe_core::SqeError::Catalog)?;
        let started = Instant::now();
        let result = dispatch_catalog!(self.inner, load_table(table_ident))
            .map_err(|e| classify_iceberg_catalog_error("Failed to load table", e));
        // Engine mode (#934): gate, then engine keys. Outside it, a no-op.
        let result = match result {
            Ok(table) => self.engine_load_table(table_ident, table).await,
            err => err,
        };
        // A denied table is never cached: it holds no keys and the next
        // statement must ask the gate again.
        let denied = matches!(&result, Ok(t) if crate::engine_identity::is_read_denied(t)
            || crate::engine_identity::is_write_denied(t));
        match &result {
            Ok(_) if denied => self.circuit_breaker.record_success(),
            Ok(table) => {
                self.circuit_breaker.record_success();

                if let Some(etag) = etag_from_revalidation {
                    // CAT-04: the revalidation GET already returned the fresh
                    // ETag header, so store it directly with the metadata. No
                    // extra HEAD request to Polaris.
                    debug!(table = ?table_ident, etag = %etag, "Captured ETag from revalidation response");
                    self.table_cache
                        .insert_if_generation(
                            cache_key.clone(),
                            &generation,
                            table.clone(),
                            Some(etag),
                        )
                        .await;
                } else {
                    // Cold load with no prior stale entry: iceberg-rust's
                    // `load_table` hides the HTTP response headers, so the ETag
                    // is only obtainable via a follow-up HEAD. Keep it
                    // fire-and-forget so the cold load isn't blocked on it.
                    let cached = self
                        .table_cache
                        .insert_if_generation(cache_key.clone(), &generation, table.clone(), None)
                        .await;

                    // Skip the HEAD when a commit raced this load: nothing was
                    // cached, so there is no entry for an ETag to attach to.
                    if cached {
                        let http_client = self.http_client.clone();
                        let sigv4 = self.sigv4.clone();
                        // Best effort like the HEAD itself: no token, no ETag.
                        let bearer_token = self.raw_bearer().await.unwrap_or_default();
                        let url = self.table_url(table_ident).await;
                        let table_cache = self.table_cache.clone();
                        let table_ident_log = table_ident.clone();
                        let generation = generation.clone();
                        let etag_span = tracing::info_span!(
                            "iceberg.rest.etag",
                            db.system.name = "iceberg",
                            catalog.operation = "load_table_etag",
                            table = %table_ident,
                        );
                        tokio::spawn(
                            async move {
                                let etag = fetch_table_etag_inner(
                                    &http_client,
                                    sigv4.as_deref(),
                                    &bearer_token,
                                    &url,
                                )
                                .await;
                                if let Some(e) = etag.as_deref() {
                                    debug!(table = %table_ident_log, etag = %e, "Captured ETag for table");
                                }
                                // Fenced: this task outlives the load, so a
                                // commit can have evicted the entry by now.
                                table_cache.update_etag(&cache_key, &generation, etag).await;
                            }
                            .instrument(etag_span),
                        );
                    }
                }
            }
            // Only upstream faults count; a denial or a missing table is a
            // normal answer (#5). See `record_breaker_class`.
            Err(e) => record_breaker_class(&self.circuit_breaker, BreakerFailureClass::of_error(e)),
        }
        self.record_catalog_call("load_table", started, result.is_ok());
        result
    }

    /// Revalidate the caller's current permission to load a table without
    /// downloading its metadata.
    ///
    /// Table metadata and query-result caches are performance caches, not
    /// authorization caches. A Ranger REVOKE does not change the user's bearer
    /// token, so cache keys alone cannot make that revoke observable. Polaris
    /// authorizes `HEAD loadTable` exactly like `GET loadTable`; use it as the
    /// low-bandwidth security check before serving either kind of cached data.
    ///
    /// Non-REST backends use a shared service identity and have no per-user
    /// catalog authorization to revalidate here; their in-engine policy layer
    /// remains authoritative.
    pub async fn authorize_table_access(&self, table_ident: &TableIdent) -> sqe_core::Result<()> {
        if !matches!(self.inner, CatalogHandle::Rest(_)) {
            return Ok(());
        }

        self.circuit_breaker
            .check()
            .map_err(sqe_core::SqeError::Catalog)?;

        let started = Instant::now();
        let url = self.table_url(table_ident).await;
        let mut req = self
            .http_client
            .head(url)
            .header("X-Request-ID", Uuid::new_v4().to_string());
        for (k, v) in trace_context_http_headers() {
            req = req.header(k, v);
        }
        let response = self.execute_raw(req).await?.map_err(|e| {
            record_breaker_class(&self.circuit_breaker, transport_failure_class(&e));
            SqeError::catalog_src(format!("Failed to authorize table {table_ident}: {e}"), e)
        })?;
        let status = response.status();

        if status.is_success() {
            self.circuit_breaker.record_success();
            self.record_catalog_call("authorize_table", started, true);
            self.table_cache
                .mark_authorized(&self.table_cache_key(table_ident))
                .await;
            return Ok(());
        }

        // HEAD is not required by every Iceberg REST implementation. Fall
        // back to the catalog client's fully authenticated load when the
        // endpoint explicitly says the method is unsupported.
        if matches!(
            status,
            reqwest::StatusCode::METHOD_NOT_ALLOWED | reqwest::StatusCode::NOT_IMPLEMENTED
        ) {
            let result = dispatch_catalog!(self.inner, load_table(table_ident))
                .map(|_| ())
                .map_err(|e| classify_iceberg_catalog_error("Failed to authorize table", e));
            self.record_breaker_outcome(&result);
            self.record_catalog_call("authorize_table", started, result.is_ok());
            if result.is_ok() {
                self.table_cache
                    .mark_authorized(&self.table_cache_key(table_ident))
                    .await;
            }
            return result;
        }

        let status_code = status.as_u16();
        if matches!(status_code, 401 | 403 | 404) {
            // Drop the metadata carrying the no-longer-authorized principal's
            // vended FileIO credentials before returning the denial.
            self.table_cache
                .invalidate(&self.table_cache_key(table_ident))
                .await;
        }
        record_breaker_class(
            &self.circuit_breaker,
            BreakerFailureClass::from_http_status(status_code),
        );
        self.record_catalog_call("authorize_table", started, false);
        Err(SqeError::CatalogHttp {
            status: status_code,
            op: sqe_core::CatalogOp::LoadTable,
            body: if status == reqwest::StatusCode::FORBIDDEN {
                format!("Access denied to table {table_ident}")
            } else {
                format!("Authorization check failed for table {table_ident}")
            },
        })
    }

    /// Prometheus label for this session's catalog. The configured endpoint
    /// (or warehouse for non-REST backends): one value per configured
    /// catalog, never anything derived from a bearer token.
    fn breaker_metric_catalog(&self) -> &str {
        if self.catalog_url.is_empty() {
            &self.warehouse
        } else {
            &self.catalog_url
        }
    }

    /// Record catalog roundtrip latency + circuit breaker state into
    /// the optional MetricsRegistry attached to the table cache. The
    /// helper is a no-op when no metrics handle is attached, so
    /// test-only SessionCatalogs pay nothing.
    ///
    /// Breaker gauges are labelled by catalog and aggregated over every
    /// per-token breaker on that catalog. Labelling by breaker name put a
    /// token fingerprint in a Prometheus label, so `/metrics` grew a series
    /// per login for the life of the process (architecture review 301).
    fn record_catalog_call(&self, op: &'static str, started: Instant, ok: bool) {
        if let Some(metrics) = self.table_cache.metrics() {
            let status = if ok { "ok" } else { "err" };
            metrics
                .catalog_request_duration_seconds
                .with_label_values(&[op, status])
                .observe(started.elapsed().as_secs_f64());
            let catalog = self.breaker_metric_catalog();
            let (max_state, open) = USER_CIRCUIT_BREAKERS.aggregate_for_catalog(catalog);
            // A breaker handed in by a caller (tests, sibling warehouses)
            // may not live in the registry; fold it in so its state counts.
            let own = self.circuit_breaker.state_code();
            let max_state = max_state.max(own);
            metrics
                .catalog_circuit_breaker_state
                .with_label_values(&[catalog])
                .set(max_state as f64);
            metrics
                .catalog_circuit_breakers_open
                .with_label_values(&[catalog])
                .set(open as f64);
        }
    }

    async fn table_url(&self, table_ident: &TableIdent) -> String {
        self.rest_url(&[
            "namespaces",
            &namespace_path_segment(table_ident.namespace()),
            "tables",
            table_ident.name(),
        ])
        .await
    }

    async fn views_url(&self, namespace: &NamespaceIdent) -> String {
        self.rest_url(&["namespaces", &namespace_path_segment(namespace), "views"])
            .await
    }

    async fn view_url(&self, namespace: &NamespaceIdent, name: &str) -> String {
        self.rest_url(&[
            "namespaces",
            &namespace_path_segment(namespace),
            "views",
            name,
        ])
        .await
    }

    /// `{rest_prefix}/{segments...}` with every segment percent-encoded as a
    /// path segment, so a table or view named `a/b?c%` and the `\u{1F}`
    /// namespace separator both travel as their escaped forms
    /// (architecture review 311). The prefix is already in the server's
    /// encoding and is parsed as part of the base, never re-encoded.
    async fn rest_url(&self, segments: &[&str]) -> String {
        let prefix = self.rest_prefix().await;
        match url::Url::parse(&prefix) {
            Ok(mut base) => {
                if let Ok(mut path) = base.path_segments_mut() {
                    path.pop_if_empty().extend(segments);
                }
                base.to_string()
            }
            // Not a URL (unconfigured catalog_url): keep the legacy join so
            // the failure surfaces as the connection error it always was.
            Err(_) => format!("{prefix}/{}", segments.join("/")),
        }
    }

    /// One authenticated Iceberg REST round trip with the operational
    /// plumbing every raw call needs (architecture review 311): breaker
    /// admission, `X-Request-ID` + W3C trace headers, the
    /// `sqe_catalog_request_duration_seconds{op}` observation, the breaker
    /// outcome, and the typed status mapping.
    ///
    /// Returns the response for any 2xx or 304. Any other status is read and
    /// returned as [`SqeError::CatalogHttp`] (409 on a commit becomes
    /// [`SqeError::IcebergCommitConflict`]), so callers match on
    /// `error_code()` / `is_not_found()` instead of on status text.
    ///
    /// Breaker accounting: transport failures, 429 and 5xx trip it; a 4xx
    /// answer means the catalog is reachable and counts as success, matching
    /// [`record_catalog_breaker_outcome`].
    async fn rest_request(
        &self,
        op: sqe_core::CatalogOp,
        method: reqwest::Method,
        url: &str,
        body: Option<serde_json::Value>,
        extra_headers: &[(&str, &str)],
    ) -> sqe_core::Result<reqwest::Response> {
        self.circuit_breaker
            .check()
            .map_err(|msg| SqeError::with_code(SqeErrorCode::CircuitBreakerOpen, msg))?;
        let started = Instant::now();
        let mut req = self
            .http_client
            .request(method, url)
            .header("X-Request-ID", Uuid::new_v4().to_string());
        for (k, v) in trace_context_http_headers() {
            req = req.header(k, v);
        }
        for (k, v) in extra_headers {
            req = req.header(*k, *v);
        }
        if let Some(body) = body {
            req = req.json(&body);
        }
        let resp = match self.execute_raw(req).await? {
            Ok(resp) => resp,
            Err(e) => {
                record_breaker_class(&self.circuit_breaker, transport_failure_class(&e));
                self.record_catalog_call(op.name(), started, false);
                return Err(SqeError::catalog_src(
                    format!("Catalog request failed ({}): {e}", op.name()),
                    e,
                ));
            }
        };

        let status = resp.status();
        if status.is_success() || status == reqwest::StatusCode::NOT_MODIFIED {
            self.circuit_breaker.record_success();
            self.record_catalog_call(op.name(), started, true);
            return Ok(resp);
        }

        let body = resp.text().await.unwrap_or_default();
        record_breaker_class(
            &self.circuit_breaker,
            BreakerFailureClass::from_http_status(status.as_u16()),
        );
        self.record_catalog_call(op.name(), started, false);
        Err(map_rest_status(op, status.as_u16(), body))
    }
}

/// Sends of one schema/metadata commit, the first included.
const SCHEMA_COMMIT_ATTEMPTS: u32 = 4;
/// First pause before a resend; doubles each time (500, 1000, 2000 ms).
const SCHEMA_COMMIT_BACKOFF_MS: u64 = 500;

/// True when a schema commit cannot apply twice: it asserts the current
/// schema id and its own updates change that id. Had a first send landed
/// despite an error, a resend fails on the requirement instead.
fn schema_commit_guards_itself(updates: &[TableUpdate], requirements: &[TableRequirement]) -> bool {
    requirements
        .iter()
        .any(|r| matches!(r, TableRequirement::CurrentSchemaIdMatch { .. }))
        && updates
            .iter()
            .any(|u| matches!(u, TableUpdate::SetCurrentSchema { .. }))
}

/// Whether a refused schema/metadata commit may be sent again, unchanged.
///
/// Snowflake Horizon refuses a commit that reaches a table within about half
/// a second of that table's previous commit, as a 409 "concurrently
/// modified" or a 500 "Indeterminate result during conflict resolution
/// check". Neither applied, and the same body succeeds half a second later.
///
/// - A 409 conflict never applied, so it may go again, except "Requirement
///   failed": the table really moved, and the same body fails the same way.
/// - A 5xx's outcome is unknown. It goes again only when `guarded`
///   ([`schema_commit_guards_itself`]), so it can never apply twice.
fn schema_commit_may_resend(e: &SqeError, guarded: bool) -> bool {
    match e {
        SqeError::IcebergCommitConflict(msg) => {
            !msg.to_ascii_lowercase().contains("requirement failed")
        }
        SqeError::CatalogHttp { status, .. } => *status >= 500 && guarded,
        _ => false,
    }
}

/// Typed error for a non-2xx Iceberg REST answer. Status codes carry the
/// classification ([`SqeError::error_code`]); a 409 on a commit is the
/// retryable [`SqeError::IcebergCommitConflict`].
fn map_rest_status(op: sqe_core::CatalogOp, status: u16, body: String) -> SqeError {
    if status == 409 && op == sqe_core::CatalogOp::Commit {
        return SqeError::IcebergCommitConflict(format!("Catalog commit conflict: {body}"));
    }
    SqeError::CatalogHttp { status, op, body }
}

/// Iceberg REST encodes a multi-level namespace as one path segment joined
/// by the unit separator; [`SessionCatalog::rest_url`] percent-encodes it.
fn namespace_path_segment(namespace: &NamespaceIdent) -> String {
    namespace
        .as_ref()
        .iter()
        .map(|s| s.as_str())
        .collect::<Vec<_>>()
        .join("\u{1F}")
}

/// The dialects SQE can plan, in preference order (architecture review 311).
/// `sqe` is native; `trino` and `spark` go through the compatibility rewrite
/// the query path already applies to client SQL.
const SUPPORTED_VIEW_DIALECTS: [&str; 3] = ["sqe", "trino", "spark"];

/// The Iceberg view property that lets a replace drop a dialect. The Java
/// reference catalog (and so Polaris) refuses a commit that loses one
/// without it.
const REPLACE_DROP_DIALECT_ALLOWED: &str = "replace.drop-dialect.allowed";

/// Refuses a replace that would drop another engine's text (#900).
///
/// SQE writes every new version with one `sqe` representation, so replacing a
/// view whose current version also carries, say, a `spark` text leaves Spark
/// unable to read it. Each such dialect must be named in `drop_dialects`
/// (the `WITH (drop_dialects = '...')` option); dialects compare
/// case-insensitively, as [`select_view_sql`] does.
///
/// Returns whether the replace drops an opted-in dialect: the commit must
/// then carry [`REPLACE_DROP_DIALECT_ALLOWED`], or the catalog refuses it.
fn refuse_dropping_dialects(
    existing: &iceberg::spec::ViewMetadata,
    view_name: &str,
    drop_dialects: &[String],
) -> sqe_core::Result<bool> {
    let version = existing.current_version();
    let mut dropped: Vec<String> = Vec::new();
    let mut opted_in = false;
    for rep in version.representations().iter() {
        let iceberg::spec::ViewRepresentation::Sql(sql) = rep;
        let dialect = sql.dialect.to_ascii_lowercase();
        if dialect == "sqe" {
            continue;
        }
        if drop_dialects
            .iter()
            .any(|d| d.eq_ignore_ascii_case(&dialect))
        {
            opted_in = true;
        } else if !dropped.contains(&dialect) {
            dropped.push(dialect);
        }
    }
    if dropped.is_empty() {
        return Ok(opted_in);
    }
    Err(SqeError::with_code(
        SqeErrorCode::NotSupported,
        format!(
            "CREATE OR REPLACE VIEW would drop the {} representation of view '{view_name}' \
             (version {}): SQE writes only `sqe` SQL, so those engines could no longer read \
             the view. Add WITH (drop_dialects = '{}') to replace it anyway",
            dropped.join(", "),
            version.version_id(),
            dropped.join(",")
        ),
    ))
}

/// Select the SQL of the view's *current* version (`current-version-id`,
/// not `versions.last()`), preferring representation dialects in
/// [`SUPPORTED_VIEW_DIALECTS`] order.
///
/// Returns a typed `NotSupported` error when no representation carries a
/// dialect SQE can plan, so a Trino- or Spark-only view never gets planned as
/// SQE SQL by accident.
fn select_view_sql(
    metadata: &iceberg::spec::ViewMetadata,
    view_name: &str,
) -> sqe_core::Result<String> {
    let version = metadata.current_version();
    let sql_reps: Vec<&iceberg::spec::SqlViewRepresentation> = version
        .representations()
        .iter()
        .map(|rep| match rep {
            iceberg::spec::ViewRepresentation::Sql(sql) => sql,
        })
        .collect();
    for dialect in SUPPORTED_VIEW_DIALECTS {
        if let Some(rep) = sql_reps
            .iter()
            .find(|rep| rep.dialect.eq_ignore_ascii_case(dialect))
        {
            return Ok(rep.sql.clone());
        }
    }
    let found: Vec<&str> = sql_reps.iter().map(|rep| rep.dialect.as_str()).collect();
    Err(SqeError::with_code(
        SqeErrorCode::NotSupported,
        format!(
            "Unsupported view dialect for view '{view_name}' (version {}): found {:?}, \
             SQE can plan {:?}",
            version.version_id(),
            found,
            SUPPORTED_VIEW_DIALECTS
        ),
    ))
}

/// A view's SQL and the schema its unqualified table names resolve in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewBody {
    pub sql: String,
    /// The current version's `default-namespace`, levels joined by `.` as
    /// the catalog provider names schemas; `default` when it is empty.
    pub default_schema: String,
}

/// The schema a view body was written against: its current version's
/// `default-namespace`. An empty one (the spec requires the field, not a
/// level) keeps the schema every SQE session starts in.
fn view_default_schema(metadata: &iceberg::spec::ViewMetadata) -> String {
    let levels = metadata.current_version().default_namespace().as_ref();
    if levels.is_empty() {
        crate::schema_provider::VIEW_DEFAULT_SCHEMA.to_string()
    } else {
        levels.join(".")
    }
}

/// `loadView` response body: the metadata document plus its location.
#[derive(serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
struct LoadViewResponse {
    #[allow(dead_code)]
    metadata_location: Option<String>,
    metadata: iceberg::spec::ViewMetadata,
}

/// `createView` request body (Iceberg REST `CreateViewRequest`).
#[derive(serde::Serialize)]
#[serde(rename_all = "kebab-case")]
struct CreateViewRequest<'a> {
    name: &'a str,
    schema: &'a iceberg::spec::Schema,
    view_version: &'a iceberg::spec::ViewVersion,
    properties: &'a HashMap<String, String>,
}

/// `replaceView` request body (Iceberg REST `CommitViewRequest`). The
/// requirement list is a plain value: the vendored crate has no
/// `ViewRequirement` type yet, and `assert-view-uuid` is its only member.
#[derive(serde::Serialize)]
#[serde(rename_all = "kebab-case")]
struct CommitViewRequest<'a> {
    identifier: TableIdent,
    requirements: Vec<serde_json::Value>,
    updates: &'a [iceberg::ViewUpdate],
}

/// Build the single SQE-dialect version SQE writes for a view definition.
fn sqe_view_version(
    version_id: i32,
    schema_id: i32,
    sql: &str,
    default_namespace: &NamespaceIdent,
    default_catalog: &str,
) -> sqe_core::Result<iceberg::spec::ViewVersion> {
    let representation: iceberg::spec::ViewRepresentation = iceberg::spec::SqlViewRepresentation {
        sql: sql.to_string(),
        dialect: "sqe".to_string(),
    }
    .into();
    // `ViewRepresentations` has no public constructor; it is a transparent
    // newtype over the list, so round-trip the typed representation.
    let representations: iceberg::spec::ViewRepresentations =
        serde_json::from_value(serde_json::to_value(vec![representation]).map_err(|e| {
            SqeError::execution_src(format!("Failed to serialize view representation: {e}"), e)
        })?)
        .map_err(|e| {
            SqeError::execution_src(format!("Failed to build view representations: {e}"), e)
        })?;
    let summary = HashMap::from([
        ("engine-name".to_string(), "sqe".to_string()),
        (
            "engine-version".to_string(),
            env!("CARGO_PKG_VERSION").to_string(),
        ),
    ]);
    Ok(iceberg::spec::ViewVersion::builder()
        .with_version_id(version_id)
        .with_schema_id(schema_id)
        .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
        .with_summary(summary)
        .with_representations(representations)
        .with_default_catalog(Some(default_catalog.to_string()))
        .with_default_namespace(default_namespace.clone())
        .build())
}

/// The schema and version updates of a `replaceView` commit.
///
/// The server's view builder reuses the id of an existing schema or version
/// that is structurally identical to the one added, and then records it as
/// "last added" only when it was added in the same commit. So `-1` ("the one
/// added in this commit") fails once the server deduplicated: an unchanged
/// schema gave "Cannot set last added schema: no schema has been added"
/// (#832), and an unchanged definition would fail the same way at
/// `set-current-view-version`. Both are resolved here against the existing
/// metadata with the server's own equality, so a replace that changes
/// nothing just points the view at the version it already has.
/// `-1` still names a schema that is new, whatever id the server gives it
/// (#770).
fn view_replace_updates(
    existing: &iceberg::spec::ViewMetadata,
    schema: iceberg::spec::Schema,
    version_for_schema: impl FnOnce(i32) -> sqe_core::Result<iceberg::spec::ViewVersion>,
) -> sqe_core::Result<Vec<iceberg::ViewUpdate>> {
    let mut updates = Vec::with_capacity(3);
    let same_schema = existing.schemas_iter().find(|s| {
        s.as_struct() == schema.as_struct() && s.identifier_field_ids().eq(schema.identifier_field_ids())
    });
    let schema_id = match same_schema {
        Some(s) => s.schema_id(),
        None => {
            let last_column_id = Some(schema.highest_field_id());
            updates.push(iceberg::ViewUpdate::AddSchema {
                schema,
                last_column_id,
            });
            -1
        }
    };
    let version = version_for_schema(schema_id)?;
    let same_version = (schema_id != -1)
        .then(|| {
            existing.versions().find(|v| {
                v.summary() == version.summary()
                    && v.representations() == version.representations()
                    && v.default_catalog() == version.default_catalog()
                    && v.default_namespace() == version.default_namespace()
                    && v.schema_id() == version.schema_id()
            })
        })
        .flatten();
    let view_version_id = match same_version {
        Some(v) => v.version_id(),
        None => {
            updates.push(iceberg::ViewUpdate::AddViewVersion {
                view_version: version,
            });
            -1
        }
    };
    updates.push(iceberg::ViewUpdate::SetCurrentViewVersion { view_version_id });
    Ok(updates)
}

/// Parse the coordinator's Iceberg-JSON view schema into the typed schema,
/// re-numbered to `schema_id` so a replace never collides with the schema
/// ids already in the view document.
fn view_schema_from_json(
    schema: &serde_json::Value,
    schema_id: i32,
) -> sqe_core::Result<iceberg::spec::Schema> {
    let mut schema = schema.clone();
    if let Some(obj) = schema.as_object_mut() {
        obj.entry("schema-id").or_insert(serde_json::json!(0));
        obj.entry("type").or_insert(serde_json::json!("struct"));
    }
    let parsed: iceberg::spec::Schema = serde_json::from_value(schema)
        .map_err(|e| SqeError::execution_src(format!("Invalid view schema document: {e}"), e))?;
    if parsed.schema_id() == schema_id {
        return Ok(parsed);
    }
    iceberg::spec::Schema::builder()
        .with_schema_id(schema_id)
        .with_fields(parsed.as_struct().fields().iter().cloned())
        .build()
        .map_err(|e| SqeError::execution_src(format!("Invalid view schema: {e}"), e))
}

/// HEAD-based ETag fetch usable from a background `tokio::spawn`.
async fn fetch_table_etag_inner(
    http_client: &reqwest::Client,
    sigv4: Option<&RawSigner>,
    bearer_token: &str,
    url: &str,
) -> Option<String> {
    let mut req = http_client
        .head(url)
        .header("X-Request-ID", Uuid::new_v4().to_string());
    for (k, v) in trace_context_http_headers() {
        req = req.header(k, v);
    }
    let req = match authenticate_raw_request(req, sigv4, bearer_token).await {
        Ok(req) => req,
        Err(e) => {
            debug!(url = %url, error = %e, "Failed to sign ETag request (non-fatal)");
            return None;
        }
    };
    match http_client.execute(req).await {
        Ok(resp) => resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string()),
        Err(e) => {
            debug!(url = %url, error = %e, "Failed to fetch ETag (non-fatal)");
            None
        }
    }
}

impl SessionCatalog {
    /// Evict THIS session's cached copy of a table.
    ///
    /// Not for DDL/DML. A commit is visible to every principal, so it must use
    /// [`Self::invalidate_table_all_tokens`]; evicting only the writer's key
    /// leaves other principals planning against pre-commit metadata until the
    /// soft TTL (architecture review 302). This form exists for the
    /// authorization-revoke path, where dropping exactly the affected
    /// principal's vended credentials is the point, and for a write to a
    /// transaction branch, which `main` readers never see.
    pub async fn invalidate_table(&self, table_ident: &TableIdent) {
        // Both purposes: an engine-mode catalog caches a read copy and a
        // write copy of the same table.
        for tag in ["", engine_credentials::WRITE_CACHE_TAG] {
            let key = self.table_cache_key_tagged(tag, table_ident);
            self.table_cache.invalidate(&key).await;
        }
        debug!(table = %table_ident, "Table cache invalidated");
    }

    /// Evict every cached copy of a table, regardless of the bearer token that
    /// populated it. Every commit path uses this form: table metadata is a
    /// property of the table, not of the principal that wrote it, and a Trino
    /// client may even present a freshly exchanged access token for its next
    /// statement.
    pub async fn invalidate_table_all_tokens(&self, table_ident: &TableIdent) {
        let suffix = table_metadata_cache_suffix(table_ident);
        self.table_cache.invalidate_table_all_tokens(&suffix).await;
        crate::schema_provider::invalidate_namespace_listing_all_tokens(
            &table_ident.namespace().as_ref().join("."),
        );
        debug!(table = %table_ident, "Table cache and name listings invalidated for all tokens");
    }

    /// Identifies this catalog to a transaction: every table it writes must
    /// share the key, because COMMIT publishes them in one catalog call.
    pub(crate) fn txn_catalog_key(&self) -> String {
        format!("{}|{}", self.catalog_url.trim_end_matches('/'), self.warehouse)
    }

    /// Refuse a write to `table_ident` that the current transaction could not
    /// publish atomically with the tables it already wrote (#823): a table in
    /// another catalog, or a second table in a catalog with no multi-table
    /// commit. Call it before the statement writes any data file; outside a
    /// transaction it does nothing.
    pub async fn admit_txn_write(&self, table_ident: &TableIdent) -> sqe_core::Result<()> {
        self.ensure_writable()?;
        match crate::txn::current() {
            Some(txn) => self.admit_txn_write_in(&txn, table_ident).await,
            None => Ok(()),
        }
    }

    pub(crate) async fn admit_txn_write_in(
        &self,
        txn: &crate::txn::TxnScope,
        table_ident: &TableIdent,
    ) -> sqe_core::Result<()> {
        let needs_atomic = txn.tables().iter().any(|t| &t.ident != table_ident);
        // For REST, ask what the server advertised (`GET /v1/config`), so a
        // server without `POST /v1/transactions/commit` is refused here and
        // not at COMMIT, after both tables were written.
        let atomic = match (&self.inner, needs_atomic) {
            (_, false) => true,
            (CatalogHandle::Rest(rest), true) => {
                rest.advertises_commit_transaction().await.map_err(|e| {
                    SqeError::catalog_src(
                        "Failed to read the catalog's advertised endpoints".to_string(),
                        e,
                    )
                })?
            }
            (CatalogHandle::Other(catalog), true) => catalog.supports_commit_transaction(),
        };
        crate::txn::admit(txn, table_ident, &self.txn_catalog_key(), || atomic)
    }

    /// Check if a table exists.
    pub async fn table_exists(&self, table_ident: &TableIdent) -> sqe_core::Result<bool> {
        dispatch_catalog!(self.inner, table_exists(table_ident)).map_err(|e| {
            sqe_core::SqeError::catalog_src(format!("Failed to check table existence: {e}"), e)
        })
    }

    /// `{catalog_url}/v1[/{prefix}]`, the base of every raw REST URL.
    ///
    /// The prefix is the one the server advertised in `GET /v1/config`, the
    /// same segment the iceberg client puts in its own requests, so the raw
    /// calls address the table the client loaded (#873). It equals the
    /// warehouse name on Polaris only; Nessie sends `main%7Cwarehouse`. A
    /// server that advertises none gets no segment, as in the client. When
    /// the config cannot be fetched, or the breaker would refuse the request
    /// (no fetch may go out then), the warehouse name stands in; the request
    /// that follows is refused or fails on the same connection anyway. A
    /// breaker due for its recovery probe does fetch, so the probe goes to
    /// the right URL and can close it.
    async fn rest_prefix(&self) -> String {
        let base = self.catalog_url.trim_end_matches('/');
        let prefix = match &self.inner {
            CatalogHandle::Rest(_) if self.circuit_breaker.would_refuse() => {
                Some(self.warehouse.clone())
            }
            CatalogHandle::Rest(rest) => rest
                .path_prefix()
                .await
                .unwrap_or_else(|_| Some(self.warehouse.clone())),
            CatalogHandle::Other(_) => Some(self.warehouse.clone()),
        };
        match prefix {
            Some(prefix) => format!("{base}/v1/{prefix}"),
            None => format!("{base}/v1"),
        }
    }

    /// Guard for methods that talk to the REST catalog directly
    /// (view DDL). These bypass the
    /// iceberg::Catalog trait, so they only function under
    /// `CatalogHandle::Rest`. Returns an error pointing at the
    /// backend mismatch rather than letting a downstream HTTP call
    /// fail with an opaque "connection refused" against an empty
    /// catalog_url.
    fn require_rest_backend(&self, op: &str) -> sqe_core::Result<()> {
        if matches!(self.inner, CatalogHandle::Rest(_)) {
            Ok(())
        } else {
            Err(SqeError::Catalog(format!(
                "{op} requires the REST catalog backend; the configured \
                 backend ({:?}) does not expose this operation through the \
                 iceberg::Catalog trait. Switch [catalog].backend to `rest` \
                 or use a tool that talks directly to the configured backend.",
                self.inner
            )))
        }
    }

    /// Create a view via the Iceberg REST API.
    ///
    /// Calls `POST /v1/{prefix}/namespaces/{namespace}/views` with a typed
    /// `CreateViewRequest`: the schema parsed into [`iceberg::spec::Schema`]
    /// and one [`iceberg::spec::ViewVersion`] carrying a single `sqe`-dialect
    /// SQL representation, `default-catalog` = this warehouse and
    /// `default-namespace` = `default_namespace`, the schema `sql` was
    /// planned in (the creating session's), which is where a reader resolves
    /// its unqualified names.
    #[instrument(skip(self, sql, schema), fields(namespace = ?namespace, view = %name, warehouse = %self.warehouse))]
    pub async fn create_view(
        &self,
        namespace: &NamespaceIdent,
        name: &str,
        sql: &str,
        default_namespace: &NamespaceIdent,
        schema: &serde_json::Value,
        properties: &std::collections::HashMap<String, String>,
    ) -> sqe_core::Result<()> {
        self.ensure_writable()?;
        self.require_rest_backend("create_view")?;
        let url = self.views_url(namespace).await;
        let schema = view_schema_from_json(schema, 0)?;
        let version = sqe_view_version(
            1,
            schema.schema_id(),
            sql,
            default_namespace,
            &self.warehouse,
        )?;
        let body = serde_json::to_value(CreateViewRequest {
            name,
            schema: &schema,
            view_version: &version,
            properties,
        })
        .map_err(|e| {
            SqeError::execution_src(format!("Failed to serialize view request: {e}"), e)
        })?;

        debug!(url = %url, view = name, "Creating view via Iceberg REST");
        self.rest_request(
            sqe_core::CatalogOp::CreateView,
            reqwest::Method::POST,
            &url,
            Some(body),
            &[],
        )
        .await?;

        // A new or dropped name changes every session's listing of the
        // namespace (information_schema, SHOW TABLES), as a table commit does.
        crate::schema_provider::invalidate_namespace_listing_all_tokens(
            &namespace.as_ref().join("."),
        );
        info!(view = name, namespace = ?namespace, "View created");
        Ok(())
    }

    /// `CREATE OR REPLACE VIEW` with real replace semantics.
    ///
    /// When the view exists, its definition is replaced in one
    /// `replaceView` commit (`POST .../views/{view}` with an
    /// `assert-view-uuid` requirement and `add-schema`, `add-view-version`,
    /// `set-current-view-version` updates), so readers never observe a window
    /// in which the view is missing and the version history is kept. When it
    /// does not exist, this is [`Self::create_view`].
    #[instrument(skip(self, sql, schema), fields(namespace = ?namespace, view = %name, warehouse = %self.warehouse))]
    #[allow(clippy::too_many_arguments)]
    pub async fn create_or_replace_view(
        &self,
        namespace: &NamespaceIdent,
        name: &str,
        sql: &str,
        default_namespace: &NamespaceIdent,
        schema: &serde_json::Value,
        properties: &std::collections::HashMap<String, String>,
        drop_dialects: &[String],
    ) -> sqe_core::Result<()> {
        self.ensure_writable()?;
        self.require_rest_backend("create_or_replace_view")?;
        let Some(existing) = self.load_view_metadata(namespace, name).await? else {
            return self
                .create_view(namespace, name, sql, default_namespace, schema, properties)
                .await;
        };
        // Waive the catalog's own dialect-loss check for this commit only,
        // unless the view already allows it.
        let waive_dialect_check = refuse_dropping_dialects(&existing, name, drop_dialects)?
            && !existing
                .properties()
                .get(REPLACE_DROP_DIALECT_ALLOWED)
                .is_some_and(|v| v.eq_ignore_ascii_case("true"));
        let mut properties = properties.clone();
        if waive_dialect_check {
            properties.insert(REPLACE_DROP_DIALECT_ALLOWED.to_string(), "true".to_string());
        }

        let next_schema_id = existing
            .schemas_iter()
            .map(|s| s.schema_id())
            .max()
            .map_or(0, |id| id + 1);
        let next_version_id = existing
            .versions()
            .map(|v| v.version_id())
            .max()
            .map_or(1, |id| id + 1);
        let schema = view_schema_from_json(schema, next_schema_id)?;
        let mut updates = view_replace_updates(&existing, schema, |schema_id| {
            sqe_view_version(
                next_version_id,
                schema_id,
                sql,
                default_namespace,
                &self.warehouse,
            )
        })?;
        if !properties.is_empty() {
            updates.push(iceberg::ViewUpdate::SetProperties {
                updates: properties,
            });
        }
        let url = self.view_url(namespace, name).await;
        debug!(url = %url, view = name, version = next_version_id, "Replacing view via Iceberg REST");
        self.commit_view_updates(namespace, name, &existing, &url, &updates)
            .await?;
        info!(view = name, namespace = ?namespace, version = next_version_id, "View replaced");

        if waive_dialect_check {
            // A second commit: the waiver must not outlive this statement, or
            // another engine's replace could drop SQE's text unasked. Best
            // effort; the replace itself has already landed.
            let restore = [iceberg::ViewUpdate::RemoveProperties {
                removals: vec![REPLACE_DROP_DIALECT_ALLOWED.to_string()],
            }];
            if let Err(e) = self
                .commit_view_updates(namespace, name, &existing, &url, &restore)
                .await
            {
                warn!(
                    view = name,
                    error = %e,
                    "View replaced, but removing {REPLACE_DROP_DIALECT_ALLOWED} failed; \
                     remove the property by hand"
                );
            }
        }
        Ok(())
    }

    /// POST one view commit guarded by `assert-view-uuid`.
    async fn commit_view_updates(
        &self,
        namespace: &NamespaceIdent,
        name: &str,
        existing: &iceberg::spec::ViewMetadata,
        url: &str,
        updates: &[iceberg::ViewUpdate],
    ) -> sqe_core::Result<()> {
        let body = serde_json::to_value(CommitViewRequest {
            identifier: TableIdent::new(namespace.clone(), name.to_string()),
            requirements: vec![serde_json::json!({
                "type": "assert-view-uuid",
                "uuid": existing.uuid(),
            })],
            updates,
        })
        .map_err(|e| SqeError::execution_src(format!("Failed to serialize view commit: {e}"), e))?;
        self.rest_request(
            sqe_core::CatalogOp::Commit,
            reqwest::Method::POST,
            url,
            Some(body),
            &[],
        )
        .await?;
        Ok(())
    }

    /// List views in a namespace via the Iceberg REST API.
    #[instrument(skip(self), fields(namespace = ?namespace, warehouse = %self.warehouse))]
    pub async fn list_views(&self, namespace: &NamespaceIdent) -> sqe_core::Result<Vec<String>> {
        self.require_rest_backend("list_views")?;
        let url = self.views_url(namespace).await;
        let resp = self
            .rest_request(
                sqe_core::CatalogOp::LoadView,
                reqwest::Method::GET,
                &url,
                None,
                &[],
            )
            .await?;

        let body: serde_json::Value = resp
            .json()
            .await
            .map_err(|e| SqeError::catalog_src(format!("Failed to parse views list: {e}"), e))?;

        let names = body["identifiers"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v["name"].as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();

        Ok(names)
    }

    /// Load a view's metadata document. `None` when the view does not exist.
    async fn load_view_metadata(
        &self,
        namespace: &NamespaceIdent,
        name: &str,
    ) -> sqe_core::Result<Option<iceberg::spec::ViewMetadata>> {
        let url = self.view_url(namespace, name).await;
        let resp = match self
            .rest_request(
                sqe_core::CatalogOp::LoadView,
                reqwest::Method::GET,
                &url,
                None,
                &[],
            )
            .await
        {
            Ok(resp) => resp,
            Err(e) if e.is_not_found() => return Ok(None),
            Err(e) => return Err(e),
        };
        let body: LoadViewResponse = resp.json().await.map_err(|e| {
            SqeError::catalog_src(
                format!("Failed to parse view response for '{name}': {e}"),
                e,
            )
        })?;
        Ok(Some(body.metadata))
    }

    /// Load a view's SQL definition from the Iceberg REST API.
    ///
    /// Returns `None` if the view does not exist (404). The SQL comes from
    /// the version `current-version-id` points at, preferring a `sqe`, then
    /// `trino`, then `spark` representation; a view with none of those fails
    /// with a typed `NotSupported` error (architecture review 311).
    #[instrument(skip(self), fields(namespace = ?namespace, view = %name, warehouse = %self.warehouse))]
    pub async fn load_view_sql(
        &self,
        namespace: &NamespaceIdent,
        name: &str,
    ) -> sqe_core::Result<Option<String>> {
        Ok(self
            .load_view_body(namespace, name)
            .await?
            .map(|body| body.sql))
    }

    /// [`Self::load_view_sql`] plus the schema the body's unqualified names
    /// resolve in, from the version's `default-namespace` (Iceberg view
    /// spec). Planning a body anywhere else reads a different table, or none
    /// (ai-portal-data#357).
    #[instrument(skip(self), fields(namespace = ?namespace, view = %name, warehouse = %self.warehouse))]
    pub async fn load_view_body(
        &self,
        namespace: &NamespaceIdent,
        name: &str,
    ) -> sqe_core::Result<Option<ViewBody>> {
        self.require_rest_backend("load_view_sql")?;
        match self.load_view_metadata(namespace, name).await? {
            Some(metadata) => Ok(Some(ViewBody {
                sql: select_view_sql(&metadata, name)?,
                default_schema: view_default_schema(&metadata),
            })),
            None => Ok(None),
        }
    }

    /// Drop a view via the Iceberg REST API.
    ///
    /// Calls `DELETE /v1/{prefix}/namespaces/{namespace}/views/{view}`.
    #[instrument(skip(self), fields(namespace = ?namespace, view = %name, warehouse = %self.warehouse))]
    pub async fn drop_view(&self, namespace: &NamespaceIdent, name: &str) -> sqe_core::Result<()> {
        self.ensure_writable()?;
        self.require_rest_backend("drop_view")?;
        let url = self.view_url(namespace, name).await;
        debug!(url = %url, view = name, "Dropping view via Iceberg REST");
        self.rest_request(
            sqe_core::CatalogOp::DropView,
            reqwest::Method::DELETE,
            &url,
            None,
            &[],
        )
        .await?;

        // A new or dropped name changes every session's listing of the
        // namespace (information_schema, SHOW TABLES), as a table commit does.
        crate::schema_provider::invalidate_namespace_listing_all_tokens(
            &namespace.as_ref().join("."),
        );
        info!(view = name, namespace = ?namespace, "View dropped");
        Ok(())
    }

    /// Commit a schema update to a table via the Polaris REST API.
    ///
    /// Sends `POST /v1/{warehouse}/namespaces/{namespace}/tables/{table}` with
    /// the provided `TableRequirement` list and `TableUpdate` list. This is the
    /// Iceberg REST Catalog table-commit endpoint used for schema evolution
    /// (ADD/DROP/RENAME/ALTER COLUMN).
    ///
    /// `TableUpdate` and `TableRequirement` are serialized directly; we build the
    /// JSON payload ourselves rather than going through `TableCommit::builder()`,
    /// whose `build()` method is crate-private in the upstream iceberg crate.
    #[instrument(name = "sqe.catalog", skip(self, updates, requirements), fields(op = "commit_schema_update", table = %table_ident, warehouse = %self.warehouse))]
    pub async fn commit_schema_update(
        &self,
        table_ident: &TableIdent,
        updates: Vec<TableUpdate>,
        requirements: Vec<TableRequirement>,
    ) -> sqe_core::Result<()> {
        self.ensure_writable()?;
        // A non-REST backend (the embedded SQLite catalog) takes the same
        // update list through `Catalog::update_table`, whose `apply` checks
        // the requirements the REST server would check.
        if let CatalogHandle::Other(catalog) = &self.inner {
            let commit =
                iceberg::TableCommit::from_parts(table_ident.clone(), requirements, updates);
            catalog.update_table(commit).await.map_err(|e| {
                SqeError::Catalog(format!("schema update for '{table_ident}': {e}"))
            })?;
            info!(table = %table_ident, "Schema update committed");
            self.invalidate_table_all_tokens(table_ident).await;
            return Ok(());
        }
        let url = self.table_url(table_ident).await;

        let body = serde_json::json!({
            "identifier": {
                "namespace": table_ident.namespace().as_ref(),
                "name": table_ident.name(),
            },
            "requirements": serde_json::to_value(&requirements)
                .map_err(|e| SqeError::execution_src(format!("Failed to serialize requirements: {e}"), e))?,
            "updates": serde_json::to_value(&updates)
                .map_err(|e| SqeError::execution_src(format!("Failed to serialize updates: {e}"), e))?,
        });

        debug!(url = %url, table = %table_ident, "Committing schema update via Iceberg REST");
        let guarded = schema_commit_guards_itself(&updates, &requirements);
        let mut attempt = 1;
        let result = loop {
            let sent = self
                .rest_request(
                    sqe_core::CatalogOp::Commit,
                    reqwest::Method::POST,
                    &url,
                    Some(body.clone()),
                    &[],
                )
                .await;
            match sent {
                Err(e)
                    if attempt < SCHEMA_COMMIT_ATTEMPTS
                        && schema_commit_may_resend(&e, guarded) =>
                {
                    let backoff = SCHEMA_COMMIT_BACKOFF_MS << (attempt - 1);
                    warn!(
                        table = %table_ident,
                        attempt,
                        backoff_ms = backoff,
                        error = %e,
                        "schema commit refused; sending it again unchanged"
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(backoff)).await;
                    attempt += 1;
                }
                other => break other,
            }
        };
        result.map_err(|e| match e {
            SqeError::CatalogHttp { status, op, body } => SqeError::CatalogHttp {
                status,
                op,
                body: format!("schema update for '{table_ident}': {body}"),
            },
            other => other,
        })?;

        info!(table = %table_ident, "Schema update committed");
        // Evict EVERY token's entry, not just the committer's: an added or
        // dropped column, a rename, or a changed `sqe.column-tags` property is
        // visible to every principal the moment Polaris accepts it. Evicting
        // one key is how `ALTER TABLE ADD COLUMN` used to succeed for the
        // author while everyone else got "column not found" until the soft TTL
        // (architecture review 302).
        self.invalidate_table_all_tokens(table_ident).await;
        Ok(())
    }

    /// Refuse a statement that writes to `table` before it writes any file
    /// when the caller may not write it (#880).
    ///
    /// With vended credentials a caller who may read but not write gets a
    /// read-only storage credential: Polaris's delegated `loadTable` falls
    /// back from write to read delegation instead of refusing, so the
    /// statement used to plan, write data files and fail on the first
    /// `PutObject`. Two questions, both asked as the caller:
    ///
    /// 1. The catalog, on every REST catalog: a commit with the updates the
    ///    write sends (`crate::write_probe`), guarded by an `assert-table-uuid`
    ///    that can never match. Polaris authorizes the updates before it
    ///    checks requirements, so a reader gets
    ///    403 and a writer 409; a catalog that applied the update anyway
    ///    would change nothing.
    /// 2. The object store, when the catalog vends credentials: write and
    ///    delete an empty object under the table's data path with the
    ///    table's own FileIO. This catches a principal that holds
    ///    `TABLE_WRITE_PROPERTIES` but not `TABLE_WRITE_DATA`, who passes the
    ///    catalog question but gets read-only keys.
    ///
    /// Only a refusal (403 / `AccessDenied`) refuses; any other failure lets
    /// the statement run and the real commit decides. A pass is cached for
    /// [`WRITE_CHECK_TTL`] per token, catalog and table; a grant revoked
    /// inside that window is still refused by the real commit.
    pub async fn check_write_access(
        &self,
        table_ident: &TableIdent,
        table: &Table,
    ) -> sqe_core::Result<()> {
        self.ensure_writable()?;
        // A table filled with the engine's read keys must never be written
        // (#934): the probe would test the engine's access, not the person's.
        crate::engine_identity::refuse_engine_keyed(table, "write")?;
        // A table the write gate refused holds no keys. Checked before the
        // pass cache, so a pass cached while the gate said yes never
        // outlives a table that now loads write-denied.
        crate::engine_identity::refuse_write_denied(table, "write")?;
        if !matches!(self.inner, CatalogHandle::Rest(_)) {
            return Ok(());
        }
        let metadata = table.metadata();
        let key = format!(
            "{}|{}|{}|{}",
            self.token_fingerprint,
            self.catalog_url,
            self.warehouse,
            metadata.uuid()
        );
        if WRITE_CHECK_PASSES.contains_key(&key) {
            return Ok(());
        }
        let refusal = match self.catalog_write_check(table_ident, table).await {
            Some(e) => Some(e),
            None if self.vends_credentials() => storage_write_check(table_ident, table).await,
            None => None,
        };
        if let Some(e) = refusal {
            info!(table = %table_ident, error = %e, "write refused before any file was written");
            return Err(SqeError::with_code(
                SqeErrorCode::AccessDenied,
                format!(
                    "Access denied: no write access to table '{table_ident}'; \
                     nothing was written"
                ),
            ));
        }
        WRITE_CHECK_PASSES.insert(key, ());
        Ok(())
    }

    /// The catalog half of [`Self::check_write_access`]: `Some` with the
    /// refusal when the catalog answers 403, `None` otherwise.
    async fn catalog_write_check(
        &self,
        table_ident: &TableIdent,
        table: &Table,
    ) -> Option<SqeError> {
        let metadata = table.metadata();
        // A uuid the table can never have: a compliant catalog fails the
        // requirement, after authorizing the update, and commits nothing.
        let wrong_uuid = uuid::Uuid::from_u128(metadata.uuid().as_u128() ^ u128::MAX);
        let requirements = serde_json::json!([
            { "type": "assert-table-uuid", "uuid": wrong_uuid.to_string() }
        ]);
        let updates = serde_json::to_value(crate::write_probe::write_probe_updates(metadata))
            .unwrap_or_else(|_| serde_json::json!([]));
        match self
            .post_noop_commit(table_ident, requirements, updates)
            .await
        {
            Err(SqeError::IcebergCommitConflict(_)) => None,
            Err(e) if e.error_code() == SqeErrorCode::AccessDenied => Some(e),
            Ok(()) => {
                error!(
                    table = %table_ident,
                    "catalog accepted a commit whose assert-table-uuid cannot match; \
                     it does not check requirements"
                );
                None
            }
            Err(e) => {
                warn!(
                    table = %table_ident,
                    error = %e,
                    "catalog write check inconclusive; the commit decides"
                );
                None
            }
        }
    }

    /// True when this session asks the catalog for vended credentials.
    fn vends_credentials(&self) -> bool {
        self.require_vended_credentials
            || self
                .extra_props
                .get(ACCESS_DELEGATION_HEADER_PROP)
                .is_some_and(|v| v == "vended-credentials")
    }

    /// POST a commit to the REST table endpoint; for [`Self::check_write_access`].
    /// No cache eviction: the commit changes nothing.
    async fn post_noop_commit(
        &self,
        table_ident: &TableIdent,
        requirements: serde_json::Value,
        updates: serde_json::Value,
    ) -> sqe_core::Result<()> {
        let url = self.table_url(table_ident).await;
        let body = serde_json::json!({
            "identifier": {
                "namespace": table_ident.namespace().as_ref(),
                "name": table_ident.name(),
            },
            "requirements": requirements,
            "updates": updates,
        });
        self.rest_request(
            sqe_core::CatalogOp::Commit,
            reqwest::Method::POST,
            &url,
            Some(body),
            &[],
        )
        .await
        .map(|_| ())
    }

    /// Return a bridge that implements iceberg's `Catalog` trait.
    /// This is useful for passing to iceberg-datafusion providers.
    pub fn as_catalog(self: &Arc<Self>) -> Arc<SessionCatalogBridge> {
        Arc::new(SessionCatalogBridge {
            session: self.clone(),
        })
    }
}

/// How long a passed [`SessionCatalog::check_write_access`] is remembered.
const WRITE_CHECK_TTL: std::time::Duration = std::time::Duration::from_secs(60);

/// Passed write checks, keyed by token fingerprint, catalog and table uuid.
static WRITE_CHECK_PASSES: std::sync::LazyLock<moka::sync::Cache<String, ()>> =
    std::sync::LazyLock::new(|| {
        moka::sync::Cache::builder()
            .max_capacity(10_000)
            .time_to_live(WRITE_CHECK_TTL)
            .build()
    });

/// The storage half of [`SessionCatalog::check_write_access`]: write and
/// delete an empty object under the table's data path with the table's
/// FileIO (the vended keys). `Some` with the refusal when the store says
/// access denied, `None` otherwise.
async fn storage_write_check(table_ident: &TableIdent, table: &Table) -> Option<SqeError> {
    let metadata = table.metadata();
    let data_path = metadata
        .properties()
        .get(iceberg::spec::TableProperties::PROPERTY_WRITE_DATA_LOCATION)
        .cloned()
        .unwrap_or_else(|| format!("{}/data", metadata.location().trim_end_matches('/')));
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
    let path = format!(
        "{}/.sqe-write-check-{nanos:x}",
        data_path.trim_end_matches('/')
    );
    let file_io = table.file_io();
    let written = match file_io.new_output(&path) {
        Ok(output) => output.write(bytes::Bytes::new()).await,
        Err(e) => Err(e),
    };
    match written {
        Ok(()) => {
            if let Err(e) = file_io.delete(&path).await {
                warn!(table = %table_ident, path = %path, error = %e, "write check object not deleted");
            }
            None
        }
        Err(e) => {
            let e = SqeError::with_code(
                SqeErrorCode::ExecutionFailed,
                format!("write check at '{path}': {e}"),
            );
            if e.error_code() == SqeErrorCode::AccessDenied {
                Some(e)
            } else {
                warn!(table = %table_ident, error = %e, "storage write check inconclusive; the write decides");
                None
            }
        }
    }
}

/// A v2 table at `location` on the local file system; for the storage
/// probe test.
#[cfg(test)]
fn local_table_at(location: &str) -> Table {
    let metadata: iceberg::spec::TableMetadata = serde_json::from_value(serde_json::json!({
        "format-version": 2,
        "table-uuid": "d20125c8-7284-442c-9aea-15fee620737c",
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1602638573874_i64,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{"type": "struct", "schema-id": 0,
                     "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]}],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": -1,
        "snapshots": []
    }))
    .expect("table metadata");
    Table::builder()
        .runtime(iceberg::Runtime::current())
        .metadata(metadata)
        .identifier(TableIdent::new(
            NamespaceIdent::new("ns".to_string()),
            "t".to_string(),
        ))
        .file_io(iceberg::io::FileIO::new_with_fs())
        .disable_cache()
        .build()
        .expect("table")
}

/// Bridge type that implements iceberg's `Catalog` trait by delegating
/// to our `SessionCatalog`. This is needed because `SessionCatalog` wraps
/// the inner `RestCatalog` in `CatalogHandle::Rest(Arc<RestCatalog>)`
/// (previously `Arc<RwLock<RestCatalog>>`, removed in issue #18) and we
/// need a plain `Catalog` trait object for the iceberg-datafusion
/// providers.
#[derive(Debug)]
pub struct SessionCatalogBridge {
    session: Arc<SessionCatalog>,
}

impl SessionCatalogBridge {
    /// The scope backstop (#908) for every mutating `Catalog` method.
    fn ensure_writable(&self) -> iceberg::Result<()> {
        self.session.ensure_writable().map_err(bridge_error)
    }
}

/// Hand an `SqeError` back to iceberg-rust callers. The message keeps the
/// SQE text; a catalog HTTP status also rides along as the `status` context,
/// so `iceberg::Error::http_status` sees it on the far side (the commit
/// retry tells a 401 from a 5xx by it, sqe#803).
fn bridge_error(e: SqeError) -> iceberg::Error {
    let status = match &e {
        SqeError::CatalogHttp { status, .. } => Some(*status),
        _ => None,
    };
    let mut bridged = iceberg::Error::new(iceberg::ErrorKind::Unexpected, e.to_string());
    // A catalog scope refusal keeps its reason across the bridge, so the
    // audit record still names it (#295).
    if let Some(reason) = sqe_core::catalog_scope::ScopeReason::of(&e) {
        bridged = bridged.with_source(reason);
    }
    match status {
        Some(status) => bridged.with_context("status", status.to_string()),
        None => bridged,
    }
}

#[async_trait::async_trait]
impl Catalog for SessionCatalogBridge {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        dispatch_catalog!(self.session.inner, list_namespaces(parent))
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<iceberg::Namespace> {
        self.ensure_writable()?;
        dispatch_catalog!(self.session.inner, create_namespace(namespace, properties))
    }

    async fn get_namespace(
        &self,
        namespace: &NamespaceIdent,
    ) -> iceberg::Result<iceberg::Namespace> {
        dispatch_catalog!(self.session.inner, get_namespace(namespace))
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        dispatch_catalog!(self.session.inner, namespace_exists(namespace))
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.ensure_writable()?;
        dispatch_catalog!(self.session.inner, update_namespace(namespace, properties))
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.ensure_writable()?;
        dispatch_catalog!(self.session.inner, drop_namespace(namespace))
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        dispatch_catalog!(self.session.inner, list_tables(namespace))
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: iceberg::TableCreation,
    ) -> iceberg::Result<Table> {
        self.ensure_writable()?;
        let table_name = creation.name.clone();
        // `engine_write`: the pre-create gate. Every create path (CTAS, plain
        // CREATE, LIKE, ingest) reaches the catalog through here, so the
        // refusal comes before any `createTable` request. Noop elsewhere.
        self.session
            .check_create_allowed(&TableIdent::new(namespace.clone(), table_name.clone()))
            .await
            .map_err(bridge_error)?;
        // The person's client in engine mode (#934), with the delegation
        // header unless `engine_write` is on: the created table's FileIO
        // never holds the engine's keys.
        let result = dispatch_catalog!(
            self.session.write_handle(),
            create_table(namespace, creation)
        )?;
        // Evict every token's entry for this name, not just the creator's: a
        // DROP+CREATE with a different schema otherwise leaves other principals
        // holding a `Table` whose FileIO and metadata location point at the
        // dropped table's files (architecture review 302).
        let ident = TableIdent::new(namespace.clone(), table_name);
        self.session.invalidate_table_all_tokens(&ident).await;
        Ok(result)
    }

    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        // The bridge is the write catalog: it loads with the person's
        // delegated credentials, never the engine's read keys (#934).
        // Delegate through SessionCatalog so the cache is used.
        self.session
            .load_table_for_write(table)
            .await
            .map_err(bridge_error)
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.ensure_writable()?;
        let result = dispatch_catalog!(self.session.inner, drop_table(table));
        // Invalidate on success or failure: stale data is worse than a miss.
        // All tokens, because a dropped table is dropped for everyone and a
        // surviving entry hands out a FileIO for deleted files.
        self.session.invalidate_table_all_tokens(table).await;
        result
    }

    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.ensure_writable()?;
        let result = dispatch_catalog!(self.session.inner, purge_table(table));
        // Same invalidation as drop_table: the files are gone for everyone.
        self.session.invalidate_table_all_tokens(table).await;
        result
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        dispatch_catalog!(self.session.inner, table_exists(table))
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.ensure_writable()?;
        let result = dispatch_catalog!(self.session.inner, rename_table(src, dest));
        // BOTH names, and every token holding either. The source name no longer
        // resolves and the destination may have shadowed a cached entry, so a
        // surviving copy of either is metadata for a table that is not there.
        // On failure too: the rename may have partially applied, and a miss is
        // cheaper than a wrong answer.
        self.session.invalidate_table_all_tokens(src).await;
        self.session.invalidate_table_all_tokens(dest).await;
        result
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.ensure_writable()?;
        // Its files already hold data: `create` and `update`.
        self.session
            .check_create_with_data_allowed(table)
            .await
            .map_err(bridge_error)?;
        let result = dispatch_catalog!(
            self.session.write_handle(),
            register_table(table, metadata_location)
        );
        // Registering binds this name to a different metadata document; any
        // principal's cached entry for the name is now for the wrong table.
        self.session.invalidate_table_all_tokens(table).await;
        result
    }

    fn supports_commit_transaction(&self) -> bool {
        match &self.session.inner {
            CatalogHandle::Rest(_) => true,
            CatalogHandle::Other(catalog) => catalog.supports_commit_transaction(),
        }
    }

    async fn commit_transaction(&self, commits: Vec<iceberg::TableCommit>) -> iceberg::Result<()> {
        self.ensure_writable()?;
        let idents: Vec<TableIdent> = commits.iter().map(|c| c.identifier().clone()).collect();
        let result = dispatch_catalog!(self.session.inner, commit_transaction(commits));
        // As in `update_table`: every principal's cached copy is stale, and
        // a failure may still have committed (unknown commit state).
        for ident in &idents {
            self.session.invalidate_table_all_tokens(ident).await;
        }
        result
    }

    async fn update_table(&self, commit: iceberg::TableCommit) -> iceberg::Result<Table> {
        self.ensure_writable()?;
        let ident = commit.identifier().clone();
        // Inside a transaction every write goes to the transaction branch and
        // only COMMIT, which runs outside the scope, moves `main` (#821). A
        // write path that forgot the branch fails here instead of publishing
        // part of the transaction early.
        let txn = crate::txn::current();
        let sets_ref = |name: &str| {
            commit.updates().iter().any(|u| {
                matches!(u, iceberg::TableUpdate::SetSnapshotRef { ref_name, .. }
                    if ref_name == name)
            })
        };
        if txn.is_some() && sets_ref(iceberg::spec::MAIN_BRANCH) {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::FeatureUnsupported,
                format!(
                    "this write to {ident} is not supported inside a transaction: \
                     it would commit outside the transaction branch"
                ),
            ));
        }
        // Same rule for a data write on the session's WRITE_BRANCH (#829):
        // a write path that ignored the branch must not land on `main`.
        if let Some(branch) = crate::txn::write_branch() {
            if sets_ref(iceberg::spec::MAIN_BRANCH) {
                return Err(iceberg::Error::new(
                    iceberg::ErrorKind::FeatureUnsupported,
                    format!(
                        "this write to {ident} is not supported with WRITE_BRANCH \
                         '{branch}': it would commit to main; RESET WRITE_BRANCH first"
                    ),
                ));
            }
        }
        let branch_commit = txn.filter(|txn| sets_ref(&txn.branch_name()));
        if let Some(txn) = &branch_commit {
            // The statement was admitted before it wrote; this catches a
            // write path that skipped the check, before its branch lands
            // where COMMIT cannot publish it (#823).
            self.session
                .admit_txn_write_in(txn, &ident)
                .await
                .map_err(bridge_error)?;
        }
        let branch_commit_seen = branch_commit.is_some();
        let result = dispatch_catalog!(self.session.write_handle(), update_table(commit));
        if let (Some(txn), Ok(_)) = (branch_commit, &result) {
            txn.bind_catalog(
                self.session.txn_catalog_key(),
                Arc::new(SessionCatalogBridge {
                    session: Arc::clone(&self.session),
                }),
            );
        }
        // A table commit is visible to every principal. Evict every token's
        // copy so a different user cannot rebuild a SessionContext from stale
        // metadata after INSERT/DELETE/UPDATE/MERGE. A transaction branch
        // write leaves `main` where it was, so only the writer's copy, which
        // pins the branch head for its next statement, is stale; `COMMIT`
        // runs outside the scope and evicts every token (openspec 2.4).
        if branch_commit_seen {
            self.session.invalidate_table(&ident).await;
        } else {
            self.session.invalidate_table_all_tokens(&ident).await;
        }
        result
    }
}

#[cfg(test)]
mod schema_commit_resend_tests {
    use super::{map_rest_status, schema_commit_guards_itself, schema_commit_may_resend};
    use iceberg::{TableRequirement, TableUpdate};
    use sqe_core::CatalogOp;

    const HORIZON_500: &str = r#"{"error":{"message":"Unknown error status for identifier S.t: UNEXPECTED_ERROR_SIGNALED with extraInfo: Indeterminate result during conflict resolution check","type":"IllegalStateException","code":500}}"#;
    const HORIZON_409: &str = r#"{"error":{"message":"Failed to commit Table or View S.t because it was concurrently modified","type":"CommitConflictException","code":409}}"#;
    const REQUIREMENT_409: &str = r#"{"error":{"message":"Requirement failed: current schema changed: expected id 2 != 3","type":"CommitFailedException","code":409}}"#;

    fn alter_parts() -> (Vec<TableUpdate>, Vec<TableRequirement>) {
        (
            vec![TableUpdate::SetCurrentSchema { schema_id: -1 }],
            vec![TableRequirement::CurrentSchemaIdMatch {
                current_schema_id: 0,
            }],
        )
    }

    /// An ALTER asserts the schema id it replaces, so it cannot apply twice;
    /// a property or spec commit without requirements can.
    #[test]
    fn only_a_schema_id_assert_with_a_schema_switch_guards_itself() {
        let (updates, requirements) = alter_parts();
        assert!(schema_commit_guards_itself(&updates, &requirements));
        assert!(!schema_commit_guards_itself(&updates, &[]));
        assert!(!schema_commit_guards_itself(&[], &requirements));
    }

    /// Horizon's two refusals go again; a failed requirement and an
    /// unguarded 5xx do not, nor does any other status.
    #[test]
    fn horizon_refusals_resend_and_nothing_else_does() {
        let conflict = map_rest_status(CatalogOp::Commit, 409, HORIZON_409.into());
        let unknown = map_rest_status(CatalogOp::Commit, 500, HORIZON_500.into());
        let requirement = map_rest_status(CatalogOp::Commit, 409, REQUIREMENT_409.into());
        let bad_request = map_rest_status(CatalogOp::Commit, 400, "bad".into());

        assert!(schema_commit_may_resend(&conflict, false));
        assert!(schema_commit_may_resend(&unknown, true));
        assert!(!schema_commit_may_resend(&unknown, false));
        assert!(!schema_commit_may_resend(&requirement, true));
        assert!(!schema_commit_may_resend(&bad_request, true));
    }
}

#[cfg(test)]
mod cache_capacity_tests {
    use super::{
        iceberg_error_is_forbidden, insert_s3_credential_props, insert_s3_location_props,
        insert_s3_vended_isolation_props, record_catalog_breaker_outcome, select_keys_for_suffix,
        SessionCatalog, REST_CATALOG_CACHE_MAX_CAPACITY,
    };
    use super::{
        apply_breaker_class, configure_breaker_failure_classes, record_breaker_class,
        token_subject_for_logs, BreakerFailureClass,
    };
    use sqe_core::config::StorageConfig;
    use std::collections::HashMap;

    fn storage_with_keys() -> StorageConfig {
        StorageConfig {
            s3_endpoint: "http://s3.local".to_string(),
            s3_region: "us-east-1".to_string(),
            s3_access_key: "AKIAEXAMPLE".to_string(),
            s3_secret_key: sqe_core::SecretString::new("secret".to_string()),
            s3_path_style: true,
            ..Default::default()
        }
    }

    /// Client-side SigV4 (RustFS S3 Tables): `signing_name` on the `aws`
    /// auth block turns the switch on, the region defaults to the storage
    /// region, and a plain `aws` block (Glue, AWS S3 Tables, which advertise
    /// SigV4 themselves) adds nothing.
    #[test]
    fn client_side_sigv4_props_follow_the_aws_auth_block() {
        let storage = storage_with_keys();

        let rustfs: sqe_core::config::CatalogConfig = toml::from_str(
            r#"
catalog_url = "http://rustfs:9000/iceberg"
warehouse = "warehouse"
[auth]
type = "aws"
signing_name = "s3"
"#,
        )
        .unwrap();
        let props = super::client_side_sigv4_props(&rustfs, &storage);
        assert_eq!(props.get("rest.sigv4-enabled").map(String::as_str), Some("true"));
        assert_eq!(props.get("rest.signing-name").map(String::as_str), Some("s3"));
        assert_eq!(
            props.get("rest.signing-region").map(String::as_str),
            Some("us-east-1"),
            "region falls back to [storage] s3_region"
        );

        let explicit: sqe_core::config::CatalogConfig = toml::from_str(
            r#"
catalog_url = "http://rustfs:9000/iceberg"
warehouse = "warehouse"
[auth]
type = "aws"
signing_name = "s3"
signing_region = "eu-west-1"
"#,
        )
        .unwrap();
        assert_eq!(
            super::client_side_sigv4_props(&explicit, &storage)
                .get("rest.signing-region")
                .map(String::as_str),
            Some("eu-west-1")
        );

        let aws_native: sqe_core::config::CatalogConfig = toml::from_str(
            r#"
catalog_url = "https://glue.eu-central-1.amazonaws.com/iceberg"
warehouse = "123456789012"
[auth]
type = "aws"
"#,
        )
        .unwrap();
        assert!(
            super::client_side_sigv4_props(&aws_native, &storage).is_empty(),
            "AWS endpoints advertise SigV4 themselves; nothing is forced client-side"
        );

        let bearer: sqe_core::config::CatalogConfig =
            toml::from_str("catalog_url = \"http://polaris:8181/api/catalog\"\nwarehouse = \"w\"")
                .unwrap();
        assert!(super::client_side_sigv4_props(&bearer, &storage).is_empty());
    }

    #[tokio::test]
    async fn unconfigured_catalog_fails_fast_without_a_rest_backend() {
        let catalog = SessionCatalog::unconfigured(&StorageConfig::default(), None);
        let err = catalog
            .list_namespaces()
            .await
            .expect_err("an Iceberg operation needs a configured catalog");
        assert!(err.to_string().contains("no Iceberg catalog is configured"));
    }

    #[test]
    fn vended_mode_omits_static_s3_keys_keeps_location() {
        let storage = storage_with_keys();
        let mut props = HashMap::new();
        insert_s3_location_props(&mut props, &storage);
        insert_s3_vended_isolation_props(&mut props);
        assert_eq!(
            props.get("s3.endpoint").map(String::as_str),
            Some("http://s3.local")
        );
        assert_eq!(
            props.get("s3.region").map(String::as_str),
            Some("us-east-1")
        );
        assert_eq!(
            props.get("s3.path-style-access").map(String::as_str),
            Some("true")
        );
        assert!(!props.contains_key("s3.access-key-id"));
        assert!(!props.contains_key("s3.secret-access-key"));
        assert_eq!(
            props
                .get(iceberg::io::S3_DISABLE_CONFIG_LOAD)
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            props
                .get(iceberg::io::S3_DISABLE_EC2_METADATA)
                .map(String::as_str),
            Some("true")
        );
    }

    #[test]
    fn vended_mode_disables_config_load_and_ec2_metadata() {
        let mut props = HashMap::new();
        insert_s3_vended_isolation_props(&mut props);
        assert_eq!(
            props
                .get(iceberg::io::S3_DISABLE_CONFIG_LOAD)
                .map(String::as_str),
            Some("true")
        );
        assert_eq!(
            props
                .get(iceberg::io::S3_DISABLE_EC2_METADATA)
                .map(String::as_str),
            Some("true")
        );
        assert!(!props.contains_key("s3.access-key-id"));
        assert!(!props.contains_key("s3.secret-access-key"));
    }

    #[test]
    fn fallback_mode_injects_static_s3_keys() {
        let storage = storage_with_keys();
        let mut props = HashMap::new();
        insert_s3_credential_props(&mut props, &storage);
        assert_eq!(
            props.get("s3.access-key-id").map(String::as_str),
            Some("AKIAEXAMPLE")
        );
        assert_eq!(
            props.get("s3.secret-access-key").map(String::as_str),
            Some("secret")
        );
    }

    #[test]
    fn access_denied_closes_half_open_probe() {
        let cb = crate::circuit_breaker::CircuitBreaker::new(
            "t",
            1,
            std::time::Duration::from_millis(0),
        );
        cb.record_failure();
        assert!(cb.check().is_ok());
        assert_eq!(cb.state_label(), "half_open");
        let err: sqe_core::Result<()> =
            Err(sqe_core::SqeError::Catalog("403 Forbidden".to_string()));
        assert_eq!(
            err.as_ref().unwrap_err().error_code(),
            sqe_core::SqeErrorCode::AccessDenied
        );
        record_catalog_breaker_outcome(&cb, &err);
        assert_eq!(
            cb.state_label(),
            "closed",
            "a 403 must resolve the half-open probe, not latch it"
        );
    }

    fn five_failure_breaker() -> crate::circuit_breaker::CircuitBreaker {
        crate::circuit_breaker::CircuitBreaker::new("t", 5, std::time::Duration::from_secs(30))
    }

    fn catalog_http(status: u16) -> sqe_core::SqeError {
        sqe_core::SqeError::CatalogHttp {
            status,
            op: sqe_core::CatalogOp::LoadTable,
            body: String::new(),
        }
    }

    /// dbt's existence checks and `read_parquet` name lookups probe for
    /// objects that are missing or hidden: 404s and 403s must never lock the
    /// token out.
    #[test]
    fn not_found_and_denied_never_open_the_breaker() {
        let cb = five_failure_breaker();
        for _ in 0..20 {
            record_catalog_breaker_outcome::<()>(&cb, &Err(catalog_http(404)));
            record_catalog_breaker_outcome::<()>(&cb, &Err(catalog_http(403)));
            record_catalog_breaker_outcome::<()>(
                &cb,
                &Err(sqe_core::SqeError::with_code(
                    sqe_core::SqeErrorCode::SchemaNotFound,
                    "Namespace does not exist: cbs_silver",
                )),
            );
            record_breaker_class(&cb, BreakerFailureClass::from_http_status(400));
        }
        assert_eq!(cb.state_label(), "closed");
        assert!(cb.check().is_ok());
    }

    #[test]
    fn server_errors_and_timeouts_open_the_breaker() {
        let cb = five_failure_breaker();
        for _ in 0..5 {
            record_catalog_breaker_outcome::<()>(&cb, &Err(catalog_http(503)));
        }
        assert_eq!(cb.state_label(), "open");

        let cb = five_failure_breaker();
        for _ in 0..5 {
            record_catalog_breaker_outcome::<()>(
                &cb,
                &Err(sqe_core::SqeError::Catalog("operation timed out".to_string())),
            );
        }
        assert_eq!(cb.state_label(), "open");

        let cb = five_failure_breaker();
        for _ in 0..5 {
            record_breaker_class(&cb, BreakerFailureClass::Connection);
        }
        assert_eq!(cb.state_label(), "open");
    }

    /// The counted classes are configurable: an operator who wants missing
    /// objects to count can opt in, and an uncounted timeout records nothing
    /// (no answer) rather than a success.
    #[test]
    fn counted_classes_are_configurable() {
        let cb = five_failure_breaker();
        for _ in 0..5 {
            apply_breaker_class(&cb, BreakerFailureClass::NotFound, true);
        }
        assert_eq!(cb.state_label(), "open");

        let cb = five_failure_breaker();
        for _ in 0..4 {
            apply_breaker_class(&cb, BreakerFailureClass::ServerError, true);
        }
        // An uncounted timeout neither trips nor resets the run.
        apply_breaker_class(&cb, BreakerFailureClass::Timeout, false);
        apply_breaker_class(&cb, BreakerFailureClass::ServerError, true);
        assert_eq!(cb.state_label(), "open");

        assert!(configure_breaker_failure_classes(&["bogus".to_string()]).is_err());
    }

    #[test]
    fn breaker_subject_comes_from_the_jwt_payload() {
        use base64::Engine;
        let enc = |v: &str| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v);
        let jwt = |claims: &str| format!("{}.{}.sig", enc(r#"{"alg":"RS256"}"#), enc(claims));
        assert_eq!(
            token_subject_for_logs(&jwt(r#"{"sub":"svc-dbt","preferred_username":"dbt"}"#)),
            Some("svc-dbt".to_string())
        );
        assert_eq!(
            token_subject_for_logs(&jwt(r#"{"preferred_username":"airflow"}"#)),
            Some("airflow".to_string())
        );
        assert_eq!(token_subject_for_logs("opaque-token"), None);
    }

    /// Cross-token invalidation must evict EVERY token's entry for the table,
    /// not just one. Two users (different token fingerprints) cached the same
    /// `ns.tbl`; after a tag write both keys must be selected for eviction so
    /// the new tags are visible to all users immediately (issue: stale-tags-
    /// cross-token). Entries for other tables must be left alone. The `|`
    /// boundary must be part of the match so a table `foo` does not evict an
    /// entry for a table `barfoo` in the same namespace.
    #[test]
    fn select_keys_for_suffix_table() {
        let k = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        // (label, keys, suffix, selected keys)
        let rows: Vec<(&str, Vec<String>, &str, Vec<String>)> = vec![
            (
                // both tokens' entries for sales.orders must be selected; others untouched
                "select_keys_for_suffix_matches_all_tokens_same_table",
                k(&[
                    "tokA|sales.orders",
                    "tokB|sales.orders",
                    "tokA|sales.customers", // different table, keep
                    "tokC|other.orders",    // different namespace, keep
                ]),
                "sales.orders",
                k(&["tokA|sales.orders", "tokB|sales.orders"]),
            ),
            (
                "select_keys_for_suffix_respects_pipe_boundary",
                k(&[
                    "tokA|ns.foo",
                    "tokA|ns.barfoo", // must NOT match suffix "ns.foo"
                ]),
                "ns.foo",
                k(&["tokA|ns.foo"]),
            ),
            (
                "select_keys_for_suffix_empty_when_no_match",
                k(&["tokA|ns.other"]),
                "ns.missing",
                vec![],
            ),
        ];
        let mut failures = Vec::new();
        for (label, keys, suffix, want) in rows {
            let mut got = select_keys_for_suffix(keys, suffix);
            got.sort();
            if got != want {
                failures.push(format!("{label}: {got:?} != {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[test]
    fn rest_catalog_keys_for_token_table() {
        let k = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        // (label, keys, token fingerprint, selected keys)
        let rows: Vec<(&str, Vec<String>, &str, Vec<String>)> = vec![
            (
                "rest_catalog_keys_for_token_drops_only_that_fingerprint",
                k(&[
                    "http://polaris/a-whA-aaaabbbbccccdddd",
                    "http://polaris/a-whB-aaaabbbbccccdddd",
                    "http://polaris/a-whA-eeeeffff00001111",
                ]),
                "aaaabbbbccccdddd",
                k(&[
                    "http://polaris/a-whA-aaaabbbbccccdddd",
                    "http://polaris/a-whB-aaaabbbbccccdddd",
                ]),
            ),
            (
                "rest_catalog_keys_for_token_empty_fingerprint_is_noop",
                k(&["http://polaris/a-whA-aaaabbbbccccdddd"]),
                "",
                vec![],
            ),
        ];
        let mut failures = Vec::new();
        for (label, keys, fp, want) in rows {
            let mut got = super::rest_catalog_keys_for_token(keys, fp);
            got.sort();
            if got != want {
                failures.push(format!("{label}: {got:?} != {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[test]
    fn rest_catalog_token_fingerprint_is_16_hex_and_stable() {
        let fp = super::rest_catalog_token_fingerprint("bearer-token");
        assert_eq!(fp.len(), 16);
        assert!(fp.chars().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(fp, super::rest_catalog_token_fingerprint("bearer-token"));
        assert_ne!(fp, super::rest_catalog_token_fingerprint("other-token"));
        let key = format!("http://polaris-whA-{fp}");
        assert_eq!(
            super::rest_catalog_keys_for_token(vec![key.clone()], &fp),
            vec![key]
        );
    }

    #[tokio::test]
    async fn table_metadata_cache_separates_warehouses() {
        let ident = iceberg::TableIdent::new(
            iceberg::NamespaceIdent::new("sales".to_string()),
            "orders".to_string(),
        );
        let key_a = super::table_metadata_cache_key("tok", "warehouse_a", &ident);
        let key_b = super::table_metadata_cache_key("tok", "warehouse_b", &ident);
        assert_ne!(
            key_a, key_b,
            "the warehouse must participate in the cache key"
        );

        let cache = super::TableMetadataCache::new(30);
        cache.insert(key_a, test_table()).await;
        cache.insert(key_b, test_table()).await;

        assert!(cache
            .properties_for(Some("warehouse_a"), "sales", "orders")
            .is_some());
        assert!(cache
            .properties_for(Some("warehouse_b"), "sales", "orders")
            .is_some());
        assert!(
            cache.properties_for(None, "sales", "orders").is_none(),
            "an unqualified property lookup must fail closed when two warehouses match"
        );
    }

    #[tokio::test]
    async fn table_metadata_cache_accepts_multiple_tokens_for_same_warehouse() {
        let ident = iceberg::TableIdent::new(
            iceberg::NamespaceIdent::new("sales".to_string()),
            "orders".to_string(),
        );
        let key_alice = super::table_metadata_cache_key("tok_alice", "warehouse_a", &ident);
        let key_carol = super::table_metadata_cache_key("tok_carol", "warehouse_a", &ident);
        assert_ne!(
            key_alice, key_carol,
            "tokens must remain isolated cache entries"
        );

        let cache = super::TableMetadataCache::new(30);
        cache.insert(key_alice, test_table()).await;
        cache.insert(key_carol, test_table()).await;

        assert!(
            cache.properties_for(None, "sales", "orders").is_some(),
            "multiple principals in one warehouse must share table tag metadata"
        );
    }

    /// 303: a stale entry (past the soft TTL) held under another principal's
    /// token must never decide column masking; a fresh entry from any
    /// principal may.
    #[tokio::test]
    async fn table_metadata_cache_properties_ignore_stale_entries() {
        let ident = iceberg::TableIdent::new(
            iceberg::NamespaceIdent::new("sales".to_string()),
            "orders".to_string(),
        );
        let key_a = super::table_metadata_cache_key("tok_a", "warehouse_a", &ident);
        let key_b = super::table_metadata_cache_key("tok_b", "warehouse_a", &ident);

        let cache = super::TableMetadataCache::new(30);
        cache
            .insert_aged(
                key_a.clone(),
                test_table(),
                std::time::Duration::from_secs(31),
            )
            .await;
        assert!(
            cache
                .properties_for(Some("warehouse_a"), "sales", "orders")
                .is_none(),
            "only a stale entry exists: tag state must be UNKNOWN (fail closed)"
        );
        assert!(cache.properties_for(None, "sales", "orders").is_none());

        cache.insert(key_b, test_table()).await;
        assert!(
            cache
                .properties_for(Some("warehouse_a"), "sales", "orders")
                .is_some(),
            "a fresh entry under another token is authoritative"
        );
        assert!(cache.properties_for(None, "sales", "orders").is_some());

        let generation = cache.generation(&key_a, "sales.orders");
        cache.revalidate(&key_a, &generation).await;
        assert!(cache
            .properties_for(Some("warehouse_a"), "sales", "orders")
            .is_some());
    }

    /// #903: two principals hold fresh entries; the one validated last
    /// carries the tag another engine just committed, so it decides.
    #[tokio::test]
    async fn table_metadata_cache_properties_prefer_the_newest_entry() {
        let ident = iceberg::TableIdent::new(
            iceberg::NamespaceIdent::new("sales".to_string()),
            "orders".to_string(),
        );
        let key_old = super::table_metadata_cache_key("tok_a", "warehouse_a", &ident);
        let key_new = super::table_metadata_cache_key("tok_b", "warehouse_a", &ident);
        let cache = super::TableMetadataCache::new(30);
        let fs = iceberg::io::FileIO::new_with_fs;
        let old = test_table_with_metadata_props(fs(), &[("tag", "old")]);
        let new = test_table_with_metadata_props(fs(), &[("tag", "new")]);
        let age = std::time::Duration::from_secs(10);
        cache.insert_aged(key_old, old, age).await;
        cache.insert(key_new, new).await;
        for warehouse in [Some("warehouse_a"), None] {
            let props = cache.properties_for(warehouse, "sales", "orders").unwrap();
            let tag = props.get("tag").map(String::as_str);
            assert_eq!(tag, Some("new"), "{warehouse:?}");
        }
    }

    /// Issue #240: the REST catalog cache must hold well beyond the old cap of
    /// 100 so concurrent user-token-warehouse triples stop evicting each other
    /// and re-paying the ~250 ms `/v1/config` + `list_namespaces` rebuild. We
    /// build a moka cache with the same capacity constant and confirm it
    /// retains far more than 100 keys.
    #[tokio::test]
    async fn rest_catalog_cache_holds_well_beyond_100_keys() {
        let cache: moka::future::Cache<String, u64> = moka::future::Cache::builder()
            .max_capacity(REST_CATALOG_CACHE_MAX_CAPACITY)
            .time_to_live(std::time::Duration::from_secs(300))
            .build();

        for i in 0..500u64 {
            cache.insert(format!("url-wh-token-{i}"), i).await;
        }
        cache.run_pending_tasks().await;

        assert!(
            cache.entry_count() > 100,
            "cache should retain far more than the old cap of 100, got {}",
            cache.entry_count()
        );
    }

    /// Review 301: 10,000 rotated tokens against one catalog must not leave
    /// 10,000 breakers behind. With a short idle window the registry drains to
    /// zero once nothing touches it, and a later lookup simply rebuilds one.
    #[tokio::test]
    async fn user_circuit_breakers_drain_after_idle() {
        let registry = super::UserCircuitBreakers::new(
            std::time::Duration::from_millis(50),
            super::USER_CIRCUIT_BREAKER_MAX_CAPACITY,
        );
        for i in 0..10_000u32 {
            registry.get_or_create(&format!("{i:016x}"), "http://polaris:8181");
        }
        registry.run_pending_tasks();
        assert!(
            registry.entry_count() <= super::USER_CIRCUIT_BREAKER_MAX_CAPACITY,
            "registry exceeded its cap: {}",
            registry.entry_count()
        );
        assert!(registry.entry_count() > 0);

        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        registry.run_pending_tasks();
        assert_eq!(
            registry.entry_count(),
            0,
            "idle breakers must be evicted, {} remain",
            registry.entry_count()
        );

        let again = registry.get_or_create("0000000000000001", "http://polaris:8181");
        assert_eq!(again.state_code(), 0, "a rebuilt breaker starts closed");
    }

    /// Token invalidation drops that token's breakers on every catalog and
    /// leaves other tokens alone.
    #[test]
    fn user_circuit_breakers_evict_token_is_scoped() {
        let registry = super::UserCircuitBreakers::new(
            std::time::Duration::from_secs(300),
            super::USER_CIRCUIT_BREAKER_MAX_CAPACITY,
        );
        registry.get_or_create("aaaa", "http://a");
        registry.get_or_create("aaaa", "http://b");
        registry.get_or_create("bbbb", "http://a");
        registry.run_pending_tasks();
        assert_eq!(registry.entry_count(), 3);

        assert_eq!(registry.evict_token("aaaa"), 2);
        assert_eq!(registry.evict_token(""), 0);
        registry.run_pending_tasks();
        assert_eq!(registry.entry_count(), 1);
    }

    /// The exported gauges roll per-token breakers up per catalog: worst
    /// state and open count, with no token in sight.
    #[test]
    fn user_circuit_breakers_aggregate_per_catalog() {
        let registry = super::UserCircuitBreakers::new(
            std::time::Duration::from_secs(300),
            super::USER_CIRCUIT_BREAKER_MAX_CAPACITY,
        );
        let healthy = registry.get_or_create("t1", "http://polaris");
        let tripped = registry.get_or_create("t2", "http://polaris");
        let other = registry.get_or_create("t3", "http://nessie");
        for _ in 0..5 {
            tripped.record_failure();
            other.record_failure();
        }
        assert_eq!(healthy.state_code(), 0);
        assert_eq!(tripped.state_code(), 2);

        assert_eq!(registry.aggregate_for_catalog("http://polaris"), (2, 1));
        assert_eq!(registry.aggregate_for_catalog("http://nessie"), (2, 1));
        assert_eq!(registry.aggregate_for_catalog("http://unknown"), (0, 0));
    }

    /// The metric label is the configured endpoint (or warehouse), never the
    /// breaker name that carries the token fingerprint.
    #[test]
    fn breaker_metric_label_never_contains_fingerprint() {
        let fp = super::rest_catalog_token_fingerprint("some-bearer-token");
        let catalog =
            SessionCatalog::unconfigured(&sqe_core::config::StorageConfig::default(), None);
        let label = catalog.breaker_metric_catalog().to_string();
        assert!(!label.contains(&fp));
        assert!(!label.contains(catalog.circuit_breaker.name()));
        assert!(catalog.circuit_breaker.name().contains("unconfigured"));
    }

    /// Review 300: the shared client carries both deadlines; zero is clamped
    /// rather than meaning "no deadline".
    #[test]
    fn build_catalog_http_client_accepts_zero_by_clamping() {
        let _client = super::build_catalog_http_client(0, 0);
        let _client = super::build_catalog_http_client(
            sqe_core::config::default_catalog_request_timeout_secs(),
            sqe_core::config::default_catalog_connect_timeout_secs(),
        );
    }

    /// Review 307: a successful `HEAD` is reused for the recheck window, so a
    /// burst of fresh-hit lookups on one (token, table) pays one round trip;
    /// a zero window never caches; a single-key `invalidate` (the denial
    /// path) and `invalidate_all` both drop the authorization.
    #[tokio::test]
    async fn authorization_recheck_window_is_honoured() {
        let key = "tokenA|wh|ns.t1";

        let disabled = TableMetadataCache::new(60);
        disabled.mark_authorized(key).await;
        assert!(
            !disabled.authorization_fresh(key).await,
            "zero window must re-check on every lookup"
        );

        let cache = TableMetadataCache::new(60).with_authorization_recheck(10);
        assert!(
            !cache.authorization_fresh(key).await,
            "never authorized yet"
        );
        cache.mark_authorized(key).await;
        assert!(cache.authorization_fresh(key).await);
        assert!(
            !cache.authorization_fresh("tokenB|wh|ns.t1").await,
            "another principal's bearer is never covered"
        );

        cache.invalidate(key).await;
        assert!(
            !cache.authorization_fresh(key).await,
            "a denial evicts the cached authorization"
        );

        cache.mark_authorized(key).await;
        cache.invalidate_all().await;
        assert!(!cache.authorization_fresh(key).await);
    }

    /// #816: 1,000 entries cached at one instant do not all go stale at once.
    /// Each key's soft TTL falls in [0.8, 1.0] of the configured one, spread
    /// so that no 2 s slice of that 20 s window holds more than 15% of the
    /// keys (10% is even),
    /// and never beyond the configured TTL (the policy-tag path reads only
    /// fresh entries).
    #[tokio::test]
    async fn entries_cached_together_go_stale_spread_out() {
        let ttl = std::time::Duration::from_secs(100);
        let cache = TableMetadataCache::new(100);
        let keys: Vec<String> = (0..1000).map(|i| format!("tok{i}|wh|ns.t{i}")).collect();

        let mut buckets = [0usize; 10];
        for key in &keys {
            let own = cache.soft_ttl_for(key);
            assert!(own <= ttl && own > ttl.mul_f64(0.8), "{key}: {own:?}");
            let slot = ((ttl - own).as_secs_f64() / 2.0) as usize;
            buckets[slot.min(9)] += 1;
        }
        assert!(buckets.iter().all(|&n| n <= 150), "expiry clustered: {buckets:?}");

        // The same through the read path: every entry 90 s old, so roughly
        // half are still fresh and half revalidate, instead of all of them.
        for key in &keys {
            cache
                .insert_aged(key.clone(), test_table(), std::time::Duration::from_secs(90))
                .await;
        }
        let mut fresh = 0;
        for key in &keys {
            if cache.get_fresh(key).await.is_some() {
                fresh += 1;
            }
        }
        assert!((300..=700).contains(&fresh), "fresh at 0.9 x TTL: {fresh}");
    }

    /// Minimal in-memory `Table` for cache tests: a valid v1 metadata document
    /// plus a filesystem `FileIO`. `disable_cache()` skips the per-table
    /// `ObjectCache` (no I/O). Identifier is required by the builder but the
    /// cache is keyed by the string we pass to `insert`, so its value is
    /// irrelevant to what we assert.
    pub(super) fn test_table() -> iceberg::table::Table {
        test_table_with_file_io(iceberg::io::FileIO::new_with_fs())
    }

    /// [`test_table`] whose FileIO carries `props` (e.g. vended keys).
    pub(super) fn test_table_with_props(props: &[(&str, &str)]) -> iceberg::table::Table {
        let factory = std::sync::Arc::new(iceberg::io::LocalFsStorageFactory);
        let file_io = iceberg::io::FileIOBuilder::new(factory)
            .with_props(props.iter().map(|(k, v)| (k.to_string(), v.to_string())))
            .build();
        test_table_with_file_io(file_io)
    }

    fn test_table_with_file_io(file_io: iceberg::io::FileIO) -> iceberg::table::Table {
        test_table_with_metadata_props(file_io, &[])
    }

    /// [`test_table`] whose metadata carries `props` (e.g. column tags).
    fn test_table_with_metadata_props(
        file_io: iceberg::io::FileIO,
        props: &[(&str, &str)],
    ) -> iceberg::table::Table {
        const META_V1: &str = r#"{
            "format-version": 1,
            "table-uuid": "d20125c8-7284-442c-9aea-15fee620737c",
            "location": "s3://bucket/test/location",
            "last-updated-ms": 1602638573874,
            "last-column-id": 1,
            "schema": {
                "type": "struct",
                "fields": [{"id": 1, "name": "x", "required": true, "type": "long"}]
            },
            "partition-spec": [],
            "properties": {},
            "current-snapshot-id": -1,
            "snapshots": []
        }"#;
        let mut json: serde_json::Value = serde_json::from_str(META_V1).unwrap();
        for (k, v) in props {
            json["properties"][*k] = serde_json::Value::from(*v);
        }
        let metadata: iceberg::spec::TableMetadata = serde_json::from_value(json).unwrap();
        iceberg::table::Table::builder()
            .runtime(iceberg::Runtime::current())
            .metadata(metadata)
            .identifier(TableIdent::new(
                NamespaceIdent::new("ns".to_string()),
                "t".to_string(),
            ))
            .file_io(file_io)
            .disable_cache()
            .build()
            .unwrap()
    }

    /// `invalidate_all` must evict EVERY entry, across all token fingerprints
    /// and tables -- the process-global drop the admin catalog-refresh endpoint
    /// relies on so an out-of-band catalog rebind is visible on the next read
    /// instead of surviving the 1 hour hard TTL.
    #[tokio::test]
    async fn invalidate_all_evicts_every_table_entry() {
        let cache = TableMetadataCache::new(60);
        cache.insert("tokenA|ns.t1".to_string(), test_table()).await;
        cache.insert("tokenB|ns.t2".to_string(), test_table()).await;
        assert!(cache.get_fresh("tokenA|ns.t1").await.is_some());
        assert!(cache.get_fresh("tokenB|ns.t2").await.is_some());

        cache.invalidate_all().await;

        assert!(
            cache.get_fresh("tokenA|ns.t1").await.is_none(),
            "entry under token A survived global invalidation"
        );
        assert!(
            cache.get_fresh("tokenB|ns.t2").await.is_none(),
            "entry under token B survived global invalidation"
        );
        assert_eq!(
            cache.entry_count(),
            0,
            "cache should be empty after invalidate_all"
        );
    }

    /// A zero-TTL (disabled) cache never stores entries, so `invalidate_all` is
    /// a safe no-op rather than a panic.
    #[tokio::test]
    async fn invalidate_all_on_disabled_cache_is_noop() {
        let cache = TableMetadataCache::new(0);
        cache.insert("tokenA|ns.t1".to_string(), test_table()).await;
        cache.invalidate_all().await;
        assert_eq!(cache.entry_count(), 0);
    }

    fn expires_in(secs: i64) -> String {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        (now_ms + secs * 1000).to_string()
    }

    /// Vended credentials inside the refresh margin are never served from the
    /// cache, fresh OR stale: a stale hit would be revalidated with a 304 and
    /// handed back with dead keys. The entry is dropped so the next lookup
    /// reloads the table (and gets new keys).
    #[tokio::test]
    async fn cached_table_with_expiring_vended_credentials_is_not_served() {
        let cache = TableMetadataCache::new(60);
        let soon = expires_in(30);
        let expiring = test_table_with_props(&[
            ("s3.access-key-id", "VENDED"),
            ("s3.session-token", "tok"),
            ("s3.session-token-expires-at-ms", &soon),
        ]);
        cache
            .insert_with_etag("tok|wh|ns.t".to_string(), expiring, Some("e1".into()))
            .await;
        // 30 s left on a token obtained now: the deadline is half-life (15 s),
        // so it is still usable.
        assert!(cache.get_fresh("tok|wh|ns.t").await.is_some());

        let past = expires_in(-1);
        let expired = test_table_with_props(&[("s3.session-token-expires-at-ms", &past)]);
        let key = "tok|wh|ns.t".to_string();
        cache
            .insert_with_etag(key.clone(), expired.clone(), Some("e1".into()))
            .await;
        assert!(cache.get_fresh("tok|wh|ns.t").await.is_none());
        cache
            .insert_with_etag(key, expired, Some("e1".into()))
            .await;
        assert!(
            cache.get_stale("tok|wh|ns.t").await.is_none(),
            "an ETag revalidation must not resurrect expired keys"
        );
        cache.inner.run_pending_tasks().await;
        assert_eq!(cache.entry_count(), 0, "the expired entry is evicted");
    }

    /// Hour-long credentials are cached normally until the refresh margin;
    /// static keys (no expiry) are unaffected.
    #[tokio::test]
    async fn long_lived_and_static_credentials_are_cached() {
        let cache = TableMetadataCache::new(60);
        let hour = expires_in(3600);
        let vended = test_table_with_props(&[("s3.session-token-expires-at-ms", &hour)]);
        cache.insert("a|wh|ns.t".to_string(), vended).await;
        assert!(cache.get_fresh("a|wh|ns.t").await.is_some());
        assert!(cache.get_stale("a|wh|ns.t").await.is_some());

        // Inside the 5-minute margin of an hour-long token: refreshed.
        let entry = cache.inner.get("a|wh|ns.t").await.unwrap();
        let mut entry = entry.clone();
        entry.credentials_usable_until =
            Some(std::time::SystemTime::now() - std::time::Duration::from_secs(1));
        cache.inner.insert("a|wh|ns.t".to_string(), entry).await;
        assert!(cache.get_fresh("a|wh|ns.t").await.is_none());

        let static_keys = test_table_with_props(&[("s3.access-key-id", "STATIC")]);
        cache.insert("b|wh|ns.t".to_string(), static_keys).await;
        assert!(cache.get_fresh("b|wh|ns.t").await.is_some());
    }

    use super::{NamespaceIdent, TableIdent, TableMetadataCache};

    /// Shape 1 (typed ErrorResponse/ErrorModel path): the status only
    /// survives as a `code` context entry on a DataInvalid error.
    /// Shape 2 (wrapped raw HTTP status, `deserialize_unexpected_catalog_error`).
    /// Timeout- and 5xx-shaped errors must NOT read as forbidden: the
    /// visibility probe propagates them so the listing fails (#401).
    #[test]
    fn iceberg_error_is_forbidden_table() {
        let unexpected = |msg: &str, status: Option<&str>| {
            let e = iceberg::Error::new(iceberg::ErrorKind::Unexpected, msg.to_string());
            match status {
                Some(s) => e.with_context("status", s),
                None => e,
            }
        };
        let rows: Vec<(&str, iceberg::Error, bool)> = vec![
            (
                "forbidden_detected_on_typed_error_response_shape",
                iceberg::Error::new(iceberg::ErrorKind::DataInvalid, "Not authorized")
                    .with_context("type", "NotAuthorizedException")
                    .with_context("code", "403"),
                true,
            ),
            (
                "forbidden_detected_on_wrapped_http_status_shape",
                unexpected(
                    "Received response with unexpected status code",
                    Some("403 Forbidden"),
                ),
                true,
            ),
            (
                "timeout_and_5xx_shapes_are_not_forbidden (timeout)",
                unexpected("error sending request: operation timed out", None),
                false,
            ),
            (
                "timeout_and_5xx_shapes_are_not_forbidden (500)",
                unexpected(
                    "Received response with unexpected status code",
                    Some("500 Internal Server Error"),
                ),
                false,
            ),
            (
                "timeout_and_5xx_shapes_are_not_forbidden (401)",
                unexpected(
                    "Received response with unexpected status code",
                    Some("401 Unauthorized"),
                ),
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, e, want) in rows {
            if iceberg_error_is_forbidden(&e) != want {
                failures.push(format!("{label}: expected forbidden = {want}"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// A 403 whose status shows only in the Debug rendering (not the Display
    /// string the message-based classifier sees) must still be classified
    /// AccessDenied, so metadata-sweep enumerators skip it quietly (#318).
    /// Polaris' typed `not authorized for op 'LIST_TABLES'` answer carries the
    /// 403 in a context entry; it must classify as AccessDenied too. A genuine
    /// failure (5xx / timeout) is NOT forbidden: enumerators still surface it
    /// (WARN), they do not silently drop the namespace. A table whose name
    /// contains "forbidden" with a 500 must not classify as AccessDenied:
    /// status is the only signal (finding 305).
    #[test]
    fn classify_iceberg_catalog_error_table() {
        use sqe_core::SqeErrorCode;
        // (label, error, operation, forbidden, exact error code if pinned,
        // whether the client message must carry "403")
        type Row<'a> = (
            &'a str,
            iceberg::Error,
            &'a str,
            bool,
            Option<SqeErrorCode>,
            bool,
        );
        let rows: Vec<Row> = vec![
            (
                "classify_iceberg_catalog_error_marks_forbidden_as_access_denied",
                iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "Received response with unexpected status code",
                )
                .with_context("status", "403 Forbidden"),
                "Failed to list tables",
                true,
                Some(SqeErrorCode::AccessDenied),
                true,
            ),
            (
                "classify_iceberg_catalog_error_handles_polaris_not_authorized_shape",
                iceberg::Error::new(
                    iceberg::ErrorKind::DataInvalid,
                    "Principal 'energyco-viewer' is not authorized for op 'LIST_TABLES' on namespace ontology",
                )
                .with_context("type", "NotAuthorizedException")
                .with_context("code", "403"),
                "Failed to list tables",
                true,
                None,
                false,
            ),
            (
                "classify_iceberg_catalog_error_keeps_server_errors_non_forbidden",
                iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "Received response with unexpected status code",
                )
                .with_context("status", "500 Internal Server Error"),
                "Failed to list tables",
                false,
                Some(SqeErrorCode::CatalogUnavailable),
                false,
            ),
            // #522
            (
                "classify_iceberg_does_not_match_forbidden_in_table_name",
                iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "Failed to load table forbidden_words",
                )
                .with_context("status", "500 Internal Server Error"),
                "load table forbidden_words",
                false,
                Some(SqeErrorCode::CatalogUnavailable),
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, e, op, forbidden, code, carries_403) in rows {
            let wrapped = super::classify_iceberg_catalog_error(op, e);
            if let Some(code) = code {
                if wrapped.error_code() != code {
                    failures.push(format!("{label}: error code {:?}", wrapped.error_code()));
                }
            }
            if carries_403 && !wrapped.client_message().contains("403") {
                failures.push(format!(
                    "{label}: client message should carry the typed status, got {}",
                    wrapped.client_message()
                ));
            }
            if super::listing_error_is_forbidden(&wrapped) != forbidden {
                failures.push(format!("{label}: expected forbidden = {forbidden}"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// #401: a successful probe is visible; 403 hides the name; timeout/5xx
    /// propagate so the listing fails instead of leaking the name.
    #[test]
    fn namespace_visible_from_probe_table() {
        use sqe_core::SqeErrorCode;
        enum Want {
            Visible(bool),
            ErrNot(SqeErrorCode),
            ErrIs(SqeErrorCode),
        }
        use Want::*;
        let rows: Vec<(&str, Result<(), iceberg::Error>, Want)> = vec![
            (
                "namespace_visible_from_probe_ok_is_true",
                Ok(()),
                Visible(true),
            ),
            (
                "namespace_visible_from_probe_403_is_false",
                Err(iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "Received response with unexpected status code",
                )
                .with_context("status", "403 Forbidden")),
                Visible(false),
            ),
            (
                "namespace_visible_from_probe_timeout_propagates",
                Err(iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "error sending request: operation timed out",
                )),
                ErrNot(SqeErrorCode::AccessDenied),
            ),
            // #413
            (
                "namespace_visible_from_probe_5xx_propagates",
                Err(iceberg::Error::new(
                    iceberg::ErrorKind::Unexpected,
                    "Received response with unexpected status code",
                )
                .with_context("status", "500 Internal Server Error")),
                ErrIs(SqeErrorCode::CatalogUnavailable),
            ),
        ];
        let mut failures = Vec::new();
        for (label, probe, want) in rows {
            match (super::namespace_visible_from_probe::<()>(probe), want) {
                (Ok(v), Visible(w)) => {
                    if v != w {
                        failures.push(format!("{label}: visible = {v}"));
                    }
                }
                (Err(e), ErrNot(c)) => {
                    if e.error_code() == c {
                        failures.push(format!("{label}: must not be {c:?}"));
                    }
                }
                (Err(e), ErrIs(c)) => {
                    if e.error_code() != c {
                        failures.push(format!("{label}: error code {:?}", e.error_code()));
                    }
                }
                (Ok(v), _) => failures.push(format!(
                    "{label}: must fail the listing, not keep the name (visible = {v})"
                )),
                (Err(e), Visible(_)) => failures.push(format!("{label}: unexpected error {e}")),
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// sqe#803: the bridge used to drop the status, leaving the commit retry
    /// to find "status: 401" in the text. It now carries it as context too,
    /// and the SQE text is unchanged.
    #[test]
    fn bridge_error_carries_the_catalog_http_status() {
        let e = iceberg::Error::new(
            iceberg::ErrorKind::Unexpected,
            "Received response with unexpected status code",
        )
        .with_context("status", "401 Unauthorized");
        let sqe = super::classify_iceberg_catalog_error("Failed to load table", e);
        let bridged = super::bridge_error(sqe);
        assert_eq!(bridged.http_status(), Some(401));
        assert!(
            bridged
                .message()
                .starts_with("Catalog HTTP 401 (other): Failed to load table: "),
            "{bridged}"
        );
        assert!(
            bridged.to_string().contains("status: 401 Unauthorized"),
            "{bridged}"
        );

        let other = super::bridge_error(sqe_core::SqeError::Catalog("boom".into()));
        assert_eq!(other.http_status(), None);
        assert_eq!(other.message(), "Catalog error: boom");
    }
}

/// Invalidation-scope (architecture review 302) and insert-fencing
/// (architecture review 304) tests.
///
/// Two token fingerprints cache the same table throughout: the whole point of
/// both findings is what happens to the OTHER principal's copy.
#[cfg(test)]
mod invalidation_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::cache_capacity_tests::test_table;
    use super::{
        rest_catalog_token_fingerprint, table_metadata_cache_key, SessionCatalog,
        TableMetadataCache,
    };

    const WAREHOUSE: &str = "test-warehouse";
    const NS: &str = "sales";
    const SUFFIX: &str = "sales.orders";
    /// Some other principal's cached copy of the same table.
    const OTHER_TOKEN: &str = "fingerprint_of_another_user";

    fn orders() -> TableIdent {
        TableIdent::new(NamespaceIdent::new(NS.to_string()), "orders".to_string())
    }

    fn orders_v2() -> TableIdent {
        TableIdent::new(NamespaceIdent::new(NS.to_string()), "orders_v2".to_string())
    }

    fn key_for(fingerprint: &str, ident: &TableIdent) -> String {
        table_metadata_cache_key(fingerprint, WAREHOUSE, ident)
    }

    fn unsupported<T>() -> iceberg::Result<T> {
        Err(iceberg::Error::new(
            iceberg::ErrorKind::FeatureUnsupported,
            "not exercised by the invalidation tests",
        ))
    }

    /// Catalog backend stub. Mutations succeed without a server so the bridge's
    /// eviction can be asserted per DDL verb, and `load_table` can be held open
    /// so an invalidation can be made to land strictly inside a load.
    #[derive(Debug, Default)]
    struct StubCatalog {
        block_load: bool,
        /// Fired as `load_table` enters, before it blocks.
        entered: tokio::sync::Notify,
        /// Awaited by a blocking `load_table` before it returns.
        release: tokio::sync::Notify,
    }

    impl StubCatalog {
        fn blocking() -> Self {
            Self {
                block_load: true,
                ..Self::default()
            }
        }
    }

    #[async_trait::async_trait]
    impl Catalog for StubCatalog {
        async fn list_namespaces(
            &self,
            _parent: Option<&NamespaceIdent>,
        ) -> iceberg::Result<Vec<NamespaceIdent>> {
            Ok(Vec::new())
        }

        async fn create_namespace(
            &self,
            _namespace: &NamespaceIdent,
            _properties: HashMap<String, String>,
        ) -> iceberg::Result<iceberg::Namespace> {
            unsupported()
        }

        async fn get_namespace(
            &self,
            _namespace: &NamespaceIdent,
        ) -> iceberg::Result<iceberg::Namespace> {
            unsupported()
        }

        async fn namespace_exists(&self, _namespace: &NamespaceIdent) -> iceberg::Result<bool> {
            Ok(true)
        }

        async fn update_namespace(
            &self,
            _namespace: &NamespaceIdent,
            _properties: HashMap<String, String>,
        ) -> iceberg::Result<()> {
            unsupported()
        }

        async fn drop_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<()> {
            unsupported()
        }

        async fn list_tables(
            &self,
            _namespace: &NamespaceIdent,
        ) -> iceberg::Result<Vec<TableIdent>> {
            Ok(Vec::new())
        }

        async fn create_table(
            &self,
            _namespace: &NamespaceIdent,
            _creation: TableCreation,
        ) -> iceberg::Result<iceberg::table::Table> {
            Ok(test_table())
        }

        async fn load_table(&self, _table: &TableIdent) -> iceberg::Result<iceberg::table::Table> {
            if self.block_load {
                self.entered.notify_one();
                self.release.notified().await;
            }
            Ok(test_table())
        }

        async fn drop_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
            Ok(())
        }

        async fn purge_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
            Ok(())
        }

        async fn table_exists(&self, _table: &TableIdent) -> iceberg::Result<bool> {
            Ok(true)
        }

        async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> iceberg::Result<()> {
            Ok(())
        }

        async fn register_table(
            &self,
            _table: &TableIdent,
            _metadata_location: String,
        ) -> iceberg::Result<iceberg::table::Table> {
            Ok(test_table())
        }

        async fn update_table(
            &self,
            _commit: iceberg::TableCommit,
        ) -> iceberg::Result<iceberg::table::Table> {
            Ok(test_table())
        }
    }

    /// A cache holding `idents` under the writer's fingerprint AND under a
    /// second principal's, which is the copy every one of these tests is about.
    async fn cache_with_two_tokens(writer: &str, idents: &[TableIdent]) -> TableMetadataCache {
        let cache = TableMetadataCache::new(300);
        for ident in idents {
            cache.insert(key_for(writer, ident), test_table()).await;
            cache
                .insert(key_for(OTHER_TOKEN, ident), test_table())
                .await;
            // Guard against a vacuous assertion later: an eviction can only be
            // proved by entries that were really there to begin with.
            assert!(
                cache.get_fresh(&key_for(writer, ident)).await.is_some(),
                "seeding the writer's entry for {ident} failed"
            );
            assert!(
                cache
                    .get_fresh(&key_for(OTHER_TOKEN, ident))
                    .await
                    .is_some(),
                "seeding the other principal's entry for {ident} failed"
            );
        }
        cache
    }

    async fn assert_evicted_for_both_tokens(
        cache: &TableMetadataCache,
        writer: &str,
        ident: &TableIdent,
    ) {
        assert!(
            cache.get_fresh(&key_for(writer, ident)).await.is_none(),
            "the committer's own entry for {ident} survived"
        );
        assert!(
            cache
                .get_fresh(&key_for(OTHER_TOKEN, ident))
                .await
                .is_none(),
            "another principal's entry for {ident} survived: they keep planning \
             against pre-commit metadata until the soft TTL (finding 302)"
        );
    }

    fn bridged(
        backend: Arc<dyn Catalog>,
        cache: TableMetadataCache,
        fingerprint: &str,
    ) -> Arc<super::SessionCatalogBridge> {
        let session = Arc::new(SessionCatalog::for_test_with_backend(
            backend,
            cache,
            fingerprint,
        ));
        session.as_catalog()
    }

    fn creation(name: &str) -> TableCreation {
        TableCreation::builder()
            .name(name.to_string())
            .schema(test_table().metadata().current_schema().as_ref().clone())
            .build()
    }

    #[derive(Clone, Copy)]
    enum BridgeVerb {
        Create,
        Drop,
        Rename,
        Register,
    }

    /// Every DDL verb through the bridge evicts the table for every token
    /// (finding 302): the committer's own entry and another principal's.
    #[tokio::test]
    async fn bridge_ddl_evicts_every_token() {
        use BridgeVerb::*;
        // (label, verb, committer token, idents seeded and expected evicted)
        let rows: Vec<(&str, BridgeVerb, &str, Vec<TableIdent>)> = vec![
            (
                "bridge_create_table_evicts_every_token",
                Create,
                "tok_create",
                vec![orders()],
            ),
            (
                "bridge_drop_table_evicts_every_token",
                Drop,
                "tok_drop",
                vec![orders()],
            ),
            (
                "bridge_rename_table_evicts_every_token_for_source_and_destination",
                Rename,
                "tok_rename",
                vec![orders(), orders_v2()],
            ),
            (
                "bridge_register_table_evicts_every_token",
                Register,
                "tok_register",
                vec![orders()],
            ),
        ];
        let mut failures = Vec::new();
        for (label, verb, token, idents) in rows {
            let cache = cache_with_two_tokens(token, &idents).await;
            let bridge = bridged(Arc::new(StubCatalog::default()), cache.clone(), token);
            match verb {
                Create => {
                    bridge
                        .create_table(&NamespaceIdent::new(NS.to_string()), creation("orders"))
                        .await
                        .expect("stub create_table succeeds");
                }
                Drop => {
                    bridge
                        .drop_table(&orders())
                        .await
                        .expect("stub drop_table succeeds");
                }
                Rename => {
                    bridge
                        .rename_table(&orders(), &orders_v2())
                        .await
                        .expect("stub rename_table succeeds");
                }
                Register => {
                    bridge
                        .register_table(&orders(), "s3://bucket/meta.json".to_string())
                        .await
                        .expect("stub register_table succeeds");
                }
            }
            for ident in &idents {
                if cache.get_fresh(&key_for(token, ident)).await.is_some() {
                    failures.push(format!(
                        "{label}: the committer's own entry for {ident} survived"
                    ));
                }
                if cache
                    .get_fresh(&key_for(OTHER_TOKEN, ident))
                    .await
                    .is_some()
                {
                    failures.push(format!(
                        "{label}: another principal's entry for {ident} survived: they keep \
                         planning against pre-commit metadata until the soft TTL (finding 302)"
                    ));
                }
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[tokio::test]
    async fn bridge_update_table_evicts_every_token() {
        // `update_table` already evicted all tokens before finding 302; the
        // test pins the behaviour the other four verbs were aligned to.
        let cache = cache_with_two_tokens("tok_update", &[orders()]).await;
        let session = Arc::new(SessionCatalog::for_test_with_backend(
            Arc::new(StubCatalog::default()),
            cache.clone(),
            "tok_update",
        ));

        session.invalidate_table_all_tokens(&orders()).await;

        assert_evicted_for_both_tokens(&cache, "tok_update", &orders()).await;
    }

    /// Schema evolution (`ALTER TABLE ADD/DROP/RENAME COLUMN`, `SET
    /// TBLPROPERTIES`) used to evict only the committer's key, so the author
    /// saw the new column and everybody else got "column not found".
    #[tokio::test]
    async fn commit_schema_update_evicts_every_token() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/test-warehouse/namespaces/sales/tables/orders"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .mount(&server)
            .await;

        let bearer = "commit-schema-update-token";
        let fingerprint = rest_catalog_token_fingerprint(bearer);
        let cache = cache_with_two_tokens(&fingerprint, &[orders()]).await;

        let session = SessionCatalog::new(
            &server.uri(),
            WAREHOUSE,
            bearer,
            &sqe_core::config::StorageConfig::default(),
            Some(cache.clone()),
            None,
            None,
            false,
        )
        .await
        .expect("construct session catalog");

        session
            .commit_schema_update(&orders(), Vec::new(), Vec::new())
            .await
            .expect("mocked commit succeeds");

        assert_evicted_for_both_tokens(&cache, &fingerprint, &orders()).await;
    }

    /// Finding 304, the case the eviction alone cannot cover: while the reader
    /// is inside the catalog fetch there is no entry for the writer's eviction
    /// to remove, so only the generation fence can stop the pre-commit snapshot
    /// from being stored and marked fresh for a whole soft TTL. The row without
    /// an invalidation is the positive control: the identical blocked load
    /// DOES populate the cache. Without it, an eviction assertion would pass
    /// just as happily against a load that never caches.
    #[tokio::test]
    async fn load_blocked_generation_table() {
        // (label, token, whether the table is invalidated while the load is blocked)
        let rows = [
            (
                "load_blocked_without_an_invalidation_populates_the_cache",
                "tok_unblocked",
                false,
            ),
            (
                "load_blocked_across_an_invalidation_does_not_repopulate_the_cache",
                "tok_blocked",
                true,
            ),
        ];
        let mut failures = Vec::new();
        for (label, token, invalidate) in rows {
            let cache = TableMetadataCache::new(300);
            let stub = Arc::new(StubCatalog::blocking());
            let session = Arc::new(SessionCatalog::for_test_with_backend(
                stub.clone(),
                cache.clone(),
                token,
            ));
            let key = key_for(token, &orders());

            let loader = {
                let session = Arc::clone(&session);
                tokio::spawn(async move { session.load_table(&orders()).await })
            };

            // The load is now inside the backend fetch, holding the pre-commit
            // metadata it is about to return.
            stub.entered.notified().await;
            if invalidate {
                cache.invalidate_table_all_tokens(SUFFIX).await;
            }
            stub.release.notify_one();

            loader
                .await
                .expect("loader task")
                .expect("the blocked load still answers its own caller");

            if invalidate {
                if cache.get_fresh(&key).await.is_some() {
                    failures.push(format!(
                        "{label}: a load that started before the commit repopulated the cache \
                         with pre-commit metadata (finding 304)"
                    ));
                }
                if cache.get_stale(&key).await.is_some() {
                    failures.push(format!(
                        "{label}: the stale copy is what ETag revalidation would rebuild from"
                    ));
                }
            } else if cache.get_fresh(&key).await.is_none() {
                failures.push(format!(
                    "{label}: the load path must cache when nothing invalidated"
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// Control for the fenced-insert tests: the unfenced primitive — what the
    /// load path called before finding 304 — puts the evicted entry straight
    /// back and stamps it fresh. Without this, "the entry is gone" could pass
    /// against a cache that simply never stores anything.
    #[tokio::test]
    async fn unfenced_insert_after_an_invalidation_resurrects_the_entry() {
        let cache = TableMetadataCache::new(300);
        let key = key_for("tok_unfenced", &orders());

        cache.invalidate_table_all_tokens(SUFFIX).await;
        cache
            .insert_with_etag(key.clone(), test_table(), None)
            .await;

        assert!(
            cache.get_fresh(&key).await.is_some(),
            "the unfenced insert is the behaviour finding 304 is about; if this \
             stops resurrecting the entry the fenced tests prove nothing"
        );
    }

    /// Control for the all-token eviction tests: evicting one key — what every
    /// commit path did before finding 302 — leaves the other principal's copy
    /// in place.
    #[tokio::test]
    async fn single_key_invalidate_leaves_other_principals_cached() {
        let cache = cache_with_two_tokens("tok_single", &[orders()]).await;

        cache.invalidate(&key_for("tok_single", &orders())).await;

        assert!(
            cache
                .get_fresh(&key_for("tok_single", &orders()))
                .await
                .is_none(),
            "the targeted key must go"
        );
        assert!(
            cache
                .get_fresh(&key_for(OTHER_TOKEN, &orders()))
                .await
                .is_some(),
            "single-key eviction leaving other principals cached is the \
             behaviour finding 302 is about"
        );
    }

    #[derive(Clone, Copy)]
    enum FenceAction {
        Nothing,
        /// The authorization-revoke path: one principal's entry, dropped
        /// because their vended credentials are no longer valid.
        InvalidateKey,
        /// An admin catalog refresh must not be undone by a load already in flight.
        InvalidateAll,
        /// Nothing cached yet: exactly the window the all-token eviction scan
        /// cannot see.
        Commit,
    }

    #[tokio::test]
    async fn fenced_insert_table() {
        use FenceAction::*;
        // (label, token, what happens after the generation is read, whether
        // the fenced insert must be accepted)
        let rows = [
            (
                "fenced_insert_on_a_cold_key_is_refused_after_a_commit",
                "tok_cold",
                Commit,
                false,
            ),
            (
                "fenced_insert_is_refused_after_a_single_key_invalidate",
                "tok_revoked",
                InvalidateKey,
                false,
            ),
            (
                "fenced_insert_is_refused_after_invalidate_all",
                "tok_refresh",
                InvalidateAll,
                false,
            ),
            // The fence must not block the ordinary path.
            (
                "fenced_insert_succeeds_when_nothing_was_invalidated",
                "tok_quiet",
                Nothing,
                true,
            ),
        ];
        let mut failures = Vec::new();
        for (label, token, action, accepted) in rows {
            let cache = TableMetadataCache::new(300);
            let key = key_for(token, &orders());
            let generation = cache.generation(&key, SUFFIX);
            match action {
                Nothing => {}
                InvalidateKey => cache.invalidate(&key).await,
                InvalidateAll => cache.invalidate_all().await,
                Commit => cache.invalidate_table_all_tokens(SUFFIX).await,
            }
            let inserted = cache
                .insert_if_generation(key.clone(), &generation, test_table(), None)
                .await;
            if inserted != accepted {
                failures.push(format!("{label}: insert_if_generation returned {inserted}"));
            }
            if cache.get_fresh(&key).await.is_some() != accepted {
                failures.push(format!("{label}: cache entry present = {}", !accepted));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    #[tokio::test]
    async fn update_etag_after_invalidate_does_not_resurrect_the_entry() {
        let cache = TableMetadataCache::new(300);
        let key = key_for("tok_etag", &orders());
        cache.insert(key.clone(), test_table()).await;

        // The background HEAD task snapshots when the entry is inserted and can
        // land arbitrarily later.
        let generation = cache.generation(&key, SUFFIX);
        cache.invalidate_table_all_tokens(SUFFIX).await;
        cache
            .update_etag(&key, &generation, Some("etag-after-commit".to_string()))
            .await;

        assert!(
            cache.get_fresh(&key).await.is_none(),
            "the ETag task put the evicted entry back (finding 304)"
        );
        assert!(cache.get_stale(&key).await.is_none());
    }

    #[tokio::test]
    async fn revalidate_after_invalidate_does_not_undo_it() {
        let cache = TableMetadataCache::new(300);
        let key = key_for("tok_reval", &orders());
        cache.insert(key.clone(), test_table()).await;

        // Snapshot taken before the conditional GET, 304 processed after a
        // commit evicted the entry.
        let generation = cache.generation(&key, SUFFIX);
        cache.invalidate_table_all_tokens(SUFFIX).await;
        cache.revalidate(&key, &generation).await;

        assert!(
            cache.get_fresh(&key).await.is_none(),
            "revalidate re-inserted an evicted entry and stamped it fresh"
        );
    }

    /// The same pair with no imposed ordering: whatever the runtime interleaves
    /// at the awaits inside `revalidate` and `invalidate_table_all_tokens`, the
    /// invalidation must win. Spinning the revalidator a varying number of
    /// yields first samples the orderings a fixed-order test cannot.
    #[tokio::test]
    async fn revalidate_racing_invalidate_never_leaves_an_entry() {
        for spins in 0..8 {
            let cache = TableMetadataCache::new(300);
            let key = key_for("tok_race", &orders());
            cache.insert(key.clone(), test_table()).await;
            let generation = cache.generation(&key, SUFFIX);

            let revalidator = {
                let cache = cache.clone();
                let key = key.clone();
                tokio::spawn(async move {
                    for _ in 0..spins {
                        tokio::task::yield_now().await;
                    }
                    cache.revalidate(&key, &generation).await;
                })
            };
            cache.invalidate_table_all_tokens(SUFFIX).await;
            revalidator.await.expect("revalidator task");

            assert!(
                cache.get_fresh(&key).await.is_none(),
                "revalidate undid the invalidation at spins={spins}"
            );
        }
    }
}

/// Architecture review 311: view version/dialect selection, percent-encoded
/// REST paths, and the shared `rest_request` plumbing (breaker + metrics).
/// The `CatalogHandle::Other` arms of `dispatch_catalog!` and the non-REST
/// session constructor, driven by an in-process `iceberg::Catalog` mock
/// (architecture review 313). The live Glue / HMS / JDBC / S3 Tables tests in
/// `tests/backends_integration.rs` stay `#[ignore]`d; this is the coverage
/// that runs under plain `cargo test`.
#[cfg(test)]
mod other_backend_tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};

    use super::cache_capacity_tests::test_table;
    use super::{rest_catalog_token_fingerprint, SessionCatalog, TableMetadataCache};
    use sqe_core::config::{CatalogBackend, CatalogConfig, StorageConfig};

    const BEARER: &str = "other-backend-bearer";

    fn sales() -> NamespaceIdent {
        NamespaceIdent::new("sales".to_string())
    }

    fn orders() -> TableIdent {
        TableIdent::new(sales(), "orders".to_string())
    }

    fn hms_config() -> CatalogConfig {
        let mut config: CatalogConfig = toml::from_str("warehouse = \"hms-warehouse\"").unwrap();
        config.backend = CatalogBackend::Hms {
            uri: "metastore:9083".to_string(),
            warehouse: "s3://hms-warehouse".to_string(),
        };
        config
    }

    /// Records every trait method the session dispatches into it.
    #[derive(Debug, Default)]
    struct RecordingCatalog {
        calls: Mutex<Vec<&'static str>>,
    }

    impl RecordingCatalog {
        fn record(&self, call: &'static str) {
            self.calls.lock().unwrap().push(call);
        }

        fn calls(&self) -> Vec<&'static str> {
            self.calls.lock().unwrap().clone()
        }
    }

    #[async_trait::async_trait]
    impl Catalog for RecordingCatalog {
        async fn list_namespaces(
            &self,
            _parent: Option<&NamespaceIdent>,
        ) -> iceberg::Result<Vec<NamespaceIdent>> {
            self.record("list_namespaces");
            Ok(vec![sales()])
        }

        async fn create_namespace(
            &self,
            namespace: &NamespaceIdent,
            properties: HashMap<String, String>,
        ) -> iceberg::Result<iceberg::Namespace> {
            self.record("create_namespace");
            Ok(iceberg::Namespace::with_properties(
                namespace.clone(),
                properties,
            ))
        }

        async fn get_namespace(
            &self,
            namespace: &NamespaceIdent,
        ) -> iceberg::Result<iceberg::Namespace> {
            self.record("get_namespace");
            Ok(iceberg::Namespace::new(namespace.clone()))
        }

        async fn namespace_exists(&self, _namespace: &NamespaceIdent) -> iceberg::Result<bool> {
            self.record("namespace_exists");
            Ok(true)
        }

        async fn update_namespace(
            &self,
            _namespace: &NamespaceIdent,
            _properties: HashMap<String, String>,
        ) -> iceberg::Result<()> {
            self.record("update_namespace");
            Ok(())
        }

        async fn drop_namespace(&self, _namespace: &NamespaceIdent) -> iceberg::Result<()> {
            self.record("drop_namespace");
            Ok(())
        }

        async fn list_tables(
            &self,
            _namespace: &NamespaceIdent,
        ) -> iceberg::Result<Vec<TableIdent>> {
            self.record("list_tables");
            Ok(vec![orders()])
        }

        async fn create_table(
            &self,
            _namespace: &NamespaceIdent,
            _creation: TableCreation,
        ) -> iceberg::Result<iceberg::table::Table> {
            self.record("create_table");
            Ok(test_table())
        }

        async fn load_table(&self, _table: &TableIdent) -> iceberg::Result<iceberg::table::Table> {
            self.record("load_table");
            Ok(test_table())
        }

        async fn drop_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
            self.record("drop_table");
            Ok(())
        }

        async fn purge_table(&self, _table: &TableIdent) -> iceberg::Result<()> {
            self.record("purge_table");
            Ok(())
        }

        async fn table_exists(&self, _table: &TableIdent) -> iceberg::Result<bool> {
            self.record("table_exists");
            Ok(true)
        }

        async fn rename_table(&self, _src: &TableIdent, _dest: &TableIdent) -> iceberg::Result<()> {
            self.record("rename_table");
            Ok(())
        }

        async fn register_table(
            &self,
            _table: &TableIdent,
            _metadata_location: String,
        ) -> iceberg::Result<iceberg::table::Table> {
            self.record("register_table");
            Ok(test_table())
        }

        async fn update_table(
            &self,
            _commit: iceberg::TableCommit,
        ) -> iceberg::Result<iceberg::table::Table> {
            self.record("update_table");
            Ok(test_table())
        }
    }

    fn session_over(backend: Arc<RecordingCatalog>, cache: TableMetadataCache) -> SessionCatalog {
        let config = hms_config();
        SessionCatalog::from_backend_catalog(
            backend,
            &config,
            &StorageConfig::default(),
            BEARER,
            cache,
            &config.backend.clone(),
        )
    }

    /// The non-REST constructor produces an `Other` handle keyed by the
    /// bearer fingerprint, with no REST URL and the configured warehouse.
    #[test]
    fn from_backend_catalog_builds_an_other_handle() {
        let backend = Arc::new(RecordingCatalog::default());
        let session = session_over(backend.clone(), TableMetadataCache::new(0));

        assert!(!session.is_rest_backend());
        assert_eq!(session.catalog_url(), "");
        assert_eq!(session.warehouse(), "hms-warehouse");
        assert_eq!(
            session.token_fingerprint(),
            rest_catalog_token_fingerprint(BEARER)
        );
        assert!(
            backend.calls().is_empty(),
            "construction makes no catalog call"
        );
    }

    /// Every read-side `SessionCatalog` method reaches the trait object
    /// through the `Other` arm, and a cached `load_table` is served without
    /// a second backend call or any HTTP authorization probe.
    #[tokio::test]
    async fn other_handle_dispatches_reads_through_the_trait_object() {
        let backend = Arc::new(RecordingCatalog::default());
        let session = session_over(
            backend.clone(),
            TableMetadataCache::new(300).with_authorization_recheck(300),
        );

        assert_eq!(session.list_namespaces().await.unwrap(), vec![sales()]);
        assert_eq!(
            session.get_namespace(&sales()).await.unwrap().name(),
            &sales()
        );
        assert!(session.namespace_visible(&sales()).await.unwrap());
        assert_eq!(session.list_tables(&sales()).await.unwrap(), vec![orders()]);
        assert!(session.table_exists(&orders()).await.unwrap());
        // No per-user catalog authorization exists on a shared-identity
        // backend: the probe is a no-op, not an HTTP call to an empty URL.
        session.authorize_table_access(&orders()).await.unwrap();

        let first = session.load_table(&orders()).await.unwrap();
        let second = session.load_table(&orders()).await.unwrap();
        assert_eq!(first.metadata().uuid(), second.metadata().uuid());

        assert_eq!(
            backend.calls(),
            [
                "list_namespaces",
                "get_namespace",
                "get_namespace",
                "list_tables",
                "table_exists",
                "load_table",
            ],
            "the second load_table is a cache hit"
        );
    }

    /// With the cache disabled every `load_table` goes to the backend.
    #[tokio::test]
    async fn other_handle_reloads_when_the_cache_is_disabled() {
        let backend = Arc::new(RecordingCatalog::default());
        let session = session_over(backend.clone(), TableMetadataCache::new(0));

        session.load_table(&orders()).await.unwrap();
        session.load_table(&orders()).await.unwrap();

        assert_eq!(backend.calls(), ["load_table", "load_table"]);
    }

    /// REST-only surfaces refuse with a typed error naming the backend and
    /// never touch the trait object.
    #[tokio::test]
    async fn other_handle_rejects_rest_only_operations() {
        let backend = Arc::new(RecordingCatalog::default());
        let session = session_over(backend.clone(), TableMetadataCache::new(0));
        let schema = serde_json::json!({"type": "struct", "fields": []});
        let props = HashMap::new();

        let errors = [
            session
                .create_view(&sales(), "v", "SELECT 1", &sales(), &schema, &props)
                .await
                .err(),
            session
                .create_or_replace_view(&sales(), "v", "SELECT 1", &sales(), &schema, &props, &[])
                .await
                .err(),
            session.list_views(&sales()).await.err(),
            session.load_view_sql(&sales(), "v").await.err(),
            session.drop_view(&sales(), "v").await.err(),
        ];
        for err in errors {
            let err = err.expect("REST-only operation must fail on an Other handle");
            let text = err.to_string();
            assert!(text.contains("requires the REST catalog backend"), "{text}");
            assert!(text.contains("Other"), "{text}");
        }
        assert!(backend.calls().is_empty());
    }

    /// A schema update on an `Other` handle goes through the trait's
    /// `update_table` (the embedded SQLite catalog's ALTER TABLE path).
    #[tokio::test]
    async fn other_handle_commits_schema_update_through_update_table() {
        let backend = Arc::new(RecordingCatalog::default());
        let session = session_over(backend.clone(), TableMetadataCache::new(0));

        session
            .commit_schema_update(&orders(), Vec::new(), Vec::new())
            .await
            .unwrap();

        assert_eq!(backend.calls(), ["update_table"]);
    }

    /// The `SessionCatalogBridge` forwards every namespace and table
    /// mutation into the `Other` arm as well.
    #[tokio::test]
    async fn bridge_over_other_handle_dispatches_every_mutation() {
        let backend = Arc::new(RecordingCatalog::default());
        let session = Arc::new(session_over(backend.clone(), TableMetadataCache::new(300)));
        let bridge = session.as_catalog();

        bridge
            .create_namespace(&sales(), HashMap::new())
            .await
            .unwrap();
        assert!(bridge.namespace_exists(&sales()).await.unwrap());
        bridge
            .update_namespace(&sales(), HashMap::new())
            .await
            .unwrap();
        assert_eq!(bridge.list_namespaces(None).await.unwrap(), vec![sales()]);
        assert_eq!(bridge.list_tables(&sales()).await.unwrap(), vec![orders()]);
        let creation = TableCreation::builder()
            .name("orders".to_string())
            .schema(test_table().metadata().current_schema().as_ref().clone())
            .build();
        bridge.create_table(&sales(), creation).await.unwrap();
        bridge.load_table(&orders()).await.unwrap();
        assert!(bridge.table_exists(&orders()).await.unwrap());
        bridge
            .rename_table(
                &orders(),
                &TableIdent::new(sales(), "orders_v2".to_string()),
            )
            .await
            .unwrap();
        bridge
            .register_table(&orders(), "s3://bucket/meta.json".to_string())
            .await
            .unwrap();
        bridge.drop_table(&orders()).await.unwrap();
        bridge.drop_namespace(&sales()).await.unwrap();

        assert_eq!(
            backend.calls(),
            [
                "create_namespace",
                "namespace_exists",
                "update_namespace",
                "list_namespaces",
                "list_tables",
                "create_table",
                "load_table",
                "table_exists",
                "rename_table",
                "register_table",
                "drop_table",
                "drop_namespace",
            ]
        );
    }

    /// `for_session_with` on a non-REST backend the build did not compile in
    /// is a typed configuration error naming the missing cargo feature.
    #[cfg(not(feature = "hms"))]
    #[tokio::test]
    async fn for_session_with_hms_without_the_feature_names_the_feature() {
        let err = SessionCatalog::for_session_with(
            &hms_config(),
            &StorageConfig::default(),
            None,
            BEARER,
        )
        .await
        .expect_err("HMS is not compiled in");
        let text = err.to_string();
        assert!(text.contains("`hms` cargo feature"), "{text}");
    }

    /// `build_backend_catalog` refuses the REST variant: REST sessions are
    /// built by `for_session`, never through the loader.
    #[tokio::test]
    async fn build_backend_catalog_rejects_rest() {
        let err = SessionCatalog::build_backend_catalog(&CatalogBackend::Rest)
            .await
            .expect_err("REST is not a loader backend");
        assert!(err.to_string().contains("non-REST"), "{err}");
    }
}

#[cfg(test)]
mod view_rest_tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use iceberg::{NamespaceIdent, TableIdent};
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::{
        oauth2_identity, rest_catalog_token_fingerprint, select_view_sql, sqe_view_version,
        view_default_schema, view_replace_updates, view_schema_from_json, SessionCatalog,
        TableMetadataCache,
    };
    use crate::circuit_breaker::CircuitBreaker;

    const WAREHOUSE: &str = "test-warehouse";

    fn sales() -> NamespaceIdent {
        NamespaceIdent::new("sales".to_string())
    }

    fn view_schema_json() -> serde_json::Value {
        serde_json::json!({
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "x", "required": false, "type": "long"}]
        })
    }

    /// A view document with two versions. `current` picks the active one;
    /// `reps` are the `(dialect, sql)` representations of version 1.
    fn view_metadata_json(current: i32, v1_reps: &[(&str, &str)]) -> serde_json::Value {
        let reps: Vec<serde_json::Value> = v1_reps
            .iter()
            .map(
                |(dialect, sql)| serde_json::json!({"type": "sql", "sql": sql, "dialect": dialect}),
            )
            .collect();
        serde_json::json!({
            "format-version": 1,
            "view-uuid": "fa6506c3-7681-40c8-86dc-e36561f83385",
            "location": "s3://bucket/sales/v",
            "current-version-id": current,
            "versions": [
                {
                    "version-id": 1,
                    "schema-id": 0,
                    "timestamp-ms": 1,
                    "summary": {"engine-name": "sqe"},
                    "representations": reps,
                    "default-namespace": ["sales"]
                },
                {
                    "version-id": 2,
                    "schema-id": 0,
                    "timestamp-ms": 2,
                    "summary": {"engine-name": "spark"},
                    "representations": [
                        {"type": "sql", "sql": "SELECT 2 AS x", "dialect": "spark"}
                    ],
                    "default-namespace": ["sales"]
                }
            ],
            "version-log": [{"version-id": 1, "timestamp-ms": 1}],
            "schemas": [view_schema_json()],
            "properties": {}
        })
    }

    fn metadata(current: i32, v1_reps: &[(&str, &str)]) -> iceberg::spec::ViewMetadata {
        serde_json::from_value(view_metadata_json(current, v1_reps)).expect("valid view document")
    }

    #[test]
    fn current_version_id_wins_over_last_version() {
        let md = metadata(1, &[("sqe", "SELECT 1 AS x")]);
        assert_eq!(
            select_view_sql(&md, "v").unwrap(),
            "SELECT 1 AS x",
            "current-version-id points at version 1; versions.last() would be version 2"
        );
        let md = metadata(2, &[("sqe", "SELECT 1 AS x")]);
        assert_eq!(select_view_sql(&md, "v").unwrap(), "SELECT 2 AS x");
    }

    /// A body's unqualified names resolve in the current version's
    /// `default-namespace`, levels joined as the catalog names schemas; an
    /// empty one keeps `default` (ai-portal-data#357).
    #[test]
    fn view_default_schema_is_the_current_versions_default_namespace() {
        let with_namespace = |current: i32, v2_namespace: serde_json::Value| {
            let mut doc = view_metadata_json(current, &[("sqe", "SELECT 1 AS x")]);
            doc["versions"][0]["default-namespace"] = serde_json::json!(["pg3_gold__marts"]);
            doc["versions"][1]["default-namespace"] = v2_namespace;
            serde_json::from_value::<iceberg::spec::ViewMetadata>(doc).expect("valid view")
        };
        let md = with_namespace(1, serde_json::json!(["sales"]));
        assert_eq!(view_default_schema(&md), "pg3_gold__marts");
        let md = with_namespace(2, serde_json::json!(["a", "b"]));
        assert_eq!(view_default_schema(&md), "a.b");
        let md = with_namespace(2, serde_json::json!([]));
        assert_eq!(view_default_schema(&md), "default");
    }

    #[test]
    fn dialect_preference_is_sqe_then_trino_then_spark() {
        let md = metadata(
            1,
            &[
                ("trino", "SELECT 't'"),
                ("spark", "SELECT 's'"),
                ("SQE", "SELECT 'q'"),
            ],
        );
        assert_eq!(select_view_sql(&md, "v").unwrap(), "SELECT 'q'");
        let md = metadata(1, &[("spark", "SELECT 's'"), ("trino", "SELECT 't'")]);
        assert_eq!(select_view_sql(&md, "v").unwrap(), "SELECT 't'");
    }

    #[test]
    fn unsupported_dialect_is_a_typed_error_not_planned_sql() {
        let md = metadata(1, &[("hive", "SELECT 1")]);
        let err = select_view_sql(&md, "v").expect_err("hive-only view must be refused");
        assert_eq!(err.error_code(), sqe_core::SqeErrorCode::NotSupported);
        let msg = err.to_string();
        assert!(msg.contains("Unsupported view dialect"), "{msg}");
        assert!(msg.contains("hive"), "{msg}");
    }

    #[tokio::test]
    async fn rest_paths_are_percent_encoded() {
        let session = SessionCatalog::for_test_with_backend(
            Arc::new(super::UnconfiguredCatalog),
            TableMetadataCache::new(0),
            "tok_paths",
        );
        let ns = NamespaceIdent::from_vec(vec!["a".to_string(), "b c".to_string()]).unwrap();
        let url = session.view_url(&ns, "x/y?z%").await;
        assert_eq!(
            url,
            "http://127.0.0.1:1/v1/test-warehouse/namespaces/a%1Fb%20c/views/x%2Fy%3Fz%25"
        );
        let table = session
            .table_url(&TableIdent::new(ns, "t".to_string()))
            .await;
        assert!(table.ends_with("/namespaces/a%1Fb%20c/tables/t"), "{table}");
    }

    async fn session_with(
        server: &MockServer,
        cache: TableMetadataCache,
        breaker: Option<Arc<CircuitBreaker>>,
    ) -> SessionCatalog {
        SessionCatalog::new(
            &server.uri(),
            WAREHOUSE,
            "view-rest-token",
            &sqe_core::config::StorageConfig::default(),
            Some(cache),
            None,
            breaker,
            false,
        )
        .await
        .expect("construct session catalog")
    }

    /// `create_view` posts a typed `CreateViewRequest` and shows up in
    /// `sqe_catalog_request_duration_seconds{op="create_view"}`.
    #[tokio::test]
    async fn create_view_records_the_catalog_call_metric() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/test-warehouse/namespaces/sales/views"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .mount(&server)
            .await;
        let metrics = Arc::new(sqe_metrics::MetricsRegistry::new().unwrap());
        let cache = TableMetadataCache::new(300).with_metrics(Arc::clone(&metrics));
        let session = session_with(&server, cache, None).await;

        session
            .create_view(
                &sales(),
                "v",
                "SELECT 1 AS x",
                &NamespaceIdent::new("staging".to_string()),
                &view_schema_json(),
                &HashMap::from([("comment".to_string(), "c".to_string())]),
            )
            .await
            .expect("mocked create succeeds");

        let observed = metrics
            .catalog_request_duration_seconds
            .with_label_values(&["create_view", "ok"])
            .get_sample_count();
        assert_eq!(
            observed, 1,
            "create_view must be visible in the catalog latency histogram"
        );

        // The URL prefix comes from `GET /v1/config` (unmocked here, so the
        // warehouse name stands in); the create is the only POST.
        let requests: Vec<_> = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|r| r.method == wiremock::http::Method::POST)
            .collect();
        assert_eq!(requests.len(), 1);
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["name"], "v");
        assert_eq!(body["schema"]["schema-id"], 0);
        assert_eq!(body["view-version"]["version-id"], 1);
        assert_eq!(body["view-version"]["representations"][0]["dialect"], "sqe");
        assert_eq!(
            body["view-version"]["representations"][0]["sql"],
            "SELECT 1 AS x"
        );
        assert_eq!(body["view-version"]["default-catalog"], WAREHOUSE);
        // The schema the body was planned in, not the view's own namespace
        // (ai-portal-data#357).
        assert_eq!(
            body["view-version"]["default-namespace"],
            serde_json::json!(["staging"])
        );
        assert_eq!(body["properties"]["comment"], "c");
        assert!(
            requests[0].headers.get("x-request-id").is_some(),
            "raw REST calls carry a request id"
        );
    }

    /// An open breaker refuses the call before any bytes hit the wire and is
    /// reported as the typed `CircuitBreakerOpen` code.
    #[tokio::test]
    async fn create_view_respects_an_open_breaker() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .mount(&server)
            .await;
        let breaker = Arc::new(CircuitBreaker::new(
            "view-test",
            1,
            Duration::from_secs(3600),
        ));
        breaker.record_failure();
        assert!(breaker.check().is_err(), "precondition: breaker is open");
        let metrics = Arc::new(sqe_metrics::MetricsRegistry::new().unwrap());
        let cache = TableMetadataCache::new(300).with_metrics(Arc::clone(&metrics));
        let session = session_with(&server, cache, Some(breaker)).await;

        let err = session
            .create_view(
                &sales(),
                "v",
                "SELECT 1",
                &sales(),
                &view_schema_json(),
                &HashMap::new(),
            )
            .await
            .expect_err("open breaker must refuse");
        assert_eq!(err.error_code(), sqe_core::SqeErrorCode::CircuitBreakerOpen);
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            0,
            "nothing may reach the catalog while the breaker is open"
        );
        assert_eq!(
            metrics
                .catalog_request_duration_seconds
                .with_label_values(&["create_view", "err"])
                .get_sample_count(),
            0,
            "a refused call is not a catalog round trip"
        );
    }

    /// `load_view_sql` parses the typed document and applies the version and
    /// dialect selection; 404 is `None`, 403 is a typed denial (not "not
    /// found").
    #[tokio::test]
    async fn load_view_sql_selects_current_version_and_maps_status() {
        let server = MockServer::start().await;
        let doc = serde_json::json!({
            "metadata-location": "s3://bucket/sales/v/metadata/v2.json",
            "metadata": view_metadata_json(1, &[("sqe", "SELECT 1 AS x")]),
        });
        Mock::given(method("GET"))
            .and(path("/v1/test-warehouse/namespaces/sales/views/v"))
            .respond_with(ResponseTemplate::new(200).set_body_json(doc))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/test-warehouse/namespaces/sales/views/missing"))
            .respond_with(ResponseTemplate::new(404).set_body_string("not found"))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/test-warehouse/namespaces/sales/views/secret"))
            .respond_with(ResponseTemplate::new(403).set_body_string("denied"))
            .mount(&server)
            .await;
        let metrics = Arc::new(sqe_metrics::MetricsRegistry::new().unwrap());
        let cache = TableMetadataCache::new(300).with_metrics(Arc::clone(&metrics));
        let session = session_with(&server, cache, None).await;

        assert_eq!(
            session.load_view_sql(&sales(), "v").await.unwrap(),
            Some("SELECT 1 AS x".to_string())
        );
        assert_eq!(
            session.load_view_sql(&sales(), "missing").await.unwrap(),
            None
        );
        let err = session
            .load_view_sql(&sales(), "secret")
            .await
            .expect_err("403 must not read as not-found");
        assert_eq!(err.error_code(), sqe_core::SqeErrorCode::AccessDenied);
        assert!(!err.is_not_found());

        let ok = metrics
            .catalog_request_duration_seconds
            .with_label_values(&["load_view", "ok"])
            .get_sample_count();
        let failed = metrics
            .catalog_request_duration_seconds
            .with_label_values(&["load_view", "err"])
            .get_sample_count();
        assert_eq!((ok, failed), (1, 2));
    }

    fn oauth2_token_response(token: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token": token,
            "token_type": "Bearer",
            "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
            "expires_in": 3600,
        }))
    }

    async fn oauth2_session(server: &MockServer, credential: &str) -> SessionCatalog {
        SessionCatalog::new_with_props(
            &server.uri(),
            WAREHOUSE,
            "",
            &sqe_core::config::StorageConfig::default(),
            None,
            None,
            None,
            false,
            HashMap::from([("credential".to_string(), credential.to_string())]),
        )
        .await
        .expect("construct session catalog")
    }

    /// An OAuth2 catalog (no session bearer, a `credential`) sends its raw
    /// view calls with the token its client exchanged, and on a 401 drops
    /// that token, exchanges a new one and retries once.
    #[tokio::test]
    async fn oauth2_raw_calls_carry_the_exchanged_token_and_refresh_on_401() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/oauth/tokens"))
            .respond_with(oauth2_token_response("tok-1"))
            .up_to_n_times(1)
            .with_priority(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/oauth/tokens"))
            .respond_with(oauth2_token_response("tok-2"))
            .with_priority(2)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {}, "overrides": {"prefix": "wh"}
            })))
            .mount(&server)
            .await;
        let doc = serde_json::json!({
            "metadata-location": "s3://bucket/sales/v/metadata/v2.json",
            "metadata": view_metadata_json(1, &[("sqe", "SELECT 1 AS x")]),
        });
        // The first token reads one view, then is rejected as expired.
        Mock::given(method("GET"))
            .and(path("/v1/wh/namespaces/sales/views/v"))
            .and(header("authorization", "Bearer tok-1"))
            .respond_with(ResponseTemplate::new(200).set_body_json(doc.clone()))
            .up_to_n_times(1)
            .with_priority(1)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/wh/namespaces/sales/views/v"))
            .and(header("authorization", "Bearer tok-1"))
            .respond_with(ResponseTemplate::new(401).set_body_string("expired"))
            .with_priority(2)
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/v1/wh/namespaces/sales/views/v"))
            .and(header("authorization", "Bearer tok-2"))
            .respond_with(ResponseTemplate::new(200).set_body_json(doc))
            .mount(&server)
            .await;

        let session = oauth2_session(&server, "client:secret").await;
        for _ in 0..2 {
            assert_eq!(
                session.load_view_sql(&sales(), "v").await.unwrap(),
                Some("SELECT 1 AS x".to_string())
            );
        }
        let exchanges = server
            .received_requests()
            .await
            .unwrap()
            .iter()
            .filter(|r| r.url.path() == "/v1/oauth/tokens")
            .count();
        assert_eq!(exchanges, 2, "one exchange, one refresh after the 401");
    }

    /// Two OAuth2 credentials on one catalog never share a fingerprint
    /// (cached catalog, table entries, breaker); a bearer catalog keeps the
    /// bearer's.
    #[test]
    fn oauth2_identity_keys_on_the_credential() {
        let props = |c: &str| HashMap::from([("credential".to_string(), c.to_string())]);
        let a = oauth2_identity("", &props("a:1")).unwrap();
        let b = oauth2_identity("", &props("b:2")).unwrap();
        assert_ne!(
            rest_catalog_token_fingerprint(&a),
            rest_catalog_token_fingerprint(&b)
        );
        assert_ne!(
            rest_catalog_token_fingerprint(&a),
            rest_catalog_token_fingerprint("")
        );
        let mut aud = props("a:1");
        aud.insert("audience".to_string(), "other".to_string());
        assert_ne!(Some(a.clone()), oauth2_identity("", &aud));
        assert!(oauth2_identity("tok", &props("a:1")).is_none());
        assert!(oauth2_identity("", &HashMap::new()).is_none());
    }

    /// `CREATE OR REPLACE VIEW` on an existing view is one `replaceView`
    /// commit carrying `assert-view-uuid` and a new version, never a drop.
    #[tokio::test]
    async fn create_or_replace_view_commits_a_new_version() {
        let server = MockServer::start().await;
        let doc = serde_json::json!({
            "metadata-location": "s3://bucket/sales/v/metadata/v2.json",
            // Current version 1 holds only `sqe`; version 2 (`spark`) is not
            // current, so the dialect check (#900) does not apply.
            "metadata": view_metadata_json(1, &[("sqe", "SELECT 1 AS x")]),
        });
        Mock::given(method("GET"))
            .and(path("/v1/test-warehouse/namespaces/sales/views/v"))
            .respond_with(ResponseTemplate::new(200).set_body_json(doc))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/test-warehouse/namespaces/sales/views/v"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .mount(&server)
            .await;
        let session = session_with(&server, TableMetadataCache::new(300), None).await;

        session
            .create_or_replace_view(
                &sales(),
                "v",
                "SELECT 3 AS x",
                &sales(),
                &view_schema_json(),
                &HashMap::new(),
                &[],
            )
            .await
            .expect("mocked replace succeeds");

        let requests = server.received_requests().await.unwrap();
        let posts: Vec<_> = requests
            .iter()
            .filter(|r| r.method == wiremock::http::Method::POST)
            .collect();
        assert_eq!(posts.len(), 1, "exactly one commit, no drop/create");
        let body: serde_json::Value = serde_json::from_slice(&posts[0].body).unwrap();
        assert_eq!(body["requirements"][0]["type"], "assert-view-uuid");
        assert_eq!(
            body["requirements"][0]["uuid"],
            "fa6506c3-7681-40c8-86dc-e36561f83385"
        );
        let actions: Vec<&str> = body["updates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|u| u["action"].as_str().unwrap())
            .collect();
        // The schema is unchanged, so no add-schema: the server would reuse
        // schema 0 and then refuse `-1` (#832).
        assert_eq!(actions, ["add-view-version", "set-current-view-version"]);
        assert_eq!(
            body["updates"][0]["view-version"]["version-id"], 3,
            "max(1,2)+1"
        );
        assert_eq!(body["updates"][0]["view-version"]["schema-id"], 0);
        assert_eq!(
            body["updates"][0]["view-version"]["representations"][0]["sql"],
            "SELECT 3 AS x"
        );
        assert_eq!(body["updates"][1]["view-version-id"], -1);
        assert!(
            !requests
                .iter()
                .any(|r| r.method == wiremock::http::Method::DELETE),
            "replace must not drop the view"
        );
    }

    /// A session over a view whose current version (1) holds `reps`.
    async fn replace_session(server: &MockServer, reps: &[(&str, &str)]) -> SessionCatalog {
        let doc = serde_json::json!({
            "metadata-location": "s3://bucket/sales/v/metadata/v2.json",
            "metadata": view_metadata_json(1, reps),
        });
        Mock::given(method("GET"))
            .and(path("/v1/test-warehouse/namespaces/sales/views/v"))
            .respond_with(ResponseTemplate::new(200).set_body_json(doc))
            .mount(server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/test-warehouse/namespaces/sales/views/v"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .mount(server)
            .await;
        session_with(server, TableMetadataCache::new(300), None).await
    }

    async fn replace_v(session: &SessionCatalog, drop_dialects: &[String]) -> sqe_core::Result<()> {
        let props = HashMap::new();
        let schema = view_schema_json();
        let sql = "SELECT 3 AS x";
        session
            .create_or_replace_view(&sales(), "v", sql, &sales(), &schema, &props, drop_dialects)
            .await
    }

    async fn posts(server: &MockServer) -> Vec<serde_json::Value> {
        let requests = server.received_requests().await.unwrap();
        requests
            .iter()
            .filter(|r| r.method == wiremock::http::Method::POST)
            .map(|r| serde_json::from_slice(&r.body).unwrap())
            .collect()
    }

    /// #900: a replace that would drop another engine's text is refused,
    /// names the dialect and the opt-in, and commits nothing. The opt-in
    /// covers only the dialects it names.
    #[tokio::test]
    async fn replace_refuses_uncovered_dialects() {
        // (label, representations, drop_dialects, texts the error must hold,
        // whether the error code must be NotSupported)
        type Row<'a> = (
            &'a str,
            Vec<(&'a str, &'a str)>,
            Vec<String>,
            Vec<&'a str>,
            bool,
        );
        let rows: Vec<Row> = vec![
            (
                "replace_refuses_to_drop_spark_representation",
                vec![("sqe", "SELECT 1 AS x"), ("Spark", "SELECT 1 AS x")],
                vec![],
                vec!["spark", "drop_dialects = 'spark'"],
                true,
            ),
            (
                "replace_names_only_the_uncovered_dialects",
                vec![
                    ("sqe", "SELECT 1 AS x"),
                    ("spark", "SELECT 1 AS x"),
                    ("trino", "SELECT 1 AS x"),
                ],
                vec!["SPARK".to_string()],
                vec!["drop the trino representation", "drop_dialects = 'trino'"],
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, reps, drop, needles, not_supported) in rows {
            let server = MockServer::start().await;
            let session = replace_session(&server, &reps).await;
            let err = match replace_v(&session, &drop).await {
                Ok(_) => {
                    failures.push(format!("{label}: the replace must be refused"));
                    continue;
                }
                Err(e) => e,
            };
            if not_supported && err.error_code() != sqe_core::SqeErrorCode::NotSupported {
                failures.push(format!("{label}: error code {:?}", err.error_code()));
            }
            let text = err.to_string();
            for n in needles {
                if !text.contains(n) {
                    failures.push(format!("{label}: `{text}` lacks {n}"));
                }
            }
            if !posts(&server).await.is_empty() {
                failures.push(format!("{label}: a refused replace commits nothing"));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    /// #900: with the opt-in, the replace commits a version with `sqe` only.
    #[tokio::test]
    async fn replace_with_drop_dialects_writes_sqe_only() {
        let server = MockServer::start().await;
        let reps = [("sqe", "SELECT 1 AS x"), ("spark", "SELECT 1 AS x")];
        let session = replace_session(&server, &reps).await;

        replace_v(&session, &["spark".to_string()])
            .await
            .expect("opt-in replace");
        let posts = posts(&server).await;
        assert_eq!(posts.len(), 2, "the replace, then the waiver removed");
        let reps = posts[0]["updates"][0]["view-version"]["representations"]
            .as_array()
            .expect("representations");
        assert_eq!(reps.len(), 1, "{reps:?}");
        assert_eq!(reps[0]["dialect"], "sqe");
        assert_eq!(reps[0]["sql"], "SELECT 3 AS x");
        // The catalog refuses a dialect loss unless the commit allows it.
        let set = posts[0]["updates"]
            .as_array()
            .unwrap()
            .iter()
            .find(|u| u["action"] == "set-properties")
            .expect("set-properties in the replace commit");
        assert_eq!(set["updates"]["replace.drop-dialect.allowed"], "true");
        assert_eq!(posts[1]["updates"][0]["action"], "remove-properties");
        assert_eq!(
            posts[1]["updates"][0]["removals"],
            serde_json::json!(["replace.drop-dialect.allowed"])
        );
    }

    /// #900: a view that already allows dropping dialects keeps its property:
    /// one commit, and no removal afterwards.
    #[tokio::test]
    async fn replace_keeps_an_existing_drop_dialect_property() {
        let server = MockServer::start().await;
        let mut md = view_metadata_json(1, &[("sqe", "SELECT 1"), ("spark", "SELECT 1")]);
        md["properties"] = serde_json::json!({"replace.drop-dialect.allowed": "true"});
        let doc = serde_json::json!({
            "metadata-location": "s3://bucket/sales/v/metadata/v2.json",
            "metadata": md,
        });
        Mock::given(method("GET"))
            .and(path("/v1/test-warehouse/namespaces/sales/views/v"))
            .respond_with(ResponseTemplate::new(200).set_body_json(doc))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/test-warehouse/namespaces/sales/views/v"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .mount(&server)
            .await;
        let session = session_with(&server, TableMetadataCache::new(300), None).await;

        replace_v(&session, &["spark".to_string()])
            .await
            .expect("opt-in replace");
        let posts = posts(&server).await;
        assert_eq!(posts.len(), 1, "{posts:?}");
        let actions: Vec<&str> = posts[0]["updates"]
            .as_array()
            .unwrap()
            .iter()
            .map(|u| u["action"].as_str().unwrap())
            .collect();
        assert!(!actions.contains(&"set-properties"), "{actions:?}");
    }

    fn update_actions(updates: &[iceberg::ViewUpdate]) -> Vec<String> {
        updates
            .iter()
            .map(|u| serde_json::to_value(u).unwrap()["action"].as_str().unwrap().to_string())
            .collect()
    }

    /// A changed schema is added and referenced as `-1`: the server may give
    /// it any id (#770).
    #[test]
    fn view_replace_adds_a_changed_schema() {
        let schema = view_schema_from_json(
            &serde_json::json!({
                "fields": [{"id": 1, "name": "y", "required": false, "type": "string"}]
            }),
            1,
        )
        .unwrap();
        let updates = view_replace_updates(&metadata(1, &[("sqe", "SELECT 1 AS x")]), schema, |id| {
            sqe_view_version(3, id, "SELECT 'a' AS y", &sales(), "test-warehouse")
        })
        .unwrap();
        assert_eq!(
            update_actions(&updates),
            ["add-schema", "add-view-version", "set-current-view-version"]
        );
        let body = serde_json::to_value(&updates).unwrap();
        assert_eq!(body[1]["view-version"]["schema-id"], -1);
        assert_eq!(body[2]["view-version-id"], -1);
    }

    /// Replacing a view with the definition it already has (a dbt view
    /// model re-run) adds nothing and points at the existing version: the
    /// server would dedupe a re-added version and refuse `-1` (#832).
    #[test]
    fn view_replace_with_the_same_definition_reuses_the_version() {
        let current =
            sqe_view_version(1, 0, "SELECT 1 AS x", &sales(), "test-warehouse").unwrap();
        let mut doc = view_metadata_json(1, &[]);
        doc["versions"][0] = serde_json::to_value(&current).unwrap();
        let existing: iceberg::spec::ViewMetadata = serde_json::from_value(doc).unwrap();
        let schema = view_schema_from_json(&view_schema_json(), 1).unwrap();
        let updates = view_replace_updates(&existing, schema, |id| {
            sqe_view_version(3, id, "SELECT 1 AS x", &sales(), "test-warehouse")
        })
        .unwrap();
        assert_eq!(update_actions(&updates), ["set-current-view-version"]);
        assert_eq!(serde_json::to_value(&updates).unwrap()[0]["view-version-id"], 1);
    }
}

/// SQE's raw REST path (HEAD authorization, views, commits) bypasses the
/// vendored client's authenticator. Against a catalog configured for
/// client-side SigV4 (RustFS S3 Tables) it must sign those calls itself
/// instead of sending an empty bearer, which RustFS answers with 400
/// "invalid header: authorization".
#[cfg(all(test, feature = "rest-sigv4"))]
mod sigv4_raw_tests {
    use std::collections::HashMap;

    use iceberg::{NamespaceIdent, TableIdent};
    use wiremock::matchers::{header_exists, header_regex, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::SessionCatalog;
    use sqe_core::config::StorageConfig;

    const WAREHOUSE: &str = "warehouse";
    const TABLE_PATH: &str = "/v1/warehouse/namespaces/demo/tables/events";

    fn events() -> TableIdent {
        TableIdent::new(NamespaceIdent::new("demo".to_string()), "events".to_string())
    }

    fn rustfs_storage() -> StorageConfig {
        StorageConfig {
            s3_access_key: "root".to_string(),
            s3_secret_key: "s3cr3t".to_string().into(),
            s3_region: "us-east-1".to_string(),
            ..StorageConfig::default()
        }
    }

    fn sigv4_props() -> HashMap<String, String> {
        HashMap::from([
            ("rest.sigv4-enabled".to_string(), "true".to_string()),
            ("rest.signing-name".to_string(), "s3".to_string()),
            ("rest.signing-region".to_string(), "us-east-1".to_string()),
        ])
    }

    async fn session(server: &MockServer, props: HashMap<String, String>) -> SessionCatalog {
        SessionCatalog::new_with_props(
            &server.uri(),
            WAREHOUSE,
            "",
            &rustfs_storage(),
            None,
            None,
            None,
            false,
            props,
        )
        .await
        .expect("construct session catalog")
    }

    #[tokio::test]
    async fn raw_head_is_sigv4_signed_with_the_payload_hash_header() {
        let server = MockServer::start().await;
        // Only a signed HEAD carrying the S3 payload hash is answered;
        // anything else falls through to wiremock's 404.
        Mock::given(method("HEAD"))
            .and(path(TABLE_PATH))
            .and(header_regex(
                "authorization",
                r"^AWS4-HMAC-SHA256 Credential=root/\d{8}/us-east-1/s3/aws4_request",
            ))
            .and(header_exists("x-amz-content-sha256"))
            .and(header_exists("x-amz-date"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        let session = session(&server, sigv4_props()).await;
        session
            .authorize_table_access(&events())
            .await
            .expect("signed HEAD is accepted");
    }

    #[tokio::test]
    async fn raw_post_signs_the_json_body_it_sends() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(TABLE_PATH))
            .and(header_regex("authorization", r"^AWS4-HMAC-SHA256 "))
            // Hex SHA-256 of the exact body bytes; a signer that hashed an
            // empty body would send e3b0c442... instead.
            .and(header_regex("x-amz-content-sha256", r"^[0-9a-f]{64}$"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .mount(&server)
            .await;

        let session = session(&server, sigv4_props()).await;
        session
            .commit_schema_update(&events(), Vec::new(), Vec::new())
            .await
            .expect("signed commit is accepted");

        let requests = server.received_requests().await.unwrap();
        let post = requests
            .iter()
            .find(|r| r.method == wiremock::http::Method::POST)
            .expect("one POST");
        let hash = post.headers.get("x-amz-content-sha256").unwrap();
        let expected = {
            use sha2::{Digest, Sha256};
            Sha256::digest(&post.body)
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>()
        };
        assert_eq!(hash.to_str().unwrap(), expected, "payload hash covers the body");
        assert!(
            post.headers.get("authorization").unwrap().to_str().unwrap().starts_with("AWS4-HMAC-SHA256"),
            "no bearer on a signed catalog"
        );
    }

    #[tokio::test]
    async fn without_sigv4_props_the_raw_path_still_sends_the_bearer() {
        let server = MockServer::start().await;
        Mock::given(method("HEAD"))
            .and(path(TABLE_PATH))
            .and(header_regex("authorization", r"^Bearer session-token$"))
            .respond_with(ResponseTemplate::new(204))
            .mount(&server)
            .await;

        let session = SessionCatalog::new_with_props(
            &server.uri(),
            WAREHOUSE,
            "session-token",
            &rustfs_storage(),
            None,
            None,
            None,
            false,
            HashMap::new(),
        )
        .await
        .expect("construct session catalog");
        session
            .authorize_table_access(&events())
            .await
            .expect("bearer HEAD is accepted");
    }
}

/// Credential vending end to end through the vendored REST client against a
/// mock catalog: the delegation header goes out, vended keys win over the
/// static `[storage]` pair, and vended-only mode carries no static keys.
#[cfg(test)]
mod vended_credentials_rest_tests {
    use iceberg::{NamespaceIdent, TableIdent};
    use wiremock::matchers::{header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::{access_delegation_props, SessionCatalog};

    const LOAD_TABLE_RESPONSE: &str = include_str!(
        "../../../vendor/iceberg-rust/crates/catalog/rest/testdata/load_table_response.json"
    );

    fn orders() -> TableIdent {
        TableIdent::new(
            NamespaceIdent::new("sales".to_string()),
            "orders".to_string(),
        )
    }

    fn static_storage() -> sqe_core::config::StorageConfig {
        sqe_core::config::StorageConfig {
            s3_access_key: "STATIC".to_string(),
            s3_secret_key: sqe_core::SecretString::new("static-secret".to_string()),
            ..Default::default()
        }
    }

    fn catalog_config(server: &MockServer, extra: &str) -> sqe_core::config::CatalogConfig {
        toml::from_str(&format!(
            "catalog_url = \"{}\"\nwarehouse = \"wh\"\n{extra}",
            server.uri()
        ))
        .expect("catalog config")
    }

    /// Mount `/v1/config` and a `loadTable` answer that only matches when the
    /// delegation header is present. `vended` is merged into the response
    /// `config`.
    async fn mock_catalog(vended: serde_json::Value) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {}, "overrides": {"prefix": "wh"}
            })))
            .mount(&server)
            .await;
        let mut body: serde_json::Value = serde_json::from_str(LOAD_TABLE_RESPONSE).unwrap();
        body["config"] = vended;
        Mock::given(method("GET"))
            .and(path("/v1/wh/namespaces/sales/tables/orders"))
            .and(header("x-iceberg-access-delegation", "vended-credentials"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        server
    }

    #[test]
    fn delegation_props_follow_the_effective_setting() {
        let off: sqe_core::config::CatalogConfig = toml::from_str("").unwrap();
        assert!(access_delegation_props(&off).is_empty());
        let on: sqe_core::config::CatalogConfig =
            toml::from_str("access_delegation = \"vended-credentials\"").unwrap();
        assert_eq!(
            access_delegation_props(&on)
                .get("header.X-Iceberg-Access-Delegation")
                .map(String::as_str),
            Some("vended-credentials")
        );
        let required: sqe_core::config::CatalogConfig =
            toml::from_str("require_vended_credentials = true").unwrap();
        assert!(!access_delegation_props(&required).is_empty());
    }

    /// `access_delegation = "vended-credentials"` with a static pair
    /// configured: the header is sent and the table's FileIO carries the
    /// vended, table-scoped keys, not the static ones.
    #[tokio::test]
    async fn delegation_header_is_sent_and_vended_keys_beat_static() {
        let server = mock_catalog(serde_json::json!({
            "s3.access-key-id": "VENDED",
            "s3.secret-access-key": "vended-secret",
            "s3.session-token": "vended-token",
            "s3.session-token-expires-at-ms": "4102444800000",
        }))
        .await;
        let cfg = catalog_config(&server, "access_delegation = \"vended-credentials\"");
        let session = SessionCatalog::for_session_with(&cfg, &static_storage(), None, "tok-a")
            .await
            .unwrap();

        let table = session.load_table(&orders()).await.expect("header matched");
        let props = table.file_io().config().props();
        assert_eq!(props["s3.access-key-id"], "VENDED");
        assert_eq!(props["s3.secret-access-key"], "vended-secret");
        assert_eq!(props["s3.session-token"], "vended-token");
        assert_eq!(props["s3.session-token-expires-at-ms"], "4102444800000");

        let requests = server.received_requests().await.unwrap();
        assert!(requests
            .iter()
            .filter(|r| r.url.path().starts_with("/v1/"))
            .all(|r| r.headers.get("x-iceberg-access-delegation").is_some()
                || r.method == wiremock::http::Method::HEAD));
    }

    /// `require_vended_credentials`: the header is implied, and a catalog
    /// that vends nothing leaves FileIO with NO static keys to fall back to.
    #[tokio::test]
    async fn require_vended_sends_header_and_never_carries_static_keys() {
        let server = mock_catalog(serde_json::json!({})).await;
        let cfg = catalog_config(&server, "require_vended_credentials = true");
        let session = SessionCatalog::for_session_with(&cfg, &static_storage(), None, "tok-b")
            .await
            .unwrap();

        let table = session.load_table(&orders()).await.expect("header matched");
        let props = table.file_io().config().props();
        let keys: Vec<_> = props.keys().collect();
        assert!(!props.contains_key("s3.access-key-id"), "{keys:?}");
        assert!(!props.contains_key("s3.secret-access-key"));
    }

    /// Default static mode: no header goes out (the delegated mock does not
    /// match), and nothing else about the request changes.
    #[tokio::test]
    async fn static_mode_sends_no_delegation_header() {
        let server = mock_catalog(serde_json::json!({})).await;
        let cfg = catalog_config(&server, "");
        let session = SessionCatalog::for_session_with(&cfg, &static_storage(), None, "tok-c")
            .await
            .unwrap();
        assert!(session.load_table(&orders()).await.is_err());
        let requests = server.received_requests().await.unwrap();
        assert!(!requests.is_empty());
        assert!(requests
            .iter()
            .all(|r| r.headers.get("x-iceberg-access-delegation").is_none()));
    }

    /// `load_table_uncached` asks the catalog again (new keys) even when a
    /// cached copy exists.
    #[tokio::test]
    async fn uncached_reload_always_reaches_the_catalog() {
        let server = mock_catalog(serde_json::json!({"s3.access-key-id": "V"})).await;
        let cfg = catalog_config(&server, "access_delegation = \"vended-credentials\"");
        let cache = super::TableMetadataCache::new(300);
        let session =
            SessionCatalog::for_session_with(&cfg, &static_storage(), Some(cache), "tok-d")
                .await
                .unwrap();
        let loads = |reqs: &[wiremock::Request]| {
            reqs.iter()
                .filter(|r| {
                    r.method == wiremock::http::Method::GET
                        && r.url.path() == "/v1/wh/namespaces/sales/tables/orders"
                })
                .count()
        };
        session.load_table(&orders()).await.unwrap();
        let before = loads(&server.received_requests().await.unwrap());
        session.load_table_uncached(&orders()).await.unwrap();
        let after = loads(&server.received_requests().await.unwrap());
        assert_eq!(after, before + 1);
    }

    const ORDERS_PATH: &str = "/v1/wh/namespaces/sales/tables/orders";
    const ORDERS_UUID: &str = "b55d9dda-6561-423a-8bfc-787980ce421f";

    fn commit_body(r: &wiremock::Request) -> serde_json::Value {
        serde_json::from_slice(&r.body).unwrap_or_default()
    }

    fn is_commit(r: &wiremock::Request) -> bool {
        r.method == wiremock::http::Method::POST
    }

    fn commits(reqs: &[wiremock::Request]) -> Vec<serde_json::Value> {
        reqs.iter()
            .filter(|r| r.method == wiremock::http::Method::POST && r.url.path() == ORDERS_PATH)
            .map(commit_body)
            .collect()
    }

    async fn vending_session(server: &MockServer, token: &str) -> SessionCatalog {
        let cfg = catalog_config(server, "access_delegation = \"vended-credentials\"");
        SessionCatalog::for_session_with(&cfg, &static_storage(), None, token)
            .await
            .unwrap()
    }

    /// Static keys, so only the catalog half runs (no object-store probe
    /// against the fixture's `s3://` location).
    async fn static_session(server: &MockServer, token: &str) -> SessionCatalog {
        let mut body: serde_json::Value = serde_json::from_str(LOAD_TABLE_RESPONSE).unwrap();
        body["config"] = serde_json::json!({});
        Mock::given(method("GET"))
            .and(path(ORDERS_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(server)
            .await;
        let cfg = catalog_config(server, "");
        SessionCatalog::for_session_with(&cfg, &static_storage(), None, token)
            .await
            .unwrap()
    }

    /// #880: a reader's write is refused before it writes. The question is
    /// a commit that cannot apply: `main` set to the snapshot it already
    /// holds, guarded by an `assert-table-uuid` that can never match. With
    /// vended credentials a catalog refusal ends the check before the
    /// object-store probe.
    #[tokio::test]
    async fn write_check_refuses_a_reader_with_access_denied() {
        let server = mock_catalog(serde_json::json!({})).await;
        Mock::given(path(ORDERS_PATH))
            .and(is_commit)
            .respond_with(ResponseTemplate::new(403).set_body_json(serde_json::json!({
                "error": {"message": "Principal 'analyst' is not authorized for op 'SET_TABLE_SNAPSHOT_REF'",
                          "type": "ForbiddenException", "code": 403}
            })))
            .mount(&server)
            .await;
        let session = vending_session(&server, "tok-reader").await;
        let table = session.load_table(&orders()).await.unwrap();

        let err = session
            .check_write_access(&orders(), &table)
            .await
            .expect_err("a 403 refuses");
        assert_eq!(err.error_code(), sqe_core::SqeErrorCode::AccessDenied);
        assert!(err.to_string().contains("no write access"), "{err}");

        let sent = commits(&server.received_requests().await.unwrap());
        assert_eq!(sent.len(), 1, "{sent:?}");
        let wrong = uuid::Uuid::from_u128(
            uuid::Uuid::parse_str(ORDERS_UUID).unwrap().as_u128() ^ u128::MAX,
        );
        assert_eq!(
            sent[0]["requirements"],
            serde_json::json!([{"type": "assert-table-uuid", "uuid": wrong.to_string()}])
        );
        let snapshot = 3497810964824022504_i64;
        assert_eq!(
            sent[0]["updates"],
            serde_json::json!([
                {"action": "set-snapshot-ref", "ref-name": "main", "snapshot-id": snapshot, "type": "branch"},
            ])
        );
    }

    /// A table with no `main` yet (nothing written): the check sends what a
    /// first append sends (`add-snapshot`, `set-snapshot-ref` main), not an
    /// empty update list (`UPDATE_TABLE`, `table-properties-write`) and not a
    /// ref removal (the right to drop branches and tags).
    #[tokio::test]
    async fn write_check_without_main_probes_with_a_first_append() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {}, "overrides": {"prefix": "wh"}
            })))
            .mount(&server)
            .await;
        // The fixture table with its snapshot and `main` ref taken out.
        let mut body: serde_json::Value = serde_json::from_str(LOAD_TABLE_RESPONSE).unwrap();
        body["config"] = serde_json::json!({});
        let meta = body["metadata"].as_object_mut().unwrap();
        meta.insert("current-snapshot-id".into(), serde_json::json!(-1));
        meta.insert("snapshots".into(), serde_json::json!([]));
        meta.insert("snapshot-log".into(), serde_json::json!([]));
        meta.remove("refs");
        Mock::given(method("GET"))
            .and(path(ORDERS_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        Mock::given(path(ORDERS_PATH))
            .and(is_commit)
            .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
                "error": {"message": "Requirement failed: UUID does not match",
                          "type": "CommitFailedException", "code": 409}
            })))
            .mount(&server)
            .await;
        let cfg = catalog_config(&server, "");
        let session = SessionCatalog::for_session_with(&cfg, &static_storage(), None, "tok-fresh")
            .await
            .unwrap();
        let table = session.load_table(&orders()).await.unwrap();
        assert!(
            table.metadata().refs_iter().next().is_none(),
            "fixture must have no refs"
        );
        session
            .check_write_access(&orders(), &table)
            .await
            .expect("a 409 is a writer's answer");

        let sent = commits(&server.received_requests().await.unwrap());
        assert_eq!(sent.len(), 1, "{sent:?}");
        let wrong = uuid::Uuid::from_u128(
            uuid::Uuid::parse_str(ORDERS_UUID).unwrap().as_u128() ^ u128::MAX,
        );
        assert_eq!(
            sent[0]["requirements"],
            serde_json::json!([{"type": "assert-table-uuid", "uuid": wrong.to_string()}])
        );
        let updates = &sent[0]["updates"];
        assert_eq!(updates[0]["action"], "add-snapshot", "{updates}");
        assert_eq!(updates[1]["action"], "set-snapshot-ref", "{updates}");
        assert_eq!(updates[1]["ref-name"], "main");
        assert_eq!(
            updates[1]["snapshot-id"],
            updates[0]["snapshot"]["snapshot-id"]
        );
    }

    /// The failed requirement (409) is a writer's answer, on any REST
    /// catalog; the pass is cached, so a second check sends nothing.
    #[tokio::test]
    async fn write_check_passes_a_writer_and_caches_the_pass() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {}, "overrides": {"prefix": "wh"}
            })))
            .mount(&server)
            .await;
        Mock::given(path(ORDERS_PATH))
            .and(is_commit)
            .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
                "error": {"message": "Requirement failed: UUID does not match",
                          "type": "CommitFailedException", "code": 409}
            })))
            .mount(&server)
            .await;
        let session = static_session(&server, "tok-writer").await;
        let table = session.load_table(&orders()).await.unwrap();
        for _ in 0..2 {
            session
                .check_write_access(&orders(), &table)
                .await
                .expect("a writer passes");
        }
        assert_eq!(commits(&server.received_requests().await.unwrap()).len(), 1);
    }

    /// Anything but a 403 or 409 leaves the decision to the real commit.
    #[tokio::test]
    async fn write_check_is_inconclusive_on_other_errors() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {}, "overrides": {"prefix": "wh"}
            })))
            .mount(&server)
            .await;
        Mock::given(path(ORDERS_PATH))
            .and(is_commit)
            .respond_with(ResponseTemplate::new(400))
            .mount(&server)
            .await;
        let session = static_session(&server, "tok-400").await;
        let table = session.load_table(&orders()).await.unwrap();
        session
            .check_write_access(&orders(), &table)
            .await
            .expect("a 400 does not refuse");
    }

    /// Static keys no longer skip the catalog half: a 403 refuses there too.
    #[tokio::test]
    async fn write_check_asks_the_catalog_without_vending() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {}, "overrides": {"prefix": "wh"}
            })))
            .mount(&server)
            .await;
        Mock::given(path(ORDERS_PATH))
            .and(is_commit)
            .respond_with(ResponseTemplate::new(403))
            .mount(&server)
            .await;
        let session = static_session(&server, "tok-static").await;
        let table = session.load_table(&orders()).await.unwrap();
        let err = session
            .check_write_access(&orders(), &table)
            .await
            .expect_err("a 403 refuses");
        assert_eq!(err.error_code(), sqe_core::SqeErrorCode::AccessDenied);
    }

    /// The storage half writes and deletes one empty object under the
    /// table's data path, leaving nothing behind.
    #[tokio::test]
    async fn storage_probe_writes_and_deletes_one_object() {
        let dir = tempfile::tempdir().unwrap();
        let location = format!("file://{}", dir.path().display());
        let table = super::local_table_at(&location);
        assert!(super::storage_write_check(&orders(), &table)
            .await
            .is_none());
        let data = dir.path().join("data");
        assert!(data.is_dir(), "the probe wrote under {}", data.display());
        assert_eq!(
            std::fs::read_dir(&data).unwrap().count(),
            0,
            "probe deleted"
        );
    }
}

/// Raw REST calls address the `{prefix}` the server advertised, not the
/// warehouse name (#873): Nessie answers `main%7Cwarehouse`, and the old
/// `/v1/{warehouse}/...` HEAD got a 400 that read as access denied.
#[cfg(test)]
mod rest_prefix_tests {
    use iceberg::{NamespaceIdent, TableIdent};
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::SessionCatalog;

    fn events() -> TableIdent {
        TableIdent::new(
            NamespaceIdent::new("demo".to_string()),
            "events".to_string(),
        )
    }

    /// A catalog whose config answers `overrides`, and a 204 table HEAD
    /// under `table_path`.
    async fn server_with(overrides: serde_json::Value, table_path: &str) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {}, "overrides": overrides
            })))
            .mount(&server)
            .await;
        Mock::given(method("HEAD"))
            .and(path(table_path))
            .respond_with(ResponseTemplate::new(204))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("HEAD"))
            .and(path("/v1/warehouse/namespaces/demo/tables/events"))
            .respond_with(ResponseTemplate::new(400))
            .expect(0)
            .mount(&server)
            .await;
        server
    }

    async fn session(server: &MockServer, token: &str) -> SessionCatalog {
        let cfg: sqe_core::config::CatalogConfig = toml::from_str(&format!(
            "catalog_url = \"{}\"\nwarehouse = \"warehouse\"",
            server.uri()
        ))
        .unwrap();
        SessionCatalog::for_session_with(&cfg, &Default::default(), None, token)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn access_check_prefix_table() {
        // (label, config overrides, token, the table HEAD path the check must hit)
        let rows = [
            (
                // Already percent-encoded on the wire; wiremock matches the raw path.
                "access_check_uses_the_advertised_prefix_verbatim",
                serde_json::json!({"prefix": "main%7Cwarehouse"}),
                "tok-prefix",
                "/v1/main%7Cwarehouse/namespaces/demo/tables/events",
            ),
            (
                "no_advertised_prefix_means_no_segment",
                serde_json::json!({}),
                "tok-noprefix",
                "/v1/namespaces/demo/tables/events",
            ),
        ];
        for (label, overrides, token, table_path) in rows {
            let server = server_with(overrides, table_path).await;
            session(&server, token)
                .await
                .authorize_table_access(&events())
                .await
                .unwrap_or_else(|e| panic!("{label}: HEAD under the expected path: {e}"));
            server.verify().await;
        }
    }

    /// A breaker due for its recovery probe: the URL is built before the
    /// probe is admitted, and must still carry the advertised prefix, or the
    /// probe fails on a wrong URL and the breaker never closes.
    #[tokio::test]
    async fn recovery_probe_goes_to_the_advertised_prefix() {
        use std::sync::Arc;
        use std::time::Duration;

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {}, "overrides": {"prefix": "main%7Cwarehouse"}
            })))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/main%7Cwarehouse/namespaces/demo/views"))
            .respond_with(ResponseTemplate::new(200).set_body_string("{}"))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/v1/warehouse/namespaces/demo/views"))
            .respond_with(ResponseTemplate::new(400))
            .expect(0)
            .mount(&server)
            .await;
        let breaker = Arc::new(super::CircuitBreaker::new(
            "prefix-probe",
            1,
            Duration::ZERO,
        ));
        breaker.record_failure();
        assert_eq!(breaker.state_label(), "open");
        let session = SessionCatalog::new(
            &server.uri(),
            "warehouse",
            "tok-probe",
            &Default::default(),
            None,
            None,
            Some(Arc::clone(&breaker)),
            false,
        )
        .await
        .unwrap();

        let schema = serde_json::json!({
            "type": "struct", "schema-id": 0,
            "fields": [{"id": 1, "name": "x", "required": false, "type": "int"}]
        });
        session
            .create_view(
                &NamespaceIdent::new("demo".to_string()),
                "v",
                "SELECT 1 AS x",
                &NamespaceIdent::new("demo".to_string()),
                &schema,
                &Default::default(),
            )
            .await
            .expect("probe admitted under the advertised prefix");
        server.verify().await;
        assert_eq!(breaker.state_label(), "closed");
    }
}

#[cfg(test)]
mod catalog_scope_backstop_tests {
    use super::*;
    use sqe_core::catalog_scope::{CatalogAccess, CatalogScope};

    fn scope() -> Arc<CatalogScope> {
        Arc::new(CatalogScope::new(
            "user-1",
            "jti-1",
            chrono::Utc::now() + chrono::Duration::minutes(5),
            [
                ("rw".to_string(), CatalogAccess::ReadWrite),
                ("ro".to_string(), CatalogAccess::ReadOnly),
            ],
        ))
    }

    fn catalog(name: &str, scoped: bool) -> Arc<SessionCatalog> {
        Arc::new(
            SessionCatalog::unconfigured(&StorageConfig::default(), None)
                .with_catalog_scope(scoped.then(scope), name),
        )
    }

    #[test]
    fn unscoped_catalog_is_writable() {
        assert!(catalog("anything", false).ensure_writable().is_ok());
    }

    #[test]
    fn read_write_passes_read_only_and_unknown_refuse() {
        assert!(catalog("rw", true).ensure_writable().is_ok());
        assert!(catalog("RW", true).ensure_writable().is_ok());
        let ro = catalog("ro", true).ensure_writable().unwrap_err();
        assert_eq!(ro.error_code(), sqe_core::SqeErrorCode::AccessDenied);
        let other = catalog("other", true).ensure_writable().unwrap_err();
        assert_eq!(other.error_code(), sqe_core::SqeErrorCode::CatalogNotFound);
    }

    #[tokio::test]
    async fn bridge_refuses_mutation_before_the_backend() {
        let bridge = catalog("ro", true).as_catalog();
        let ns = NamespaceIdent::new("n".to_string());
        let err = bridge
            .create_namespace(&ns, HashMap::new())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("read-only"), "{err}");
        let err = bridge
            .drop_table(&TableIdent::new(ns, "t".to_string()))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("read-only"), "{err}");
    }

    #[tokio::test]
    async fn sibling_outside_scope_is_not_found() {
        let err = catalog("rw", true)
            .for_sibling_warehouse("elsewhere")
            .await
            .unwrap_err();
        assert_eq!(err.error_code(), sqe_core::SqeErrorCode::CatalogNotFound);
    }
}
