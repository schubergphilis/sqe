use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, OnceLock};

use chrono::{DateTime, Utc};
use dashmap::DashMap;
use tracing::{debug, info, warn};

use sqe_auth::Authenticator;
use sqe_auth::{AuthProvider, FlightCredentials, Identity};
use sqe_core::snapshot_properties::SnapshotProperties;
use sqe_core::Session;

fn now_micros() -> i64 {
    Utc::now().timestamp_micros()
}

fn micros_to_datetime(micros: i64) -> DateTime<Utc> {
    DateTime::<Utc>::from_timestamp_micros(micros).unwrap_or_else(Utc::now)
}

/// Manages authenticated sessions for the coordinator.
///
/// Sessions are created during the Flight SQL handshake via the pluggable
/// `AuthProvider` chain and stored in a concurrent map keyed by session ID.
/// The session ID is returned to the client as a bearer token for subsequent
/// requests.
///
/// Supports two construction modes:
/// - `new(Arc<Authenticator>)` — legacy path, backwards compatible
/// - `with_provider(Arc<dyn AuthProvider>)` — new pluggable path
///
/// On each `get_session` call, the manager checks if the session's token
/// has expired and evicts it if so. Expired sessions are evicted automatically.
pub struct SessionManager {
    /// The pluggable auth provider (may be a single provider or an AuthChain).
    auth_provider: Arc<dyn AuthProvider>,
    /// Legacy authenticator kept for token cache lookups (background refresh).
    /// Will be `None` when constructed via `with_provider`.
    legacy_authenticator: Option<Arc<Authenticator>>,
    sessions: DashMap<String, Arc<Session>>,
    /// Per-session last activity timestamp (micros since epoch) kept outside
    /// the Session Arc so touching it on every Flight RPC is a single atomic
    /// store instead of a deep clone of the Session.
    last_activity: DashMap<String, Arc<AtomicI64>>,
    /// Finding 405: bearer-token fingerprint -> session id, so a client that
    /// replays the same JWT on every request (ADBC/dbt, Spark, MCP) reuses
    /// one session instead of minting one per call. `token_of` is the
    /// reverse map used to drop the fingerprint when the session goes.
    by_token: DashMap<String, String>,
    token_of: DashMap<String, String>,
    /// Optional Prometheus metrics for tracking token refreshes.
    metrics: Option<Arc<sqe_metrics::MetricsRegistry>>,
    /// COORD-04: hard upper bound on the number of live sessions. Each
    /// successful auth allocates a fresh UUID-keyed session; without a cap the
    /// map is bounded only by the idle/absolute sweeper, so a client that
    /// re-authenticates per request (or a burst of valid logins) grows it
    /// unbounded between sweeps. When an insert would exceed the cap, the
    /// least-recently-active session is evicted first. `0` disables the cap
    /// (TTL-only behaviour, the prior default).
    max_sessions: usize,
    /// Called with every session that leaves the map (#824): a Flight SQL
    /// transaction lives on its session, so the query handler rolls it
    /// back here.
    on_session_end: OnceLock<SessionEndHook>,
}

type SessionEndHook = Box<dyn Fn(&Session) + Send + Sync>;

/// COORD-04: default session-count cap when none is configured. Sized so a
/// normal multi-tenant coordinator never hits it, while still bounding the map
/// against a re-auth-per-request client between sweeps. Override via
/// [`SessionManager::with_max_sessions`].
const DEFAULT_MAX_SESSIONS: usize = 10_000;

impl SessionManager {
    /// Number of live sessions.
    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }

    /// Run `hook` for every session removed from now on: evicted at the
    /// cap, expired, swept, or closed. Only the first hook set is kept.
    pub fn on_session_end(&self, hook: impl Fn(&Session) + Send + Sync + 'static) {
        if self.on_session_end.set(Box::new(hook)).is_err() {
            warn!("session-end hook already set; ignoring a second one");
        }
    }

    fn session_ended(&self, session: &Session) {
        if let Some(hook) = self.on_session_end.get() {
            hook(session);
        }
    }

    fn update_active_sessions_metric(&self) {
        if let Some(ref metrics) = self.metrics {
            metrics.active_sessions.set(self.sessions.len() as i64);
        }
    }

    /// Create a new `SessionManager` with the legacy `Authenticator`.
    ///
    /// The `Authenticator` is used both as an `AuthProvider` (via its trait impl)
    /// and for its token cache (background refresh).
    pub fn new(authenticator: Arc<Authenticator>) -> Self {
        Self {
            auth_provider: authenticator.clone() as Arc<dyn AuthProvider>,
            legacy_authenticator: Some(authenticator),
            sessions: DashMap::new(),
            last_activity: DashMap::new(),
            by_token: DashMap::new(),
            token_of: DashMap::new(),
            metrics: None,
            max_sessions: DEFAULT_MAX_SESSIONS,
            on_session_end: OnceLock::new(),
        }
    }

    /// Create a new `SessionManager` with a pluggable `AuthProvider`.
    ///
    /// Use this for the new auth chain architecture. Background token refresh
    /// via the legacy token cache is not available in this mode; providers
    /// should handle refresh via `refresh_catalog_token` instead.
    pub fn with_provider(provider: Arc<dyn AuthProvider>) -> Self {
        Self {
            auth_provider: provider,
            legacy_authenticator: None,
            sessions: DashMap::new(),
            last_activity: DashMap::new(),
            by_token: DashMap::new(),
            token_of: DashMap::new(),
            metrics: None,
            max_sessions: DEFAULT_MAX_SESSIONS,
            on_session_end: OnceLock::new(),
        }
    }

    /// Create a `SessionManager` that authenticates via a pluggable provider
    /// (typically an [`AuthChain`]) but keeps the legacy [`Authenticator`]
    /// around for the username/password token cache lookup path in
    /// [`Self::get_session`].
    ///
    /// This is the production wiring when `[[auth.providers]]` is non-empty:
    /// the chain handles `bearer_token`, `client_credentials`, `mtls`, etc.
    /// and the same `Authenticator` instance whose `start_refresh_task` is
    /// already running stays attached so legacy username/password sessions
    /// continue to refresh in the background.
    ///
    /// Without this constructor the Flight SQL handshake path (which routes
    /// through `auth_provider.authenticate`) sees only the legacy
    /// `Authenticator` and rejects every bearer-only credential as
    /// `NotMyCredentials` — even when the user's config declares a
    /// `bearer_token` provider that the Trino-compat HTTP path uses
    /// successfully.
    pub fn with_provider_and_legacy(
        provider: Arc<dyn AuthProvider>,
        legacy_authenticator: Arc<Authenticator>,
    ) -> Self {
        Self {
            auth_provider: provider,
            legacy_authenticator: Some(legacy_authenticator),
            sessions: DashMap::new(),
            last_activity: DashMap::new(),
            by_token: DashMap::new(),
            token_of: DashMap::new(),
            metrics: None,
            max_sessions: DEFAULT_MAX_SESSIONS,
            on_session_end: OnceLock::new(),
        }
    }

    /// Attach Prometheus metrics registry for tracking token refresh events.
    #[must_use = "with_metrics consumes self; bind the returned SessionManager"]
    pub fn with_metrics(mut self, metrics: Arc<sqe_metrics::MetricsRegistry>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// COORD-04: set the hard upper bound on live sessions. `0` disables the
    /// cap (TTL-only). Wire this from `[coordinator]` config at startup.
    #[must_use = "with_max_sessions consumes self; bind the returned SessionManager"]
    pub fn with_max_sessions(mut self, max_sessions: usize) -> Self {
        self.max_sessions = max_sessions;
        self
    }

    /// COORD-04: when the sessions map is at or above the cap, evict
    /// least-recently-active sessions until there is room for one more. Called
    /// just before inserting a freshly-authenticated session. A no-op when the
    /// cap is `0` (disabled) or the map is below the cap.
    fn evict_to_make_room(&self) {
        if self.max_sessions == 0 {
            return;
        }
        // Evict until strictly below the cap so the upcoming insert lands at
        // exactly `max_sessions`.
        while self.sessions.len() >= self.max_sessions {
            // Find the least-recently-active session id. `last_activity` holds
            // an atomic micros timestamp per session; pick the smallest.
            let lru_id = self
                .sessions
                .iter()
                .map(|entry| {
                    let id = entry.key().clone();
                    let last = self
                        .last_activity
                        .get(&id)
                        .map(|a| a.load(Ordering::Relaxed))
                        .unwrap_or(0);
                    (last, id)
                })
                .min_by_key(|(last, _)| *last)
                .map(|(_, id)| id);

            match lru_id {
                Some(id) => {
                    if let Some((_, session)) = self.sessions.remove(&id) {
                        self.session_ended(&session);
                        self.last_activity.remove(&id);
                        self.forget_token(&id);
                        self.update_active_sessions_metric();
                        warn!(
                            session_id = %session_log_id(&id),
                            cap = self.max_sessions,
                            "COORD-04: session cap reached, evicting least-recently-active session"
                        );
                    } else {
                        // Concurrent removal won the race; re-check the loop.
                        break;
                    }
                }
                // Map drained underneath us (concurrent sweep); nothing to do.
                None => break,
            }
        }
    }

    /// Authenticate using `FlightCredentials` via the configured provider chain.
    ///
    /// Returns the session wrapped in an Arc. The session ID can be used
    /// as a bearer token for subsequent Flight SQL requests.
    pub async fn authenticate_credentials(
        &self,
        credentials: &FlightCredentials,
    ) -> sqe_core::Result<Arc<Session>> {
        let identity = self
            .auth_provider
            .authenticate(credentials)
            .await
            .map_err(|e| match e {
                // #562: the pre-auth limiter denied before any provider ran.
                // Carried as ResourceExhausted so Flight answers
                // RESOURCE_EXHAUSTED, not UNAUTHENTICATED.
                sqe_auth::AuthError::RateLimited => sqe_core::SqeError::with_code(
                    sqe_core::SqeErrorCode::ResourceExhausted,
                    "authentication rate limit",
                ),
                other => sqe_core::SqeError::Auth(other.to_string()),
            })?;

        let session = self.identity_to_session(&identity);
        let session_id = session.id.clone();
        let session = Arc::new(session);
        // COORD-04: bound the sessions map before inserting the new entry.
        self.evict_to_make_room();
        self.sessions.insert(session_id.clone(), session.clone());
        self.last_activity
            .insert(session_id.clone(), Arc::new(AtomicI64::new(now_micros())));
        self.update_active_sessions_metric();

        info!(user_id = %identity.user_id, "Session created");
        debug!(
            session_id = %session_log_id(&session_id),
            user_id = %identity.user_id,
            "Session details"
        );

        Ok(session)
    }

    /// Resolve the session for a raw bearer token (a JWT the client replays
    /// on every request), authenticating only on the first sight of it.
    ///
    /// Finding 405: the Flight path used to call `authenticate_credentials`
    /// for every JWT-bearer request, minting a session, an audit event and a
    /// JWKS validation per RPC and letting the session map grow with request
    /// count. The token fingerprint now indexes the session: a hit returns the
    /// existing session (still subject to `get_session`'s expiry eviction), a
    /// miss authenticates and records the mapping. The boolean is `true` when
    /// a session was created, so callers emit auth-success events only then.
    pub async fn session_for_bearer(
        &self,
        token: &str,
        peer_ip: Option<&str>,
    ) -> sqe_core::Result<(Arc<Session>, bool)> {
        let fingerprint = bearer_fingerprint(token);
        if let Some(id) = self.by_token.get(&fingerprint).map(|e| e.value().clone()) {
            if let Some(session) = self.get_session(&id) {
                return Ok((session, false));
            }
            // Expired or evicted underneath the mapping; fall through and
            // re-authenticate so an expired JWT is rejected by the provider.
            self.by_token.remove(&fingerprint);
            self.token_of.remove(&id);
        }
        // Only a token the cache did not know reaches the provider, and so
        // the pre-auth limiter (#562): replaying a validated bearer spends no
        // budget, the same rule the Trino Basic path applies.
        let credentials = FlightCredentials {
            bearer_token: Some(sqe_core::SecretString::new(token.to_string())),
            peer_ip: peer_ip.map(str::to_string),
            ..Default::default()
        };
        let session = self.authenticate_credentials(&credentials).await?;
        self.by_token
            .insert(fingerprint.clone(), session.id.clone());
        self.token_of.insert(session.id.clone(), fingerprint);
        Ok((session, true))
    }

    fn forget_token(&self, session_id: &str) {
        if let Some((_, fingerprint)) = self.token_of.remove(session_id) {
            self.by_token.remove(&fingerprint);
        }
    }

    /// Authenticate a user via username/password (legacy convenience method).
    ///
    /// Wraps the credentials into `FlightCredentials` and delegates to
    /// `authenticate_credentials`. This preserves backward compatibility
    /// with the existing Flight SQL handshake flow.
    pub async fn authenticate(
        &self,
        username: &str,
        password: &str,
    ) -> sqe_core::Result<Arc<Session>> {
        let credentials = FlightCredentials {
            username: Some(username.to_string()),
            password: Some(sqe_core::SecretString::new(password.to_string())),
            ..Default::default()
        };
        self.authenticate_credentials(&credentials).await
    }

    /// Convert an `Identity` into a `Session`.
    ///
    /// Prefer the provider-supplied `expires_at` so the session evicts when the
    /// underlying access token actually expires. Fall back to a 1-hour default
    /// only when the provider has no lifetime concept (anonymous, mTLS).
    /// Issue #26.
    fn identity_to_session(&self, identity: &Identity) -> Session {
        // Shared mapping (finding 204): every entry point builds the same
        // session shape from `Identity::into_session`.
        identity.to_session(None)
    }

    /// Look up a session by its ID (bearer token).
    ///
    /// If the legacy authenticator is present and the background refresh task
    /// has updated the token in the cache, the stored session is updated with
    /// the fresh token. If the token has expired and is no longer in the cache,
    /// the session is evicted.
    ///
    /// Each successful lookup also updates the session's `last_activity`
    /// timestamp so that the idle-timeout sweeper can detect stale sessions.
    pub fn get_session(&self, session_id: &str) -> Option<Arc<Session>> {
        let session = self.sessions.get(session_id)?.clone();

        if let Some(ref authenticator) = self.legacy_authenticator {
            if let Some(cached) = authenticator.get_cached_token(session_id) {
                // Both sides are `SecretString` now (finding 208): compare the
                // exposed bytes and move the secret through unchanged rather
                // than re-wrapping a plain `String`.
                if cached.access_token.expose() != session.access_token().expose() {
                    let mut updated = (*session).clone();
                    updated.rotate_credentials(sqe_core::Credentials::new(
                        cached.access_token,
                        cached.refresh_token,
                        cached.expiry,
                    ));
                    let updated = Arc::new(updated);
                    self.sessions
                        .insert(session_id.to_string(), updated.clone());
                    self.record_activity(session_id);
                    debug!(
                        session_id = %session_log_id(session_id),
                        "Session updated with refreshed token"
                    );
                    if let Some(ref metrics) = self.metrics {
                        metrics
                            .token_refresh_total
                            .with_label_values(&["success"])
                            .inc();
                    }
                    return Some(updated);
                }
                self.record_activity(session_id);
                return Some(session);
            }
        }

        if session.token_expiry() <= Utc::now() {
            warn!(session_id = %session_log_id(session_id), "Session token expired, evicting");
            self.sessions.remove(session_id);
            self.session_ended(&session);
            self.last_activity.remove(session_id);
            self.forget_token(session_id);
            self.update_active_sessions_metric();
            return None;
        }

        self.record_activity(session_id);
        Some(session)
    }

    fn record_activity(&self, session_id: &str) {
        if let Some(entry) = self.last_activity.get(session_id) {
            entry.store(now_micros(), Ordering::Relaxed);
        } else {
            self.last_activity.insert(
                session_id.to_string(),
                Arc::new(AtomicI64::new(now_micros())),
            );
        }
    }

    fn last_activity_at(&self, session_id: &str, fallback: DateTime<Utc>) -> DateTime<Utc> {
        self.last_activity
            .get(session_id)
            .map(|entry| micros_to_datetime(entry.load(Ordering::Relaxed)))
            .unwrap_or(fallback)
    }

    /// Update the session's `write_branch` so subsequent writes route to the
    /// named Iceberg branch. Passing `None` clears the override.
    ///
    /// The session is copied (because `Session` is behind an `Arc` and cannot
    /// be mutated in place), mutated, and re-inserted atomically.
    pub fn set_write_branch(&self, session_id: &str, branch: Option<String>) -> bool {
        self.update_session(session_id, |s| s.set_write_branch(branch))
    }

    /// Update the session's snapshot properties, which its later autocommit
    /// writes stamp into their commit. Passing `None` clears them. Returns
    /// `false` for a session the manager does not hold, so the caller can
    /// refuse the statement instead of dropping it.
    pub fn set_snapshot_properties(
        &self,
        session_id: &str,
        properties: Option<Arc<SnapshotProperties>>,
    ) -> bool {
        self.update_session(session_id, |s| s.set_snapshot_properties(properties))
    }

    /// Copy the stored session, apply `mutate`, re-insert. The read guard is
    /// dropped BEFORE the insert: `DashMap::insert` on a shard whose read
    /// guard the same thread still holds deadlocks (the first test of
    /// `set_default_scope` hung exactly there; `set_write_branch` had the
    /// same shape and no test).
    fn update_session(&self, session_id: &str, mutate: impl FnOnce(&mut Session)) -> bool {
        let Some(mut updated) = self
            .sessions
            .get(session_id)
            .map(|entry| (**entry.value()).clone())
        else {
            return false;
        };
        mutate(&mut updated);
        self.sessions
            .insert(session_id.to_string(), Arc::new(updated));
        self.record_activity(session_id);
        true
    }

    /// `USE [catalog.]schema` for a stored session (review 707): the Flight
    /// path has no per-request header to carry the default scope, so the
    /// statement mutates the session every later request resolves through.
    /// Same copy-and-reinsert shape as [`Self::set_write_branch`].
    pub fn set_default_scope(
        &self,
        session_id: &str,
        catalog: Option<String>,
        schema: String,
    ) -> bool {
        self.update_session(session_id, |s| s.set_default_scope(catalog, schema))
    }

    /// Flight `SetSessionOptions {catalog, schema}`: either half alone, so a
    /// client can switch catalog without naming a schema.
    pub fn set_session_scope(
        &self,
        session_id: &str,
        catalog: Option<String>,
        schema: Option<String>,
    ) -> bool {
        self.update_session(session_id, |s| {
            if catalog.is_some() {
                s.default_catalog = catalog;
            }
            if schema.is_some() {
                s.default_schema = schema;
            }
        })
    }

    /// `BEGIN` / `COMMIT` / `ROLLBACK` for a stored session (#820). Flight
    /// SQL has no transaction header, so the explicit transaction lives on
    /// the session every later request on the same token resolves through.
    pub fn set_transaction_id(&self, session_id: &str, transaction_id: Option<String>) -> bool {
        self.update_session(session_id, |s| s.transaction_id = transaction_id)
    }

    /// Save current sessions to a JSON file for crash recovery.
    ///
    /// Only non-sensitive fields are serialized (id, username, expires_at).
    /// Access tokens are deliberately excluded — on restore, sessions must
    /// re-authenticate via the OIDC provider.
    /// Failure is non-fatal: errors are logged and the caller receives an `Err`.
    pub fn snapshot_to_file(&self, path: &str) -> Result<(), String> {
        let sessions: Vec<_> = self
            .sessions
            .iter()
            .map(|entry| {
                let session = entry.value();
                serde_json::json!({
                    "id": session.id,
                    "username": session.user.username,
                    "expires_at": session.token_expiry().to_rfc3339(),
                })
            })
            .collect();

        let json = serde_json::to_string_pretty(&sessions)
            .map_err(|e| format!("Failed to serialize sessions: {e}"))?;
        // Session ids are Flight bearers: write 0600 to a sibling temp file and
        // rename over the target so the file is never world-readable, not even
        // between create and chmod (#743; mirrors `sqe_core::secret`).
        let tmp = format!("{path}.tmp");
        std::fs::write(&tmp, json).map_err(|e| format!("Failed to write session snapshot: {e}"))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600))
                .map_err(|e| format!("Failed to chmod session snapshot: {e}"))?;
        }
        std::fs::rename(&tmp, path)
            .map_err(|e| format!("Failed to rename session snapshot into place: {e}"))?;
        tracing::debug!(
            path = path,
            count = sessions.len(),
            "Session snapshot saved"
        );
        Ok(())
    }

    /// Restore sessions from a JSON snapshot file.
    ///
    /// A missing file is not an error: there is simply nothing to restore.
    /// Any other read failure, or a snapshot that does not parse, is
    /// returned to the caller so a corrupt or unreadable snapshot is visible
    /// at startup instead of being logged once and forgotten (finding 812).
    /// Full restore (re-creating live `Session` objects) requires re-validating
    /// tokens against the OIDC provider and is deferred to a future iteration.
    pub fn restore_from_file(&self, path: &str) -> std::io::Result<()> {
        let content = match std::fs::read_to_string(path) {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        match serde_json::from_str::<serde_json::Value>(&content) {
            Ok(serde_json::Value::Array(entries)) => {
                tracing::info!(
                    path = path,
                    count = entries.len(),
                    "Found session snapshot — full restore requires token re-validation (not yet implemented)"
                );
                Ok(())
            }
            Ok(_) => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("session snapshot {path} has unexpected format (expected a JSON array)"),
            )),
            Err(e) => Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("session snapshot {path} failed to parse: {e}"),
            )),
        }
    }

    /// Remove a session from the manager.
    pub fn remove_session(&self, id: &str) {
        if let Some((_, session)) = self.sessions.remove(id) {
            self.session_ended(&session);
            self.last_activity.remove(id);
            self.forget_token(id);
            self.update_active_sessions_metric();
            debug!(session_id = %session_log_id(id), "Session removed");
        }
    }

    /// Sweep sessions that have exceeded the idle or absolute timeout.
    ///
    /// Returns the number of sessions removed. This is intended to be
    /// called periodically by a background task (e.g. the credential
    /// refresh loop).
    pub fn sweep_expired_sessions(
        &self,
        idle_timeout_secs: u64,
        absolute_timeout_secs: u64,
    ) -> usize {
        let mut removed = 0;
        let idle_timeout = chrono::Duration::seconds(idle_timeout_secs as i64);
        let absolute_timeout = std::time::Duration::from_secs(absolute_timeout_secs);
        let now = Utc::now();
        let expired_ids: Vec<String> = self
            .sessions
            .iter()
            .filter(|entry| {
                let session = entry.value();
                let last = self.last_activity_at(entry.key(), session.last_activity);
                let idle = now - last > idle_timeout;
                idle || session.is_absolute_expired(absolute_timeout)
            })
            .map(|entry| entry.key().clone())
            .collect();

        for id in expired_ids {
            if let Some((_, session)) = self.sessions.remove(&id) {
                self.session_ended(&session);
                self.last_activity.remove(&id);
                self.forget_token(&id);
                let reason = if session.is_absolute_expired(absolute_timeout) {
                    "absolute timeout"
                } else {
                    "idle timeout"
                };
                warn!(
                    session_id = %session_log_id(&id),
                    username = %session.user.username,
                    reason = reason,
                    "Session expired, evicting"
                );
                removed += 1;
            }
        }

        if removed > 0 {
            self.update_active_sessions_metric();
            info!(count = removed, "Swept expired sessions");
        }

        removed
    }
}

/// Full SHA-256 of the bearer bytes. Used only as a map key, never logged.
fn bearer_fingerprint(token: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(token.as_bytes()))
}

/// The form of a session id that may appear in logs, spans and audit events:
/// the first 16 hex chars of its SHA-256. A Flight session id is accepted as
/// a bearer credential, so the raw value must never be written anywhere an
/// operator or log pipeline can read it. The hash still correlates events of
/// one session.
pub fn session_log_id(session_id: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(&Sha256::digest(session_id.as_bytes())[..8])
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{Duration, Utc};
    use sqe_core::config::AuthConfig;
    use sqe_core::Session;

    /// Build a minimal `AuthConfig` that constructs an HTTP client without any
    /// network access. The OIDC password grant path is selected because
    /// `keycloak_url` is non-empty and `token_endpoint` is empty.
    fn test_auth_config() -> AuthConfig {
        AuthConfig {
            keycloak_url: "http://localhost:18080".to_string(),
            realm: "test".to_string(),
            client_id: "test-client".to_string(),
            client_secret: sqe_core::SecretString::new("secret".to_string()),
            token_endpoint: String::new(),
            token_refresh_buffer_secs: 60,
            ssl_verification: false,
            tls_skip_verify: false,
            roles_claim: "realm_access.roles".to_string(),
            providers: Vec::new(),
            role_mappings: std::collections::HashMap::new(),
            external: None,
            admin_roles: Vec::new(),
            refresh_roles: Vec::new(),
            catalog_token_exchange: None,
        }
    }

    /// Build an `Authenticator` synchronously. `Authenticator::new` only
    /// constructs an HTTP client — it makes no network calls.
    async fn make_authenticator() -> Arc<Authenticator> {
        Arc::new(
            Authenticator::new(&test_auth_config())
                .await
                .expect("Authenticator::new should not make network calls"),
        )
    }

    /// Build a fresh `Session` with a token that expires one hour from now.
    fn make_session(username: &str) -> Session {
        Session::new(
            username.to_string(),
            sqe_core::SecretString::new("access_tok".to_string()),
            Some(sqe_core::SecretString::new("refresh_tok".to_string())),
            Utc::now() + Duration::hours(1),
            vec!["analyst".to_string()],
        )
    }

    /// Build a `Session` whose token has already expired (in the past).
    fn make_expired_token_session(username: &str) -> Session {
        Session::new(
            username.to_string(),
            sqe_core::SecretString::new("expired_tok".to_string()),
            None,
            Utc::now() - Duration::minutes(5),
            vec![],
        )
    }

    // -----------------------------------------------------------------------
    // Test: get_session returns None on an empty manager
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn get_session_returns_none_on_empty_manager() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        assert!(
            manager.get_session("nonexistent-id").is_none(),
            "Expected None for unknown session ID on empty manager"
        );
    }

    // -----------------------------------------------------------------------
    // Test: creating a session and retrieving it by ID
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn insert_and_retrieve_session() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        let session = Arc::new(make_session("alice"));
        let id = session.id.clone();

        // Insert directly via the private DashMap (allowed because this test
        // module is a child of the module that owns `SessionManager`).
        manager.sessions.insert(id.clone(), session.clone());

        // get_session should find the session. Note: get_session always calls
        // authenticator.get_cached_token first; since no token was inserted
        // into the authenticator's cache the `None` branch is taken, then the
        // token_expiry check passes (token is valid for 1 h), and the session
        // is returned with a refreshed last_activity timestamp.
        let retrieved = manager
            .get_session(&id)
            .expect("Session should be found by its ID");

        assert_eq!(retrieved.id, id, "Retrieved session ID must match");
        assert_eq!(retrieved.user.username, "alice");
    }

    // -----------------------------------------------------------------------
    // Test: USE mutates the stored session (review 707, Flight path)
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn set_default_scope_updates_the_stored_session() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);
        let session = Arc::new(make_session("carol"));
        let id = session.id.clone();
        manager.sessions.insert(id.clone(), session);

        assert!(manager.set_default_scope(&id, None, "analytics".into()));
        let after_schema = manager.get_session(&id).expect("session");
        assert_eq!(after_schema.default_schema.as_deref(), Some("analytics"));
        assert!(
            after_schema.default_catalog.is_none(),
            "USE schema alone keeps the catalog"
        );

        assert!(manager.set_default_scope(&id, Some("lake".into()), "sales".into()));
        let after_both = manager.get_session(&id).expect("session");
        assert_eq!(after_both.default_catalog.as_deref(), Some("lake"));
        assert_eq!(after_both.default_schema.as_deref(), Some("sales"));

        assert!(manager.set_default_scope(&id, None, "hr".into()));
        let after_schema_only = manager.get_session(&id).expect("session");
        assert_eq!(
            after_schema_only.default_catalog.as_deref(),
            Some("lake"),
            "USE schema keeps the catalog a previous USE set"
        );
        assert_eq!(after_schema_only.default_schema.as_deref(), Some("hr"));

        assert!(
            !manager.set_default_scope("no-such-session", None, "x".into()),
            "an unknown session reports false so the caller can error"
        );

        // Same copy-and-reinsert path as SET WRITE_BRANCH, which had no test
        // and deadlocked on the DashMap shard until `update_session` dropped
        // the read guard before inserting.
        assert!(manager.set_write_branch(&id, Some("audit".into())));
        let with_branch = manager.get_session(&id).expect("session");
        assert_eq!(with_branch.write_branch.as_deref(), Some("audit"));
        assert_eq!(
            with_branch.default_schema.as_deref(),
            Some("hr"),
            "one setter does not clobber the other"
        );
    }

    // -----------------------------------------------------------------------
    // Test: SET SNAPSHOT_PROPERTIES mutates the stored session
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn set_snapshot_properties_updates_the_stored_session() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);
        let session = Arc::new(make_session("dave"));
        let id = session.id.clone();
        manager.sessions.insert(id.clone(), session);

        let props = Arc::new(
            SnapshotProperties::try_new([("copy.run".to_string(), "42".to_string())]).unwrap(),
        );
        assert!(manager.set_snapshot_properties(&id, Some(props.clone())));
        let with_props = manager.get_session(&id).expect("session");
        assert_eq!(with_props.snapshot_properties, Some(props));

        // The other copy-and-reinsert setters must not clobber it, nor it them.
        assert!(manager.set_write_branch(&id, Some("audit".into())));
        let with_both = manager.get_session(&id).expect("session");
        assert_eq!(with_both.write_branch.as_deref(), Some("audit"));
        assert!(with_both.snapshot_properties.is_some());

        assert!(manager.set_snapshot_properties(&id, None));
        let cleared = manager.get_session(&id).expect("session");
        assert!(cleared.snapshot_properties.is_none());
        assert_eq!(cleared.write_branch.as_deref(), Some("audit"));

        assert!(
            !manager.set_snapshot_properties("no-such-session", None),
            "an unknown session reports false so the caller can refuse the statement"
        );
    }

    // -----------------------------------------------------------------------
    // Test: unknown session ID returns None
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn get_session_returns_none_for_unknown_id() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        // Insert one real session so the map is not trivially empty
        let session = Arc::new(make_session("bob"));
        manager.sessions.insert(session.id.clone(), session);

        assert!(
            manager.get_session("completely-wrong-id").is_none(),
            "Should return None for an ID that was never inserted"
        );
    }

    // -----------------------------------------------------------------------
    // Test: get_session evicts sessions whose token has expired (no cache hit)
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn get_session_evicts_expired_token_session() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        // A session whose token_expiry is in the past and is NOT in the
        // authenticator's token cache — the manager should evict it.
        let session = Arc::new(make_expired_token_session("charlie"));
        let id = session.id.clone();
        manager.sessions.insert(id.clone(), session);

        // get_session: no cache hit → token_expiry <= Utc::now() → evict → None
        let result = manager.get_session(&id);
        assert!(
            result.is_none(),
            "Expired token session with no cache entry should be evicted and return None"
        );

        // Confirm the session was actually removed from the map
        assert!(
            manager.sessions.get(&id).is_none(),
            "Evicted session must not remain in the sessions map"
        );
    }

    // -----------------------------------------------------------------------
    // Test: remove_session removes an existing session
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn remove_session_removes_existing_session() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        let session = Arc::new(make_session("dave"));
        let id = session.id.clone();
        manager.sessions.insert(id.clone(), session);

        // Confirm it exists before removal
        assert!(manager.sessions.get(&id).is_some());

        manager.remove_session(&id);

        assert!(
            manager.sessions.get(&id).is_none(),
            "Session should be absent after remove_session"
        );
    }

    // A removed or swept session reaches the session-end hook (#824).
    #[tokio::test]
    async fn ended_sessions_reach_the_session_end_hook() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);
        let ended = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen = Arc::clone(&ended);
        manager.on_session_end(move |s| seen.lock().unwrap().push(s.user.username.clone()));

        let removed = Arc::new(make_session("dave"));
        manager.sessions.insert(removed.id.clone(), Arc::clone(&removed));
        manager.remove_session(&removed.id);
        manager.remove_session(&removed.id);

        let idle = Arc::new(make_session("erin"));
        manager.sessions.insert(idle.id.clone(), Arc::clone(&idle));
        manager.last_activity.insert(
            idle.id.clone(),
            Arc::new(AtomicI64::new(
                (Utc::now() - chrono::Duration::hours(2)).timestamp_micros(),
            )),
        );
        assert_eq!(manager.sweep_expired_sessions(60, 86_400), 1);

        assert_eq!(*ended.lock().unwrap(), ["dave", "erin"]);
    }

    // -----------------------------------------------------------------------
    // Test: remove_session is a no-op for non-existent ID
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn remove_session_noop_for_unknown_id() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        // Should not panic
        manager.remove_session("no-such-id");

        assert_eq!(
            manager.sessions.len(),
            0,
            "Manager should still be empty after removing unknown ID"
        );
    }

    // -----------------------------------------------------------------------
    // Test: sweep_expired_sessions returns 0 for an empty manager
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn sweep_empty_manager_returns_zero() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        let removed = manager.sweep_expired_sessions(900, 28800);
        assert_eq!(removed, 0, "Empty manager sweep should remove nothing");
    }

    // -----------------------------------------------------------------------
    // Test: sweep_expired_sessions removes idle sessions
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn sweep_removes_idle_sessions() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        // Create a session and backdate its last_activity so it looks idle
        let mut session = make_session("eve");
        // 20 minutes ago — exceeds the 15-minute (900 s) idle timeout used below
        session.last_activity = Utc::now() - Duration::seconds(1200);
        let id = session.id.clone();
        manager.sessions.insert(id.clone(), Arc::new(session));

        let removed = manager.sweep_expired_sessions(900, 28800);

        assert_eq!(removed, 1, "One idle session should have been swept");
        assert!(
            manager.sessions.get(&id).is_none(),
            "Idle session must be absent after sweep"
        );
    }

    // -----------------------------------------------------------------------
    // Test: sweep_expired_sessions removes absolutely-expired sessions
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn sweep_removes_absolutely_expired_sessions() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        // Create a session and backdate created_at beyond the absolute timeout
        let mut session = make_session("frank");
        // 9 hours ago — exceeds the 8-hour (28800 s) absolute timeout
        session.created_at = Utc::now() - Duration::hours(9);
        // Keep last_activity recent so idle timeout would NOT trigger
        session.last_activity = Utc::now();
        let id = session.id.clone();
        manager.sessions.insert(id.clone(), Arc::new(session));

        let removed = manager.sweep_expired_sessions(900, 28800);

        assert_eq!(
            removed, 1,
            "One absolutely-expired session should have been swept"
        );
        assert!(
            manager.sessions.get(&id).is_none(),
            "Absolutely-expired session must be absent after sweep"
        );
    }

    // -----------------------------------------------------------------------
    // Test: sweep_expired_sessions does not remove active sessions
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn sweep_retains_active_sessions() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        // Active session — both last_activity and created_at are recent
        let session = Arc::new(make_session("grace"));
        let id = session.id.clone();
        manager.sessions.insert(id.clone(), session);

        // Very short timeouts to ensure the session is NOT triggered by edge
        // cases — 15 min idle, 8 h absolute, session is fresh
        let removed = manager.sweep_expired_sessions(900, 28800);

        assert_eq!(removed, 0, "Active session must not be swept");
        assert!(
            manager.sessions.get(&id).is_some(),
            "Active session must still be present after sweep"
        );
    }

    // -----------------------------------------------------------------------
    // Test: sweep handles a mix of expired and active sessions correctly
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn sweep_mixed_sessions_removes_only_expired() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        // Active session
        let active = Arc::new(make_session("henry"));
        let active_id = active.id.clone();
        manager.sessions.insert(active_id.clone(), active);

        // Idle session (last_activity 20 minutes ago)
        let mut idle_session = make_session("irene");
        idle_session.last_activity = Utc::now() - Duration::seconds(1200);
        let idle_id = idle_session.id.clone();
        manager
            .sessions
            .insert(idle_id.clone(), Arc::new(idle_session));

        // Absolutely-expired session (created 9 hours ago)
        let mut abs_session = make_session("jake");
        abs_session.created_at = Utc::now() - Duration::hours(9);
        abs_session.last_activity = Utc::now();
        let abs_id = abs_session.id.clone();
        manager
            .sessions
            .insert(abs_id.clone(), Arc::new(abs_session));

        let removed = manager.sweep_expired_sessions(900, 28800);

        assert_eq!(
            removed, 2,
            "Exactly two expired sessions should have been swept"
        );
        assert!(
            manager.sessions.get(&active_id).is_some(),
            "Active session must survive sweep"
        );
        assert!(
            manager.sessions.get(&idle_id).is_none(),
            "Idle session must be swept"
        );
        assert!(
            manager.sessions.get(&abs_id).is_none(),
            "Absolutely-expired session must be swept"
        );
    }

    // -----------------------------------------------------------------------
    // Test: snapshot_to_file writes a JSON file; restore_from_file reads it back
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn test_session_snapshot_and_restore() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth);

        // Insert a session so the snapshot is non-empty
        let session = Arc::new(make_session("snapshot-user"));
        let session_id = session.id.clone();
        manager.sessions.insert(session_id.clone(), session);

        // Snapshot to a temporary file
        let tmp_path = format!("/tmp/sqe-test-snapshot-{}.json", uuid_simple());
        manager
            .snapshot_to_file(&tmp_path)
            .expect("snapshot_to_file should succeed");

        // #743: the snapshot carries bearer session ids; owner-only.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&tmp_path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "session snapshot must be mode 0600");
            assert!(
                !std::path::Path::new(&format!("{tmp_path}.tmp")).exists(),
                "temp file must be renamed away"
            );
        }

        // File must exist and contain valid JSON
        let content = std::fs::read_to_string(&tmp_path)
            .expect("Snapshot file must exist after snapshot_to_file");
        let parsed: serde_json::Value =
            serde_json::from_str(&content).expect("Snapshot file must contain valid JSON");
        let entries = parsed.as_array().expect("Snapshot JSON must be an array");
        assert_eq!(entries.len(), 1, "Snapshot must contain exactly one entry");
        assert_eq!(
            entries[0]["username"], "snapshot-user",
            "Snapshot entry must include the correct username"
        );

        // A well-formed snapshot restores without error.
        manager
            .restore_from_file(&tmp_path)
            .expect("restore of a valid snapshot");

        // Clean up
        let _ = std::fs::remove_file(&tmp_path);
    }

    /// Produce a short random hex string suitable for use in temp file names.
    fn uuid_simple() -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos();
        format!("{nanos:08x}")
    }

    // -----------------------------------------------------------------------
    // Test: concurrent access — multiple threads insert and sweep safely
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn concurrent_insert_and_sweep() {
        use std::sync::Arc as StdArc;

        let auth = make_authenticator().await;
        let manager = StdArc::new(SessionManager::new(auth));

        // Spawn several tasks that each insert a session concurrently.
        let mut handles = Vec::new();
        for i in 0..10u32 {
            let mgr = StdArc::clone(&manager);
            handles.push(tokio::spawn(async move {
                let session = Arc::new(make_session(&format!("user_{i}")));
                mgr.sessions.insert(session.id.clone(), session);
            }));
        }

        for handle in handles {
            handle.await.expect("Concurrent insert task panicked");
        }

        assert_eq!(
            manager.sessions.len(),
            10,
            "All 10 sessions should be present after concurrent inserts"
        );

        // Sweep with large timeouts well within chrono::Duration bounds — nothing should be removed.
        // chrono::Duration stores nanoseconds as i64, so max seconds ≈ i64::MAX / 1e9 ≈ 9.2e9.
        // 100 years in seconds is ~3.15e9, safely within bounds.
        let large_timeout: u64 = 86400 * 365 * 100;
        let removed = manager.sweep_expired_sessions(large_timeout, large_timeout);
        assert_eq!(removed, 0, "No active sessions should be swept");
        assert_eq!(
            manager.sessions.len(),
            10,
            "All sessions should survive the sweep"
        );
    }

    // -----------------------------------------------------------------------
    // COORD-04: session-count cap with LRU eviction
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn max_sessions_cap_evicts_least_recently_active() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth).with_max_sessions(2);

        // Insert two sessions with distinct, increasing last_activity stamps.
        let s1 = Arc::new(make_session("u1"));
        let id1 = s1.id.clone();
        manager.sessions.insert(id1.clone(), s1);
        manager
            .last_activity
            .insert(id1.clone(), Arc::new(AtomicI64::new(100)));

        let s2 = Arc::new(make_session("u2"));
        let id2 = s2.id.clone();
        manager.sessions.insert(id2.clone(), s2);
        manager
            .last_activity
            .insert(id2.clone(), Arc::new(AtomicI64::new(200)));

        assert_eq!(manager.sessions.len(), 2, "map at cap");

        // Making room for a third must evict the least-recently-active (id1).
        manager.evict_to_make_room();

        assert!(
            manager.sessions.get(&id1).is_none(),
            "least-recently-active session must be evicted at the cap"
        );
        assert!(
            manager.sessions.get(&id2).is_some(),
            "more-recently-active session must survive"
        );
        assert_eq!(manager.sessions.len(), 1, "room made for one more insert");
    }

    #[tokio::test]
    async fn max_sessions_zero_disables_cap() {
        let auth = make_authenticator().await;
        let manager = SessionManager::new(auth).with_max_sessions(0);
        for i in 0..50u32 {
            let s = Arc::new(make_session(&format!("user_{i}")));
            manager.sessions.insert(s.id.clone(), s);
        }
        manager.evict_to_make_room();
        assert_eq!(
            manager.sessions.len(),
            50,
            "cap of 0 must not evict anything"
        );
    }

    // -----------------------------------------------------------------------
    // Bug regression: Flight SQL bearer-only auth via the production wiring.
    //
    // Before the fix, `SessionManager::new(authenticator)` was the only
    // constructor used in production. The legacy `Authenticator` answers
    // `NotMyCredentials` for bearer-only credentials, and that error
    // surfaced to Flight clients as
    //
    //   "Authentication failed: credentials not handled by this provider"
    //
    // even when the user's config declared a `bearer_token` provider that
    // the Trino HTTP path was happily using. The fix routes the chain
    // (built once via `build_auth_chain`) into `SessionManager` via
    // `with_provider_and_legacy`. These tests lock the contract.
    // -----------------------------------------------------------------------

    /// A fake bearer provider that mirrors `BearerTokenProvider`'s contract
    /// (NotMyCredentials when `bearer_token` is empty, Ok(Identity) when
    /// it is non-empty) without any JWKS network calls.
    struct StubBearerProvider {
        user_id: String,
    }

    #[async_trait::async_trait]
    impl AuthProvider for StubBearerProvider {
        async fn authenticate(
            &self,
            credentials: &FlightCredentials,
        ) -> Result<Identity, sqe_auth::AuthError> {
            match &credentials.bearer_token {
                Some(t) if !t.is_empty() => Ok(Identity {
                    user_id: self.user_id.clone(),
                    display_name: self.user_id.clone(),
                    roles: vec!["analyst".to_string()],
                    subject: None,
                    email: None,
                    groups: Vec::new(),
                    catalog_token: Some(t.clone()),
                    refresh_token: None,
                    expires_at: None,
                    scopes: vec![],
                    token_binding: None,
                }),
                _ => Err(sqe_auth::AuthError::NotMyCredentials),
            }
        }
    }

    /// Bearer provider that counts authentications and stamps a configurable
    /// expiry, for the finding-405 dedupe tests.
    struct CountingBearerProvider {
        calls: std::sync::atomic::AtomicUsize,
        expires_in: Duration,
    }

    #[async_trait::async_trait]
    impl AuthProvider for CountingBearerProvider {
        async fn authenticate(
            &self,
            credentials: &FlightCredentials,
        ) -> Result<Identity, sqe_auth::AuthError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            match &credentials.bearer_token {
                Some(t) if !t.is_empty() => Ok(Identity {
                    user_id: "alice".to_string(),
                    display_name: "alice".to_string(),
                    roles: vec!["analyst".to_string()],
                    subject: Some("sub-alice".to_string()),
                    email: None,
                    groups: Vec::new(),
                    catalog_token: Some(t.clone()),
                    refresh_token: None,
                    expires_at: Some(Utc::now() + self.expires_in),
                    scopes: vec![],
                    token_binding: None,
                }),
                _ => Err(sqe_auth::AuthError::NotMyCredentials),
            }
        }
    }

    /// 405: one hundred requests replaying the same JWT produce one session
    /// and one authentication, not one hundred of each.
    #[tokio::test]
    async fn same_bearer_reuses_one_session_and_authenticates_once() {
        let provider = Arc::new(CountingBearerProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
            expires_in: Duration::minutes(10),
        });
        let manager = SessionManager::with_provider(provider.clone());

        let (first, created) = manager.session_for_bearer("eyJ.a.b", None).await.unwrap();
        assert!(created);
        for _ in 0..99 {
            let (again, created) = manager.session_for_bearer("eyJ.a.b", None).await.unwrap();
            assert!(!created);
            assert_eq!(again.id, first.id);
        }
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);
        assert_eq!(manager.session_count(), 1);

        // A different token is a different principal: new session.
        let (other, created) = manager.session_for_bearer("eyJ.c.d", None).await.unwrap();
        assert!(created);
        assert_ne!(other.id, first.id);
        assert_eq!(manager.session_count(), 2);

        // Removing the session forgets the fingerprint, so the next replay
        // re-authenticates instead of returning a dangling id.
        manager.remove_session(&first.id);
        let (_, created) = manager.session_for_bearer("eyJ.a.b", None).await.unwrap();
        assert!(created);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
    }

    /// 405: an expired mapping is not served; the token is re-validated and
    /// the stale session is evicted rather than accumulating.
    #[tokio::test]
    async fn expired_bearer_session_is_reauthenticated_not_reused() {
        let provider = Arc::new(CountingBearerProvider {
            calls: std::sync::atomic::AtomicUsize::new(0),
            expires_in: Duration::seconds(-1),
        });
        let manager = SessionManager::with_provider(provider.clone());

        let (first, created) = manager.session_for_bearer("eyJ.a.b", None).await.unwrap();
        assert!(created);
        let (second, created) = manager.session_for_bearer("eyJ.a.b", None).await.unwrap();
        assert!(created, "an expired session must not be reused");
        assert_ne!(first.id, second.id);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            manager.session_count(),
            1,
            "the expired session was evicted"
        );
    }

    /// Reproduce the Flight bearer-only path against a chain that mirrors
    /// the user's two-provider config (`oidc_password` first, `bearer_token`
    /// second). The chain falls through to the bearer provider and the
    /// session is created. Without `with_provider_and_legacy` this test
    /// would not even compile; it locks the fix in place.
    #[tokio::test]
    async fn flight_bearer_only_auth_succeeds_with_chain_wiring() {
        use sqe_auth::AuthChain;

        let legacy = make_authenticator().await;

        // Chain order matches the buggy config in the user report: the
        // username/password provider sits first.
        let chain = AuthChain::new(vec![
            // The legacy Authenticator demands username + password; treat
            // it as the `oidc_password` slot.
            Arc::clone(&legacy) as Arc<dyn AuthProvider>,
            Arc::new(StubBearerProvider {
                user_id: "alice".to_string(),
            }),
        ]);

        let metrics = Arc::new(sqe_metrics::MetricsRegistry::new().unwrap());
        let manager =
            SessionManager::with_provider_and_legacy(Arc::new(chain), Arc::clone(&legacy))
                .with_metrics(Arc::clone(&metrics));

        let creds = FlightCredentials {
            bearer_token: Some(sqe_core::SecretString::new(
                "eyJtest.payload.sig".to_string(),
            )),
            ..Default::default()
        };

        let session = manager
            .authenticate_credentials(&creds)
            .await
            .expect("chain wiring must let bearer-only credentials through");

        assert_eq!(session.user.username, "alice");
        assert_eq!(session.access_token().expose(), "eyJtest.payload.sig");
        assert_eq!(metrics.active_sessions.get(), 1);
        manager.remove_session(&session.id);
        assert_eq!(metrics.active_sessions.get(), 0);
    }

    /// Negative control: the legacy single-Authenticator wiring (the
    /// production wiring in main.rs / sqe_server.rs before this fix)
    /// rejects bearer-only credentials with the user-reported error
    /// string. Documents the bug and prevents accidental regression.
    #[tokio::test]
    async fn flight_bearer_only_auth_fails_with_legacy_wiring() {
        let legacy = make_authenticator().await;
        let manager = SessionManager::new(legacy);

        let creds = FlightCredentials {
            bearer_token: Some(sqe_core::SecretString::new(
                "eyJtest.payload.sig".to_string(),
            )),
            ..Default::default()
        };

        let result = manager.authenticate_credentials(&creds).await;
        let err = result.expect_err("legacy wiring must reject bearer-only");
        let msg = err.to_string();
        assert!(
            msg.contains("credentials not handled by this provider"),
            "expected the documented bug error string, got: {msg}"
        );
    }

    /// Workaround for users on builds that predate this fix: putting
    /// `bearer_token` first in the chain. Verify the fix preserves the
    /// workaround so reordering still works once users adopt the fix.
    #[tokio::test]
    async fn bearer_first_chain_order_also_works() {
        use sqe_auth::AuthChain;

        let legacy = make_authenticator().await;
        let chain = AuthChain::new(vec![
            Arc::new(StubBearerProvider {
                user_id: "alice".to_string(),
            }),
            Arc::clone(&legacy) as Arc<dyn AuthProvider>,
        ]);

        let manager =
            SessionManager::with_provider_and_legacy(Arc::new(chain), Arc::clone(&legacy));

        let creds = FlightCredentials {
            bearer_token: Some(sqe_core::SecretString::new(
                "eyJtest.payload.sig".to_string(),
            )),
            ..Default::default()
        };

        let session = manager
            .authenticate_credentials(&creds)
            .await
            .expect("bearer-first chain order must also succeed");
        assert_eq!(session.user.username, "alice");
    }

    /// The loggable session id is a stable 16-hex-char SHA-256 prefix that
    /// never contains the raw id.
    #[test]
    fn session_log_id_is_truncated_sha256() {
        assert_eq!(session_log_id("abc"), "ba7816bf8f01cfea");
        let id = make_session("alice").id;
        let logged = session_log_id(&id);
        assert_eq!(logged.len(), 16);
        assert_eq!(logged, session_log_id(&id));
        assert!(!logged.contains(&id));
        assert!(!id.contains(&logged));
    }
}
