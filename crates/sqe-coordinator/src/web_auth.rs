//! Bearer + role guards for the health-port routes: the operator dashboard
//! (`web_ui`), `/api/v1/status/detail` and the catalog refresh hook.
//!
//! This module provides:
//! - `GuardReject` -- the rejection reasons for the guard.
//! - `RoleGate` -- which role a route requires: an admin role, or (for
//!   `POST /api/v1/catalogs/refresh` only) a refresh role or an admin role.
//! - `bearer_admin_identity` / `bearer_identity_for` -- pure async functions
//!   that validate an `Authorization: Bearer <token>` header, call the auth
//!   provider, and check the resulting identity against the gate. Fully
//!   testable without an HTTP stack.
//! - `BearerAdminState` -- a small trait that the axum middleware is generic
//!   over. `HealthState` in `crates/sqe-server/src/main.rs` implements this trait, keeping
//!   `HealthState` and all its construction sites in the binary.
//! - `require_admin_bearer` / `require_refresh_bearer` -- the axum
//!   `from_fn_with_state` middleware for the admin routes and the refresh
//!   hook.
//!
//! `/healthz`, `/readyz`, and `/api/v1/status` are NOT gated: they are
//! attached to the router before the `route_layer` is applied.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::{
    extract::{ConnectInfo, Request, State},
    http::StatusCode,
    middleware::Next,
    response::{IntoResponse, Response},
};
use sqe_auth::{AuthProvider, FlightCredentials, Identity};
use sqe_core::SecretString;
use sqe_metrics::audit::{
    Actor, AuditEvent, AuditKind, AuditLogger, Integrity, Outcome, QueryInfo,
};

/// Reason a bearer-admin guard check failed.
#[derive(Debug, PartialEq, Eq)]
pub enum GuardReject {
    /// No `Authorization` header, or the scheme is not `Bearer`.
    Unauthorized,
    /// Token is valid but the identity does not hold an admin role.
    Forbidden,
    /// The `(peer, bearer)` tuple is over the pre-auth budget (#562); no
    /// provider was consulted.
    RateLimited,
}

/// Which role a guarded route requires.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoleGate {
    /// An `[auth] admin_roles` role (dashboard, status detail).
    Admin,
    /// An `[auth] refresh_roles` or `admin_roles` role. Only
    /// `POST /api/v1/catalogs/refresh` uses this gate.
    CatalogRefresh,
}

impl RoleGate {
    fn allows(self, auth_cfg: &sqe_core::config::AuthConfig, roles: &[String]) -> bool {
        match self {
            RoleGate::Admin => auth_cfg.has_admin_role(roles),
            RoleGate::CatalogRefresh => auth_cfg.has_refresh_role(roles),
        }
    }

    /// The 403 body and the audit failure message.
    pub fn denied_message(self) -> &'static str {
        match self {
            RoleGate::Admin => "admin role required",
            RoleGate::CatalogRefresh => "catalog refresh role required",
        }
    }
}

/// Validate an `Authorization: Bearer <token>` header against the bearer
/// provider and require an admin role. Reuses `config.auth.has_admin_role`.
#[allow(clippy::result_large_err)] // see `bearer_identity_for`
pub async fn bearer_admin_identity(
    provider: &Arc<dyn AuthProvider>,
    auth_cfg: &sqe_core::config::AuthConfig,
    header: Option<&str>,
    peer_ip: Option<&str>,
) -> Result<Identity, (GuardReject, Option<Identity>)> {
    bearer_identity_for(RoleGate::Admin, provider, auth_cfg, header, peer_ip).await
}

/// Validate an `Authorization: Bearer <token>` header against the bearer
/// provider and require the role `gate` names.
///
/// Returns the authenticated `Identity` on success, or `(GuardReject, Option<Identity>)`
/// on failure. The `Option<Identity>` carries the resolved identity when the
/// rejection is `Forbidden` (valid token, wrong role), so the caller can audit
/// the actual user. For `Unauthorized` (no token / bad scheme / failed
/// validation) the identity is `None` because no principal was established.
///
/// The function is pure (no HTTP types) so it can be unit-tested without an
/// axum router.
// Rust 1.98's clippy added `result_large_err` (216-byte threshold). Boxing the
// Err here would shrink nothing: the Ok variant is `Identity`, the same type
// that makes the Err large, so `Result` stays ~216 bytes either way and the box
// only adds an allocation on the rejection path. The size is inherent to
// returning an identity, not to the error shape.
#[allow(clippy::result_large_err)]
pub async fn bearer_identity_for(
    gate: RoleGate,
    provider: &Arc<dyn AuthProvider>,
    auth_cfg: &sqe_core::config::AuthConfig,
    header: Option<&str>,
    peer_ip: Option<&str>,
) -> Result<Identity, (GuardReject, Option<Identity>)> {
    let token = match header.and_then(|h| h.strip_prefix("Bearer ")) {
        Some(t) if !t.is_empty() => t.to_string(),
        _ => return Err((GuardReject::Unauthorized, None)),
    };
    let creds = FlightCredentials {
        bearer_token: Some(SecretString::new(token)),
        peer_ip: peer_ip.map(str::to_string),
        ..Default::default()
    };
    let identity = provider.authenticate(&creds).await.map_err(|e| match e {
        sqe_auth::AuthError::RateLimited => (GuardReject::RateLimited, None),
        _ => (GuardReject::Unauthorized, None),
    })?;
    if gate.allows(auth_cfg, &identity.roles) {
        Ok(identity)
    } else {
        Err((GuardReject::Forbidden, Some(identity)))
    }
}

/// Trait implemented by any state struct that carries the bearer provider and
/// auth config needed by the admin guard middleware.
///
/// Using a trait keeps `HealthState` and all its construction sites in
/// `crates/sqe-server/src/main.rs` (the binary crate) while `require_admin_bearer` lives
/// here in the lib. Option (a) -- moving `HealthState` into the lib -- would
/// force every field public and add cross-crate imports for all handlers.
pub trait BearerAdminState: Send + Sync + 'static {
    fn bearer_provider(&self) -> Option<&Arc<dyn AuthProvider>>;
    fn auth_config(&self) -> Option<&sqe_core::config::AuthConfig>;
    /// Returns the audit logger for emitting dashboard-access events, if wired.
    fn audit(&self) -> Option<&Arc<AuditLogger>>;
    /// Called when an anonymous (Unauthorized) denial occurs. Implementors
    /// should increment a counter metric. The default is a no-op.
    fn on_anonymous_denial(&self) {}
    /// Returns `true` and records the principal when an audit-success line is due
    /// (first access within the dedup window, or window == 0). Returns `false`
    /// for subsequent requests by the same principal within the window.
    ///
    /// The default implementation always returns `true` so test doubles and
    /// `run_worker` paths preserve per-request behavior.
    fn should_emit_success_audit(&self, _principal: &str) -> bool {
        true
    }
    /// Increments the `sqe_dashboard_auth_success_total` counter. Called on
    /// every successful auth, including within-window suppressed hits.
    ///
    /// The default implementation is a no-op; `HealthState` overrides it.
    fn note_dashboard_success(&self) {}
    /// Resolve the client IP from the TCP peer address and optional
    /// `X-Forwarded-For` header, applying the same precedence as the Flight
    /// SQL path: honour XFF only when the peer is a trusted proxy, otherwise
    /// return the raw peer address.
    ///
    /// The default implementation ignores XFF (peer-wins, no proxy trust).
    /// `HealthState` overrides this to delegate to
    /// `SecurityConfig::resolve_client_ip`, which applies the configured
    /// `trusted_proxies` list.
    fn resolve_client_ip(&self, peer: Option<&str>, xff: Option<&str>) -> Option<String> {
        // Default: no XFF honoring. Use peer directly.
        let _ = xff;
        peer.map(|p| p.to_string())
    }
}

/// Build an `AuditEvent` for a dashboard access attempt by an identified
/// principal (success or Forbidden). Returns `None` for anonymous
/// (`Unauthorized`) denials: those are metered via `on_anonymous_denial` and
/// written to a counter, not to the audit spool.
///
/// The bearer token is NEVER included: only the resolved identity fields
/// (on success or Forbidden) are recorded.
///
/// `client_ip` is `Some` when the health router is served with
/// `into_make_service_with_connect_info` and a `ConnectInfo<SocketAddr>`
/// extension is present on the request. It is `None` for test callers that
/// do not supply `ConnectInfo` (graceful degradation).
pub fn dashboard_audit_event(
    result: &Result<Identity, (GuardReject, Option<Identity>)>,
    client_ip: Option<String>,
) -> Option<AuditEvent> {
    guard_audit_event(RoleGate::Admin, result, client_ip)
}

/// [`dashboard_audit_event`] for any [`RoleGate`]: a Forbidden outcome names
/// the role the route required.
pub fn guard_audit_event(
    gate: RoleGate,
    result: &Result<Identity, (GuardReject, Option<Identity>)>,
    client_ip: Option<String>,
) -> Option<AuditEvent> {
    let (actor, outcome) = match result {
        Ok(identity) => {
            let actor = Actor::from_parts(
                identity.user_id.clone(),
                identity.subject.clone(),
                identity.email.clone(),
                identity.roles.clone(),
                identity.groups.clone(),
            );
            (actor, Outcome::Success)
        }
        // Unauthorized: anonymous, no principal established. No audit line.
        // Rate limited: refused before any principal was established, and a
        // flood is exactly when the audit spool must not be fed per attempt.
        Err((GuardReject::Unauthorized | GuardReject::RateLimited, _)) => return None,
        // Forbidden: valid token, wrong role. Log the actual user.
        Err((GuardReject::Forbidden, Some(identity))) => {
            let actor = Actor::from_parts(
                identity.user_id.clone(),
                identity.subject.clone(),
                identity.email.clone(),
                identity.roles.clone(),
                identity.groups.clone(),
            );
            let outcome = Outcome::Failure {
                error_type: Some("DashboardAccessDenied".into()),
                error_code: None,
                message: Some(gate.denied_message().into()),
            };
            (actor, outcome)
        }
        // Forbidden with no identity (should not occur; handled defensively).
        Err((GuardReject::Forbidden, None)) => {
            let actor = Actor::from_parts("unknown".into(), None, None, vec![], vec![]);
            let outcome = Outcome::Failure {
                error_type: Some("DashboardAccessDenied".into()),
                error_code: None,
                message: Some(gate.denied_message().into()),
            };
            (actor, outcome)
        }
    };

    Some(AuditEvent {
        time: chrono::Utc::now(),
        kind: AuditKind::Auth,
        actor,
        outcome,
        resources: vec![],
        policy: None,
        timing: None,
        stats: None,
        query: Some(QueryInfo {
            text: Some("dashboard_access".into()),
            query_hash: sqe_metrics::audit::query_hash("dashboard_access"),
            statement_type: "dashboard_access".into(),
            text_len: None,
            query_fingerprint: None,
        }),
        session_id: None,
        client_ip,
        trace_id: None,
        query_id: None,
        transaction: None,
        session: None,
        tag_change: None,
        integrity: Integrity::default(),
    })
}

/// Axum middleware that gates a route group behind bearer + admin auth.
///
/// Attach via `route_layer(axum::middleware::from_fn_with_state(...))` to
/// the `web_ui` sub-router only. The health routes (`/healthz`, `/readyz`,
/// `/api/v1/status`) must NOT go through this layer.
pub async fn require_admin_bearer<S>(
    State(state): State<Arc<S>>,
    request: Request,
    next: Next,
) -> Response
where
    S: BearerAdminState,
{
    require_bearer(RoleGate::Admin, state, request, next).await
}

/// [`require_admin_bearer`] for `POST /api/v1/catalogs/refresh`: an
/// `[auth] refresh_roles` role is enough, as is an admin role. Attach it to
/// that route only; a refresh role opens nothing else.
pub async fn require_refresh_bearer<S>(
    State(state): State<Arc<S>>,
    request: Request,
    next: Next,
) -> Response
where
    S: BearerAdminState,
{
    require_bearer(RoleGate::CatalogRefresh, state, request, next).await
}

async fn require_bearer<S>(gate: RoleGate, state: Arc<S>, request: Request, next: Next) -> Response
where
    S: BearerAdminState,
{
    let provider = match state.bearer_provider() {
        Some(p) => p,
        None => {
            return (StatusCode::UNAUTHORIZED, "auth not configured").into_response();
        }
    };
    let auth_cfg = match state.auth_config() {
        Some(c) => c,
        None => {
            return (StatusCode::UNAUTHORIZED, "auth not configured").into_response();
        }
    };

    // Extract the TCP peer address from the ConnectInfo extension. This is
    // present only when the server was started with
    // `into_make_service_with_connect_info::<SocketAddr>()`. Callers (tests,
    // worker path) that do not supply ConnectInfo get None here; the IP
    // resolution degrades gracefully to None in that case.
    let peer: Option<String> = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ci| ci.0.to_string());

    // Extract the X-Forwarded-For header, if present.
    // All header lines joined (#740): `get` would return only the first.
    let xff: Option<String> = {
        let joined = request
            .headers()
            .get_all("x-forwarded-for")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .collect::<Vec<_>>()
            .join(", ");
        (!joined.is_empty()).then_some(joined)
    };

    // Resolve the client IP using the state's configured proxy trust list.
    // `resolve_client_ip` on the trait defaults to peer-wins (no XFF);
    // HealthState overrides this to call SecurityConfig::resolve_client_ip.
    let client_ip: Option<String> = state.resolve_client_ip(peer.as_deref(), xff.as_deref());

    let header = request
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());

    // #562: the pre-auth rate limit is applied by the `RateLimitedAuthProvider`
    // that wraps the chain, keyed on the peer address carried in the
    // credentials. Port-stripped so one client's ephemeral ports share a
    // budget; "unknown" when no peer address could be resolved.
    let peer_key = client_ip.as_deref().map(|ip| {
        ip.parse::<SocketAddr>()
            .map(|a| a.ip().to_string())
            .unwrap_or_else(|_| ip.to_string())
    });
    let result = bearer_identity_for(
        gate,
        provider,
        auth_cfg,
        header,
        Some(peer_key.as_deref().unwrap_or("unknown")),
    )
    .await;

    // Emit an audit event for identified-principal outcomes (success or
    // Forbidden). Anonymous denials (Unauthorized) write NO audit line:
    // they bump a counter instead to prevent health-port probe flood from
    // saturating the audit spool and SIEM.
    //
    // For Success: always increment the success counter; emit the audit line
    // only if `should_emit_success_audit` says so (dedup window).
    // For Forbidden: always emit the audit line (unchanged; low volume, security signal).
    match &result {
        Err((GuardReject::Unauthorized, _)) => {
            tracing::debug!(
                client_ip = client_ip.as_deref().unwrap_or("unknown"),
                "dashboard: anonymous denial (no bearer token or invalid scheme)"
            );
            state.on_anonymous_denial();
        }
        Err((GuardReject::RateLimited, _)) => {
            tracing::warn!(
                client_ip = client_ip.as_deref().unwrap_or("unknown"),
                "dashboard: bearer rejected by auth rate limiter"
            );
        }
        Ok(identity) => {
            state.note_dashboard_success();
            if state.should_emit_success_audit(&identity.user_id) {
                if let Some(audit) = state.audit() {
                    if let Some(event) = guard_audit_event(gate, &result, client_ip.clone()) {
                        audit.log_event(event);
                    }
                }
            }
        }
        Err((GuardReject::Forbidden, _)) => {
            if let Some(audit) = state.audit() {
                if let Some(event) = guard_audit_event(gate, &result, client_ip.clone()) {
                    audit.log_event(event);
                }
            }
        }
    }

    match result {
        Ok(identity) => {
            let _ = identity;
            next.run(request).await
        }
        Err((GuardReject::Unauthorized, _)) => {
            (StatusCode::UNAUTHORIZED, "unauthorized").into_response()
        }
        Err((GuardReject::Forbidden, _)) => {
            (StatusCode::FORBIDDEN, gate.denied_message()).into_response()
        }
        Err((GuardReject::RateLimited, _)) => (
            StatusCode::TOO_MANY_REQUESTS,
            [(axum::http::header::RETRY_AFTER, "1")],
            "authentication rate limit",
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    struct StubProvider {
        roles: Vec<String>,
        ok: bool,
    }

    #[async_trait::async_trait]
    impl sqe_auth::AuthProvider for StubProvider {
        async fn authenticate(
            &self,
            creds: &sqe_auth::FlightCredentials,
        ) -> Result<sqe_auth::Identity, sqe_auth::AuthError> {
            assert!(
                creds.bearer_token.is_some(),
                "guard must pass the bearer token"
            );
            if self.ok {
                Ok(sqe_auth::Identity {
                    user_id: "u".into(),
                    display_name: "u".into(),
                    roles: self.roles.clone(),
                    subject: None,
                    email: None,
                    groups: vec![],
                    catalog_token: None,
                    refresh_token: None,
                    expires_at: None,
                    scopes: vec![],
                    token_binding: None,
                })
            } else {
                Err(sqe_auth::AuthError::AuthFailed("bad".into()))
            }
        }
    }

    fn auth_cfg(admin_roles: &[&str]) -> sqe_core::config::AuthConfig {
        // AuthConfig does not derive Default; parse via TOML with an empty section
        // so all serde(default) fields take their defaults, then override admin_roles.
        let mut c: sqe_core::config::AuthConfig = toml::from_str("").expect("empty auth config");
        c.admin_roles = admin_roles.iter().map(|s| s.to_string()).collect();
        c
    }

    #[tokio::test]
    async fn missing_header_is_unauthorized() {
        let p: Arc<dyn sqe_auth::AuthProvider> = Arc::new(StubProvider {
            roles: vec![],
            ok: true,
        });
        let r = bearer_admin_identity(&p, &auth_cfg(&["admin"]), None, None).await;
        assert!(matches!(r, Err((GuardReject::Unauthorized, None))));
    }

    #[tokio::test]
    async fn non_bearer_scheme_is_unauthorized() {
        let p: Arc<dyn sqe_auth::AuthProvider> = Arc::new(StubProvider {
            roles: vec![],
            ok: true,
        });
        let r = bearer_admin_identity(&p, &auth_cfg(&["admin"]), Some("Basic abc"), None).await;
        assert!(matches!(r, Err((GuardReject::Unauthorized, None))));
    }

    #[tokio::test]
    async fn valid_bearer_non_admin_is_forbidden() {
        let p: Arc<dyn sqe_auth::AuthProvider> = Arc::new(StubProvider {
            roles: vec!["analyst".into()],
            ok: true,
        });
        let r = bearer_admin_identity(&p, &auth_cfg(&["admin"]), Some("Bearer tok"), None).await;
        assert!(matches!(r, Err((GuardReject::Forbidden, Some(_)))));
    }

    #[tokio::test]
    async fn valid_bearer_admin_is_ok() {
        let p: Arc<dyn sqe_auth::AuthProvider> = Arc::new(StubProvider {
            roles: vec!["admin".into()],
            ok: true,
        });
        let id = bearer_admin_identity(&p, &auth_cfg(&["admin"]), Some("Bearer tok"), None)
            .await
            .unwrap();
        assert_eq!(id.roles, vec!["admin".to_string()]);
    }

    #[tokio::test]
    async fn refresh_role_passes_refresh_gate_only() {
        let p: Arc<dyn sqe_auth::AuthProvider> = Arc::new(StubProvider {
            roles: vec!["refresher".into()],
            ok: true,
        });
        let mut cfg = auth_cfg(&["admin"]);
        cfg.refresh_roles = vec!["refresher".into()];
        let tok = Some("Bearer tok");
        let r = bearer_identity_for(RoleGate::CatalogRefresh, &p, &cfg, tok, None).await;
        assert!(r.is_ok(), "refresh role must pass the refresh gate");
        let r = bearer_admin_identity(&p, &cfg, tok, None).await;
        assert!(matches!(r, Err((GuardReject::Forbidden, Some(_)))));
        // With no refresh_roles configured the same token is refused.
        let r = bearer_identity_for(
            RoleGate::CatalogRefresh,
            &p,
            &auth_cfg(&["admin"]),
            tok,
            None,
        )
        .await;
        assert!(matches!(r, Err((GuardReject::Forbidden, Some(_)))));
    }

    #[test]
    fn refresh_gate_forbidden_audit_names_the_refresh_role() {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Err((GuardReject::Forbidden, Some(non_admin_identity())));
        let event = guard_audit_event(RoleGate::CatalogRefresh, &result, None).expect("event");
        let s = serde_json::to_string(&event).unwrap();
        assert!(s.contains("catalog refresh role required"), "{s}");
    }

    // Helper: write one event via `dashboard_audit_event`, flush, read back JSONL.
    // Returns (logger, path, tempdir) -- the caller keeps tempdir alive.
    fn write_and_read_opt(
        result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)>,
    ) -> (
        sqe_metrics::audit::AuditLogger,
        std::path::PathBuf,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("audit.jsonl");
        let logger =
            sqe_metrics::audit::AuditLogger::new(path.to_str().unwrap()).expect("audit logger");
        if let Some(event) = dashboard_audit_event(&result, None) {
            logger.log_event(event);
        }
        logger.flush();
        (logger, path, dir)
    }

    fn admin_identity() -> sqe_auth::Identity {
        sqe_auth::Identity {
            user_id: "alice".into(),
            display_name: "alice".into(),
            roles: vec!["admin".into()],
            subject: Some("sub-alice".into()),
            email: Some("alice@corp.example".into()),
            groups: vec!["ops".into()],
            catalog_token: None,
            refresh_token: None,
            expires_at: None,
            scopes: vec![],
            token_binding: None,
        }
    }

    fn non_admin_identity() -> sqe_auth::Identity {
        sqe_auth::Identity {
            user_id: "bob".into(),
            display_name: "bob".into(),
            roles: vec!["analyst".into()],
            subject: Some("sub-bob".into()),
            email: Some("bob@corp.example".into()),
            groups: vec![],
            catalog_token: None,
            refresh_token: None,
            expires_at: None,
            scopes: vec![],
            token_binding: None,
        }
    }

    #[test]
    fn audit_success_emits_auth_event_with_username() {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Ok(admin_identity());
        let (_logger, path, _dir) = write_and_read_opt(result);
        let content = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(
            lines.len(),
            1,
            "expected exactly one audit line; got: {content}"
        );
        let v: serde_json::Value = serde_json::from_str(lines[0]).expect("line must be valid JSON");
        // kind must be "auth" (OCSF Authentication)
        assert_eq!(
            v["kind"].as_str(),
            Some("auth"),
            "kind must be 'auth'; got: {v}"
        );
        // status must be "success" (from Outcome::Success serialization)
        assert_eq!(
            v["status"].as_str(),
            Some("success"),
            "status must be 'success'; got: {v}"
        );
        // actor.username must be the admin's user_id
        assert_eq!(
            v["actor"]["username"].as_str(),
            Some("alice"),
            "actor.username must be 'alice'; got: {v}"
        );
        // query_hash must be the deterministic hash of "dashboard_access"
        let qh = v["query"]["query_hash"].as_str().unwrap_or("");
        assert!(!qh.is_empty(), "query_hash must be set; got: {v}");
        // No bearer token in the event (the token is never put in the event struct)
        assert!(
            !content.contains("Bearer"),
            "bearer token must not appear in audit line: {content}"
        );
        assert!(
            !content.contains("tok"),
            "bearer token value must not appear in audit line: {content}"
        );
    }

    /// Unauthorized (anonymous) denials must NOT write any audit line.
    #[test]
    fn audit_unauthorized_writes_no_audit_line() {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Err((GuardReject::Unauthorized, None));
        let (_logger, path, _dir) = write_and_read_opt(result);
        // The file may not exist (logger never opened it) or may be empty.
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            content.trim().is_empty(),
            "anonymous denial must not write any audit line; got: {content}"
        );
    }

    /// Forbidden (identified user, wrong role) MUST write an audit line that
    /// names the actual principal, not "unknown".
    #[test]
    fn audit_forbidden_emits_failure_with_principal_username() {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Err((GuardReject::Forbidden, Some(non_admin_identity())));
        let (_logger, path, _dir) = write_and_read_opt(result);
        let content = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(
            lines.len(),
            1,
            "expected exactly one audit line; got: {content}"
        );
        let v: serde_json::Value = serde_json::from_str(lines[0]).expect("line must be valid JSON");
        assert_eq!(
            v["kind"].as_str(),
            Some("auth"),
            "kind must be 'auth'; got: {v}"
        );
        assert_eq!(
            v["status"].as_str(),
            Some("failure"),
            "status must be 'failure'; got: {v}"
        );
        let msg = v["message"].as_str().unwrap_or("");
        assert!(
            msg.contains("admin"),
            "message must mention admin role; got: {msg}"
        );
        // Must name the actual principal, not "unknown".
        assert_eq!(
            v["actor"]["username"].as_str(),
            Some("bob"),
            "actor.username must be 'bob' (the actual user); got: {v}"
        );
    }

    /// `dashboard_audit_event` must return None for Unauthorized.
    #[test]
    fn dashboard_audit_event_returns_none_for_unauthorized() {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Err((GuardReject::Unauthorized, None));
        assert!(
            dashboard_audit_event(&result, None).is_none(),
            "Unauthorized must produce no audit event"
        );
    }

    /// `dashboard_audit_event` must return Some for Forbidden.
    #[test]
    fn dashboard_audit_event_returns_some_for_forbidden() {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Err((GuardReject::Forbidden, Some(non_admin_identity())));
        assert!(
            dashboard_audit_event(&result, None).is_some(),
            "Forbidden must produce an audit event"
        );
    }

    /// No bearer token value must appear in any audit line for any outcome.
    #[test]
    fn no_token_in_any_audit_output() {
        for result in [
            Ok(admin_identity()),
            Err((GuardReject::Forbidden, Some(non_admin_identity()))),
        ] {
            let event = dashboard_audit_event(&result, None);
            if let Some(ev) = event {
                let s = serde_json::to_string(&ev).unwrap();
                assert!(!s.contains("Bearer"), "Bearer scheme must not appear: {s}");
                assert!(!s.contains("tok"), "token value must not appear: {s}");
            }
        }
    }

    // ── Dedup / coalesce tests ─────────────────────────────────────────────

    use std::sync::atomic::{AtomicU64, Ordering as AOrdering};

    /// Minimal state stub for dedup tests. Uses a moka cache (window > 0) or
    /// always-emit path (window == 0) -- same logic as HealthState will use.
    struct DedupState {
        /// None means window == 0 (no dedup).
        cache: Option<moka::sync::Cache<String, ()>>,
        /// Counts `note_dashboard_success` calls.
        success_count: Arc<AtomicU64>,
        audit: Arc<AuditLogger>,
    }

    impl DedupState {
        fn new_with_window(window_secs: u64, audit: Arc<AuditLogger>) -> Self {
            let cache = if window_secs == 0 {
                None
            } else {
                Some(
                    moka::sync::Cache::builder()
                        .time_to_live(std::time::Duration::from_secs(window_secs))
                        .build(),
                )
            };
            Self {
                cache,
                success_count: Arc::new(AtomicU64::new(0)),
                audit,
            }
        }
    }

    impl BearerAdminState for DedupState {
        fn bearer_provider(&self) -> Option<&Arc<dyn sqe_auth::AuthProvider>> {
            None
        }
        fn auth_config(&self) -> Option<&sqe_core::config::AuthConfig> {
            None
        }
        fn audit(&self) -> Option<&Arc<AuditLogger>> {
            Some(&self.audit)
        }
        fn should_emit_success_audit(&self, principal: &str) -> bool {
            match &self.cache {
                None => true, // window == 0: always emit
                Some(cache) => {
                    if cache.contains_key(principal) {
                        false
                    } else {
                        cache.insert(principal.to_string(), ());
                        true
                    }
                }
            }
        }
        fn note_dashboard_success(&self) {
            self.success_count.fetch_add(1, AOrdering::Relaxed);
        }
    }

    fn make_audit_logger() -> (Arc<AuditLogger>, std::path::PathBuf, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("dedup_audit.jsonl");
        let logger = AuditLogger::new(path.to_str().unwrap()).expect("audit logger");
        (Arc::new(logger), path, dir)
    }

    fn emit_success(state: &DedupState, identity: &sqe_auth::Identity) {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Ok(identity.clone());
        state.note_dashboard_success();
        if state.should_emit_success_audit(&identity.user_id) {
            if let Some(event) = dashboard_audit_event(&result, None) {
                state.audit.log_event(event);
            }
        }
    }

    fn emit_forbidden(state: &DedupState, identity: &sqe_auth::Identity) {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Err((GuardReject::Forbidden, Some(identity.clone())));
        if let Some(event) = dashboard_audit_event(&result, None) {
            state.audit.log_event(event);
        }
    }

    /// Same principal authenticated twice within the window -> exactly ONE
    /// auth-success audit line written; the success counter reflects 2.
    #[test]
    fn same_principal_within_window_deduped() {
        let (logger, path, _dir) = make_audit_logger();
        let state = DedupState::new_with_window(300, Arc::clone(&logger));
        let alice = admin_identity();

        emit_success(&state, &alice);
        emit_success(&state, &alice);

        logger.flush();
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        let lines: Vec<&str> = content.lines().filter(|l| !l.trim().is_empty()).collect();
        assert_eq!(
            lines.len(),
            1,
            "same principal within window: expected 1 audit line, got {}; content: {content}",
            lines.len()
        );
        assert_eq!(
            state.success_count.load(AOrdering::Relaxed),
            2,
            "success counter must reflect both requests"
        );
    }

    /// Two distinct principals -> two audit lines.
    #[test]
    fn distinct_principals_both_emit() {
        let (logger, path, _dir) = make_audit_logger();
        let state = DedupState::new_with_window(300, Arc::clone(&logger));
        let alice = admin_identity();
        let bob = sqe_auth::Identity {
            user_id: "bob".into(),
            display_name: "bob".into(),
            roles: vec!["admin".into()],
            subject: None,
            email: None,
            groups: vec![],
            catalog_token: None,
            refresh_token: None,
            expires_at: None,
            scopes: vec![],
            token_binding: None,
        };

        emit_success(&state, &alice);
        emit_success(&state, &bob);

        logger.flush();
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        let lines: Vec<&str> = content.lines().filter(|l| !l.trim().is_empty()).collect();
        assert_eq!(
            lines.len(),
            2,
            "two distinct principals: expected 2 audit lines, got {}; content: {content}",
            lines.len()
        );
        assert_eq!(state.success_count.load(AOrdering::Relaxed), 2);
    }

    /// Window == 0 -> every request emits an audit line (no dedup).
    #[test]
    fn window_zero_emits_every_request() {
        let (logger, path, _dir) = make_audit_logger();
        let state = DedupState::new_with_window(0, Arc::clone(&logger));
        let alice = admin_identity();

        emit_success(&state, &alice);
        emit_success(&state, &alice);
        emit_success(&state, &alice);

        logger.flush();
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        let lines: Vec<&str> = content.lines().filter(|l| !l.trim().is_empty()).collect();
        assert_eq!(
            lines.len(),
            3,
            "window=0: expected 3 audit lines (no dedup), got {}; content: {content}",
            lines.len()
        );
    }

    /// Forbidden always emits an audit line regardless of the dedup window.
    #[test]
    fn forbidden_always_emits_regardless_of_window() {
        let (logger, path, _dir) = make_audit_logger();
        let state = DedupState::new_with_window(300, Arc::clone(&logger));
        let bob = non_admin_identity();

        emit_forbidden(&state, &bob);
        emit_forbidden(&state, &bob);

        logger.flush();
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        let lines: Vec<&str> = content.lines().filter(|l| !l.trim().is_empty()).collect();
        assert_eq!(
            lines.len(),
            2,
            "Forbidden must always emit; expected 2 lines, got {}; content: {content}",
            lines.len()
        );
        // Success counter unchanged (Forbidden is not a success).
        assert_eq!(state.success_count.load(AOrdering::Relaxed), 0);
    }

    // ── TDD: client_ip carried in dashboard-access audit events ───────────

    /// Success audit event carries client_ip when provided.
    #[test]
    fn audit_success_carries_client_ip() {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Ok(admin_identity());
        let event = dashboard_audit_event(&result, Some("203.0.113.42".into()))
            .expect("success must produce an event");
        assert_eq!(
            event.client_ip.as_deref(),
            Some("203.0.113.42"),
            "client_ip must be threaded into the audit event"
        );
        // Verify it serialises correctly.
        let s = serde_json::to_string(&event).unwrap();
        assert!(
            s.contains("203.0.113.42"),
            "client_ip must appear in serialised event: {s}"
        );
    }

    /// Forbidden audit event carries client_ip when provided.
    #[test]
    fn audit_forbidden_carries_client_ip() {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Err((GuardReject::Forbidden, Some(non_admin_identity())));
        let event = dashboard_audit_event(&result, Some("10.0.0.99".into()))
            .expect("Forbidden must produce an event");
        assert_eq!(
            event.client_ip.as_deref(),
            Some("10.0.0.99"),
            "client_ip must be threaded into the Forbidden audit event"
        );
    }

    /// Success audit event with None client_ip still writes an event (graceful-None).
    #[test]
    fn audit_success_graceful_none_client_ip() {
        let result: Result<sqe_auth::Identity, (GuardReject, Option<sqe_auth::Identity>)> =
            Ok(admin_identity());
        let event = dashboard_audit_event(&result, None)
            .expect("success must produce an event even with no client_ip");
        assert!(
            event.client_ip.is_none(),
            "client_ip must be None when not provided"
        );
    }

    /// #562: the guard hands the provider the peer address and maps the
    /// chain-level limiter's denial to 429. The provider under test is the
    /// real `RateLimitedAuthProvider` at one attempt per minute around a
    /// counting stub, so the second bearer from the same peer is refused
    /// BEFORE the inner provider runs; the count proves it.
    #[tokio::test]
    async fn require_admin_bearer_rate_limits_bearers_before_the_provider() {
        use axum::{routing::get, Router};
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tower::ServiceExt;

        struct CountingProvider {
            calls: AtomicUsize,
        }

        #[async_trait::async_trait]
        impl sqe_auth::AuthProvider for CountingProvider {
            async fn authenticate(
                &self,
                creds: &sqe_auth::FlightCredentials,
            ) -> Result<sqe_auth::Identity, sqe_auth::AuthError> {
                assert_eq!(
                    creds.peer_ip.as_deref(),
                    Some("203.0.113.9"),
                    "the guard must carry the port-stripped peer address"
                );
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(sqe_auth::Identity {
                    user_id: "admin".into(),
                    display_name: "admin".into(),
                    roles: vec!["admin".into()],
                    subject: None,
                    email: None,
                    groups: vec![],
                    catalog_token: None,
                    refresh_token: None,
                    expires_at: None,
                    scopes: vec![],
                    token_binding: None,
                })
            }
        }

        struct LimitedState {
            provider: Arc<dyn sqe_auth::AuthProvider>,
            auth_cfg: sqe_core::config::AuthConfig,
        }

        impl BearerAdminState for LimitedState {
            fn bearer_provider(&self) -> Option<&Arc<dyn sqe_auth::AuthProvider>> {
                Some(&self.provider)
            }
            fn auth_config(&self) -> Option<&sqe_core::config::AuthConfig> {
                Some(&self.auth_cfg)
            }
            fn audit(&self) -> Option<&Arc<sqe_metrics::audit::AuditLogger>> {
                None
            }
        }

        let counting = Arc::new(CountingProvider {
            calls: AtomicUsize::new(0),
        });
        let limiter = Arc::new(crate::rate_limiter::AuthRateLimiter::new(
            &sqe_core::config::RateLimitConfig {
                enabled: true,
                auth_attempts_per_minute: 1,
                auth_burst: 1,
                ..Default::default()
            },
        ));
        let provider: Arc<dyn sqe_auth::AuthProvider> =
            Arc::new(crate::rate_limiter::RateLimitedAuthProvider::new(
                Arc::clone(&counting) as Arc<dyn sqe_auth::AuthProvider>,
                limiter,
            ));
        let state = Arc::new(LimitedState {
            provider,
            auth_cfg: auth_cfg(&["admin"]),
        });
        let app = Router::new()
            .route("/guarded", get(|| async { "ok" }))
            .route_layer(axum::middleware::from_fn_with_state(
                state.clone(),
                require_admin_bearer::<LimitedState>,
            ))
            .with_state(state);

        let request = || {
            let peer: std::net::SocketAddr = "203.0.113.9:4000".parse().unwrap();
            let mut req = axum::http::Request::builder()
                .uri("/guarded")
                .header("Authorization", "Bearer garbage-token")
                .body(axum::body::Body::empty())
                .unwrap();
            req.extensions_mut().insert(ConnectInfo(peer));
            req
        };

        let first = app.clone().oneshot(request()).await.unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        let second = app.clone().oneshot(request()).await.unwrap();
        assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            second
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
        assert_eq!(
            counting.calls.load(Ordering::SeqCst),
            1,
            "the refused bearer must never reach the provider"
        );

        // No bearer, no budget spent: the anonymous 401 is unchanged and the
        // limiter has not been consulted for it.
        let anonymous = axum::http::Request::builder()
            .uri("/guarded")
            .body(axum::body::Body::empty())
            .unwrap();
        let resp = app.oneshot(anonymous).await.unwrap();
        assert_eq!(resp.status(), StatusCode::UNAUTHORIZED);
    }

    /// `require_admin_bearer` emits an audit event with client_ip when ConnectInfo
    /// is present in the request extensions (router oneshot with ConnectInfo set).
    #[tokio::test]
    async fn require_admin_bearer_emits_client_ip_on_success() {
        use axum::{routing::get, Router};
        use tower::ServiceExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("ci_audit.jsonl");
        let logger = Arc::new(
            sqe_metrics::audit::AuditLogger::new(path.to_str().unwrap()).expect("audit logger"),
        );

        let provider: Arc<dyn sqe_auth::AuthProvider> = Arc::new(StubProvider {
            roles: vec!["admin".into()],
            ok: true,
        });

        struct CiState {
            provider: Arc<dyn sqe_auth::AuthProvider>,
            auth_cfg: sqe_core::config::AuthConfig,
            audit: Arc<sqe_metrics::audit::AuditLogger>,
        }

        impl BearerAdminState for CiState {
            fn bearer_provider(&self) -> Option<&Arc<dyn sqe_auth::AuthProvider>> {
                Some(&self.provider)
            }
            fn auth_config(&self) -> Option<&sqe_core::config::AuthConfig> {
                Some(&self.auth_cfg)
            }
            fn audit(&self) -> Option<&Arc<sqe_metrics::audit::AuditLogger>> {
                Some(&self.audit)
            }
        }

        let state = Arc::new(CiState {
            provider,
            auth_cfg: auth_cfg(&["admin"]),
            audit: Arc::clone(&logger),
        });

        let app = Router::new()
            .route("/guarded", get(|| async { "ok" }))
            .route_layer(axum::middleware::from_fn_with_state(
                state.clone(),
                require_admin_bearer::<CiState>,
            ))
            .with_state(state);

        // Build a request with ConnectInfo set in extensions.
        let peer: std::net::SocketAddr = "203.0.113.7:54321".parse().unwrap();
        let mut req = axum::http::Request::builder()
            .uri("/guarded")
            .header("Authorization", "Bearer tok")
            .body(axum::body::Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(peer));

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::OK);

        logger.flush();
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            !content.trim().is_empty(),
            "audit logger must have written a line"
        );
        let v: serde_json::Value =
            serde_json::from_str(content.lines().next().unwrap()).expect("valid JSON");
        assert_eq!(
            v["client_ip"].as_str(),
            Some("203.0.113.7:54321"),
            "audit event must carry the ConnectInfo peer IP; got: {v}"
        );
    }

    /// `require_admin_bearer` emits an audit event with client_ip when ConnectInfo
    /// is present and the outcome is Forbidden.
    #[tokio::test]
    async fn require_admin_bearer_emits_client_ip_on_forbidden() {
        use axum::{routing::get, Router};
        use tower::ServiceExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("ci_forbidden_audit.jsonl");
        let logger = Arc::new(
            sqe_metrics::audit::AuditLogger::new(path.to_str().unwrap()).expect("audit logger"),
        );

        // Provider returns a non-admin identity.
        let provider: Arc<dyn sqe_auth::AuthProvider> = Arc::new(StubProvider {
            roles: vec!["analyst".into()],
            ok: true,
        });

        struct CiForbiddenState {
            provider: Arc<dyn sqe_auth::AuthProvider>,
            auth_cfg: sqe_core::config::AuthConfig,
            audit: Arc<sqe_metrics::audit::AuditLogger>,
        }

        impl BearerAdminState for CiForbiddenState {
            fn bearer_provider(&self) -> Option<&Arc<dyn sqe_auth::AuthProvider>> {
                Some(&self.provider)
            }
            fn auth_config(&self) -> Option<&sqe_core::config::AuthConfig> {
                Some(&self.auth_cfg)
            }
            fn audit(&self) -> Option<&Arc<sqe_metrics::audit::AuditLogger>> {
                Some(&self.audit)
            }
        }

        let state = Arc::new(CiForbiddenState {
            provider,
            auth_cfg: auth_cfg(&["admin"]),
            audit: Arc::clone(&logger),
        });

        let app = Router::new()
            .route("/guarded", get(|| async { "ok" }))
            .route_layer(axum::middleware::from_fn_with_state(
                state.clone(),
                require_admin_bearer::<CiForbiddenState>,
            ))
            .with_state(state);

        let peer: std::net::SocketAddr = "192.0.2.55:44444".parse().unwrap();
        let mut req = axum::http::Request::builder()
            .uri("/guarded")
            .header("Authorization", "Bearer tok")
            .body(axum::body::Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(peer));

        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), axum::http::StatusCode::FORBIDDEN);

        logger.flush();
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        assert!(
            !content.trim().is_empty(),
            "Forbidden must write an audit line"
        );
        let v: serde_json::Value =
            serde_json::from_str(content.lines().next().unwrap()).expect("valid JSON");
        assert_eq!(
            v["client_ip"].as_str(),
            Some("192.0.2.55:44444"),
            "Forbidden audit event must carry the ConnectInfo peer IP; got: {v}"
        );
    }
}
