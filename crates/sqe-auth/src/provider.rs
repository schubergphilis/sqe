use std::fmt;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqe_core::SecretString;

/// Raw credentials extracted from a Flight SQL handshake request.
///
/// Different auth providers inspect different fields:
/// - `OidcPasswordProvider` uses `username` + `password`
/// - `BearerTokenProvider` uses `bearer_token` (or `password` if it looks like a JWT)
/// - `ApiKeyProvider` uses `password` (if it matches the key prefix)
/// - `MtlsProvider` uses `client_cert_cn`
/// - `AnonymousProvider` accepts anything
///
/// `password` and `bearer_token` are wrapped in `SecretString` so the
/// derived `Debug` cannot leak the raw bytes (issue #100). Callers that
/// need to inspect the credential material must go through
/// `SecretString::expose` at the point of use.
#[derive(Clone, Default)]
pub struct FlightCredentials {
    pub username: Option<String>,
    pub password: Option<SecretString>,
    pub bearer_token: Option<SecretString>,
    pub client_cert_cn: Option<String>,
    /// The resolved client address the credential arrived from, without the
    /// ephemeral port (#562). The pre-auth rate limiter that wraps the
    /// provider chain keys its budget on `(peer_ip, credential)`; an adapter
    /// that sets this relies on that gate, an adapter that leaves it `None`
    /// has kept its own.
    pub peer_ip: Option<String>,
}

impl fmt::Debug for FlightCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightCredentials")
            .field("username", &self.username)
            .field("password", &self.password)
            .field("bearer_token", &self.bearer_token)
            .field("client_cert_cn", &self.client_cert_cn)
            .field("peer_ip", &self.peer_ip)
            .finish()
    }
}

/// The authenticated identity produced by a successful `AuthProvider::authenticate` call.
///
/// Carried in the `Session` for the lifetime of the connection. The `catalog_token`
/// is forwarded to the Polaris REST catalog (and S3) so every request runs as the
/// authenticated user.
///
/// `catalog_token` and `refresh_token` use `SecretString` so the derived `Debug`
/// renders presence sentinels rather than the raw token bytes (issue #100).
#[derive(Clone, Debug)]
pub struct Identity {
    pub user_id: String,
    pub display_name: String,
    pub roles: Vec<String>,
    /// JWT `sub` claim extracted from the token, when available.
    /// Distinct from `user_id` which may use a custom `user_claim`.
    pub subject: Option<String>,
    /// Email address extracted from the token, when `email_claim` is configured.
    pub email: Option<String>,
    /// Group memberships extracted from the token, when `groups_claim` is configured.
    /// Separate from `roles`: different claim path, different semantics.
    pub groups: Vec<String>,
    pub catalog_token: Option<SecretString>,
    /// Refresh token for obtaining new access tokens without re-authentication.
    /// Only populated by providers that support token refresh (e.g. OIDC password grant).
    pub refresh_token: Option<SecretString>,
    /// Absolute expiry of the underlying access token (JWT `exp`, OIDC
    /// `expires_in`). `None` for providers without a token lifetime concept
    /// (anonymous, mTLS), in which case the `SessionManager` falls back to a
    /// default. Issue #26.
    pub expires_at: Option<DateTime<Utc>>,
    /// OAuth scopes granted to the token (`scope` space-separated string or
    /// `scp` array/string). Empty when the provider does not know them
    /// (anonymous, mTLS, API key, ...). Issue #676.
    pub scopes: Vec<String>,
    /// `azp` / `jti` / `sub` of the JWT the caller presented, for binding a
    /// signed catalog scope to it (#908). Read from the token SQE verified,
    /// not from an exchanged catalog token. `None` when the credential was
    /// not a JWT.
    pub token_binding: Option<sqe_core::catalog_scope::TokenBinding>,
}

/// Read the claims a catalog scope binds to (`azp`, `jti`, `sub`) from a
/// decoded JWT payload. `None` when the payload carries none of them.
pub fn token_binding_from_claims(
    claims: &serde_json::Value,
) -> Option<sqe_core::catalog_scope::TokenBinding> {
    let text = |key: &str| {
        claims
            .get(key)
            .and_then(|v| v.as_str())
            .filter(|s| !s.is_empty())
            .map(String::from)
    };
    let binding = sqe_core::catalog_scope::TokenBinding {
        client_id: text("azp"),
        token_id: text("jti"),
        subject: text("sub"),
    };
    (!binding.is_empty()).then_some(binding)
}

/// Decode a JWT payload *without* verifying it. Only for classifying a
/// token a trusted upstream already verified (the bearer passthrough
/// provider); never for an authorization decision on its own.
pub fn unverified_jwt_claims(token: &str) -> Option<serde_json::Value> {
    use base64::Engine as _;
    let payload = token.split('.').nth(1)?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload.trim_end_matches('='))
        .ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Errors returned by `AuthProvider::authenticate`.
///
/// The three variants drive the `AuthChain` control flow:
/// - `NotMyCredentials` — this provider does not handle this credential type; try the next one.
/// - `AuthFailed` — definitive rejection; stop the chain immediately.
/// - `Internal` — unexpected error; stop the chain immediately.
#[derive(Debug)]
pub enum AuthError {
    /// This provider does not handle the given credential type.
    /// The chain should try the next provider.
    NotMyCredentials,
    /// Authentication was attempted but failed definitively (wrong password, revoked key, etc.).
    /// The chain should stop immediately.
    AuthFailed(String),
    /// An unexpected internal error occurred (network failure, config issue, etc.).
    Internal(anyhow::Error),
    /// The `(peer_ip, credential)` tuple is over its pre-auth budget (#562).
    /// No provider was consulted. Adapters map this to their protocol's
    /// "too many requests" answer (HTTP 429, gRPC RESOURCE_EXHAUSTED).
    RateLimited,
}

impl fmt::Display for AuthError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            AuthError::NotMyCredentials => write!(f, "credentials not handled by this provider"),
            AuthError::AuthFailed(msg) => write!(f, "authentication failed: {msg}"),
            AuthError::Internal(err) => write!(f, "internal auth error: {err}"),
            AuthError::RateLimited => write!(f, "authentication rate limit"),
        }
    }
}

impl std::error::Error for AuthError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            AuthError::Internal(err) => Some(err.as_ref()),
            _ => None,
        }
    }
}

/// Pluggable authentication provider.
///
/// Implementations validate raw `FlightCredentials` and produce an `Identity`
/// on success. The `AuthChain` tries providers in order until one succeeds or
/// definitively rejects the request.
#[async_trait]
pub trait AuthProvider: Send + Sync {
    /// Attempt to authenticate from raw Flight credentials.
    ///
    /// Returns:
    /// - `Ok(Identity)` on success
    /// - `Err(AuthError::NotMyCredentials)` if this provider does not handle this credential type
    /// - `Err(AuthError::AuthFailed)` on a definitive rejection
    /// - `Err(AuthError::Internal)` on unexpected errors
    async fn authenticate(&self, credentials: &FlightCredentials) -> Result<Identity, AuthError>;

    /// Authenticate a bearer whose payload claims may authorize OAuth actions.
    /// Only providers that validate the supplied token's signature, lifetime
    /// and intended audience may opt in. Generic authentication (including
    /// passthrough, anonymous and service credentials) cannot establish this.
    async fn authenticate_oauth(
        &self,
        _credentials: &FlightCredentials,
    ) -> Result<Identity, AuthError> {
        Err(AuthError::NotMyCredentials)
    }

    /// Optionally return a fresh catalog token for an existing identity.
    ///
    /// Called by `SessionManager` before catalog requests to ensure the token
    /// is still valid. Providers that issue short-lived tokens (e.g. OIDC with
    /// refresh tokens) should override this. The default implementation returns
    /// `Ok(None)`, meaning no refresh is needed.
    async fn refresh_catalog_token(
        &self,
        _identity: &Identity,
    ) -> Result<Option<SecretString>, AuthError> {
        Ok(None)
    }
}

/// Truncate an (untrusted) IdP error body to at most `max` characters for
/// logging, on a UTF-8 character boundary.
///
/// Slicing `&body[..max]` by byte index panics with "byte index is not a char
/// boundary" whenever byte `max` lands mid-codepoint, which is routine for any
/// localized error page or JSON over `max` bytes. This is the auth-failure
/// path, so an ordinary non-ASCII IdP response must never crash the request
/// task (DEP-04).
pub(crate) fn truncate_for_log(body: &str, max: usize) -> String {
    if body.chars().count() > max {
        let truncated: String = body.chars().take(max).collect();
        format!("{truncated}...[truncated]")
    } else {
        body.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn truncate_for_log_short_unchanged() {
        assert_eq!(truncate_for_log("hello", 500), "hello");
    }

    #[test]
    fn truncate_for_log_does_not_panic_on_multibyte_boundary() {
        // A string whose byte length exceeds the cap but whose chars straddle
        // the byte boundary. Slicing by byte would panic; by char it must not.
        let body = "é".repeat(400); // 800 bytes, 400 chars
        let out = truncate_for_log(&body, 300);
        assert!(out.ends_with("...[truncated]"));
        assert_eq!(out.chars().filter(|&c| c == 'é').count(), 300);
    }

    #[test]
    fn auth_error_display_texts() {
        // (label, error, expected text, exact match?)
        let cases = vec![
            (
                "auth_error_display_not_my_credentials",
                AuthError::NotMyCredentials,
                "credentials not handled by this provider",
                true,
            ),
            (
                "auth_error_display_auth_failed",
                AuthError::AuthFailed("bad password".to_string()),
                "authentication failed: bad password",
                true,
            ),
            (
                "auth_error_display_internal",
                AuthError::Internal(anyhow::anyhow!("connection refused")),
                "connection refused",
                false,
            ),
        ];

        let mut failures = Vec::new();
        for (label, err, want, exact) in cases {
            let got = err.to_string();
            let ok = if exact {
                got == want
            } else {
                got.contains(want)
            };
            if !ok {
                failures.push(format!(
                    "{label}: got {got:?}, want {want:?} (exact={exact})"
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn flight_credentials_default_is_all_none() {
        let creds = FlightCredentials::default();
        assert!(creds.username.is_none());
        assert!(creds.password.is_none());
        assert!(creds.bearer_token.is_none());
        assert!(creds.client_cert_cn.is_none());
    }

    #[test]
    fn identity_debug_does_not_leak_token() {
        let identity = Identity {
            user_id: "alice".to_string(),
            display_name: "Alice".to_string(),
            roles: vec!["analyst".to_string()],
            subject: None,
            email: None,
            groups: vec![],
            catalog_token: Some(SecretString::new("ey-very-secret-jwt-value".to_string())),
            refresh_token: Some(SecretString::new("very-secret-refresh-token".to_string())),
            expires_at: None,
            scopes: vec![],
            token_binding: None,
        };
        let debug = format!("{:?}", identity);

        // Identifiers and roles are fine to log.
        assert!(debug.contains("alice"), "user_id should appear: {debug}");
        assert!(
            debug.contains("Alice"),
            "display_name should appear: {debug}"
        );
        assert!(debug.contains("analyst"), "role should appear: {debug}");

        // Secrets must NOT appear in any form.
        assert!(
            !debug.contains("ey-very-secret-jwt-value"),
            "catalog_token leaked to Debug output: {debug}"
        );
        assert!(
            !debug.contains("very-secret-refresh-token"),
            "refresh_token leaked to Debug output: {debug}"
        );
        // Presence sentinel is shown so operators can tell the field was set.
        assert!(
            debug.contains("<set>"),
            "presence sentinel missing: {debug}"
        );
    }

    #[test]
    fn flight_credentials_debug_does_not_leak_password_or_bearer() {
        let creds = FlightCredentials {
            username: Some("alice".to_string()),
            password: Some(SecretString::new("hunter2-very-private".to_string())),
            bearer_token: Some(SecretString::new("ey-bearer-private".to_string())),
            client_cert_cn: Some("cn=alice".to_string()),
            peer_ip: Some("203.0.113.7".to_string()),
        };
        let debug = format!("{:?}", creds);

        assert!(debug.contains("alice"), "username should appear: {debug}");
        assert!(debug.contains("cn=alice"), "cert CN should appear: {debug}");

        assert!(
            !debug.contains("hunter2-very-private"),
            "password leaked to Debug output: {debug}"
        );
        assert!(
            !debug.contains("ey-bearer-private"),
            "bearer_token leaked to Debug output: {debug}"
        );
        assert!(
            debug.contains("<set>"),
            "presence sentinel missing: {debug}"
        );
    }

    #[test]
    fn flight_credentials_debug_distinguishes_none_from_set() {
        // None password / bearer must render distinctly from a set value, so
        // operators looking at logs can tell whether the field arrived.
        let creds = FlightCredentials {
            username: Some("alice".to_string()),
            ..Default::default()
        };
        let debug = format!("{:?}", creds);
        // `Option<SecretString>` derives Debug as `None` (or `Some(<set>)`).
        // The presence sentinel `<set>` must not appear, and the literal
        // `None` must, when the underlying option is empty.
        assert!(
            debug.contains("password: None"),
            "expected 'password: None': {debug}"
        );
        assert!(
            debug.contains("bearer_token: None"),
            "expected 'bearer_token: None': {debug}"
        );
        assert!(
            !debug.contains("<set>"),
            "no fields should render as set in this fixture: {debug}"
        );
    }
}
