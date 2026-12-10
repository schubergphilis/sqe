//! Catalog token exchange (RFC 8693) after authentication.
//!
//! A person's token is minted for SQE (`aud=sqe`). The catalog wants a token
//! minted for itself. When `[auth.catalog_token_exchange]` is configured, the
//! [`crate::AuthChain`] hands every identity from a token-forwarding provider
//! to [`CatalogExchanger::exchange_identity`], which swaps the catalog token
//! for one the IdP issues for the catalog audience. Everything else on the
//! identity (user, subject, groups, roles, binding) stays as the validated
//! original token said; the exchanged token is only carried.
//!
//! Fail closed: any refusal, transport error, unparsable answer or subject
//! mismatch refuses the authentication. The original token never reaches the
//! catalog once the block is configured.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use sqe_core::config::CatalogTokenExchangeConfig;
use sqe_core::SecretString;
use tracing::{debug, warn};

use crate::provider::{truncate_for_log, unverified_jwt_claims, AuthError, Identity};

const GRANT_TYPE_TOKEN_EXCHANGE: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
const TOKEN_TYPE_ACCESS_TOKEN: &str = "urn:ietf:params:oauth:token-type:access_token";

/// Seconds taken off every cached entry so a token is never handed out in
/// its last moments.
const CACHE_MARGIN_SECS: i64 = 30;
/// Entries that would live shorter than this are not cached.
const MIN_CACHED_SECS: i64 = 30;
const CACHE_CAPACITY: u64 = 10_000;

#[derive(Deserialize)]
struct ExchangeResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<i64>,
}

#[derive(Clone)]
struct CachedToken {
    token: SecretString,
    expires_at: Option<DateTime<Utc>>,
}

/// Exchanges a person's validated token for a catalog-audience token.
pub struct CatalogExchanger {
    client: reqwest::Client,
    config: CatalogTokenExchangeConfig,
    cache: moka::future::Cache<String, CachedToken>,
}

impl std::fmt::Debug for CatalogExchanger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogExchanger")
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

struct EntryExpiry;

impl moka::Expiry<String, CachedToken> for EntryExpiry {
    fn expire_after_create(
        &self,
        _key: &String,
        value: &CachedToken,
        _created_at: std::time::Instant,
    ) -> Option<Duration> {
        // An entry that is not worth caching still goes through the cache
        // (that is what makes concurrent first requests share one
        // exchange) but expires at once.
        if !cacheable(value) {
            return Some(Duration::ZERO);
        }
        let expires_at = value.expires_at?;
        let secs = (expires_at - Utc::now()).num_seconds() - CACHE_MARGIN_SECS;
        Some(Duration::from_secs(secs.max(0) as u64))
    }
}

impl CatalogExchanger {
    /// Build an exchanger. `accept_invalid_certs` follows `[auth]`'s TLS switch.
    pub fn new(
        config: CatalogTokenExchangeConfig,
        accept_invalid_certs: bool,
    ) -> Result<Self, AuthError> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(5))
            .danger_accept_invalid_certs(accept_invalid_certs)
            .build()
            .map_err(|e| {
                AuthError::Internal(anyhow::anyhow!("Failed to build HTTP client: {e}"))
            })?;
        let cache = moka::future::Cache::builder()
            .max_capacity(CACHE_CAPACITY)
            .expire_after(EntryExpiry)
            .build();
        Ok(Self {
            client,
            config,
            cache,
        })
    }

    /// Replace the identity's catalog token with the exchanged one.
    ///
    /// Refuses an identity that carries no token to exchange: a provider
    /// that forwards the person's token must have one, and passing the
    /// identity through would hand the catalog nothing or the wrong thing.
    pub async fn exchange_identity(&self, mut identity: Identity) -> Result<Identity, AuthError> {
        let subject_token = match identity.catalog_token.as_ref() {
            Some(t) if !t.expose().is_empty() => t.expose().to_string(),
            _ => {
                warn!(
                    user_id = %identity.user_id,
                    "Catalog token exchange: identity carries no token to exchange"
                );
                return Err(AuthError::AuthFailed("Authentication failed".to_string()));
            }
        };

        let secret = self.config.client_secret_value().map_err(|e| {
            AuthError::Internal(anyhow::anyhow!("auth.catalog_token_exchange: {e}"))
        })?;
        let key = self.cache_key(&subject_token, secret.as_deref());

        // `try_get_with` runs one exchange per key; concurrent first
        // requests with the same token wait for it. Errors are not cached.
        let cached = self
            .cache
            .try_get_with(
                key,
                self.exchange(&subject_token, secret.as_deref(), identity.expires_at),
            )
            .await
            .map_err(|e| match &*e {
                AuthError::AuthFailed(msg) => AuthError::AuthFailed(msg.clone()),
                AuthError::NotMyCredentials => AuthError::NotMyCredentials,
                AuthError::RateLimited => AuthError::RateLimited,
                AuthError::Internal(err) => AuthError::Internal(anyhow::anyhow!("{err:#}")),
            })?;

        identity.catalog_token = Some(cached.token);
        // The person's refresh token would mint a token for the original
        // audience, which must not reach the catalog. Mid-session refresh
        // is out of scope: the session ends with the exchanged token.
        identity.refresh_token = None;
        identity.expires_at = match (identity.expires_at, cached.expires_at) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        Ok(identity)
    }

    /// The cache key names the token, never its `sub`: two tokens of one
    /// person (different scopes, different `act` chains) exchange separately.
    fn cache_key(&self, subject_token: &str, secret: Option<&str>) -> String {
        let mut h = Sha256::new();
        for part in [
            subject_token,
            self.config.audience.as_str(),
            self.config.client_id.as_str(),
            self.config.scope.as_deref().unwrap_or(""),
        ] {
            h.update(part.as_bytes());
            h.update([0u8]);
        }
        h.update(Sha256::digest(secret.unwrap_or("").as_bytes()));
        hex::encode(h.finalize())
    }

    async fn exchange(
        &self,
        subject_token: &str,
        secret: Option<&str>,
        subject_expires_at: Option<DateTime<Utc>>,
    ) -> Result<CachedToken, AuthError> {
        debug!(audience = %self.config.audience, "Catalog token exchange request");
        let mut params = vec![
            ("grant_type", GRANT_TYPE_TOKEN_EXCHANGE.to_string()),
            ("subject_token", subject_token.to_string()),
            ("subject_token_type", TOKEN_TYPE_ACCESS_TOKEN.to_string()),
            ("requested_token_type", TOKEN_TYPE_ACCESS_TOKEN.to_string()),
            ("audience", self.config.audience.clone()),
            ("client_id", self.config.client_id.clone()),
        ];
        if let Some(scope) = self.config.scope.as_ref().filter(|s| !s.is_empty()) {
            params.push(("scope", scope.clone()));
        }
        if let Some(secret) = secret {
            params.push(("client_secret", secret.to_string()));
        }

        let response = self
            .client
            .post(&self.config.token_url)
            .form(&params)
            .send()
            .await
            .map_err(|e| {
                AuthError::Internal(anyhow::anyhow!(
                    "Catalog token exchange request failed: {e}"
                ))
            })?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response
                .text()
                .await
                .unwrap_or_else(|_| "unable to read body".to_string());
            warn!(status = %status, "Catalog token exchange refused by the IdP");
            debug!(body = %truncate_for_log(&body, 500), "Catalog token exchange refusal body");
            return Err(AuthError::AuthFailed("Authentication failed".to_string()));
        }

        let parsed: ExchangeResponse = response.json().await.map_err(|e| {
            AuthError::Internal(anyhow::anyhow!(
                "Failed to parse catalog token exchange response: {e}"
            ))
        })?;
        if parsed.access_token.is_empty() {
            warn!("Catalog token exchange answered with an empty access_token");
            return Err(AuthError::AuthFailed("Authentication failed".to_string()));
        }

        // The exchanged token must name the same person. An opaque token
        // carries no claims to check; the IdP is trusted for it.
        let exchanged_claims = unverified_jwt_claims(&parsed.access_token);
        if let Some(claims) = exchanged_claims.as_ref() {
            let original_sub = unverified_jwt_claims(subject_token)
                .and_then(|c| c.get("sub").and_then(|v| v.as_str()).map(String::from));
            let exchanged_sub = claims.get("sub").and_then(|v| v.as_str());
            if let (Some(orig), Some(exch)) = (original_sub.as_deref(), exchanged_sub) {
                if orig != exch {
                    warn!("Catalog token exchange returned a token for another subject");
                    return Err(AuthError::AuthFailed("Authentication failed".to_string()));
                }
            }
        }

        let now = Utc::now();
        let from_expires_in = parsed
            .expires_in
            .filter(|s| *s > 0)
            .map(|s| now + chrono::Duration::seconds(s));
        let from_exp = exchanged_claims
            .as_ref()
            .and_then(|c| c.get("exp").and_then(|v| v.as_i64()))
            .and_then(|s| DateTime::from_timestamp(s, 0));
        let expires_at = [from_expires_in, from_exp, subject_expires_at]
            .into_iter()
            .flatten()
            .min();

        Ok(CachedToken {
            token: SecretString::new(parsed.access_token),
            expires_at,
        })
    }
}

/// Only entries with a known expiry that outlives the margin are cached;
/// a token without any expiry is used once and exchanged again next time.
fn cacheable(entry: &CachedToken) -> bool {
    entry
        .expires_at
        .is_some_and(|e| (e - Utc::now()).num_seconds() - CACHE_MARGIN_SECS >= MIN_CACHED_SECS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn jwt(claims: serde_json::Value) -> String {
        let enc = |v: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v);
        format!(
            "{}.{}.sig",
            enc(br#"{"alg":"none"}"#),
            enc(claims.to_string().as_bytes())
        )
    }

    fn config(server: &MockServer) -> CatalogTokenExchangeConfig {
        toml::from_str(&format!(
            r#"
            token_url = "{}/token"
            client_id = "sqe-engine"
            client_secret = "s3cret"
            audience = "polaris"
            "#,
            server.uri()
        ))
        .unwrap()
    }

    fn identity(token: &str) -> Identity {
        Identity {
            user_id: "alice".into(),
            display_name: "Alice".into(),
            roles: vec!["engineer".into()],
            subject: Some("alice-sub".into()),
            email: None,
            groups: vec!["engineers".into()],
            catalog_token: Some(SecretString::new(token.to_string())),
            refresh_token: None,
            expires_at: Some(Utc::now() + chrono::Duration::hours(1)),
            scopes: vec![],
            token_binding: None,
        }
    }

    fn ok_body(token: &str, expires_in: i64) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "access_token": token,
            "token_type": "Bearer",
            "expires_in": expires_in,
        }))
    }

    #[tokio::test]
    async fn request_form_and_swap() {
        let server = MockServer::start().await;
        let original = jwt(serde_json::json!({"sub": "alice-sub", "aud": "sqe"}));
        let exchanged = jwt(serde_json::json!({"sub": "alice-sub", "aud": "polaris",
            "act": {"sub": "sqe-engine"}}));
        Mock::given(method("POST"))
            .and(path("/token"))
            .and(body_string_contains(
                "grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Atoken-exchange",
            ))
            .and(body_string_contains("audience=polaris"))
            .and(body_string_contains("client_id=sqe-engine"))
            .and(body_string_contains("client_secret=s3cret"))
            .and(body_string_contains(format!("subject_token={original}")))
            .respond_with(ok_body(&exchanged, 300))
            .expect(1)
            .mount(&server)
            .await;

        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        let out = ex.exchange_identity(identity(&original)).await.unwrap();
        assert_eq!(out.catalog_token.as_ref().unwrap().expose(), exchanged);
        // Identity stays as the validated original token said.
        assert_eq!(out.user_id, "alice");
        assert_eq!(out.groups, vec!["engineers".to_string()]);
        assert_eq!(out.roles, vec!["engineer".to_string()]);
        assert_eq!(out.subject.as_deref(), Some("alice-sub"));
        // Session lifetime capped by the exchanged token.
        assert!(out.expires_at.unwrap() <= Utc::now() + chrono::Duration::seconds(301));

        let requests = server.received_requests().await.unwrap();
        let body = String::from_utf8_lossy(&requests[0].body);
        assert!(!body.contains("actor_token"), "no actor_token: {body}");
    }

    #[tokio::test]
    async fn one_exchange_for_two_authentications_of_one_token() {
        let server = MockServer::start().await;
        let original = jwt(serde_json::json!({"sub": "alice-sub"}));
        Mock::given(method("POST"))
            .respond_with(ok_body(&jwt(serde_json::json!({"sub": "alice-sub"})), 300))
            .expect(1)
            .mount(&server)
            .await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        ex.exchange_identity(identity(&original)).await.unwrap();
        ex.exchange_identity(identity(&original)).await.unwrap();
    }

    #[tokio::test]
    async fn two_tokens_exchange_separately() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ok_body(&jwt(serde_json::json!({"sub": "alice-sub"})), 300))
            .expect(2)
            .mount(&server)
            .await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        let a = jwt(serde_json::json!({"sub": "alice-sub", "scope": "a"}));
        let b = jwt(serde_json::json!({"sub": "alice-sub", "scope": "b"}));
        ex.exchange_identity(identity(&a)).await.unwrap();
        ex.exchange_identity(identity(&b)).await.unwrap();
    }

    #[tokio::test]
    async fn short_lived_token_is_not_cached() {
        let server = MockServer::start().await;
        let original = jwt(serde_json::json!({"sub": "alice-sub"}));
        Mock::given(method("POST"))
            .respond_with(ok_body(&jwt(serde_json::json!({"sub": "alice-sub"})), 40))
            .expect(2)
            .mount(&server)
            .await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        ex.exchange_identity(identity(&original)).await.unwrap();
        ex.exchange_identity(identity(&original)).await.unwrap();
    }

    #[tokio::test]
    async fn refusal_fails_closed_and_hides_the_body() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ResponseTemplate::new(400)
                    .set_body_string(r#"{"error":"invalid_grant","detail":"secret-ish"}"#),
            )
            .mount(&server)
            .await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        let err = ex
            .exchange_identity(identity(&jwt(serde_json::json!({"sub": "alice-sub"}))))
            .await
            .unwrap_err();
        match err {
            AuthError::AuthFailed(msg) => assert!(!msg.contains("secret-ish")),
            other => panic!("expected AuthFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn transport_error_fails_closed() {
        // A port nothing listens on: bind, read the port, close.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let server = MockServer::start().await;
        let mut cfg = config(&server);
        cfg.token_url = format!("http://127.0.0.1:{port}/token");
        let ex = CatalogExchanger::new(cfg, false).unwrap();
        let err = ex
            .exchange_identity(identity(&jwt(serde_json::json!({"sub": "alice-sub"}))))
            .await
            .unwrap_err();
        assert!(matches!(err, AuthError::Internal(_)), "{err:?}");
    }

    #[tokio::test]
    async fn subject_swap_is_refused() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ok_body(&jwt(serde_json::json!({"sub": "mallory"})), 300))
            .mount(&server)
            .await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        let err = ex
            .exchange_identity(identity(&jwt(serde_json::json!({"sub": "alice-sub"}))))
            .await
            .unwrap_err();
        assert!(matches!(err, AuthError::AuthFailed(_)), "{err:?}");
    }

    #[tokio::test]
    async fn missing_token_is_refused() {
        let server = MockServer::start().await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        let mut id = identity("x");
        id.catalog_token = None;
        assert!(matches!(
            ex.exchange_identity(id).await,
            Err(AuthError::AuthFailed(_))
        ));
        let id = identity("");
        assert!(matches!(
            ex.exchange_identity(id).await,
            Err(AuthError::AuthFailed(_))
        ));
    }

    #[tokio::test]
    async fn unparsable_answer_fails_closed() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_string("<html>not json</html>"))
            .mount(&server)
            .await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        let err = ex
            .exchange_identity(identity(&jwt(serde_json::json!({"sub": "alice-sub"}))))
            .await
            .unwrap_err();
        assert!(matches!(err, AuthError::Internal(_)), "{err:?}");
    }

    #[tokio::test]
    async fn refresh_token_is_dropped() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ok_body(&jwt(serde_json::json!({"sub": "alice-sub"})), 300))
            .mount(&server)
            .await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        let mut id = identity(&jwt(serde_json::json!({"sub": "alice-sub"})));
        id.refresh_token = Some(SecretString::new("person-refresh".to_string()));
        let out = ex.exchange_identity(id).await.unwrap();
        assert!(out.refresh_token.is_none());
    }

    #[tokio::test]
    async fn concurrent_first_requests_share_one_exchange() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(
                ok_body(&jwt(serde_json::json!({"sub": "alice-sub"})), 300)
                    .set_delay(Duration::from_millis(200)),
            )
            .expect(1)
            .mount(&server)
            .await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        let original = jwt(serde_json::json!({"sub": "alice-sub"}));
        let (a, b) = tokio::join!(
            ex.exchange_identity(identity(&original)),
            ex.exchange_identity(identity(&original))
        );
        a.unwrap();
        b.unwrap();
    }

    #[tokio::test]
    async fn opaque_subject_token_skips_the_sub_check() {
        // The presented token carries no readable `sub` (an opaque token
        // from the password grant); the exchanged token is accepted on the
        // IdP's word.
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ok_body(&jwt(serde_json::json!({"sub": "alice-sub"})), 300))
            .mount(&server)
            .await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        ex.exchange_identity(identity("opaque-person-token"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn opaque_exchanged_token_is_accepted() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ok_body("opaque-polaris-token", 300))
            .mount(&server)
            .await;
        let ex = CatalogExchanger::new(config(&server), false).unwrap();
        let out = ex
            .exchange_identity(identity(&jwt(serde_json::json!({"sub": "alice-sub"}))))
            .await
            .unwrap();
        assert_eq!(out.catalog_token.unwrap().expose(), "opaque-polaris-token");
    }
}
