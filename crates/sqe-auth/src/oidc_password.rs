use std::time::Duration;

use base64::Engine;
use serde::Deserialize;
use sqe_core::config::AuthConfig;
use sqe_core::SecretString;
use tracing::{debug, warn};

use crate::provider::truncate_for_log;

/// Token response from an OIDC password-grant (ROPC) endpoint.
///
/// Both token fields are [`SecretString`]s, which deserialize straight from a
/// JSON string: the bearer and refresh token never exist as plain `String`s,
/// the derived `Debug` renders `<set>`, and the bytes are zeroized on drop.
/// Finding 208.
#[derive(Debug, Deserialize)]
pub struct TokenResponse {
    pub access_token: SecretString,
    pub refresh_token: Option<SecretString>,
    pub expires_in: u64,
    pub token_type: String,
}

pub struct OidcPasswordClient {
    client: reqwest::Client,
    token_url: String,
    client_id: String,
    client_secret: SecretString,
    /// Dot-separated JSON path to the roles array in the JWT payload. The
    /// legacy default `realm_access.roles` is the Keycloak shape; Auth0,
    /// Okta, and AzureAD typically use `groups`, a `cognito:groups`-style
    /// path, or a custom claim. Without this plumbing those users
    /// authenticated successfully but got `roles = []` and every
    /// role-gated policy denied them (issue #13).
    roles_claim: String,
}

impl OidcPasswordClient {
    pub fn new(config: &AuthConfig) -> sqe_core::Result<Self> {
        let token_url = format!(
            "{}/realms/{}/protocol/openid-connect/token",
            config.keycloak_url.trim_end_matches('/'),
            config.realm
        );

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .connect_timeout(Duration::from_secs(5))
            .danger_accept_invalid_certs(config.should_skip_tls_verify())
            .build()
            .map_err(|e| sqe_core::SqeError::Auth(format!("Failed to build HTTP client: {e}")))?;

        Ok(Self {
            client,
            token_url,
            client_id: config.client_id.clone(),
            client_secret: config.client_secret.clone(),
            roles_claim: config.roles_claim.clone(),
        })
    }

    pub async fn exchange_credentials(
        &self,
        username: &str,
        password: &str,
    ) -> sqe_core::Result<TokenResponse> {
        debug!(username = username, "Exchanging credentials via ROPC grant");

        let params = [
            ("grant_type", "password"),
            ("client_id", self.client_id.as_str()),
            ("client_secret", self.client_secret.expose()),
            ("username", username),
            ("password", password),
        ];

        let response = self
            .client
            .post(&self.token_url)
            .form(&params)
            .send()
            .await
            .map_err(|e| sqe_core::SqeError::Auth(format!("Token request failed: {e}")))?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response
                .text()
                .await
                .unwrap_or_else(|_| "unable to read body".to_string());
            let body = truncate_for_log(&body, 500);
            warn!(status = %status, "OIDC provider rejected credentials");
            debug!(body = %body, "OIDC provider rejection response body");
            return Err(sqe_core::SqeError::Auth(
                "Authentication failed".to_string(),
            ));
        }

        response
            .json::<TokenResponse>()
            .await
            .map_err(|e| sqe_core::SqeError::Auth(format!("Failed to parse token response: {e}")))
    }

    pub async fn refresh_token(&self, refresh_token: &str) -> sqe_core::Result<TokenResponse> {
        debug!("Refreshing token via OIDC provider");

        let params = [
            ("grant_type", "refresh_token"),
            ("client_id", self.client_id.as_str()),
            ("client_secret", self.client_secret.expose()),
            ("refresh_token", refresh_token),
        ];

        let response = self
            .client
            .post(&self.token_url)
            .form(&params)
            .send()
            .await
            .map_err(|e| sqe_core::SqeError::Auth(format!("Token refresh request failed: {e}")))?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response
                .text()
                .await
                .unwrap_or_else(|_| "unable to read body".to_string());
            let body = truncate_for_log(&body, 500);
            warn!(status = %status, "OIDC provider rejected token refresh");
            debug!(body = %body, "OIDC provider refresh rejection response body");
            return Err(sqe_core::SqeError::Auth(
                "Authentication failed".to_string(),
            ));
        }

        response
            .json::<TokenResponse>()
            .await
            .map_err(|e| sqe_core::SqeError::Auth(format!("Failed to parse refresh response: {e}")))
    }

    /// Decode JWT payload without signature verification (OIDC provider
    /// already validated) and extract role names from the configured
    /// `roles_claim` path. Default path is `realm_access.roles` (Keycloak
    /// shape); Auth0/Okta/AzureAD callers can point at `groups` or another
    /// custom claim.
    ///
    /// Returns an empty `Vec` for malformed tokens, missing claims, or
    /// non-array role values.
    pub fn extract_roles(&self, access_token: &str) -> Vec<String> {
        let parts: Vec<&str> = access_token.split('.').collect();
        if parts.len() != 3 {
            warn!("Access token is not a valid JWT (expected 3 parts)");
            return Vec::new();
        }

        let payload = match base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(parts[1]) {
            Ok(bytes) => bytes,
            Err(e) => {
                warn!("Failed to base64-decode JWT payload: {e}");
                return Vec::new();
            }
        };

        let claims: serde_json::Value = match serde_json::from_slice(&payload) {
            Ok(v) => v,
            Err(e) => {
                warn!("Failed to parse JWT payload as JSON: {e}");
                return Vec::new();
            }
        };

        Self::extract_roles_at_path(&claims, &self.roles_claim)
    }

    /// Walk a dot-separated path through the claim tree and collect role
    /// strings. `realm_access.roles`, `groups`, or
    /// `resource_access.sqe.roles` all work.
    fn extract_roles_at_path(claims: &serde_json::Value, path: &str) -> Vec<String> {
        let mut current = claims;
        for segment in path.split('.') {
            match current.get(segment) {
                Some(v) => current = v,
                None => return Vec::new(),
            }
        }
        current
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|v| v.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine;
    use sqe_core::config::AuthConfig;

    /// Build a fake JWT (header.payload.signature) from a JSON claims object.
    fn fake_jwt(claims: &serde_json::Value) -> String {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(b"{\"alg\":\"RS256\",\"typ\":\"JWT\"}");
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(serde_json::to_vec(claims).unwrap());
        let signature = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"fake-sig");
        format!("{header}.{payload}.{signature}")
    }

    fn test_config() -> AuthConfig {
        AuthConfig {
            keycloak_url: "http://localhost:8080".to_string(),
            realm: "test".to_string(),
            client_id: "test-client".to_string(),
            client_secret: SecretString::new("secret".to_string()),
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

    fn make_client() -> OidcPasswordClient {
        OidcPasswordClient::new(&test_config()).unwrap()
    }

    #[test]
    fn extract_roles_cases() {
        let non_json = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"not json");
        // (label, roles_claim override, token, expected roles)
        let cases: Vec<(&str, Option<&str>, String, Vec<&str>)> = vec![
            (
                "extract_roles_from_valid_jwt",
                None,
                fake_jwt(&serde_json::json!({
                    "sub": "user1",
                    "realm_access": { "roles": ["admin", "user", "data_engineer"] }
                })),
                vec!["admin", "user", "data_engineer"],
            ),
            (
                "extract_roles_empty_when_no_realm_access",
                None,
                fake_jwt(&serde_json::json!({ "sub": "user1" })),
                vec![],
            ),
            (
                "extract_roles_empty_when_roles_missing",
                None,
                fake_jwt(&serde_json::json!({ "realm_access": { "other": "value" } })),
                vec![],
            ),
            (
                "extract_roles_handles_not_a_jwt",
                None,
                "not-a-jwt".to_string(),
                vec![],
            ),
            (
                "extract_roles_handles_invalid_base64_payload",
                None,
                "header.!!!invalid!!!.sig".to_string(),
                vec![],
            ),
            (
                "extract_roles_handles_non_json_payload",
                None,
                format!("header.{non_json}.sig"),
                vec![],
            ),
            (
                "extract_roles_skips_non_string_role_values",
                None,
                fake_jwt(&serde_json::json!({
                    "realm_access": { "roles": ["admin", 42, null, "user"] }
                })),
                vec!["admin", "user"],
            ),
            // roles_claim plumbing (issue #13 regression tests)
            (
                // Auth0 / Okta / AzureAD shape: roles live at top-level `groups`.
                // Before the roles_claim plumbing landed, this returned [] because
                // the legacy path hardcoded `realm_access.roles`.
                "extract_roles_honours_flat_groups_path",
                Some("groups"),
                fake_jwt(&serde_json::json!({ "groups": ["dba", "analyst"] })),
                vec!["dba", "analyst"],
            ),
            (
                // Keycloak resource_access.<client>.roles shape.
                "extract_roles_honours_nested_resource_access_path",
                Some("resource_access.sqe.roles"),
                fake_jwt(&serde_json::json!({
                    "resource_access": { "sqe": { "roles": ["viewer"] } }
                })),
                vec!["viewer"],
            ),
            (
                // Existing Keycloak deployments must keep working with the
                // legacy default path.
                "extract_roles_default_claim_still_matches_keycloak",
                None,
                fake_jwt(&serde_json::json!({ "realm_access": { "roles": ["admin"] } })),
                vec!["admin"],
            ),
        ];

        let mut failures = Vec::new();
        for (label, claim, token, want) in cases {
            let mut cfg = test_config();
            if let Some(c) = claim {
                cfg.roles_claim = c.to_string();
            }
            let client = OidcPasswordClient::new(&cfg).unwrap();
            let got = client.extract_roles(&token);
            if got != want {
                failures.push(format!("{label}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn token_url_construction() {
        let client = make_client();
        assert_eq!(
            client.token_url,
            "http://localhost:8080/realms/test/protocol/openid-connect/token"
        );
    }

    #[test]
    fn token_url_strips_trailing_slash() {
        let mut config = test_config();
        config.keycloak_url = "http://localhost:8080/".to_string();
        let client = OidcPasswordClient::new(&config).unwrap();
        assert_eq!(
            client.token_url,
            "http://localhost:8080/realms/test/protocol/openid-connect/token"
        );
    }

    #[derive(Clone, Default)]
    struct LogBuf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuf {
        fn write(&mut self, src: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(src);
            Ok(src.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogBuf {
        type Writer = LogBuf;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    // #202
    // An IdP rejection body must not reach warn-level logs; only debug carries it.
    #[tokio::test(flavor = "current_thread")]
    async fn idp_rejection_body_not_in_warn_log() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/realms/test/protocol/openid-connect/token"))
            .respond_with(ResponseTemplate::new(400).set_body_string(
                r#"{"error":"invalid_grant","error_description":"SECRET-MARKER"}"#,
            ))
            .mount(&server)
            .await;

        let mut config = test_config();
        config.keycloak_url = server.uri();
        let client = OidcPasswordClient::new(&config).unwrap();

        let warn_buf = LogBuf::default();
        let debug_buf = LogBuf::default();
        let warn_sub = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_writer(warn_buf.clone())
            .finish();
        let debug_sub = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(debug_buf.clone())
            .finish();

        {
            let _guard = tracing::subscriber::set_default(warn_sub);
            assert!(client.exchange_credentials("alice", "pw").await.is_err());
        }
        {
            let _guard = tracing::subscriber::set_default(debug_sub);
            assert!(client.exchange_credentials("alice", "pw").await.is_err());
        }

        let warn_log = String::from_utf8_lossy(&warn_buf.0.lock().unwrap()).to_string();
        let debug_log = String::from_utf8_lossy(&debug_buf.0.lock().unwrap()).to_string();
        assert!(warn_log.contains("rejected credentials"), "{warn_log}");
        assert!(warn_log.contains("400"), "{warn_log}");
        assert!(!warn_log.contains("SECRET-MARKER"), "{warn_log}");
        assert!(debug_log.contains("SECRET-MARKER"), "{debug_log}");
    }
}
