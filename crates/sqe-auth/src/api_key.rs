//! `ApiKeyProvider` — static API key authentication provider.
//!
//! Authenticates clients presenting a pre-shared API key in the password field.
//! Keys are loaded from a TOML file and can be hot-reloaded without restart.
//!
//! # Credential Detection
//!
//! This provider handles credentials where the password field starts with a
//! configurable prefix (default: `"sqe_"`). This prevents collision with OIDC
//! passwords and bearer tokens.
//!
//! # Security
//!
//! - Key comparison uses constant-time equality (`subtle`) to prevent timing attacks.
//! - Keys are stored in memory; the keys file should be permission-restricted.
//!
//! # Hot-Reload
//!
//! A background task polls the keys file's modification time and reloads when
//! it changes. Reload errors are logged but do not interrupt running auth.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use tokio::sync::RwLock;
use tracing::{debug, info};

use crate::provider::{AuthError, AuthProvider, FlightCredentials, Identity};

/// A single API key entry as it appears in the keys TOML file.
///
/// ```toml
/// [[keys]]
/// key = "sqe_<random-key-material>"
/// description = "CI pipeline read-only"
/// user = "ci-bot"
/// groups = ["readers"]
/// ```
#[derive(Debug, Clone, Deserialize)]
pub struct ApiKeyEntry {
    /// The full API key string (including prefix).
    pub key: String,
    /// Human-readable description (for audit logs).
    #[serde(default)]
    pub description: String,
    /// The user identity to assign when this key is used.
    #[serde(default = "default_api_key_user")]
    pub user: String,
    /// Groups assigned to this key, mapped to roles via `role_mappings`.
    #[serde(default)]
    pub groups: Vec<String>,
}

fn default_api_key_user() -> String {
    "api-key-user".to_string()
}

/// Root structure of the keys TOML file.
#[derive(Debug, Clone, Deserialize)]
struct KeysFile {
    #[serde(default)]
    keys: Vec<ApiKeyEntry>,
}

/// Configuration for the API key auth provider.
#[derive(Debug, Clone)]
pub struct ApiKeyProviderConfig {
    /// Path to the TOML file containing API key entries.
    pub keys_file: PathBuf,
    /// Prefix that identifies an API key in the password field (default: `"sqe_"`).
    pub key_prefix: String,
    /// Group → roles mapping. Keys are group names, values are role lists.
    pub role_mappings: HashMap<String, Vec<String>>,
}

impl Default for ApiKeyProviderConfig {
    fn default() -> Self {
        Self {
            keys_file: PathBuf::from("api-keys.toml"),
            key_prefix: "sqe_".to_string(),
            role_mappings: HashMap::new(),
        }
    }
}

/// API key authentication provider.
pub struct ApiKeyProvider {
    config: ApiKeyProviderConfig,
    keys: Arc<RwLock<Vec<ApiKeyEntry>>>,
}

impl ApiKeyProvider {
    /// Create a new provider, loading keys from the configured file.
    ///
    /// Returns an error if the keys file cannot be read or parsed.
    pub fn new(config: ApiKeyProviderConfig) -> Result<Self, anyhow::Error> {
        let keys = load_keys_from_file(&config.keys_file)?;
        info!(
            keys_file = %config.keys_file.display(),
            key_count = keys.len(),
            "API key provider initialized"
        );
        Ok(Self {
            config,
            keys: Arc::new(RwLock::new(keys)),
        })
    }

    /// Create a provider with pre-loaded keys (for testing).
    pub fn with_keys(config: ApiKeyProviderConfig, keys: Vec<ApiKeyEntry>) -> Self {
        Self {
            config,
            keys: Arc::new(RwLock::new(keys)),
        }
    }

    /// Resolve groups to roles via the configured role mappings.
    fn resolve_roles(&self, groups: &[String]) -> Vec<String> {
        let mut roles = Vec::new();
        for group in groups {
            if let Some(mapped) = self.config.role_mappings.get(group) {
                roles.extend(mapped.iter().cloned());
            }
        }
        roles.sort();
        roles.dedup();
        roles
    }
}

#[async_trait]
impl AuthProvider for ApiKeyProvider {
    async fn authenticate(&self, credentials: &FlightCredentials) -> Result<Identity, AuthError> {
        // Detect: password must be present and start with the configured prefix.
        let password = match &credentials.password {
            Some(p) if p.expose().starts_with(&self.config.key_prefix) => p.expose(),
            _ => return Err(AuthError::NotMyCredentials),
        };

        let keys = self.keys.read().await;

        // Hash the candidate once to a fixed-length digest. All subsequent
        // comparisons are over 32-byte buffers, so length is never an input
        // to the timing of the comparison.
        let input_digest = sha256_digest(password.as_bytes());

        // Walk every entry. ct_eq returns a Choice; we accumulate matches in
        // a single byte and capture the first matching index without ever
        // breaking out of the loop, so iteration order is not observable.
        let mut matched: u8 = 0;
        let mut match_index: usize = 0;
        for (idx, entry) in keys.iter().enumerate() {
            let entry_digest = sha256_digest(entry.key.as_bytes());
            let eq: u8 = input_digest.ct_eq(&entry_digest).unwrap_u8();
            // Latch the first index where eq == 1 without branching on it.
            let take = eq & (1 - matched);
            match_index = (take as usize) * idx + (1 - take as usize) * match_index;
            matched |= eq;
        }

        if matched == 1 {
            let entry = &keys[match_index];
            let roles = self.resolve_roles(&entry.groups);
            debug!(
                user = %entry.user,
                description = %entry.description,
                roles = ?roles,
                "API key authentication succeeded"
            );
            return Ok(Identity {
                user_id: entry.user.clone(),
                display_name: entry.user.clone(),
                roles,
                subject: None,
                email: None,
                groups: vec![],
                catalog_token: None,
                refresh_token: None,
                expires_at: None,
                scopes: vec![],
                token_binding: None,
            });
        }

        Err(AuthError::AuthFailed("invalid API key".to_string()))
    }

    // refresh_catalog_token: returns Ok(None) — API keys have no catalog token.
}

/// Load and parse keys from a TOML file (blocking -- use for startup only).
fn load_keys_from_file(path: &Path) -> Result<Vec<ApiKeyEntry>, anyhow::Error> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("cannot read keys file {}: {e}", path.display()))?;
    let keys_file: KeysFile = toml::from_str(&content)
        .map_err(|e| anyhow::anyhow!("cannot parse keys file {}: {e}", path.display()))?;
    Ok(keys_file.keys)
}

fn sha256_digest(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> ApiKeyProviderConfig {
        let mut role_mappings = HashMap::new();
        role_mappings.insert("readers".to_string(), vec!["read-only".to_string()]);
        role_mappings.insert(
            "admins".to_string(),
            vec!["admin".to_string(), "read-only".to_string()],
        );
        ApiKeyProviderConfig {
            keys_file: PathBuf::from("/nonexistent"),
            key_prefix: "sqe_".to_string(),
            role_mappings,
        }
    }

    fn test_keys() -> Vec<ApiKeyEntry> {
        vec![
            ApiKeyEntry {
                key: "sqe_key_alpha".to_string(),
                description: "CI pipeline".to_string(),
                user: "ci-bot".to_string(),
                groups: vec!["readers".to_string()],
            },
            ApiKeyEntry {
                key: "sqe_key_bravo".to_string(),
                description: "Admin key".to_string(),
                user: "admin-svc".to_string(),
                groups: vec!["admins".to_string()],
            },
        ]
    }

    fn password_creds(password: &str) -> FlightCredentials {
        FlightCredentials {
            password: Some(sqe_core::SecretString::new(password.to_string())),
            ..Default::default()
        }
    }

    // -----------------------------------------------------------------------
    // A matching key authenticates; groups map to sorted, deduped roles
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn api_key_identity_table() {
        let unmapped_keys = vec![ApiKeyEntry {
            key: "sqe_unmapped".to_string(),
            description: "test".to_string(),
            user: "test-user".to_string(),
            groups: vec!["unknown-group".to_string()],
        }];
        // (label, keys, presented password, expected user or None to skip, expected roles)
        type Case<'a> = (
            &'a str,
            Vec<ApiKeyEntry>,
            &'a str,
            Option<&'a str>,
            Vec<&'a str>,
        );
        let cases: Vec<Case> = vec![
            (
                "correct_key_returns_identity",
                test_keys(),
                "sqe_key_alpha",
                Some("ci-bot"),
                vec!["read-only"],
            ),
            (
                // Roles are sorted and deduped.
                "admin_key_maps_groups_to_roles",
                test_keys(),
                "sqe_key_bravo",
                Some("admin-svc"),
                vec!["admin", "read-only"],
            ),
            (
                "unmapped_groups_produce_empty_roles",
                unmapped_keys,
                "sqe_unmapped",
                None,
                vec![],
            ),
        ];

        let mut failures = Vec::new();
        for (label, keys, password, want_user, want_roles) in cases {
            let provider = ApiKeyProvider::with_keys(test_config(), keys);
            let identity = provider
                .authenticate(&password_creds(password))
                .await
                .expect("should succeed");
            if want_user.is_some_and(|u| identity.user_id != u)
                || identity.roles != want_roles
                || identity.catalog_token.is_some()
            {
                failures.push(format!(
                    "{label}: got user {:?} roles {:?}, want {want_user:?} {want_roles:?}",
                    identity.user_id, identity.roles
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // -----------------------------------------------------------------------
    // Wrong key returns AuthFailed
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn api_key_wrong_key_is_auth_failed() {
        let short_keys = vec![ApiKeyEntry {
            key: "sqe_short".to_string(),
            description: "".to_string(),
            user: "test".to_string(),
            groups: vec![],
        }];
        // (label, keys, presented password, message fragment, if checked)
        let cases: Vec<(&str, Vec<ApiKeyEntry>, &str, Option<&str>)> = vec![
            (
                "wrong_key_returns_auth_failed",
                test_keys(),
                "sqe_wrong_key",
                Some("invalid API key"),
            ),
            (
                "different_length_key_does_not_match",
                short_keys,
                "sqe_short_but_longer",
                None,
            ),
        ];

        let mut failures = Vec::new();
        for (label, keys, password, fragment) in cases {
            let provider = ApiKeyProvider::with_keys(test_config(), keys);
            match provider.authenticate(&password_creds(password)).await {
                Err(AuthError::AuthFailed(msg)) => {
                    if let Some(f) = fragment {
                        if !msg.contains(f) {
                            failures.push(format!("{label}: message {msg:?} lacks {f:?}"));
                        }
                    }
                }
                other => failures.push(format!("{label}: expected AuthFailed, got: {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // -----------------------------------------------------------------------
    // No usable password, or no sqe_ prefix → NotMyCredentials
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn non_matching_credentials_return_not_my_credentials() {
        let cases: Vec<(&str, FlightCredentials)> = vec![
            (
                "no_prefix_returns_not_my_credentials",
                password_creds("regular_password"),
            ),
            (
                "no_password_returns_not_my_credentials",
                FlightCredentials {
                    username: Some("alice".to_string()),
                    ..Default::default()
                },
            ),
            (
                // JWT-looking password: no sqe_ prefix.
                "jwt_password_returns_not_my_credentials",
                password_creds("eyJhbGciOiJSUzI1NiJ9.payload.sig"),
            ),
        ];

        let mut failures = Vec::new();
        for (label, creds) in cases {
            let provider = ApiKeyProvider::with_keys(test_config(), test_keys());
            match provider.authenticate(&creds).await {
                Err(AuthError::NotMyCredentials) => {}
                other => failures.push(format!(
                    "{label}: expected NotMyCredentials, got: {other:?}"
                )),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // -----------------------------------------------------------------------
    // File loading (roundtrip)
    // -----------------------------------------------------------------------

    #[test]
    fn parse_keys_toml() {
        let toml_str = r#"
[[keys]]
key = "sqe_test_key_1"
description = "Test key"
user = "tester"
groups = ["readers", "testers"]

[[keys]]
key = "sqe_test_key_2"
description = "Another key"
user = "other"
"#;
        let keys_file: KeysFile = toml::from_str(toml_str).unwrap();
        assert_eq!(keys_file.keys.len(), 2);
        assert_eq!(keys_file.keys[0].user, "tester");
        assert_eq!(keys_file.keys[0].groups, vec!["readers", "testers"]);
        assert_eq!(keys_file.keys[1].user, "other");
        assert!(keys_file.keys[1].groups.is_empty());
    }
}
