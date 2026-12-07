//! `AnonymousProvider` — fixed-identity provider for development and testing.
//!
//! Returns a preconfigured identity for any credentials (or no credentials at all).
//! Should be placed last in the `AuthChain` when used in production-adjacent setups.

use async_trait::async_trait;
use tracing::debug;

use crate::provider::{AuthError, AuthProvider, FlightCredentials, Identity};

/// Configuration for the anonymous auth provider.
#[derive(Debug, Clone)]
pub struct AnonymousProviderConfig {
    /// The fixed user name to assign.
    pub user: String,
    /// The fixed set of roles to assign.
    pub roles: Vec<String>,
}

impl Default for AnonymousProviderConfig {
    fn default() -> Self {
        Self {
            user: "anonymous".to_string(),
            roles: Vec::new(),
        }
    }
}

/// Anonymous authentication provider.
///
/// Accepts any credentials (or none) and returns a fixed identity with the
/// configured user name and roles. Useful for development, testing, and
/// trusted-network deployments where authentication is not needed.
pub struct AnonymousProvider {
    config: AnonymousProviderConfig,
}

impl AnonymousProvider {
    /// Create a new anonymous provider with the given configuration.
    pub fn new(config: AnonymousProviderConfig) -> Self {
        Self { config }
    }
}

#[async_trait]
impl AuthProvider for AnonymousProvider {
    async fn authenticate(&self, _credentials: &FlightCredentials) -> Result<Identity, AuthError> {
        debug!(
            user = %self.config.user,
            roles = ?self.config.roles,
            "Anonymous authentication — returning fixed identity"
        );

        Ok(Identity {
            user_id: self.config.user.clone(),
            display_name: self.config.user.clone(),
            roles: self.config.roles.clone(),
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

    // refresh_catalog_token: uses the default (Ok(None)) — anonymous has no tokens.
}

#[cfg(test)]
mod tests {
    use super::*;

    // -----------------------------------------------------------------------
    // Any credentials → fixed identity (the credentials are never read)
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn anonymous_returns_fixed_identity_table() {
        let anyone = FlightCredentials {
            username: Some("alice".to_string()),
            password: Some(sqe_core::SecretString::new("secret".to_string())),
            ..Default::default()
        };
        let everything = FlightCredentials {
            username: Some("whoever".to_string()),
            password: Some(sqe_core::SecretString::new("anything".to_string())),
            bearer_token: Some(sqe_core::SecretString::new("eyJ...".to_string())),
            client_cert_cn: Some("client.example.com".to_string()),
            peer_ip: None,
        };
        let cases: Vec<(
            &str,
            AnonymousProviderConfig,
            FlightCredentials,
            &str,
            Vec<&str>,
        )> = vec![
            (
                "returns_configured_user_and_roles",
                AnonymousProviderConfig {
                    user: "dev-user".to_string(),
                    roles: vec!["admin".to_string(), "reader".to_string()],
                },
                anyone,
                "dev-user",
                vec!["admin", "reader"],
            ),
            (
                "returns_identity_with_no_credentials",
                AnonymousProviderConfig {
                    user: "anonymous".to_string(),
                    roles: vec!["public".to_string()],
                },
                FlightCredentials::default(),
                "anonymous",
                vec!["public"],
            ),
            (
                "returns_empty_roles_when_none_configured",
                AnonymousProviderConfig {
                    user: "test".to_string(),
                    roles: Vec::new(),
                },
                FlightCredentials::default(),
                "test",
                vec![],
            ),
            (
                "default_config_returns_anonymous_user",
                AnonymousProviderConfig::default(),
                FlightCredentials::default(),
                "anonymous",
                vec![],
            ),
            (
                "ignores_bearer_token_and_client_cert",
                AnonymousProviderConfig {
                    user: "anon".to_string(),
                    roles: vec!["guest".to_string()],
                },
                everything,
                "anon",
                vec!["guest"],
            ),
        ];

        let mut failures = Vec::new();
        for (label, config, creds, want_user, want_roles) in cases {
            let provider = AnonymousProvider::new(config);
            let identity = provider.authenticate(&creds).await.expect("should succeed");
            if identity.user_id != want_user
                || identity.display_name != want_user
                || identity.roles != want_roles
                || identity.catalog_token.is_some()
                || identity.refresh_token.is_some()
            {
                failures.push(format!(
                    "{label}: got user {:?}/{:?} roles {:?}, want {want_user:?} {want_roles:?}",
                    identity.user_id, identity.display_name, identity.roles
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // -----------------------------------------------------------------------
    // refresh_catalog_token always returns None
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn refresh_returns_none() {
        let provider = AnonymousProvider::new(AnonymousProviderConfig::default());
        let identity = Identity {
            user_id: "anonymous".to_string(),
            display_name: "anonymous".to_string(),
            roles: Vec::new(),
            subject: None,
            email: None,
            groups: vec![],
            catalog_token: None,
            refresh_token: None,
            expires_at: None,
            scopes: vec![],
            token_binding: None,
        };

        let result = provider.refresh_catalog_token(&identity).await;
        assert!(result.unwrap().is_none());
    }
}
