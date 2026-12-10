use std::sync::Arc;

use async_trait::async_trait;
use tracing::{debug, warn};

use crate::catalog_exchange::CatalogExchanger;
use crate::provider::{AuthError, AuthProvider, FlightCredentials, Identity};

/// A chain of `AuthProvider` implementations tried in order.
///
/// Authentication logic:
/// - Try each provider in sequence.
/// - First `Ok(Identity)` wins — return immediately.
/// - `NotMyCredentials` — skip to the next provider.
/// - `AuthFailed` or `Internal` — stop immediately and propagate the error.
/// - If all providers return `NotMyCredentials`, return `AuthFailed`.
///
/// Token refresh logic:
/// - Delegate to each provider in order.
/// - First provider that returns `Ok(Some(token))` wins.
/// - If all return `Ok(None)`, the chain returns `Ok(None)`.
pub struct AuthChain {
    providers: Vec<Arc<dyn AuthProvider>>,
    /// Catalog token exchange (`[auth.catalog_token_exchange]`) and, per
    /// provider, whether that provider forwards the person's own token as
    /// the catalog token. Only identities from a flagged provider are
    /// exchanged.
    exchange: Option<(Arc<CatalogExchanger>, Vec<bool>)>,
}

impl AuthChain {
    /// Create a new chain from an ordered list of providers.
    pub fn new(providers: Vec<Arc<dyn AuthProvider>>) -> Self {
        Self {
            providers,
            exchange: None,
        }
    }

    /// Exchange the catalog token of identities from the providers flagged
    /// in `forwards_person_token` (one entry per provider, in chain order).
    pub fn with_catalog_exchange(
        mut self,
        exchanger: Arc<CatalogExchanger>,
        forwards_person_token: Vec<bool>,
    ) -> Self {
        debug_assert_eq!(forwards_person_token.len(), self.providers.len());
        self.exchange = Some((exchanger, forwards_person_token));
        self
    }

    /// Apply the catalog token exchange to an identity provider `index`
    /// accepted. Identities from unflagged providers pass unchanged.
    async fn post_auth(&self, index: usize, identity: Identity) -> Result<Identity, AuthError> {
        match &self.exchange {
            Some((exchanger, flags)) if flags.get(index).copied().unwrap_or(false) => {
                exchanger.exchange_identity(identity).await
            }
            _ => Ok(identity),
        }
    }

    /// Returns the number of providers in the chain.
    pub fn len(&self) -> usize {
        self.providers.len()
    }

    /// Returns `true` if the chain has no providers.
    pub fn is_empty(&self) -> bool {
        self.providers.is_empty()
    }
}

#[async_trait]
impl AuthProvider for AuthChain {
    async fn authenticate_oauth(
        &self,
        credentials: &FlightCredentials,
    ) -> Result<Identity, AuthError> {
        for (i, provider) in self.providers.iter().enumerate() {
            match provider.authenticate_oauth(credentials).await {
                Err(AuthError::NotMyCredentials) => continue,
                Ok(identity) => return self.post_auth(i, identity).await,
                Err(e) => return Err(e),
            }
        }
        Err(AuthError::AuthFailed(
            "no provider can validate OAuth bearer claims".into(),
        ))
    }

    async fn authenticate(&self, credentials: &FlightCredentials) -> Result<Identity, AuthError> {
        if self.providers.is_empty() {
            return Err(AuthError::AuthFailed(
                "no auth providers configured".to_string(),
            ));
        }

        for (i, provider) in self.providers.iter().enumerate() {
            match provider.authenticate(credentials).await {
                Ok(identity) => {
                    debug!(
                        provider_index = i,
                        user_id = %identity.user_id,
                        "Authentication succeeded"
                    );
                    return self.post_auth(i, identity).await;
                }
                Err(AuthError::NotMyCredentials) => {
                    debug!(provider_index = i, "Provider skipped (NotMyCredentials)");
                    continue;
                }
                Err(e @ AuthError::AuthFailed(_)) => {
                    warn!(provider_index = i, error = %e, "Provider rejected credentials");
                    return Err(e);
                }
                Err(e @ AuthError::Internal(_)) => {
                    warn!(provider_index = i, error = %e, "Provider internal error");
                    return Err(e);
                }
                // Only the rate-limiting wrapper produces this, and it wraps
                // the whole chain; a provider inside the chain never returns
                // it. Stop here regardless, never try another provider.
                Err(e @ AuthError::RateLimited) => return Err(e),
            }
        }

        Err(AuthError::AuthFailed(
            "no provider accepted the credentials".to_string(),
        ))
    }

    async fn refresh_catalog_token(
        &self,
        identity: &Identity,
    ) -> Result<Option<sqe_core::SecretString>, AuthError> {
        for (i, provider) in self.providers.iter().enumerate() {
            // A flagged provider would refresh the person's own token, which
            // must not reach the catalog unexchanged. Mid-session refresh of
            // an exchanged token is not supported; the session ends with it.
            if matches!(&self.exchange, Some((_, flags)) if flags.get(i).copied().unwrap_or(false))
            {
                continue;
            }
            match provider.refresh_catalog_token(identity).await {
                Ok(Some(token)) => return Ok(Some(token)),
                Ok(None) => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn oauth_never_falls_back_to_generic_authentication() {
        let chain = AuthChain::new(vec![Arc::new(FixedProvider {
            user_id: "alice".into(),
        })]);
        let credentials = FlightCredentials {
            bearer_token: Some("forged.payload.signature".into()),
            ..Default::default()
        };
        assert!(chain.authenticate(&credentials).await.is_ok());
        assert!(matches!(
            chain.authenticate_oauth(&credentials).await,
            Err(AuthError::AuthFailed(_))
        ));
    }

    /// A test provider that always returns `NotMyCredentials`.
    struct SkipProvider;

    #[async_trait]
    impl AuthProvider for SkipProvider {
        async fn authenticate(
            &self,
            _credentials: &FlightCredentials,
        ) -> Result<Identity, AuthError> {
            Err(AuthError::NotMyCredentials)
        }
    }

    /// A test provider that always returns a fixed identity.
    struct FixedProvider {
        user_id: String,
    }

    #[async_trait]
    impl AuthProvider for FixedProvider {
        async fn authenticate(
            &self,
            _credentials: &FlightCredentials,
        ) -> Result<Identity, AuthError> {
            Ok(Identity {
                user_id: self.user_id.clone(),
                display_name: self.user_id.clone(),
                roles: vec!["test-role".to_string()],
                subject: None,
                email: None,
                groups: vec![],
                catalog_token: Some(sqe_core::SecretString::new("test-token".to_string())),
                refresh_token: None,
                expires_at: None,
                scopes: vec![],
                token_binding: None,
            })
        }
    }

    /// A test provider that always returns `AuthFailed`.
    struct RejectProvider {
        message: String,
    }

    #[async_trait]
    impl AuthProvider for RejectProvider {
        async fn authenticate(
            &self,
            _credentials: &FlightCredentials,
        ) -> Result<Identity, AuthError> {
            Err(AuthError::AuthFailed(self.message.clone()))
        }
    }

    /// A test provider that returns a refresh token.
    struct RefreshProvider {
        token: String,
    }

    #[async_trait]
    impl AuthProvider for RefreshProvider {
        async fn authenticate(
            &self,
            _credentials: &FlightCredentials,
        ) -> Result<Identity, AuthError> {
            Err(AuthError::NotMyCredentials)
        }

        async fn refresh_catalog_token(
            &self,
            _identity: &Identity,
        ) -> Result<Option<sqe_core::SecretString>, AuthError> {
            Ok(Some(sqe_core::SecretString::new(self.token.clone())))
        }
    }

    // -----------------------------------------------------------------------
    // Empty chain: returns AuthFailed
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn chain_empty_returns_auth_failed() {
        let chain = AuthChain::new(vec![]);
        assert!(chain.is_empty());

        let creds = FlightCredentials::default();
        let result = chain.authenticate(&creds).await;
        match result {
            Err(AuthError::AuthFailed(msg)) => {
                assert!(msg.contains("no auth providers"), "got: {msg}");
            }
            other => panic!("expected AuthFailed, got: {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // AuthFailed stops the chain — second provider is never tried
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn chain_auth_failed_stops_chain() {
        let chain = AuthChain::new(vec![
            Arc::new(RejectProvider {
                message: "account locked".to_string(),
            }),
            Arc::new(FixedProvider {
                user_id: "should-not-reach".to_string(),
            }),
        ]);

        let creds = FlightCredentials::default();
        let result = chain.authenticate(&creds).await;
        match result {
            Err(AuthError::AuthFailed(msg)) => assert_eq!(msg, "account locked"),
            other => panic!("expected AuthFailed, got: {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // All providers skip -> "no provider accepted"
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn chain_all_skip_returns_auth_failed() {
        let chain = AuthChain::new(vec![Arc::new(SkipProvider), Arc::new(SkipProvider)]);

        let creds = FlightCredentials::default();
        let result = chain.authenticate(&creds).await;
        match result {
            Err(AuthError::AuthFailed(msg)) => {
                assert!(msg.contains("no provider accepted"), "got: {msg}");
            }
            other => panic!("expected AuthFailed, got: {other:?}"),
        }
    }

    // -----------------------------------------------------------------------
    // refresh_catalog_token: first provider with Some wins
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn chain_refresh_first_some_wins() {
        let chain = AuthChain::new(vec![
            Arc::new(SkipProvider), // returns Ok(None) via default impl
            Arc::new(RefreshProvider {
                token: "refreshed-token".to_string(),
            }),
        ]);

        let identity = Identity {
            user_id: "test".to_string(),
            display_name: "Test".to_string(),
            roles: vec![],
            subject: None,
            email: None,
            groups: vec![],
            catalog_token: None,
            refresh_token: None,
            expires_at: None,
            scopes: vec![],
            token_binding: None,
        };

        let result = chain.refresh_catalog_token(&identity).await;
        let got = result.unwrap().expect("provider returned a token");
        assert_eq!(got.expose(), "refreshed-token");
    }

    // -----------------------------------------------------------------------
    // refresh_catalog_token: all None -> None
    // -----------------------------------------------------------------------
    #[tokio::test]
    async fn chain_refresh_all_none() {
        let chain = AuthChain::new(vec![Arc::new(SkipProvider), Arc::new(SkipProvider)]);

        let identity = Identity {
            user_id: "test".to_string(),
            display_name: "Test".to_string(),
            roles: vec![],
            subject: None,
            email: None,
            groups: vec![],
            catalog_token: None,
            refresh_token: None,
            expires_at: None,
            scopes: vec![],
            token_binding: None,
        };

        let result = chain.refresh_catalog_token(&identity).await;
        assert!(result.unwrap().is_none());
    }

    // -----------------------------------------------------------------------
    // Utility methods
    // -----------------------------------------------------------------------
    #[test]
    fn chain_len_and_is_empty() {
        let empty = AuthChain::new(vec![]);
        assert_eq!(empty.len(), 0);
        assert!(empty.is_empty());

        let one = AuthChain::new(vec![Arc::new(SkipProvider)]);
        assert_eq!(one.len(), 1);
        assert!(!one.is_empty());
    }

    // -----------------------------------------------------------------------
    // Bug regression: bearer-only credentials must skip a username/password
    // provider sitting first in the chain.
    //
    // The user's hypothesis was that NotMyCredentials is being converted to
    // AuthFailed somewhere in the chain. This test proves the chain control
    // flow itself is correct: a provider that demands username + password
    // must return NotMyCredentials for bearer-only credentials, and the
    // chain must continue to the next provider.
    // -----------------------------------------------------------------------

    /// A provider that requires `username` + `password`, returning
    /// `NotMyCredentials` when either is missing. Mirrors the real
    /// `OidcPasswordProvider` and the legacy `Authenticator::authenticate`
    /// shape so this regression test covers the exact production case
    /// without making any network calls.
    struct UsernamePasswordOnlyProvider;

    #[async_trait]
    impl AuthProvider for UsernamePasswordOnlyProvider {
        async fn authenticate(
            &self,
            credentials: &FlightCredentials,
        ) -> Result<Identity, AuthError> {
            match (&credentials.username, &credentials.password) {
                (Some(u), Some(p)) if !u.is_empty() && !p.is_empty() => Ok(Identity {
                    user_id: u.clone(),
                    display_name: u.clone(),
                    roles: vec!["user".to_string()],
                    subject: None,
                    email: None,
                    groups: vec![],
                    catalog_token: Some(p.clone()),
                    refresh_token: None,
                    expires_at: None,
                    scopes: vec![],
                    token_binding: None,
                }),
                _ => Err(AuthError::NotMyCredentials),
            }
        }
    }

    /// A provider that accepts any non-empty `bearer_token`. Mirrors the
    /// detect-and-validate shape of `BearerTokenProvider` without doing
    /// JWKS network calls.
    struct BearerOnlyProvider;

    #[async_trait]
    impl AuthProvider for BearerOnlyProvider {
        async fn authenticate(
            &self,
            credentials: &FlightCredentials,
        ) -> Result<Identity, AuthError> {
            match &credentials.bearer_token {
                Some(t) if !t.is_empty() => Ok(Identity {
                    user_id: "bearer-user".to_string(),
                    display_name: "bearer-user".to_string(),
                    roles: vec!["api".to_string()],
                    subject: None,
                    email: None,
                    groups: vec![],
                    catalog_token: Some(t.clone()),
                    refresh_token: None,
                    expires_at: None,
                    scopes: vec![],
                    token_binding: None,
                }),
                _ => Err(AuthError::NotMyCredentials),
            }
        }
    }

    /// Provider ordering over bearer-only and username/password credentials:
    /// a provider that does not recognise the credentials is skipped and the
    /// next one handles them.
    #[tokio::test]
    async fn chain_bearer_and_password_ordering() {
        let bearer_creds = || FlightCredentials {
            bearer_token: Some(sqe_core::SecretString::new(
                "eyJtest.payload.sig".to_string(),
            )),
            ..Default::default()
        };
        // (label, providers, creds, expected user, expected catalog token)
        type Case<'a> = (
            &'a str,
            Vec<Arc<dyn AuthProvider>>,
            FlightCredentials,
            &'a str,
            Option<&'a str>,
        );
        let cases: Vec<Case> = vec![
            (
                // Two-provider chain: first returns NotMyCredentials, second returns Ok.
                "chain_first_skips_second_succeeds",
                vec![
                    Arc::new(SkipProvider),
                    Arc::new(FixedProvider {
                        user_id: "alice".to_string(),
                    }),
                ],
                FlightCredentials::default(),
                "alice",
                None,
            ),
            (
                // The user's reported scenario: Flight SQL hands the chain a JWT
                // in `bearer_token` only (no username, no password). The chain
                // must skip the OIDC password provider that sits first and let
                // the bearer provider succeed.
                "chain_bearer_only_credentials_skip_oidc_password_first",
                vec![
                    Arc::new(UsernamePasswordOnlyProvider),
                    Arc::new(BearerOnlyProvider),
                ],
                bearer_creds(),
                "bearer-user",
                Some("eyJtest.payload.sig"),
            ),
            (
                // Documented workaround: putting `bearer_token` before
                // `oidc_password` in the provider chain. The bearer provider
                // sees the JWT first and succeeds without ever consulting the
                // username/password provider. Lock the contract so users on
                // older builds know the workaround stays viable.
                "chain_bearer_first_workaround_succeeds",
                vec![
                    Arc::new(BearerOnlyProvider),
                    Arc::new(UsernamePasswordOnlyProvider),
                ],
                bearer_creds(),
                "bearer-user",
                None,
            ),
            (
                // Username/password credentials still work after the
                // bearer-first workaround: bearer skips, oidc_password handles.
                "chain_bearer_first_falls_through_for_username_password",
                vec![
                    Arc::new(BearerOnlyProvider),
                    Arc::new(UsernamePasswordOnlyProvider),
                ],
                FlightCredentials {
                    username: Some("alice".to_string()),
                    password: Some(sqe_core::SecretString::new("secret".to_string())),
                    ..Default::default()
                },
                "alice",
                None,
            ),
        ];

        let mut failures = Vec::new();
        for (label, providers, creds, want_user, want_token) in cases {
            let chain = AuthChain::new(providers);
            match chain.authenticate(&creds).await {
                Ok(identity) => {
                    if identity.user_id != want_user {
                        failures.push(format!(
                            "{label}: user {:?}, want {want_user:?}",
                            identity.user_id
                        ));
                    }
                    if let Some(token) = want_token {
                        if identity.catalog_token.as_ref().map(|t| t.expose()) != Some(token) {
                            failures.push(format!("{label}: catalog token not {token:?}"));
                        }
                    }
                }
                Err(e) => failures.push(format!("{label}: chain failed: {e:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    async fn exchanger_answering(
        token: &str,
        expected_calls: u64,
    ) -> (wiremock::MockServer, Arc<CatalogExchanger>) {
        use wiremock::{matchers::method, Mock, MockServer, ResponseTemplate};
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": token,
                "expires_in": 300,
            })))
            .expect(expected_calls)
            .mount(&server)
            .await;
        let cfg: sqe_core::config::CatalogTokenExchangeConfig = toml::from_str(&format!(
            "token_url = \"{}/token\"\nclient_id = \"sqe-engine\"\naudience = \"polaris\"",
            server.uri()
        ))
        .unwrap();
        (server, Arc::new(CatalogExchanger::new(cfg, false).unwrap()))
    }

    /// Accepts OAuth claims only, with the same fixed identity.
    struct OAuthOnlyProvider;

    #[async_trait]
    impl AuthProvider for OAuthOnlyProvider {
        async fn authenticate(
            &self,
            _credentials: &FlightCredentials,
        ) -> Result<Identity, AuthError> {
            Err(AuthError::NotMyCredentials)
        }

        async fn authenticate_oauth(
            &self,
            credentials: &FlightCredentials,
        ) -> Result<Identity, AuthError> {
            FixedProvider {
                user_id: "alice".into(),
            }
            .authenticate(credentials)
            .await
        }
    }

    #[tokio::test]
    async fn flagged_provider_identity_is_exchanged_once() {
        let (_server, exchanger) = exchanger_answering("polaris-token", 1).await;
        let chain = AuthChain::new(vec![
            Arc::new(SkipProvider),
            Arc::new(FixedProvider {
                user_id: "alice".into(),
            }),
        ])
        .with_catalog_exchange(exchanger, vec![false, true]);
        let creds = FlightCredentials::default();
        for _ in 0..2 {
            let id = chain.authenticate(&creds).await.unwrap();
            assert_eq!(id.user_id, "alice");
            assert_eq!(id.catalog_token.unwrap().expose(), "polaris-token");
        }
    }

    #[tokio::test]
    async fn oauth_identity_is_exchanged() {
        let (_server, exchanger) = exchanger_answering("polaris-token", 1).await;
        let chain = AuthChain::new(vec![Arc::new(OAuthOnlyProvider)])
            .with_catalog_exchange(exchanger, vec![true]);
        let id = chain
            .authenticate_oauth(&FlightCredentials::default())
            .await
            .unwrap();
        assert_eq!(id.catalog_token.unwrap().expose(), "polaris-token");
    }

    #[tokio::test]
    async fn flagged_provider_never_refreshes_the_raw_token() {
        let (_server, exchanger) = exchanger_answering("polaris-token", 0).await;
        let chain = AuthChain::new(vec![Arc::new(RefreshProvider {
            token: "raw-person-token".into(),
        })])
        .with_catalog_exchange(exchanger, vec![true]);
        let identity = FixedProvider {
            user_id: "alice".into(),
        }
        .authenticate(&FlightCredentials::default())
        .await
        .unwrap();
        assert!(chain
            .refresh_catalog_token(&identity)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn unflagged_provider_identity_is_untouched() {
        let (_server, exchanger) = exchanger_answering("polaris-token", 0).await;
        let chain = AuthChain::new(vec![Arc::new(FixedProvider {
            user_id: "svc".into(),
        })])
        .with_catalog_exchange(exchanger, vec![false]);
        let id = chain
            .authenticate(&FlightCredentials::default())
            .await
            .unwrap();
        assert_eq!(id.catalog_token.unwrap().expose(), "test-token");
    }
}
