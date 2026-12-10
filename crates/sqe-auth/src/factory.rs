//! Factory function for constructing an `AuthChain` from configuration.
//!
//! Supports both the new `[[auth.providers]]` array and backward-compatible
//! fallback to the legacy `keycloak_url` / `token_endpoint` fields.

use std::collections::HashMap;
use std::sync::Arc;

use tracing::info;

use sqe_core::config::{AuthConfig, AuthProviderConfig};

use crate::anonymous::{AnonymousProvider, AnonymousProviderConfig};
use crate::api_key::{ApiKeyProvider, ApiKeyProviderConfig};
use crate::authenticator::Authenticator;
use crate::aws_iam::{AwsIamProvider, AwsIamProviderConfig};
use crate::bearer_token::{BearerTokenProvider, BearerTokenProviderConfig, DEFAULT_LEEWAY_SECS};
use crate::catalog_exchange::CatalogExchanger;
use crate::chain::AuthChain;
use crate::oidc_client_credentials::{OidcClientCredentialsConfig, OidcClientCredentialsProvider};
use crate::oidc_provider::{OidcPasswordProvider, OidcPasswordProviderConfig};
use crate::provider::AuthProvider;
use crate::token_exchange::{TokenExchangeConfig, TokenExchangeProvider};

/// Build an `AuthChain` from the given `AuthConfig`.
///
/// When `auth.providers` is non-empty, each entry is mapped to a concrete
/// `AuthProvider` implementation and assembled into a chain.
///
/// When `auth.providers` is empty (backward compatibility), the legacy
/// `Authenticator` (which uses `keycloak_url` / `token_endpoint`) is wrapped
/// in a single-provider chain.
pub async fn build_auth_chain(config: &AuthConfig) -> sqe_core::Result<AuthChain> {
    config
        .validate_transport_providers()
        .map_err(sqe_core::SqeError::Config)?;
    config
        .validate_catalog_token_exchange()
        .map_err(sqe_core::SqeError::Config)?;
    if !config.providers.is_empty() {
        info!(
            count = config.providers.len(),
            "Building auth chain from explicit provider config"
        );
        let mut providers: Vec<Arc<dyn AuthProvider>> = Vec::new();

        for (i, provider_config) in config.providers.iter().enumerate() {
            let provider: Arc<dyn AuthProvider> = match provider_config {
                AuthProviderConfig::OidcPassword {
                    token_url,
                    client_id,
                    client_secret,
                    roles_claim,
                    subject_claim,
                    email_claim,
                    groups_claim,
                    fallthrough_on_reject,
                } => {
                    info!(
                        index = i,
                        token_url = %token_url,
                        "Adding OidcPasswordProvider to chain"
                    );
                    let oidc_config = OidcPasswordProviderConfig {
                        token_url: token_url.clone(),
                        client_id: client_id.clone(),
                        client_secret: client_secret.clone(),
                        roles_claim: roles_claim.clone(),
                        subject_claim: subject_claim.clone(),
                        email_claim: email_claim.clone(),
                        groups_claim: groups_claim.clone(),
                        accept_invalid_certs: config.should_skip_tls_verify(),
                        fallthrough_on_reject: *fallthrough_on_reject,
                    };
                    let provider = OidcPasswordProvider::new(oidc_config).map_err(|e| {
                        sqe_core::SqeError::Config(format!(
                            "Failed to create OidcPasswordProvider: {e}"
                        ))
                    })?;
                    Arc::new(provider)
                }
                AuthProviderConfig::ClientCredentials {
                    token_endpoint,
                    client_id,
                    client_secret,
                } => {
                    info!(
                        index = i,
                        token_endpoint = %token_endpoint,
                        "Adding OAuth2 ClientCredentials provider to chain"
                    );
                    // Wrap the existing OAuthClient inside an Authenticator-compatible provider.
                    // For now, create a legacy Authenticator configured for client_credentials.
                    let legacy_config = AuthConfig {
                        keycloak_url: String::new(),
                        realm: String::new(),
                        client_id: client_id.clone(),
                        client_secret: sqe_core::SecretString::new(client_secret.clone()),
                        token_endpoint: token_endpoint.clone(),
                        token_refresh_buffer_secs: config.token_refresh_buffer_secs,
                        ssl_verification: config.ssl_verification,
                        tls_skip_verify: config.tls_skip_verify,
                        roles_claim: config.roles_claim.clone(),
                        providers: Vec::new(),
                        role_mappings: HashMap::new(),
                        external: None,
                        admin_roles: Vec::new(),
                        refresh_roles: Vec::new(),
                        catalog_token_exchange: None,
                    };
                    let auth = Authenticator::new(&legacy_config).await?;
                    Arc::new(auth)
                }
                AuthProviderConfig::TokenExchange {
                    token_url,
                    client_id,
                    client_secret,
                    audience,
                    user_claim,
                    roles_claim,
                } => {
                    info!(
                        index = i,
                        token_url = %token_url,
                        "Adding TokenExchangeProvider to chain"
                    );
                    let te_config = TokenExchangeConfig {
                        token_url: token_url.clone(),
                        client_id: client_id.clone(),
                        client_secret: client_secret.clone(),
                        audience: audience.clone(),
                        user_claim: user_claim.clone(),
                        roles_claim: roles_claim.clone(),
                        accept_invalid_certs: config.should_skip_tls_verify(),
                    };
                    let provider = TokenExchangeProvider::new(te_config).map_err(|e| {
                        sqe_core::SqeError::Config(format!(
                            "Failed to create TokenExchangeProvider: {e}"
                        ))
                    })?;
                    Arc::new(provider)
                }
                AuthProviderConfig::BearerToken {
                    jwks_url,
                    issuer,
                    audience,
                    user_claim,
                    roles_claim,
                    subject_claim,
                    email_claim,
                    groups_claim,
                    allow_unbounded_audience,
                    allow_insecure_jwks,
                    allow_unbounded_issuer,
                } => {
                    info!(
                        index = i,
                        jwks_url = %jwks_url,
                        "Adding BearerTokenProvider to chain"
                    );
                    let bt_config = BearerTokenProviderConfig {
                        jwks_url: jwks_url.clone(),
                        issuer: issuer.clone(),
                        audience: audience.clone(),
                        user_claim: user_claim.clone(),
                        roles_claim: roles_claim.clone(),
                        subject_claim: subject_claim.clone(),
                        email_claim: email_claim.clone(),
                        groups_claim: groups_claim.clone(),
                        accept_invalid_certs: config.should_skip_tls_verify(),
                        allow_unbounded_audience: *allow_unbounded_audience,
                        allow_insecure_jwks: *allow_insecure_jwks,
                        allow_unbounded_issuer: *allow_unbounded_issuer,
                        leeway_secs: DEFAULT_LEEWAY_SECS,
                    };
                    let provider = BearerTokenProvider::new(bt_config).map_err(|e| {
                        sqe_core::SqeError::Config(format!(
                            "Failed to create BearerTokenProvider: {e}"
                        ))
                    })?;
                    Arc::new(provider)
                }
                AuthProviderConfig::AwsIam {
                    region,
                    validate_with_sts,
                } => {
                    if !*validate_with_sts {
                        return Err(sqe_core::SqeError::Config(
                            "auth.providers: aws_iam validate_with_sts = false is not supported; credentials are always validated with STS. Remove the setting".into(),
                        ));
                    }
                    info!(
                        index = i,
                        region = %region,
                        "Adding AwsIamProvider to chain"
                    );
                    let aws_config = AwsIamProviderConfig {
                        region: region.clone(),
                        role_mappings: config.role_mappings.clone(),
                    };
                    Arc::new(AwsIamProvider::new(aws_config))
                }
                AuthProviderConfig::ApiKey {
                    keys_file,
                    key_prefix,
                } => {
                    info!(
                        index = i,
                        keys_file = %keys_file,
                        "Adding ApiKeyProvider to chain"
                    );
                    let ak_config = ApiKeyProviderConfig {
                        keys_file: keys_file.into(),
                        key_prefix: key_prefix.clone(),
                        role_mappings: config.role_mappings.clone(),
                    };
                    let provider = ApiKeyProvider::new(ak_config).map_err(|e| {
                        sqe_core::SqeError::Config(format!("Failed to create ApiKeyProvider: {e}"))
                    })?;
                    Arc::new(provider)
                }
                AuthProviderConfig::Mtls { .. } => {
                    // Defense in depth if provider construction is rearranged.
                    return Err(sqe_core::SqeError::Config(
                        "auth.providers: mtls requires verified TLS peer identity extraction, which current listeners do not support".into(),
                    ));
                }
                AuthProviderConfig::Anonymous { user, roles } => {
                    tracing::error!("SECURITY: AnonymousProvider is active — all unauthenticated requests will be accepted. Remove for production.");
                    info!(
                        index = i,
                        user = %user,
                        "Adding AnonymousProvider to chain"
                    );
                    Arc::new(AnonymousProvider::new(AnonymousProviderConfig {
                        user: user.clone(),
                        roles: roles.clone(),
                    }))
                }
                AuthProviderConfig::BearerPassthrough { user, roles } => {
                    crate::bearer_passthrough::warn_active();
                    info!(
                        index = i,
                        user = %user,
                        "Adding BearerPassthroughProvider to chain"
                    );
                    Arc::new(crate::bearer_passthrough::BearerPassthroughProvider::new(
                        crate::bearer_passthrough::BearerPassthroughProviderConfig {
                            user: user.clone(),
                            roles: roles.clone(),
                        },
                    ))
                }
                AuthProviderConfig::ClientCredentialsPassthrough {
                    token_url,
                    roles_claim,
                    subject_claim,
                    scope,
                    fallthrough_on_reject,
                } => {
                    info!(
                        index = i,
                        token_url = %token_url,
                        "Adding OidcClientCredentialsProvider (per-connection passthrough) to chain"
                    );
                    let cc_config = OidcClientCredentialsConfig {
                        token_url: token_url.clone(),
                        roles_claim: roles_claim.clone(),
                        subject_claim: subject_claim.clone(),
                        scope: scope.clone(),
                        accept_invalid_certs: config.should_skip_tls_verify(),
                        fallthrough_on_reject: *fallthrough_on_reject,
                    };
                    let provider = OidcClientCredentialsProvider::new(cc_config).map_err(|e| {
                        sqe_core::SqeError::Config(format!(
                            "Failed to create OidcClientCredentialsProvider: {e}"
                        ))
                    })?;
                    Arc::new(provider)
                }
            };
            providers.push(provider);
        }

        let chain = AuthChain::new(providers);
        match &config.catalog_token_exchange {
            Some(exchange) => {
                info!(
                    token_url = %exchange.token_url,
                    audience = %exchange.audience,
                    "Catalog token exchange enabled"
                );
                let exchanger =
                    CatalogExchanger::new(exchange.clone(), config.should_skip_tls_verify())
                        .map_err(|e| {
                            sqe_core::SqeError::Config(format!(
                                "Failed to create catalog token exchanger: {e}"
                            ))
                        })?;
                let flags = config.providers.iter().map(forwards_person_token).collect();
                Ok(chain.with_catalog_exchange(Arc::new(exchanger), flags))
            }
            None => Ok(chain),
        }
    } else {
        // Backward compatibility: wrap the legacy Authenticator in a single-provider chain.
        info!("No explicit providers configured — falling back to legacy auth backend");
        let authenticator = Authenticator::new(config).await?;
        Ok(AuthChain::new(vec![Arc::new(authenticator)]))
    }
}

/// Whether a provider hands the person's own token on as the catalog
/// token. Those identities get the catalog token exchange; the others carry
/// a service-principal token, an already exchanged one, or none. No wildcard
/// arm: a new provider must decide.
fn forwards_person_token(provider: &AuthProviderConfig) -> bool {
    match provider {
        AuthProviderConfig::BearerToken { .. }
        | AuthProviderConfig::BearerPassthrough { .. }
        | AuthProviderConfig::OidcPassword { .. } => true,
        AuthProviderConfig::ClientCredentials { .. }
        | AuthProviderConfig::ClientCredentialsPassthrough { .. }
        | AuthProviderConfig::TokenExchange { .. }
        | AuthProviderConfig::AwsIam { .. }
        | AuthProviderConfig::ApiKey { .. }
        | AuthProviderConfig::Mtls { .. }
        | AuthProviderConfig::Anonymous { .. } => false,
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn configured_mtls_is_rejected_even_with_another_provider() {
        let mtls = AuthProviderConfig::Mtls {
            extract_ou: true,
            extract_san: false,
        };
        for providers in [
            vec![mtls.clone()],
            vec![
                AuthProviderConfig::Anonymous {
                    user: "fallback".into(),
                    roles: vec![],
                },
                mtls,
            ],
        ] {
            let config = AuthConfig {
                keycloak_url: String::new(),
                realm: String::new(),
                client_id: String::new(),
                client_secret: sqe_core::SecretString::default(),
                token_endpoint: String::new(),
                token_refresh_buffer_secs: 60,
                ssl_verification: true,
                tls_skip_verify: false,
                roles_claim: "realm_access.roles".into(),
                providers,
                role_mappings: HashMap::new(),
                external: None,
                admin_roles: Vec::new(),
                refresh_roles: Vec::new(),
                catalog_token_exchange: None,
            };
            let err = match build_auth_chain(&config).await {
                Ok(_) => panic!("unsupported mTLS must fail before building a fallback chain"),
                Err(err) => err.to_string(),
            };
            assert!(
                err.contains("mtls") && err.contains("verified TLS peer identity"),
                "{err}"
            );
        }
    }

    #[tokio::test]
    async fn aws_iam_without_sts_validation_is_rejected() {
        let config = AuthConfig {
            keycloak_url: String::new(),
            realm: String::new(),
            client_id: String::new(),
            client_secret: sqe_core::SecretString::default(),
            token_endpoint: String::new(),
            token_refresh_buffer_secs: 60,
            ssl_verification: true,
            tls_skip_verify: false,
            roles_claim: "realm_access.roles".into(),
            providers: vec![AuthProviderConfig::AwsIam {
                region: "us-east-1".into(),
                validate_with_sts: false,
            }],
            role_mappings: HashMap::new(),
            external: None,
            admin_roles: Vec::new(),
            refresh_roles: Vec::new(),
            catalog_token_exchange: None,
        };
        let err = match build_auth_chain(&config).await {
            Ok(_) => panic!("aws_iam with validate_with_sts = false must fail at startup"),
            Err(err) => err.to_string(),
        };
        assert!(err.contains("validate_with_sts"), "{err}");
    }

    #[tokio::test]
    async fn catalog_token_exchange_wiring() {
        let exchange: sqe_core::config::CatalogTokenExchangeConfig = toml::from_str(
            "token_url = \"http://127.0.0.1:1/token\"\nclient_id = \"sqe-engine\"\naudience = \"polaris\"",
        )
        .unwrap();
        let mut config: AuthConfig = toml::from_str("").unwrap();
        config.catalog_token_exchange = Some(exchange);

        // The block needs a providers chain; the legacy backend is refused.
        let err = match build_auth_chain(&config).await {
            Ok(_) => panic!("exchange block without providers must fail at startup"),
            Err(err) => err.to_string(),
        };
        assert!(err.contains("auth.catalog_token_exchange"), "{err}");

        // An anonymous identity carries no person token and is not exchanged
        // (the token URL above is unreachable, so an exchange would fail).
        config.providers = vec![AuthProviderConfig::Anonymous {
            user: "dev".to_string(),
            roles: vec![],
        }];
        let chain = build_auth_chain(&config).await.unwrap();
        let id = chain
            .authenticate(&crate::provider::FlightCredentials::default())
            .await
            .unwrap();
        assert_eq!(id.user_id, "dev");
    }

    #[test]
    fn person_token_providers_are_flagged() {
        let bearer: AuthProviderConfig = toml::from_str(
            "type = \"bearer_token\"\njwks_url = \"https://idp/jwks\"\nissuer = \"https://idp\"\naudience = \"sqe\"",
        )
        .unwrap();
        assert!(forwards_person_token(&bearer));
        assert!(!forwards_person_token(&AuthProviderConfig::Anonymous {
            user: "dev".to_string(),
            roles: vec![],
        }));
    }

    use super::*;
    use crate::provider::FlightCredentials;

    // -----------------------------------------------------------------------
    // Chains built from the providers array (anonymous, OIDC password, both)
    // and from the legacy keycloak fields
    // -----------------------------------------------------------------------

    #[tokio::test]
    async fn build_chain_table() {
        let config_with = |providers: Vec<AuthProviderConfig>| AuthConfig {
            keycloak_url: String::new(),
            realm: String::new(),
            client_id: String::new(),
            client_secret: sqe_core::SecretString::default(),
            token_endpoint: String::new(),
            token_refresh_buffer_secs: 60,
            ssl_verification: true,
            tls_skip_verify: false,
            roles_claim: "realm_access.roles".to_string(),
            providers,
            role_mappings: HashMap::new(),
            external: None,
            admin_roles: Vec::new(),
            refresh_roles: Vec::new(),
            catalog_token_exchange: None,
        };
        let oidc_password = || AuthProviderConfig::OidcPassword {
            token_url: "http://localhost:8080/token".to_string(),
            client_id: "sqe".to_string(),
            client_secret: "secret".to_string(),
            roles_claim: "realm_access.roles".to_string(),
            subject_claim: "sub".to_string(),
            email_claim: String::new(),
            groups_claim: String::new(),
            fallthrough_on_reject: false,
        };
        // (label, config, expected chain length, expected default-credentials
        // identity as (user, roles) when the chain is asked to authenticate)
        type Case<'a> = (&'a str, AuthConfig, usize, Option<(&'a str, Vec<&'a str>)>);
        let cases: Vec<Case> = vec![
            (
                // Anonymous provider via factory.
                "build_chain_with_anonymous_provider",
                config_with(vec![AuthProviderConfig::Anonymous {
                    user: "dev-user".to_string(),
                    roles: vec!["admin".to_string()],
                }]),
                1,
                Some(("dev-user", vec!["admin"])),
            ),
            (
                // OIDC password provider via factory (construction only, no network).
                "build_chain_with_oidc_provider",
                config_with(vec![oidc_password()]),
                1,
                None,
            ),
            (
                // Multi-provider chain. With empty credentials, OIDC returns
                // NotMyCredentials and anonymous catches everything.
                "build_chain_multi_provider",
                config_with(vec![
                    oidc_password(),
                    AuthProviderConfig::Anonymous {
                        user: "fallback".to_string(),
                        roles: vec!["public".to_string()],
                    },
                ]),
                2,
                Some(("fallback", vec!["public"])),
            ),
            (
                // Legacy fallback (no providers array).
                "build_chain_legacy_fallback",
                AuthConfig {
                    keycloak_url: "http://localhost:8080".to_string(),
                    realm: "test".to_string(),
                    client_id: "sqe-client".to_string(),
                    client_secret: sqe_core::SecretString::new("secret".to_string()),
                    ssl_verification: false,
                    ..config_with(Vec::new())
                },
                1,
                None,
            ),
        ];

        let mut failures = Vec::new();
        for (label, config, want_len, want_identity) in cases {
            let chain = build_auth_chain(&config).await.expect("should build chain");
            if chain.len() != want_len || chain.is_empty() {
                failures.push(format!("{label}: len {}, want {want_len}", chain.len()));
            }
            if let Some((user, roles)) = want_identity {
                match chain.authenticate(&FlightCredentials::default()).await {
                    Ok(identity) if identity.user_id == user && identity.roles == roles => {}
                    other => {
                        failures.push(format!("{label}: got {other:?}, want {user:?} {roles:?}"))
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // -----------------------------------------------------------------------
    // #276: ROPC + client_credentials_passthrough coexist on one Basic-auth
    // listener via fallthrough_on_reject. Exercises the oidc_password
    // fallthrough path end-to-end (the chain defers to passthrough).
    // -----------------------------------------------------------------------

    /// Mock token endpoint: 200 + a (fake, unsigned) JWT for a
    /// `grant_type=client_credentials` request, 401 for anything else
    /// (i.e. the ROPC `grant_type=password` attempt is rejected).
    async fn start_grant_aware_server() -> (tokio::task::JoinHandle<()>, String) {
        use base64::Engine as _;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let url = format!("http://127.0.0.1:{port}/token");
        // Fake JWT with the claims the passthrough provider reads.
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            br#"{"preferred_username":"svc-reader","sub":"svc-reader","realm_access":{"roles":["reader"]}}"#,
        );
        let jwt = format!("eyJhbGciOiJSUzI1NiJ9.{payload}.sig");
        let handle = tokio::spawn(async move {
            for _ in 0..10 {
                let (mut stream, _) = match listener.accept().await {
                    Ok(s) => s,
                    Err(_) => break,
                };
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut buf = vec![0u8; 8192];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]);
                let resp = if req.contains("grant_type=client_credentials") {
                    let body = format!(
                        r#"{{"access_token":"{jwt}","expires_in":3600,"token_type":"Bearer"}}"#
                    );
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else {
                    let body = r#"{"error":"unauthorized_client"}"#;
                    format!(
                        "HTTP/1.1 401 Unauthorized\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    )
                };
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.flush().await;
            }
        });
        (handle, url)
    }

    #[tokio::test]
    async fn ropc_and_passthrough_coexist_on_one_listener() {
        let (_h, url) = start_grant_aware_server().await;
        let config = AuthConfig {
            keycloak_url: String::new(),
            realm: String::new(),
            client_id: String::new(),
            client_secret: sqe_core::SecretString::default(),
            token_endpoint: String::new(),
            token_refresh_buffer_secs: 60,
            ssl_verification: true,
            tls_skip_verify: false,
            roles_claim: "realm_access.roles".to_string(),
            providers: vec![
                // ROPC first, with fallthrough so a non-user credential defers.
                AuthProviderConfig::OidcPassword {
                    token_url: url.clone(),
                    client_id: "sqe".to_string(),
                    client_secret: String::new(),
                    roles_claim: "realm_access.roles".to_string(),
                    subject_claim: "sub".to_string(),
                    email_claim: String::new(),
                    groups_claim: String::new(),
                    fallthrough_on_reject: true,
                },
                // Service-principal client_id/secret handled here on fallthrough.
                AuthProviderConfig::ClientCredentialsPassthrough {
                    token_url: url.clone(),
                    roles_claim: "realm_access.roles".to_string(),
                    subject_claim: "sub".to_string(),
                    scope: None,
                    fallthrough_on_reject: false,
                },
            ],
            role_mappings: HashMap::new(),
            external: None,
            admin_roles: Vec::new(),
            refresh_roles: Vec::new(),
            catalog_token_exchange: None,
        };

        let chain = build_auth_chain(&config).await.expect("should build chain");

        // A client_id:client_secret Basic credential: ROPC password-grant is
        // rejected (401) -> oidc_password defers -> passthrough runs the
        // client_credentials grant (200) and authenticates.
        let creds = FlightCredentials {
            username: Some("svc-reader".to_string()),
            password: Some(sqe_core::SecretString::new("svc-secret".to_string())),
            ..Default::default()
        };
        let identity = chain
            .authenticate(&creds)
            .await
            .expect("service principal must authenticate via passthrough fallthrough");
        assert_eq!(identity.user_id, "svc-reader");
        assert!(
            identity.roles.contains(&"reader".to_string()),
            "roles came from the client_credentials JWT, proving the passthrough path ran: {:?}",
            identity.roles
        );
    }
}
