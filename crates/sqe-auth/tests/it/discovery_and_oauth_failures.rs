//! OIDC discovery and the client_credentials client: an outage or a garbled
//! answer is an error, is not cached, and never carries the upstream body or
//! the client secret.

use sqe_auth::oauth::OAuthClient;
use sqe_auth::{AuthError, OidcDiscovery, OidcDiscoveryConfig};
use sqe_core::SqeError;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SENTINEL: &str = "SECRET-BODY-123";
const CLIENT_SECRET: &str = "CLIENT-SECRET-456";
/// Nothing listens on port 1.
const DEAD: &str = "http://127.0.0.1:1";

fn faults() -> Vec<(&'static str, ResponseTemplate)> {
    vec![
        ("401", ResponseTemplate::new(401).set_body_string(SENTINEL)),
        ("403", ResponseTemplate::new(403).set_body_string(SENTINEL)),
        ("404", ResponseTemplate::new(404).set_body_string(SENTINEL)),
        ("500", ResponseTemplate::new(500).set_body_string(SENTINEL)),
        (
            "malformed",
            ResponseTemplate::new(200).set_body_string(format!("<<{SENTINEL}>>")),
        ),
        (
            "wrong shape",
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"error": SENTINEL})),
        ),
        (
            "missing endpoints",
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"issuer": "https://x"})),
        ),
    ]
}

fn discovery(issuer: &str) -> OidcDiscovery {
    OidcDiscovery::new(OidcDiscoveryConfig {
        issuer: issuer.to_string(),
        authorization_endpoint_override: None,
        token_endpoint_override: None,
        accept_invalid_certs: false,
    })
    .unwrap()
}

#[tokio::test]
async fn a_failing_discovery_document_is_an_error() {
    let mut failures = Vec::new();
    for (label, template) in faults() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/.well-known/openid-configuration"))
            .respond_with(template)
            .mount(&server)
            .await;
        match discovery(&server.uri()).token_endpoint().await {
            Ok(url) => failures.push(format!("{label}: resolved {url}")),
            Err(AuthError::Internal(e)) if e.to_string().contains(SENTINEL) => {
                failures.push(format!("{label}: body leaked: {e}"));
            }
            Err(AuthError::Internal(_)) => {}
            Err(e) => failures.push(format!("{label}: unexpected {e}")),
        }
    }
    assert!(discovery(DEAD).authorization_endpoint().await.is_err());
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn a_failed_discovery_is_retried_not_cached() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/.well-known/openid-configuration"))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/.well-known/openid-configuration"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "issuer": server.uri(),
            "authorization_endpoint": "https://idp/authorize",
            "token_endpoint": "https://idp/token",
            "jwks_uri": "https://idp/certs"
        })))
        .with_priority(2)
        .mount(&server)
        .await;
    let d = discovery(&server.uri());
    assert!(d.token_endpoint().await.is_err());
    assert_eq!(d.token_endpoint().await.unwrap(), "https://idp/token");
}

#[tokio::test]
async fn the_client_credentials_client_never_returns_a_token_from_a_failure() {
    let mut failures = Vec::new();
    let mut cases = faults();
    cases.push(("empty body", ResponseTemplate::new(200)));
    cases.push((
        "token without expires_in",
        ResponseTemplate::new(200).set_body_json(serde_json::json!({"access_token": "t"})),
    ));
    for (label, template) in cases {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(template)
            .mount(&server)
            .await;
        let client = OAuthClient::new(
            &format!("{}/token", server.uri()),
            "sqe",
            CLIENT_SECRET,
            false,
        )
        .unwrap();
        match client.get_token().await {
            Ok(_) => failures.push(format!("{label}: returned a token")),
            Err(SqeError::Auth(text)) => {
                if text.contains(SENTINEL) || text.contains(CLIENT_SECRET) {
                    failures.push(format!("{label}: leaked: {text}"));
                }
            }
            Err(e) => failures.push(format!("{label}: unexpected variant: {e}")),
        }
    }
    let client = OAuthClient::new(&format!("{DEAD}/token"), "sqe", CLIENT_SECRET, false).unwrap();
    match client.get_token().await {
        Err(SqeError::Auth(text)) => assert!(!text.contains(CLIENT_SECRET), "{text}"),
        other => panic!(
            "connection refused must be an Auth error, got {:?}",
            other.map(|_| ())
        ),
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
