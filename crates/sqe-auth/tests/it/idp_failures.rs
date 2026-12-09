//! A misbehaving identity provider must never produce an identity, must never
//! be mistaken for "someone else's credentials" (which would let a weaker
//! provider further down the chain accept them), and its response body must
//! never reach the error text (#202).

use sqe_auth::{
    AuthError, AuthProvider, FlightCredentials, OidcClientCredentialsConfig,
    OidcClientCredentialsProvider, OidcM2mConfig, OidcM2mProvider, OidcPasswordProvider,
    OidcPasswordProviderConfig, TokenExchangeConfig, TokenExchangeProvider,
};
use sqe_core::SecretString;
use std::time::Duration;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SENTINEL: &str = "SECRET-BODY-123";
const PASSWORD: &str = "hunter2-PASSWORD";
const CLIENT_SECRET: &str = "CLIENT-SECRET-456";
const DEAD: &str = "http://127.0.0.1:1/token";

/// What the token endpoint does.
#[derive(Clone, Copy, Debug)]
enum Fault {
    Refused,
    Status(u16),
    MalformedJson,
    WrongShape,
    EmptyBody,
}

const FAULTS: [Fault; 8] = [
    Fault::Refused,
    Fault::Status(400),
    Fault::Status(401),
    Fault::Status(403),
    Fault::Status(404),
    Fault::Status(500),
    Fault::MalformedJson,
    Fault::WrongShape,
];

impl Fault {
    /// `Err(url)` when nothing should be mounted.
    async fn serve(self) -> (Option<MockServer>, String) {
        let template = match self {
            Fault::Refused => return (None, DEAD.to_string()),
            Fault::Status(s) => ResponseTemplate::new(s).set_body_string(SENTINEL),
            Fault::MalformedJson => {
                ResponseTemplate::new(200).set_body_string(format!("<<{SENTINEL}>>"))
            }
            Fault::WrongShape => {
                ResponseTemplate::new(200).set_body_json(serde_json::json!({"error": SENTINEL}))
            }
            Fault::EmptyBody => ResponseTemplate::new(200),
        };
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(template)
            .mount(&server)
            .await;
        let url = format!("{}/token", server.uri());
        (Some(server), url)
    }

    /// A rejection by the IdP (as opposed to an outage or a garbled answer).
    fn is_rejection(self) -> bool {
        matches!(self, Fault::Status(s) if s < 500)
    }
}

fn password_creds() -> FlightCredentials {
    FlightCredentials {
        username: Some("alice".into()),
        password: Some(SecretString::new(PASSWORD.to_string())),
        ..Default::default()
    }
}

fn bearer_creds() -> FlightCredentials {
    FlightCredentials {
        bearer_token: Some(SecretString::new("subject-token-xyz".to_string())),
        ..Default::default()
    }
}

fn password_provider(url: &str, fallthrough: bool) -> OidcPasswordProvider {
    OidcPasswordProvider::new(OidcPasswordProviderConfig {
        token_url: url.to_string(),
        client_id: "sqe".into(),
        client_secret: CLIENT_SECRET.into(),
        fallthrough_on_reject: fallthrough,
        ..OidcPasswordProviderConfig::default()
    })
    .unwrap()
}

fn exchange_provider(url: &str) -> TokenExchangeProvider {
    TokenExchangeProvider::new(TokenExchangeConfig {
        token_url: url.to_string(),
        client_id: "sqe".into(),
        client_secret: Some(CLIENT_SECRET.into()),
        ..TokenExchangeConfig::default()
    })
    .unwrap()
}

fn m2m_provider(url: &str) -> OidcM2mProvider {
    OidcM2mProvider::new(OidcM2mConfig {
        token_endpoint: url.to_string(),
        client_id: "svc".into(),
        client_secret: CLIENT_SECRET.into(),
        scope: None,
        user_id: "svc-user".into(),
        roles: vec![],
        refresh_skew: Duration::from_secs(60),
        accept_invalid_certs: false,
        request_timeout: Duration::from_secs(5),
    })
    .unwrap()
}

/// Check one outcome: never an identity, never a leak, and the right class of
/// error: a rejection is `AuthFailed` (stop the chain), an outage or a garbled
/// answer is `Internal` (stop the chain), never `NotMyCredentials`.
fn judge<T>(who: &str, fault: Fault, result: Result<T, AuthError>, failures: &mut Vec<String>) {
    match result {
        Ok(_) => failures.push(format!("{who} {fault:?}: produced an identity")),
        Err(AuthError::NotMyCredentials) => failures.push(format!(
            "{who} {fault:?}: NotMyCredentials lets the chain fall through"
        )),
        Err(e) => {
            let text = e.to_string();
            for secret in [SENTINEL, PASSWORD, CLIENT_SECRET] {
                if text.contains(secret) {
                    failures.push(format!("{who} {fault:?}: error carries {secret}: {text}"));
                }
            }
            // A 4xx is a refusal (`AuthFailed`). A 5xx stops the chain either
            // way: the Basic-auth providers that can fall through report it as
            // `Internal`, so `fallthrough_on_reject` cannot defer an outage.
            // A transport failure or an unparseable answer is `Internal`.
            let class_ok = match (&e, fault) {
                (AuthError::AuthFailed(_), Fault::Status(_)) => true,
                (AuthError::Internal(_), Fault::Status(s)) => s >= 500,
                (AuthError::Internal(_), _) => true,
                _ => false,
            };
            if !class_ok {
                failures.push(format!("{who} {fault:?}: unexpected error class: {text}"));
            }
        }
    }
}

#[tokio::test]
async fn a_failing_token_endpoint_never_yields_an_identity() {
    let mut failures = Vec::new();
    for fault in FAULTS {
        let (server, url) = fault.serve().await;
        judge(
            "password",
            fault,
            password_provider(&url, false)
                .authenticate(&password_creds())
                .await,
            &mut failures,
        );
        judge(
            "exchange",
            fault,
            exchange_provider(&url).authenticate(&bearer_creds()).await,
            &mut failures,
        );
        judge(
            "m2m",
            fault,
            m2m_provider(&url).get_token().await,
            &mut failures,
        );
        drop(server);
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn an_empty_success_body_is_not_a_token() {
    let mut failures = Vec::new();
    let (server, url) = Fault::EmptyBody.serve().await;
    judge(
        "password",
        Fault::EmptyBody,
        password_provider(&url, false)
            .authenticate(&password_creds())
            .await,
        &mut failures,
    );
    judge(
        "exchange",
        Fault::EmptyBody,
        exchange_provider(&url).authenticate(&bearer_creds()).await,
        &mut failures,
    );
    judge(
        "m2m",
        Fault::EmptyBody,
        m2m_provider(&url).get_token().await,
        &mut failures,
    );
    drop(server);
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn fallthrough_on_reject_only_defers_a_clean_rejection() {
    // #276: a 4xx from the IdP may hand the credentials to the next provider;
    // an outage or a garbled answer must still stop the chain.
    let mut failures = Vec::new();
    for fault in FAULTS {
        if matches!(fault, Fault::Status(500)) {
            continue; // see `fallthrough_on_reject_does_not_defer_an_idp_outage`
        }
        let (server, url) = fault.serve().await;
        let result = password_provider(&url, true)
            .authenticate(&password_creds())
            .await;
        let deferred = matches!(result, Err(AuthError::NotMyCredentials));
        if deferred != fault.is_rejection() {
            failures.push(format!("{fault:?}: deferred={deferred}"));
        }
        if result.is_ok() {
            failures.push(format!("{fault:?}: produced an identity"));
        }
        drop(server);
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn a_failing_refresh_never_returns_a_token() {
    use sqe_auth::Identity;
    let identity = Identity {
        user_id: "alice".into(),
        display_name: "alice".into(),
        roles: vec![],
        subject: None,
        email: None,
        groups: vec![],
        catalog_token: Some(SecretString::new("old".to_string())),
        refresh_token: Some(SecretString::new("refresh-me".to_string())),
        expires_at: None,
        scopes: vec![],
        token_binding: None,
    };
    let mut failures = Vec::new();
    for fault in FAULTS {
        let (server, url) = fault.serve().await;
        match password_provider(&url, false)
            .refresh_catalog_token(&identity)
            .await
        {
            Ok(t) => failures.push(format!("{fault:?}: refreshed to {}", t.is_some())),
            Err(e) => {
                let text = e.to_string();
                if [SENTINEL, CLIENT_SECRET, "refresh-me"]
                    .iter()
                    .any(|s| text.contains(s))
                {
                    failures.push(format!("{fault:?}: leaked: {text}"));
                }
            }
        }
        drop(server);
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn m2m_does_not_cache_a_failed_fetch() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/token"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            serde_json::json!({"access_token": "good", "expires_in": 3600, "token_type": "Bearer"}),
        ))
        .with_priority(2)
        .mount(&server)
        .await;
    let provider = m2m_provider(&format!("{}/token", server.uri()));
    assert!(provider.get_token().await.is_err());
    assert_eq!(provider.get_token().await.unwrap(), "good");
}

#[tokio::test]
async fn token_exchange_refuses_an_exchanged_token_that_is_not_a_usable_jwt() {
    // The IdP says 200 but the access token cannot name a user: refuse rather
    // than fall back to the client-supplied username (#39).
    use base64::Engine;
    let b64 = |v: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(v).unwrap())
    };
    let no_user = format!(
        "{}.{}.sig",
        b64(&serde_json::json!({"alg": "none"})),
        b64(&serde_json::json!({"aud": "x"}))
    );
    let mut failures = Vec::new();
    for (label, token) in [
        ("not a jwt", "opaque-token".to_string()),
        ("bad base64 payload", "a.!!!.c".to_string()),
        (
            "payload not json",
            format!(
                "a.{}.c",
                base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"nope")
            ),
        ),
        ("no user claim", no_user),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/token"))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"access_token": token, "expires_in": 60})),
            )
            .mount(&server)
            .await;
        let provider = exchange_provider(&format!("{}/token", server.uri()));
        let creds = FlightCredentials {
            username: Some("mallory".into()),
            bearer_token: Some(SecretString::new("subject".to_string())),
            ..Default::default()
        };
        if provider.authenticate(&creds).await.is_ok() {
            failures.push(format!("{label}: produced an identity"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn fallthrough_on_reject_does_not_defer_an_idp_outage() {
    let (server, url) = Fault::Status(500).serve().await;
    let result = password_provider(&url, true)
        .authenticate(&password_creds())
        .await;
    assert!(
        !matches!(result, Err(AuthError::NotMyCredentials)),
        "a 500 from the IdP must stop the chain, got {result:?}"
    );
    drop(server);
}

#[tokio::test]
async fn client_credentials_fallthrough_does_not_defer_an_idp_outage() {
    let mut failures = Vec::new();
    for (status, defers) in [(401, true), (500, false), (503, false)] {
        let (server, url) = Fault::Status(status).serve().await;
        let provider = OidcClientCredentialsProvider::new(OidcClientCredentialsConfig {
            token_url: url,
            fallthrough_on_reject: true,
            ..OidcClientCredentialsConfig::default()
        })
        .unwrap();
        let result = provider.authenticate(&password_creds()).await;
        let deferred = matches!(result, Err(AuthError::NotMyCredentials));
        if deferred != defers || result.is_ok() {
            failures.push(format!("HTTP {status}: {result:?}"));
        }
        drop(server);
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
