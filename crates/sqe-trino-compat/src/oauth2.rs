//! Trino-compatible OAuth2 external authentication endpoints.

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::Json;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tracing::{debug, warn};

use sqe_auth::auth_code::AuthCodeService;
use sqe_auth::pending_auth::{PendingAuth, PendingAuthStore};

/// Shared state for OAuth2 endpoints.
pub struct OAuth2State {
    pub auth_code_service: Arc<AuthCodeService>,
    pub pending_store: Arc<PendingAuthStore>,
    pub base_url: String,
}

/// Store key for a client-held `auth_id`: `hex(sha256(auth_id))`, which is
/// also the OAuth2 `state` the IdP echoes back. The client polls with
/// `auth_id`; the browser only ever sees the hash (initiate path, `state`),
/// so nothing browser-visible can fetch the token (#709). Mirrors Trino's
/// `OAuth2TokenExchange` (store keyed by `hash(authId)`).
fn poll_key(auth_id: &str) -> String {
    hex::encode(Sha256::digest(auth_id.as_bytes()))
}

/// Generate a 401 WWW-Authenticate challenge for Trino external auth.
/// Returns `(auth_id, www_authenticate_header_value)`.
///
/// One pending session, keyed by `challenge.state == poll_key(auth_id)`:
/// `initiate/{state}` redirects it, the callback (`?state=`) completes it, and
/// `token/{auth_id}` polls it. `state` doubles as the anti-CSRF token verified
/// in the callback (RFC 6749 section 10.12).
pub async fn generate_challenge(state: &OAuth2State) -> Result<(String, String), StatusCode> {
    let challenge = state
        .auth_code_service
        .start_challenge()
        .await
        .map_err(|e| {
            warn!(error = %e, "Failed to start auth code challenge");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let auth_id = challenge.auth_id;
    let session_key = challenge.state.clone();
    debug_assert_eq!(session_key, poll_key(&auth_id));

    state.pending_store.insert_pending(
        &session_key,
        challenge.code_verifier,
        challenge.state,
        challenge.authorization_url,
    );

    let initiate_url = format!("{}/oauth2/token/initiate/{}", state.base_url, session_key);
    let token_url = format!("{}/oauth2/token/{}", state.base_url, auth_id);

    let www_authenticate =
        format!("Bearer x_redirect_server=\"{initiate_url}\", x_token_server=\"{token_url}\"");

    Ok((auth_id, www_authenticate))
}

/// GET /oauth2/token/initiate/{auth_id_hash}
/// Redirects the user's browser to the IdP authorization URL of the pending
/// session issued in the 401 challenge. Unknown or already-used hash -> 404.
pub async fn initiate_handler(
    State(state): State<Arc<OAuth2State>>,
    Path(auth_id_hash): Path<String>,
) -> Response {
    match state.pending_store.poll(&auth_id_hash) {
        Some(PendingAuth::AwaitingCallback {
            authorization_url, ..
        }) => Redirect::temporary(&authorization_url).into_response(),
        _ => (StatusCode::NOT_FOUND, "Auth session not found or expired").into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct CallbackParams {
    pub code: String,
    pub state: String,
}

/// Look up the pending session for an IdP-returned `state` and verify it.
///
/// The session is keyed by `state`, so an unknown or expired `state` simply
/// misses the store. When a session is found we still constant-time-compare the
/// returned `state` against the `state` stored when the flow began: this is the
/// anti-CSRF binding required by RFC 6749 section 10.12, and the explicit check
/// keeps the verification correct even if the keying scheme ever changes. On
/// success the `code_verifier` is returned for the token exchange; any
/// mismatch, missing session, or non-`AwaitingCallback` state is rejected.
fn verify_state_and_take_verifier(
    store: &PendingAuthStore,
    returned_state: &str,
) -> Result<String, &'static str> {
    store.take_callback_verifier(returned_state)
}

/// GET /oauth2/callback?code=...&state=...
/// Receives the IdP's redirect after user authentication.
pub async fn callback_handler(
    State(state): State<Arc<OAuth2State>>,
    Query(params): Query<CallbackParams>,
) -> Response {
    // The session is keyed by `state`, which is also the anti-CSRF token. Verify
    // the IdP-returned `state` against the value stored when the flow started
    // before exchanging the code (RFC 6749 section 10.12). `state` and the
    // earlier `auth_id` are distinct values; we standardize on `state`.
    let code_verifier = match verify_state_and_take_verifier(&state.pending_store, &params.state) {
        Ok(verifier) => verifier,
        Err(reason) => {
            warn!(reason = %reason, "Rejected OAuth2 callback: state verification failed");
            return (StatusCode::BAD_REQUEST, reason).into_response();
        }
    };

    let session_key = &params.state;
    match state
        .auth_code_service
        .exchange_code(&params.code, &code_verifier)
        .await
    {
        Ok(tokens) => {
            debug!("Authorization code exchange succeeded");
            if state.pending_store.complete(session_key, tokens) {
                Html(SUCCESS_HTML).into_response()
            } else {
                (StatusCode::BAD_REQUEST, "Auth session not found or expired").into_response()
            }
        }
        Err(e) => {
            warn!(error = %e, "Authorization code exchange failed");
            state.pending_store.fail(session_key, e.to_string());
            Html(FAILURE_HTML).into_response()
        }
    }
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum TokenPollResponse {
    Pending {
        #[serde(rename = "nextUri")]
        next_uri: String,
    },
    Complete {
        token: String,
    },
    Error {
        error: String,
    },
}

/// GET /oauth2/token/{auth_id} — polled by the Trino JDBC driver.
/// A completed session is consumed on first read (one-shot), so the token
/// cannot be fetched again even by a party that later learns `auth_id`.
pub async fn poll_token_handler(
    State(state): State<Arc<OAuth2State>>,
    Path(auth_id): Path<String>,
) -> Response {
    let key = poll_key(&auth_id);
    match state.pending_store.poll_and_consume(&key) {
        Some(PendingAuth::AwaitingCallback { .. } | PendingAuth::Exchanging) => {
            let next_uri = format!("{}/oauth2/token/{}", state.base_url, auth_id);
            Json(TokenPollResponse::Pending { next_uri }).into_response()
        }
        Some(PendingAuth::Complete(tokens)) => Json(TokenPollResponse::Complete {
            token: tokens.access_token,
        })
        .into_response(),
        Some(PendingAuth::Failed(msg)) => {
            Json(TokenPollResponse::Error { error: msg }).into_response()
        }
        Some(PendingAuth::Consumed) | None => {
            (StatusCode::NOT_FOUND, "Auth session not found or expired").into_response()
        }
    }
}

/// DELETE /oauth2/token/{auth_id} — cleanup after client receives token.
pub async fn delete_token_handler(
    State(state): State<Arc<OAuth2State>>,
    Path(auth_id): Path<String>,
) -> StatusCode {
    state.pending_store.remove(&poll_key(&auth_id));
    StatusCode::NO_CONTENT
}

/// Shared head for the two callback pages, in the coordinator web UI's design
/// (navy band, yellow marker, state pill; light or dark from the OS). Static:
/// no engine value is interpolated, and there are no external requests.
macro_rules! callback_page {
    ($title:literal, $state:literal, $pill:literal, $heading:literal, $body:literal) => {
        concat!(
            r#"<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<meta name="color-scheme" content="light dark">
<title>SQE · "#,
            $title,
            r#"</title>
<style>
:root{--bg:#F3F6FB;--surface:#FFFFFF;--line:#DCE6F2;--text:#020C17;--text-2:#5A6782;
--marker:#FFDB4E;--head-bg:#082646;--head-mut:#AACBEF;
--ok:#0E8A61;--ok-soft:#DCF4EA;--bad:#C92A62;--bad-soft:#FDE6EE;
--font:system-ui,-apple-system,"Segoe UI",Roboto,Helvetica,Arial,sans-serif;
--mono:ui-monospace,"SF Mono",Menlo,Consolas,monospace}
@media (prefers-color-scheme:dark){:root{--bg:#030B16;--surface:#071628;--line:#15304D;
--text:#E6EEF8;--text-2:#93A6C0;--head-bg:#030B16;--head-mut:#93A6C0;
--ok:#4AD6A0;--ok-soft:#0C3529;--bad:#FF6F9C;--bad-soft:#3A1428}}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--text);font:14px/1.5 var(--font)}
header{background:var(--head-bg);color:#fff;padding:.75rem 1.5rem .8rem;border-bottom:1px solid var(--line)}
.eyebrow{font-family:var(--mono);font-size:10.5px;font-weight:700;letter-spacing:.06em;
text-transform:uppercase;color:var(--head-mut)}
.wordmark{font-size:20px;font-weight:900;line-height:1;margin-top:.2rem}
.wm-marker{width:40px;height:3px;background:var(--marker);margin-top:.45rem}
main{max-width:560px;margin:3rem auto;padding:0 1rem}
.card{background:var(--surface);border:1px solid var(--line);border-radius:10px;padding:1.5rem 1.6rem}
.pill{display:inline-flex;align-items:center;gap:.35rem;padding:.05rem .6rem;border-radius:999px;
font-size:12px;font-weight:600;line-height:1.6}
.pill::before{content:"";width:6px;height:6px;border-radius:50%;background:currentColor}
.ok{background:var(--ok-soft);color:var(--ok)}.bad{background:var(--bad-soft);color:var(--bad)}
h1{margin:.6rem 0 0;font-size:22px;font-weight:800}
.marker{width:56px;height:4px;background:var(--marker);margin:.5rem 0 .8rem}
p{margin:0;color:var(--text-2)}
</style></head>
<body><header><div class="eyebrow">Sovereign Query Engine</div>
<div class="wordmark">SQE</div><div class="wm-marker"></div></header>
<main><div class="card"><span class="pill "#,
            $state,
            r#"">"#,
            $pill,
            r#"</span><h1>"#,
            $heading,
            r#"</h1><div class="marker"></div><p>"#,
            $body,
            r#"</p></div></main></body></html>"#
        )
    };
}

const SUCCESS_HTML: &str = callback_page!(
    "Authentication complete",
    "ok",
    "Signed in",
    "Authentication successful",
    "You can close this tab and return to your application."
);

const FAILURE_HTML: &str = callback_page!(
    "Authentication failed",
    "bad",
    "Not signed in",
    "Authentication failed",
    "Close this tab and try again from your application."
);

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn callback_pages_are_self_contained_html() {
        for (page, heading, state) in [
            (SUCCESS_HTML, "Authentication successful", "pill ok"),
            (FAILURE_HTML, "Authentication failed", "pill bad"),
        ] {
            assert!(page.starts_with("<!DOCTYPE html>"));
            assert!(page.ends_with("</html>"));
            assert!(page.contains(heading));
            assert!(page.contains(state));
            // No external requests: the page may be served air-gapped.
            assert!(!page.contains("http://") && !page.contains("https://"));
        }
    }

    #[test]
    fn token_poll_response_serializes_table() {
        // (label, response, substrings the JSON must contain)
        let cases: [(&str, TokenPollResponse, &[&str]); 3] = [
            (
                "token_poll_response_pending_serializes",
                TokenPollResponse::Pending {
                    next_uri: "https://sqe:8080/oauth2/token/abc".to_string(),
                },
                &["nextUri", "abc"],
            ),
            (
                "token_poll_response_complete_serializes",
                TokenPollResponse::Complete {
                    token: "eyJ...".to_string(),
                },
                &["\"token\"", "eyJ..."],
            ),
            (
                "token_poll_response_error_serializes",
                TokenPollResponse::Error {
                    error: "user denied".to_string(),
                },
                &["\"error\""],
            ),
        ];
        let mut failures = Vec::new();
        for (label, resp, needles) in cases {
            let json = serde_json::to_string(&resp).unwrap();
            for needle in needles {
                if !json.contains(needle) {
                    failures.push(format!("{label}: {json} lacks {needle}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn pending_store_lifecycle() {
        let store = PendingAuthStore::new(Duration::from_secs(60));
        store.insert_pending(
            "test-id",
            "verifier".to_string(),
            "state".to_string(),
            String::new(),
        );

        assert!(matches!(
            store.poll("test-id"),
            Some(PendingAuth::AwaitingCallback { .. })
        ));

        store.complete(
            "test-id",
            sqe_auth::pending_auth::TokenSet {
                access_token: "at".to_string(),
                id_token: None,
                refresh_token: None,
                expires_in: 3600,
            },
        );

        assert!(matches!(
            store.poll("test-id"),
            Some(PendingAuth::Complete(_))
        ));

        store.remove("test-id");
        assert!(store.poll("test-id").is_none());
    }

    #[test]
    fn verify_state_table() {
        // (label, store key, verifier, stored csrf state, lookup state,
        // expected verifier (None = must be rejected))
        type Case<'a> = (&'a str, &'a str, &'a str, &'a str, &'a str, Option<&'a str>);
        let cases: [Case; 3] = [
            // Keyed by `state`, with the same `state` stored as the CSRF token.
            (
                "verify_state_accepts_matching_state",
                "good-state",
                "verifier-1",
                "good-state",
                "good-state",
                Some("verifier-1"),
            ),
            // Lookup key and stored CSRF token deliberately diverge to exercise
            // the mismatch branch: the entry is found by key but its stored
            // `state` does not match the value used to look it up.
            (
                "verify_state_rejects_forged_state",
                "lookup-key",
                "verifier-2",
                "real-state",
                "lookup-key",
                None,
            ),
            // An attacker-supplied state that was never issued misses the store.
            (
                "verify_state_rejects_unknown_state",
                "good-state",
                "verifier-3",
                "good-state",
                "forged-state",
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, key, verifier, csrf, lookup, want) in cases {
            let store = PendingAuthStore::new(Duration::from_secs(60));
            store.insert_pending(key, verifier.to_string(), csrf.to_string(), String::new());
            let result = verify_state_and_take_verifier(&store, lookup);
            match (want, &result) {
                (Some(v), Ok(got)) if got == v => {}
                (None, Err(_)) => {}
                _ => failures.push(format!("{label}: got {result:?}, want {want:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// #709: the browser sees only `state == poll_key(auth_id)`; that value
    /// must serve `initiate` but never the token. The client-held `auth_id`
    /// fetches the token exactly once.
    #[tokio::test]
    async fn browser_visible_state_initiates_but_cannot_poll_and_token_is_one_shot() {
        use sqe_auth::oidc_discovery::{OidcDiscovery, OidcDiscoveryConfig};

        let discovery = Arc::new(
            OidcDiscovery::new(OidcDiscoveryConfig {
                issuer: "http://127.0.0.1:1".to_string(),
                authorization_endpoint_override: None,
                token_endpoint_override: None,
                accept_invalid_certs: false,
            })
            .unwrap(),
        );
        let state = Arc::new(OAuth2State {
            auth_code_service: Arc::new(AuthCodeService::new(
                discovery,
                "cid",
                None,
                "http://sqe/oauth2/callback",
                vec![],
            )),
            pending_store: Arc::new(PendingAuthStore::new(Duration::from_secs(60))),
            base_url: "http://sqe:8080".to_string(),
        });

        let auth_id = "client-only-auth-id";
        let key = poll_key(auth_id);
        state.pending_store.insert_pending(
            &key,
            "verifier".to_string(),
            key.clone(),
            "http://idp/authorize?state=x".to_string(),
        );

        // Browser-visible hash drives the redirect...
        let resp = initiate_handler(State(state.clone()), Path(key.clone())).await;
        assert_eq!(resp.status(), StatusCode::TEMPORARY_REDIRECT);
        assert_eq!(
            resp.headers().get("location").unwrap(),
            "http://idp/authorize?state=x"
        );
        // ...and an unknown hash does not mint a fresh session.
        let resp = initiate_handler(State(state.clone()), Path("nope".to_string())).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        state.pending_store.complete(
            &key,
            sqe_auth::pending_auth::TokenSet {
                access_token: "at".to_string(),
                id_token: None,
                refresh_token: None,
                expires_in: 3600,
            },
        );

        // The browser-visible value cannot fetch the token.
        let resp = poll_token_handler(State(state.clone()), Path(key.clone())).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        // The client's auth_id can, exactly once.
        let resp = poll_token_handler(State(state.clone()), Path(auth_id.to_string())).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = poll_token_handler(State(state.clone()), Path(auth_id.to_string())).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }
}
