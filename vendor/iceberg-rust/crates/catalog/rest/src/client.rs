// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::collections::HashMap;
use std::fmt::{Debug, Formatter};

use iceberg::{Error, ErrorKind, Result};
use opentelemetry::propagation::Injector;
use reqwest::header::HeaderMap;
use reqwest::{Client, IntoUrl, Method, RequestBuilder};
use serde::de::DeserializeOwned;
use tracing::{Instrument, info_span};
use tracing_opentelemetry::OpenTelemetrySpanExt;

use crate::RestCatalogConfig;
use crate::auth::{AuthSession, UnauthorizedAction};
use crate::request::HttpRequest;
use crate::response::HttpResponse;

/// The catalog's HTTP client, handed to an [`AuthManager`] so its own
/// requests share the catalog's connection pool and configuration.
///
/// [`AuthManager`]: crate::auth::AuthManager
#[derive(Clone)]
pub struct HttpClient {
    client: Client,

    /// Extra headers to be added to each request.
    extra_headers: HeaderMap,
    /// Whether to disable header redaction in error logs (defaults to false for security).
    disable_header_redaction: bool,
}

impl Debug for HttpClient {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        // The inner client is omitted: an injected one may carry secrets in
        // its default headers.
        f.debug_struct("HttpClient")
            .field(
                // `header.*` values may hold secrets (e.g. `authorization`).
                "extra_headers",
                &format_headers_redacted(&self.extra_headers, self.disable_header_redaction),
            )
            .finish_non_exhaustive()
    }
}

impl HttpClient {
    /// Sends an unauthenticated form-encoded POST and returns the response,
    /// which is what an [`AuthManager`] needs to exchange a credential for a
    /// token.
    ///
    /// Only `headers` are sent: neither the catalog's extra headers nor
    /// any session's authentication is applied, so a token request carries
    /// exactly the credentials its caller puts into `headers` or `form`.
    ///
    /// [`AuthManager`]: crate::auth::AuthManager
    pub async fn post_form(
        &self,
        url: &str,
        headers: &HeaderMap,
        form: &HashMap<&str, &str>,
    ) -> Result<HttpResponse> {
        let mut request = HttpRequest::build(
            self.client
                .request(Method::POST, url)
                .headers(headers.clone())
                .form(form),
        )?;
        // `headers` may carry a `content-type: application/json` that `form`
        // leaves in place.
        request.headers_mut().insert(
            reqwest::header::CONTENT_TYPE,
            reqwest::header::HeaderValue::from_static("application/x-www-form-urlencoded"),
        );

        let response = self.client.execute(request.into_inner()).await?;
        HttpResponse::read(response).await
    }

    /// Create a new http client.
    pub(crate) fn new(cfg: &RestCatalogConfig) -> Result<Self> {
        Ok(HttpClient {
            client: cfg.client(),
            extra_headers: cfg.extra_headers()?,
            disable_header_redaction: cfg.disable_header_redaction(),
        })
    }

    /// Update the http client with new configuration.
    ///
    /// If cfg carries new value, we will use cfg instead.
    /// Otherwise, we will keep the old value.
    pub(crate) fn update_with(self, cfg: &RestCatalogConfig) -> Result<Self> {
        let extra_headers = (!cfg.extra_headers()?.is_empty())
            .then(|| cfg.extra_headers())
            .transpose()?
            .unwrap_or(self.extra_headers);
        Ok(HttpClient {
            // `cfg.client()` returns the same shared client.
            client: cfg.client(),
            extra_headers,
            disable_header_redaction: cfg.disable_header_redaction(),
        })
    }

    /// Testing only: the bearer token `session` would attach.
    #[cfg(test)]
    pub(crate) async fn token(&self, auth_session: &dyn AuthSession) -> Option<String> {
        self.bearer_token(auth_session).await.ok().flatten()
    }

    /// SQE PATCH (embedded OAuth2 views): the bearer token `auth_session`
    /// would attach, with authentication errors (a failed exchange) passed on.
    ///
    /// Authenticates a throwaway request (never sent) and reads the header
    /// back, so it works for any [`AuthSession`].
    pub(crate) async fn bearer_token(
        &self,
        auth_session: &dyn AuthSession,
    ) -> Result<Option<String>> {
        let mut request = HttpRequest::build(
            self.client
                .request(Method::GET, "http://localhost/token-probe"),
        )?;
        auth_session.authenticate(&mut request).await?;
        let request = request.into_inner();
        Ok(request
            .headers()
            .get(reqwest::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .map(str::to_string))
    }

    /// SQE PATCH (embedded OAuth2 views): `token` drew a 401 on a request
    /// sent outside this client; let `auth_session` drop it. `true` when a
    /// retry with a fresh token can succeed.
    pub(crate) async fn bearer_token_rejected(
        &self,
        auth_session: &dyn AuthSession,
        token: &str,
    ) -> Result<bool> {
        let request = HttpRequest::build(
            self.client
                .request(Method::GET, "http://localhost/token-probe")
                .bearer_auth(token),
        )?;
        let response =
            HttpResponse::new(http::StatusCode::UNAUTHORIZED, HeaderMap::new(), Vec::new());
        Ok(matches!(
            auth_session.on_unauthorized(&request, &response).await?,
            UnauthorizedAction::Retry
        ))
    }

    #[inline]
    pub(crate) fn request<U: IntoUrl>(&self, method: Method, url: U) -> RequestBuilder {
        self.client
            .request(method, url)
            .headers(self.extra_headers.clone())
    }

    /// Sends `request` to the Iceberg REST catalog, authenticated by
    /// `auth_session`.
    ///
    /// When the catalog answers `401` or `419`, the session's
    /// [`AuthSession::on_unauthorized`] decides whether the request is
    /// authenticated again and sent once more.
    pub(crate) async fn query_catalog(
        &self,
        auth_session: &dyn AuthSession,
        request: HttpRequest,
    ) -> Result<HttpResponse> {
        // Sending consumes the request, so the copies a rejection needs are
        // made up front. A copy shares the body's buffer and copies only the
        // URL and headers. `None` for a streaming body, which cannot be sent
        // twice.
        let unauthenticated = request.try_clone();
        // SQE PATCH (catalog-429): each attempt is throttle-aware; `sent` is
        // the last request that went out, paired for the session to inspect.
        let (response, sent) = self.send_throttled(auth_session, request).await?;
        let retryable = unauthenticated.zip(sent);

        let Some((unauthenticated, sent)) = retryable else {
            return Ok(response);
        };
        if !rejects_authentication(response.status()) {
            return Ok(response);
        }
        let action = auth_session
            .on_unauthorized(&sent, &response)
            .await
            .map_err(|err| err.with_context("status", response.status().to_string()))?;
        match action {
            UnauthorizedAction::Fail => Ok(response),
            UnauthorizedAction::Retry => {
                Ok(self.send_throttled(auth_session, unauthenticated).await?.0)
            }
        }
    }

    /// SQE PATCH (catalog-429): authenticates and sends `request`, replaying
    /// it while the catalog answers 429 Too Many Requests. Snowflake Horizon
    /// throttles a burst of `loadTable` calls (ATTACH loads a namespace
    /// concurrently) and a throttled table used to vanish from the attach. A
    /// 429 means the server did not process the request, so a replay is safe
    /// even for a commit. Every replay is authenticated again (a fresh token
    /// or signature). Waits `Retry-After` seconds when given (capped), else
    /// backs off exponentially; gives up after `MAX_429_RETRIES` and returns
    /// the 429. Also returns a copy of the request as last sent, `None` for a
    /// streaming body.
    async fn send_throttled(
        &self,
        auth_session: &dyn AuthSession,
        request: HttpRequest,
    ) -> Result<(HttpResponse, Option<HttpRequest>)> {
        let mut next = request.try_clone();
        let request = self.authenticate(auth_session, request).await?;
        let mut sent = request.try_clone();
        let mut response = self.send(request).await?;
        let mut attempt = 0u32;
        while response.status() == http::StatusCode::TOO_MANY_REQUESTS && attempt < MAX_429_RETRIES
        {
            let Some(request) = next else { break };
            next = request.try_clone();
            tokio::time::sleep(throttle_delay(response.headers(), attempt)).await;
            attempt += 1;
            let request = self.authenticate(auth_session, request).await?;
            sent = request.try_clone();
            response = self.send(request).await?;
        }
        Ok((response, sent))
    }

    /// Authenticates `request` with `auth_session` and applies the extra
    /// headers.
    async fn authenticate(
        &self,
        auth_session: &dyn AuthSession,
        mut request: HttpRequest,
    ) -> Result<HttpRequest> {
        // Authenticate first, then apply extra headers, so a configured
        // `header.authorization` keeps overriding a token.
        auth_session.authenticate(&mut request).await?;
        request.headers_mut().extend(self.extra_headers.clone());
        Ok(request)
    }

    async fn send(&self, request: HttpRequest) -> Result<HttpResponse> {
        let mut request = request.into_inner();
        // SQE PATCH (sqe#803): read by the 401 warning below.
        let authorization_sent = request
            .headers()
            .contains_key(reqwest::header::AUTHORIZATION);

        // SQE PATCH (observability): one client span per catalog call, and
        // the W3C `traceparent` of the current trace on the wire, so catalog
        // requests correlate with the SQE query that caused them.
        let span = info_span!(
            "iceberg.rest.request",
            db.system.name = "iceberg",
            http.request.method = %request.method(),
            server.address = %request.url().host_str().unwrap_or_default(),
            url.path = %request.url().path(),
            http.response.status_code = tracing::field::Empty,
            error.type = tracing::field::Empty,
            otel.status_code = tracing::field::Empty,
        );
        async move {
            let context = tracing::Span::current().context();
            opentelemetry::global::get_text_map_propagator(|propagator| {
                propagator.inject_context(&context, &mut HeaderInjector(request.headers_mut()));
            });
            let current = tracing::Span::current();
            match self.client.execute(request).await {
                Ok(response) => {
                    let status = response.status();
                    current.record("http.response.status_code", status.as_u16());
                    if status.is_client_error() || status.is_server_error() {
                        current.record("error.type", "http_status");
                        current.record("otel.status_code", "ERROR");
                    } else {
                        current.record("otel.status_code", "OK");
                    }
                    // SQE PATCH (sqe#803): a 401 names the hop that refused
                    // it. Whether a bearer went out (never its value), the
                    // challenge, and the server's request id, which for
                    // Polaris also identifies the process that answered.
                    if status == reqwest::StatusCode::UNAUTHORIZED {
                        let header = |name: &str| {
                            response
                                .headers()
                                .get(name)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or_default()
                                .to_string()
                        };
                        tracing::warn!(
                            authorization_sent,
                            www_authenticate = %header("www-authenticate"),
                            x_request_id = %header("x-request-id"),
                            "REST catalog answered 401"
                        );
                    }
                    HttpResponse::read(response).await
                }
                Err(error) => {
                    current.record("error.type", "transport");
                    current.record("otel.status_code", "ERROR");
                    Err(error.into())
                }
            }
        }
        .instrument(span)
        .await
    }

    /// Returns whether header redaction is disabled for this client.
    pub(crate) fn disable_header_redaction(&self) -> bool {
        self.disable_header_redaction
    }
}

/// SQE PATCH (observability): writes W3C trace-context headers into an
/// outgoing request.
struct HeaderInjector<'a>(&'a mut HeaderMap);

impl Injector for HeaderInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if let (Ok(name), Ok(value)) = (
            reqwest::header::HeaderName::from_bytes(key.as_bytes()),
            reqwest::header::HeaderValue::from_str(&value),
        ) {
            self.0.insert(name, value);
        }
    }
}

/// Whether `status` rejects a request's authentication: `401`, or `419`, which
/// the Iceberg REST spec allows for an expired token (`http` names no constant
/// for it).
fn rejects_authentication(status: http::StatusCode) -> bool {
    status == http::StatusCode::UNAUTHORIZED || status.as_u16() == 419
}

/// Deserializes a catalog response into the given [`DeserializeOwned`] type.
///
/// Returns an error if unable to parse the response bytes.
pub(crate) fn deserialize_catalog_response<R: DeserializeOwned>(
    response: HttpResponse,
) -> Result<R> {
    let bytes = response.body();

    serde_json::from_slice::<R>(bytes).map_err(|e| {
        Error::new(
            ErrorKind::Unexpected,
            "Failed to parse response from rest catalog server",
        )
        .with_context("json", String::from_utf8_lossy(bytes))
        .with_source(e)
    })
}

/// Returns true if the header may carry a secret (matched by substring, so
/// e.g. `x-client-secret` is covered along with `authorization`).
fn is_sensitive_header(name: &str) -> bool {
    let name_lower = name.to_lowercase();
    [
        "auth",
        "token",
        "secret",
        "key",
        "password",
        "cookie",
        "credential",
    ]
    .iter()
    .any(|pattern| name_lower.contains(pattern))
}

/// Redacts sensitive headers and returns a debug-formatted string.
///
/// If `disable_redaction` is true, returns all headers without redaction.
/// Otherwise, replaces sensitive header values with `[REDACTED]`.
pub(crate) fn format_headers_redacted(headers: &HeaderMap, disable_redaction: bool) -> String {
    if disable_redaction {
        // Return all headers as-is without redaction
        let all: HashMap<&str, &str> = headers
            .iter()
            .filter_map(|(name, value)| value.to_str().ok().map(|v| (name.as_str(), v)))
            .collect();
        return format!("{all:?}");
    }

    // Redact sensitive headers by replacing their values with "[REDACTED]"
    let redacted: HashMap<&str, &str> = headers
        .iter()
        .filter_map(|(name, value)| {
            if is_sensitive_header(name.as_str()) {
                Some((name.as_str(), "[REDACTED]"))
            } else {
                value.to_str().ok().map(|v| (name.as_str(), v))
            }
        })
        .collect();
    format!("{redacted:?}")
}

/// Deserializes a unexpected catalog response into an error.
pub(crate) fn deserialize_unexpected_catalog_error(
    response: HttpResponse,
    disable_header_redaction: bool,
) -> Error {
    let err = Error::new(
        ErrorKind::Unexpected,
        "Received response with unexpected status code",
    )
    .with_context("status", response.status().to_string())
    .with_context(
        "headers",
        format_headers_redacted(response.headers(), disable_header_redaction),
    );

    let bytes = response.body();
    if bytes.is_empty() {
        return err;
    }
    err.with_context("json", String::from_utf8_lossy(bytes))
}

/// SQE PATCH (catalog-429): replays of a throttled catalog request.
const MAX_429_RETRIES: u32 = 6;
/// First backoff without `Retry-After`; doubles per attempt (0.25 s .. 8 s).
const BASE_429_DELAY: std::time::Duration = std::time::Duration::from_millis(250);
/// Upper bound on any single wait, `Retry-After` included.
const MAX_429_DELAY: std::time::Duration = std::time::Duration::from_secs(10);

/// How long to wait before replaying a 429: the `Retry-After` seconds when
/// the server sends them (an HTTP date is not parsed), else exponential
/// backoff with jitter so concurrent table loads do not retry in lockstep.
fn throttle_delay(headers: &HeaderMap, attempt: u32) -> std::time::Duration {
    if let Some(secs) = headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
    {
        return std::time::Duration::from_secs(secs).min(MAX_429_DELAY);
    }
    let backoff = BASE_429_DELAY.saturating_mul(1 << attempt.min(5));
    // Up to +50 % jitter from the clock's sub-second nanos; no rng dependency.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    let jitter = backoff.mul_f64(f64::from(nanos % 1000) / 2000.0);
    (backoff + jitter).min(MAX_429_DELAY)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;

    use super::*;

    /// Appends `x-attempt: <n>` on its n-th authentication and answers each
    /// rejection with `answer`, recording the `x-attempt` values of the
    /// requests it is handed.
    #[derive(Debug)]
    struct RecordingSession {
        attempts: AtomicUsize,
        answer: fn() -> Result<UnauthorizedAction>,
        rejected: Mutex<Vec<Vec<String>>>,
    }

    impl RecordingSession {
        fn answering(answer: fn() -> Result<UnauthorizedAction>) -> Self {
            Self {
                attempts: AtomicUsize::new(0),
                answer,
                rejected: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait]
    impl AuthSession for RecordingSession {
        async fn authenticate(&self, request: &mut HttpRequest) -> Result<()> {
            let attempt = self.attempts.fetch_add(1, Ordering::SeqCst) + 1;
            request.headers_mut().append("x-attempt", attempt.into());
            Ok(())
        }

        async fn on_unauthorized(
            &self,
            request: &HttpRequest,
            _response: &HttpResponse,
        ) -> Result<UnauthorizedAction> {
            self.rejected.lock().unwrap().push(
                request
                    .headers()
                    .get_all("x-attempt")
                    .iter()
                    .map(|value| value.to_str().unwrap().to_string())
                    .collect(),
            );
            (self.answer)()
        }
    }

    fn test_client(server: &mockito::ServerGuard) -> HttpClient {
        HttpClient::new(&RestCatalogConfig::builder().uri(server.url()).build()).unwrap()
    }

    /// `GET /v1/namespaces` answering with `status`, expecting `hits` requests.
    async fn rejecting_mock(
        server: &mut mockito::ServerGuard,
        status: usize,
        hits: usize,
    ) -> mockito::Mock {
        server
            .mock("GET", "/v1/namespaces")
            .with_status(status)
            .expect(hits)
            .create_async()
            .await
    }

    fn list_namespaces(client: &HttpClient, server: &mockito::ServerGuard) -> HttpRequest {
        HttpRequest::build(client.request(Method::GET, format!("{}/v1/namespaces", server.url())))
            .unwrap()
    }

    /// The catalog rejects the first attempt with `status`: the session is
    /// asked, and the request is authenticated again and sent once more.
    async fn assert_rejected_request_is_sent_once_more(status: usize) {
        let mut server = mockito::Server::new_async().await;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_by_server = seen.clone();
        let mock = server
            .mock("POST", "/v1/namespaces")
            .match_body(r#"{"namespace": ["ns"]}"#)
            .with_status_code_from_request(move |request| {
                let attempts: Vec<String> = request
                    .header("x-attempt")
                    .iter()
                    .map(|value| value.to_str().unwrap().to_string())
                    .collect();
                let status = if attempts == ["2"] { 200 } else { status };
                seen_by_server.lock().unwrap().push(attempts);
                status
            })
            .expect(2)
            .create_async()
            .await;
        let client = test_client(&server);
        let session = RecordingSession::answering(|| Ok(UnauthorizedAction::Retry));

        let request = HttpRequest::build(
            client
                .request(Method::POST, format!("{}/v1/namespaces", server.url()))
                .body(r#"{"namespace": ["ns"]}"#),
        )
        .unwrap();
        let response = client.query_catalog(&session, request).await.unwrap();

        assert_eq!(response.status(), http::StatusCode::OK);
        // The second attempt is authenticated from the request as it was
        // before the first authentication.
        assert_eq!(*seen.lock().unwrap(), vec![vec!["1"], vec!["2"]]);
        assert_eq!(*session.rejected.lock().unwrap(), vec![vec!["1"]]);
        mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_unauthorized_request_is_authenticated_again_and_sent_once_more() {
        assert_rejected_request_is_sent_once_more(401).await;
    }

    #[tokio::test]
    async fn test_authentication_timeout_request_is_authenticated_again_and_sent_once_more() {
        assert_rejected_request_is_sent_once_more(419).await;
    }

    #[tokio::test]
    async fn test_second_rejection_is_returned_without_asking_again() {
        let mut server = mockito::Server::new_async().await;
        let mock = rejecting_mock(&mut server, 401, 2).await;
        let client = test_client(&server);
        let session = RecordingSession::answering(|| Ok(UnauthorizedAction::Retry));

        let response = client
            .query_catalog(&session, list_namespaces(&client, &server))
            .await
            .unwrap();

        assert_eq!(response.status(), http::StatusCode::UNAUTHORIZED);
        assert_eq!(*session.rejected.lock().unwrap(), vec![vec!["1"]]);
        mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_rejected_request_is_returned_by_a_session_without_hook() {
        let mut server = mockito::Server::new_async().await;
        let mock = rejecting_mock(&mut server, 401, 1).await;
        let client = test_client(&server);

        let response = client
            .query_catalog(&crate::auth::NoopSession, list_namespaces(&client, &server))
            .await
            .unwrap();

        assert_eq!(response.status(), http::StatusCode::UNAUTHORIZED);
        mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_forbidden_request_is_returned_without_hook() {
        let mut server = mockito::Server::new_async().await;
        let mock = rejecting_mock(&mut server, 403, 1).await;
        let client = test_client(&server);
        let session = RecordingSession::answering(|| Ok(UnauthorizedAction::Retry));

        let response = client
            .query_catalog(&session, list_namespaces(&client, &server))
            .await
            .unwrap();

        assert_eq!(response.status(), http::StatusCode::FORBIDDEN);
        assert_eq!(*session.rejected.lock().unwrap(), Vec::<Vec<String>>::new());
        mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_hook_error_is_returned_in_place_of_the_response() {
        let mut server = mockito::Server::new_async().await;
        let mock = rejecting_mock(&mut server, 401, 1).await;
        let client = test_client(&server);
        let session =
            RecordingSession::answering(|| Err(Error::new(ErrorKind::Unexpected, "hook failed")));

        let err = client
            .query_catalog(&session, list_namespaces(&client, &server))
            .await
            .unwrap_err();

        assert_eq!(
            err.to_string(),
            "Unexpected, context: { status: 401 Unauthorized } => hook failed"
        );
        mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_rejected_streaming_request_is_returned_without_hook() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/v1/namespaces")
            .with_status(401)
            .expect(1)
            .create_async()
            .await;
        let client = test_client(&server);
        let session = RecordingSession::answering(|| Ok(UnauthorizedAction::Retry));

        let request = HttpRequest::build(
            client
                .request(Method::POST, format!("{}/v1/namespaces", server.url()))
                .body(reqwest::Body::wrap_stream(futures::stream::once(async {
                    Ok::<_, std::io::Error>(bytes::Bytes::from_static(b"{}"))
                }))),
        )
        .unwrap();
        let response = client.query_catalog(&session, request).await.unwrap();

        assert_eq!(response.status(), http::StatusCode::UNAUTHORIZED);
        assert_eq!(*session.rejected.lock().unwrap(), Vec::<Vec<String>>::new());
        mock.assert_async().await;
    }

    #[tokio::test]
    async fn test_a_truncated_body_error_names_the_url() {
        // `bytes()` builds its error without a URL, so `read` attaches the one
        // the response came from; otherwise a failure can't be attributed to a
        // catalog. Needs a raw socket: the body has to be cut short.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = std::io::Read::read(&mut stream, &mut buf);
            // Promise more than is sent, then hang up.
            let _ = std::io::Write::write_all(
                &mut stream,
                b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nshort",
            );
        });

        let url = format!("http://{addr}/token");
        let err = HttpClient::new(&RestCatalogConfig::builder().uri(url.clone()).build())
            .unwrap()
            .post_form(&url, &HeaderMap::new(), &HashMap::new())
            .await
            .unwrap_err();

        assert!(format!("{err:?}").contains(&url), "{err:?}");
    }

    #[tokio::test]
    async fn test_a_throttled_request_is_replayed_after_retry_after() {
        // SQE PATCH (catalog-429): Horizon answers a loadTable burst with 429.
        // Two 429s, then the server recovers. A raw socket, one connection per
        // request (`Connection: close`), so the sequence is deterministic.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let replies: [&[u8]; 3] = [
                b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 0\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                b"HTTP/1.1 429 Too Many Requests\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}",
            ];
            for reply in replies {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = [0u8; 4096];
                let _ = std::io::Read::read(&mut stream, &mut buf);
                std::io::Write::write_all(&mut stream, reply).unwrap();
            }
        });
        let url = format!("http://{addr}/v1/ns/tables/t");
        let client =
            HttpClient::new(&RestCatalogConfig::builder().uri(url.clone()).build()).unwrap();
        let request = HttpRequest::build(client.request(Method::GET, &url)).unwrap();

        let response = client
            .query_catalog(&crate::auth::NoopSession, request)
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        assert_eq!(response.body(), b"{}");
        server.join().unwrap();
    }

    #[tokio::test]
    async fn test_a_request_throttled_past_the_limit_returns_the_429() {
        let mut server = mockito::Server::new_async().await;
        let throttled = server
            .mock("GET", "/v1/config")
            .with_status(429)
            .with_header("retry-after", "0")
            .expect(1 + MAX_429_RETRIES as usize)
            .create_async()
            .await;
        let client =
            HttpClient::new(&RestCatalogConfig::builder().uri(server.url()).build()).unwrap();
        let url = format!("{}/v1/config", server.url());
        let request = HttpRequest::build(client.request(Method::GET, &url)).unwrap();

        let response = client
            .query_catalog(&crate::auth::NoopSession, request)
            .await
            .unwrap();
        assert_eq!(response.status(), 429);
        throttled.assert_async().await;
    }

    #[test]
    fn test_throttle_delay_honours_retry_after_and_caps_backoff() {
        let mut headers = HeaderMap::new();
        headers.insert(reqwest::header::RETRY_AFTER, "3".parse().unwrap());
        assert_eq!(
            throttle_delay(&headers, 0),
            std::time::Duration::from_secs(3)
        );
        headers.insert(reqwest::header::RETRY_AFTER, "3600".parse().unwrap());
        assert_eq!(throttle_delay(&headers, 0), MAX_429_DELAY);

        let none = HeaderMap::new();
        let first = throttle_delay(&none, 0);
        assert!(
            first >= BASE_429_DELAY && first <= BASE_429_DELAY.mul_f64(1.5),
            "{first:?}"
        );
        assert!(throttle_delay(&none, 30) <= MAX_429_DELAY);
    }

    #[tokio::test]
    async fn test_reading_a_response_keeps_status_headers_and_body() {
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/token")
            .with_status(418)
            .with_header("x-request-id", "abc123")
            .with_body("brewing")
            .create_async()
            .await;

        let response = HttpClient::new(&RestCatalogConfig::builder().uri(server.url()).build())
            .unwrap()
            .post_form(
                &format!("{}/token", server.url()),
                &HeaderMap::new(),
                &HashMap::new(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), 418);
        assert_eq!(response.headers().get("x-request-id").unwrap(), "abc123");
        assert_eq!(response.body(), b"brewing");
        mock.assert_async().await;
    }

    #[test]
    fn test_unexpected_error_carries_status_headers_and_body() {
        // Everything a user needs to diagnose an unexpected status, with the
        // sensitive headers held back.
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer leaked".parse().unwrap());
        headers.insert("x-request-id", "abc123".parse().unwrap());
        let response = HttpResponse::new(
            http::StatusCode::IM_A_TEAPOT,
            headers,
            br#"{"error": "nope"}"#.to_vec(),
        );

        let err = format!(
            "{:?}",
            deserialize_unexpected_catalog_error(response, false)
        );

        assert!(err.contains("418"), "{err}");
        assert!(err.contains("x-request-id"), "{err}");
        assert!(err.contains("abc123"), "{err}");
        assert!(err.contains("nope"), "{err}");
        assert!(!err.contains("leaked"), "{err}");
    }

    #[tokio::test]
    async fn test_post_form_is_never_authenticated() {
        // A token request carries no authentication, not even a
        // user-configured `header.authorization` meant for the catalog.
        let mut server = mockito::Server::new_async().await;
        let mock = server
            .mock("POST", "/token")
            .match_header("authorization", mockito::Matcher::Missing)
            .with_status(200)
            .create_async()
            .await;

        HttpClient::new(
            &RestCatalogConfig::builder()
                .uri(server.url())
                .props(HashMap::from([(
                    "header.authorization".to_string(),
                    "Basic xyz".to_string(),
                )]))
                .build(),
        )
        .unwrap()
        .post_form(
            &format!("{}/token", server.url()),
            &HeaderMap::new(),
            &HashMap::new(),
        )
        .await
        .unwrap();

        mock.assert_async().await;
    }

    #[test]
    fn test_format_headers_redacted_empty() {
        let headers = HeaderMap::new();
        let result = format_headers_redacted(&headers, false);
        assert_eq!(result, "{}");
    }

    #[test]
    fn test_format_headers_redacted_non_sensitive() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        headers.insert("x-request-id", "abc123".parse().unwrap());

        let result = format_headers_redacted(&headers, false);

        assert!(result.contains("content-type"));
        assert!(result.contains("application/json"));
        assert!(result.contains("x-request-id"));
        assert!(result.contains("abc123"));
    }

    #[tokio::test]
    async fn test_http_client_debug_redacts_headers() {
        let config = RestCatalogConfig::builder()
            .uri("http://localhost".to_string())
            .props(HashMap::from([
                ("header.authorization".to_string(), "Basic xyz".to_string()),
                (
                    "header.x-client-secret".to_string(),
                    "shh-secret".to_string(),
                ),
                (
                    "header.x-client-credential".to_string(),
                    "cred-value".to_string(),
                ),
            ]))
            .build();
        let client = HttpClient::new(&config).unwrap();

        let out = format!("{client:?}");
        assert!(!out.contains("Basic xyz"));
        assert!(!out.contains("shh-secret"));
        assert!(!out.contains("cred-value"));
        assert!(out.contains("[REDACTED]"));
    }

    #[test]
    fn test_format_headers_redacted_filters_sensitive() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer secret-token".parse().unwrap());
        headers.insert("content-type", "application/json".parse().unwrap());

        let result = format_headers_redacted(&headers, false);

        // Sensitive header should be present but with redacted value
        assert!(result.contains("authorization"));
        assert!(result.contains("[REDACTED]"));
        // Sensitive value should NOT be present
        assert!(!result.contains("secret-token"));
        // Non-sensitive header should be present with actual value
        assert!(result.contains("content-type"));
        assert!(result.contains("application/json"));
    }

    #[test]
    fn test_format_headers_redacted_filters_set_cookie() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "set-cookie",
            "CF_Authorization=sensitive-session-token; Path=/; Secure;"
                .parse()
                .unwrap(),
        );
        headers.insert("server", "cloudflare".parse().unwrap());

        let result = format_headers_redacted(&headers, false);

        // Sensitive header should be present but with redacted value
        assert!(result.contains("set-cookie"));
        assert!(result.contains("[REDACTED]"));
        // Sensitive value should NOT be present
        assert!(!result.contains("sensitive-session-token"));
        // Non-sensitive header should be present with actual value
        assert!(result.contains("server"));
        assert!(result.contains("cloudflare"));
    }

    #[test]
    fn test_format_headers_redacted_filters_all_sensitive() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer token".parse().unwrap());
        headers.insert("proxy-authorization", "Basic creds".parse().unwrap());
        headers.insert("set-cookie", "session=abc".parse().unwrap());
        headers.insert("cookie", "session=abc".parse().unwrap());
        headers.insert("x-api-key", "api-key-123".parse().unwrap());
        headers.insert("x-auth-token", "auth-token-456".parse().unwrap());
        headers.insert("x-request-id", "req-123".parse().unwrap());

        let result = format_headers_redacted(&headers, false);

        // All sensitive headers should be present but with redacted values
        assert!(result.contains("authorization"));
        assert!(result.contains("proxy-authorization"));
        assert!(result.contains("set-cookie"));
        assert!(result.contains("cookie"));
        assert!(result.contains("x-api-key"));
        assert!(result.contains("x-auth-token"));
        assert!(result.contains("[REDACTED]"));

        // Ensure no sensitive values leaked
        assert!(!result.contains("Bearer token"));
        assert!(!result.contains("Basic creds"));
        assert!(!result.contains("session=abc"));
        assert!(!result.contains("api-key-123"));
        assert!(!result.contains("auth-token-456"));

        // Non-sensitive header should be present with actual value
        assert!(result.contains("x-request-id"));
        assert!(result.contains("req-123"));
    }

    #[test]
    fn test_format_headers_with_redaction_disabled() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", "Bearer secret-token".parse().unwrap());
        headers.insert("x-api-key", "api-key-123".parse().unwrap());
        headers.insert("content-type", "application/json".parse().unwrap());

        let result = format_headers_redacted(&headers, true);

        // When redaction is disabled, all headers and values should be present
        assert!(result.contains("authorization"));
        assert!(result.contains("Bearer secret-token"));
        assert!(result.contains("x-api-key"));
        assert!(result.contains("api-key-123"));
        assert!(result.contains("content-type"));
        assert!(result.contains("application/json"));
        // [REDACTED] should NOT be present when redaction is disabled
        assert!(!result.contains("[REDACTED]"));
    }
}
