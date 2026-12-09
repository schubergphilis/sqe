//! Synchronous Quack RPC client.

use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use sqe_quack_wire::arrow_bridge::{data_chunk_to_record_batch, logical_schema_to_arrow};
use sqe_quack_wire::message::{
    decode_message, encode_message, ConnectionRequest, FetchRequest, MessageHeader, MessageType,
    PrepareRequest, QuackMessage,
};
use thiserror::Error;
use url::Url;

use crate::QuackTargetPolicy;

const CONTENT_TYPE: &str = "application/vnd.duckdb";
const CLIENT_DUCKDB_VERSION: &str = "v1.5.3";
const CLIENT_PLATFORM: &str = "sqe-quack-client";
/// Quack protocol version we negotiate. DuckDB 1.5.x speaks version 1.
const QUACK_VERSION: u64 = 1;

/// Errors surfaced by the client. Wraps the underlying transport, codec, and
/// server-side `ErrorResponse` cases.
#[derive(Debug, Error)]
pub enum ClientError {
    #[error("invalid quack URI: {0}")]
    InvalidUri(String),
    #[error("HTTP transport: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("HTTP {status}: {body}")]
    HttpStatus { status: u16, body: String },
    #[error("wire codec: {0}")]
    Wire(#[from] sqe_quack_wire::WireError),
    #[error("unexpected message type from server: {0:?}")]
    UnexpectedMessage(MessageType),
    #[error("server error: {0}")]
    ServerError(String),
    #[error("not connected — call connect() first")]
    NotConnected,
    /// The destination failed [`crate::QuackTargetPolicy::check_destination`].
    /// Raised before any socket is opened.
    #[error("quack destination refused: {0}")]
    DestinationDenied(String),
    /// The decoded result grew past the configured cap.
    #[error("quack result exceeds {cap} bytes (received {seen}); narrow the query or raise quack_client.max_result_bytes")]
    ResultTooLarge { cap: usize, seen: usize },
    /// The wire decoder or the Arrow bridge panicked on the peer's bytes.
    /// The codec is meant to return `WireError` for every malformed input;
    /// this is the last line of defence so a hostile or buggy Quack server
    /// fails one query instead of aborting the coordinator (issue #612).
    #[error("quack response decode panicked ({stage}): {message}")]
    DecodePanic {
        stage: &'static str,
        message: String,
    },
}

/// Run a decode step under `catch_unwind` so a panic in `sqe-quack-wire`
/// surfaces as [`ClientError::DecodePanic`] rather than unwinding into the
/// caller's runtime thread. Only pure decode work runs inside; nothing here
/// holds locks or half-updated client state, so `AssertUnwindSafe` is sound.
fn guard_decode<T>(
    stage: &'static str,
    f: impl FnOnce() -> Result<T, ClientError>,
) -> Result<T, ClientError> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(result) => result,
        Err(payload) => Err(ClientError::DecodePanic {
            stage,
            message: panic_message(payload.as_ref()),
        }),
    }
}

fn panic_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_string()
    }
}

/// Synchronous, single-connection Quack client. Holds the `connection_id`
/// returned by the server handshake and reuses it across queries until
/// [`QuackClient::disconnect`] or drop.
pub struct QuackClient {
    http: reqwest::blocking::Client,
    endpoint: Url,
    connection_id: String,
    next_query_id: u64,
    policy: QuackTargetPolicy,
}

impl QuackClient {
    /// Open a Quack connection to `uri` (form `quack:host[:port]`, optional
    /// `quacks:` for TLS) with no destination restriction. For direct Rust
    /// callers only; anything driven by user SQL must go through
    /// [`QuackClient::connect_with_policy`].
    pub fn connect(uri: &str, token: Option<&str>) -> Result<Self, ClientError> {
        Self::connect_with_policy(uri, token, QuackTargetPolicy::permissive())
    }

    /// Open a Quack connection after `policy` has accepted the destination.
    /// `token` is sent as the `auth_string` in the initial handshake and is
    /// whatever the server's auth provider expects (typically a bearer JWT).
    /// Redirects are never followed, so an allowed host cannot bounce the
    /// coordinator to a disallowed one.
    pub fn connect_with_policy(
        uri: &str,
        token: Option<&str>,
        policy: QuackTargetPolicy,
    ) -> Result<Self, ClientError> {
        let endpoint = parse_quack_uri(uri)?;
        policy.check_destination(&endpoint)?;
        // reqwest is `rustls-no-provider` (no aws-lc C build) and panics at
        // construction without a process default provider; this crate does
        // not link sqe-core's pre-main install, so install ring here.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let http = reqwest::blocking::Client::builder()
            .timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        let mut client = QuackClient {
            http,
            endpoint,
            connection_id: String::new(),
            next_query_id: 1,
            policy,
        };
        client.handshake(token.unwrap_or(""))?;
        Ok(client)
    }

    fn handshake(&mut self, token: &str) -> Result<(), ClientError> {
        let header = MessageHeader {
            r#type: MessageType::ConnectionRequest,
            connection_id: String::new(),
            client_query_id: None,
        };
        let body = QuackMessage::ConnectionRequest(ConnectionRequest {
            auth_string: token.to_string(),
            client_duckdb_version: CLIENT_DUCKDB_VERSION.to_string(),
            client_platform: CLIENT_PLATFORM.to_string(),
            min_supported_quack_version: QUACK_VERSION,
            max_supported_quack_version: QUACK_VERSION,
        });
        let (resp_header, resp_body) = self.send(&header, &body)?;
        match resp_body {
            QuackMessage::ConnectionResponse(_) => {
                self.connection_id = resp_header.connection_id;
                Ok(())
            }
            QuackMessage::ErrorResponse(e) => Err(ClientError::ServerError(e.message)),
            other => Err(ClientError::UnexpectedMessage(other.message_type())),
        }
    }

    /// Run a SQL query, returning every `RecordBatch` the server produces.
    /// Drives the `PrepareRequest` -> drain `FetchRequest`s loop until
    /// `needs_more_fetch` flips false.
    pub fn execute(&mut self, sql: &str) -> Result<ExecuteResult, ClientError> {
        if self.connection_id.is_empty() {
            return Err(ClientError::NotConnected);
        }
        let qid = self.next_query_id;
        self.next_query_id += 1;
        let header = MessageHeader {
            r#type: MessageType::PrepareRequest,
            connection_id: self.connection_id.clone(),
            client_query_id: Some(qid),
        };
        let body = QuackMessage::PrepareRequest(PrepareRequest {
            sql_query: sql.to_string(),
        });
        let (_h, prepare_body) = self.send(&header, &body)?;
        let prepare = match prepare_body {
            QuackMessage::PrepareResponse(r) => r,
            QuackMessage::ErrorResponse(e) => return Err(ClientError::ServerError(e.message)),
            other => return Err(ClientError::UnexpectedMessage(other.message_type())),
        };

        let names = prepare.result_names.clone();
        let schema = logical_schema_to_arrow(&names, &prepare.result_types)?;
        let mut batches: Vec<RecordBatch> = Vec::new();
        // Decoded bytes across every batch of this call; the policy cap is
        // checked as each chunk lands so a hostile or merely huge reply
        // fails early instead of after it has been fully materialised.
        let mut seen_bytes = 0usize;
        for chunk in &prepare.results {
            let batch = guard_decode("prepare chunk to arrow", || {
                Ok(data_chunk_to_record_batch(&names, chunk)?)
            })?;
            self.policy
                .charge(&mut seen_bytes, batch.get_array_memory_size())?;
            batches.push(batch);
        }

        let mut needs_more = prepare.needs_more_fetch;
        let uuid = prepare.result_uuid;
        while needs_more {
            let fetch_header = MessageHeader {
                r#type: MessageType::FetchRequest,
                connection_id: self.connection_id.clone(),
                client_query_id: Some(qid),
            };
            let fetch_body = QuackMessage::FetchRequest(FetchRequest { uuid });
            let (_h, body) = self.send(&fetch_header, &fetch_body)?;
            let fetch = match body {
                QuackMessage::FetchResponse(r) => r,
                QuackMessage::ErrorResponse(e) => return Err(ClientError::ServerError(e.message)),
                other => return Err(ClientError::UnexpectedMessage(other.message_type())),
            };
            for chunk in &fetch.results {
                let batch = guard_decode("fetch chunk to arrow", || {
                    Ok(data_chunk_to_record_batch(&names, chunk)?)
                })?;
                self.policy
                    .charge(&mut seen_bytes, batch.get_array_memory_size())?;
                batches.push(batch);
            }
            // The server flips needs_more_fetch off implicitly via batch_index
            // being None — or it never sets it in the first place for a small
            // result set. The simplest signal: if the fetch yielded zero
            // chunks, we're done.
            needs_more = !fetch.results.is_empty();
        }

        Ok(ExecuteResult {
            names: prepare.result_names,
            schema,
            batches,
        })
    }

    /// Send a `DisconnectMessage` to politely close the session. Drops the
    /// connection_id; further calls to [`Self::execute`] will return
    /// [`ClientError::NotConnected`].
    pub fn disconnect(&mut self) -> Result<(), ClientError> {
        if self.connection_id.is_empty() {
            return Ok(());
        }
        let header = MessageHeader {
            r#type: MessageType::DisconnectMessage,
            connection_id: std::mem::take(&mut self.connection_id),
            client_query_id: None,
        };
        let body = QuackMessage::DisconnectMessage;
        // Best-effort: ignore the response shape — the server replies with
        // either Success or Error, and we don't care which once we're tearing
        // down.
        let _ = self.send(&header, &body)?;
        Ok(())
    }

    fn send(
        &self,
        header: &MessageHeader,
        body: &QuackMessage,
    ) -> Result<(MessageHeader, QuackMessage), ClientError> {
        let bytes = encode_message(header, body);
        let resp = self
            .http
            .post(self.endpoint.clone())
            .header(reqwest::header::CONTENT_TYPE, CONTENT_TYPE)
            .body(bytes)
            .send()?;
        let status = resp.status();
        let payload = resp.bytes()?.to_vec();
        if !status.is_success() {
            return Err(ClientError::HttpStatus {
                status: status.as_u16(),
                body: String::from_utf8_lossy(&payload).into_owned(),
            });
        }
        // The peer controls every byte of `payload`; keep a decoder panic
        // from unwinding into the caller's runtime thread.
        guard_decode("decode_message", || Ok(decode_message(&payload)?))
    }
}

impl Drop for QuackClient {
    fn drop(&mut self) {
        let _ = self.disconnect();
    }
}

/// Result of [`QuackClient::execute`]: column names + the Arrow [`SchemaRef`]
/// derived from `PrepareResponse.result_types` + every batch the server
/// streamed back. The schema is set even when `batches` is empty — useful
/// for downstream consumers (e.g. `QuackTableProvider`) that need to expose
/// a schema before any rows arrive.
#[derive(Debug, Clone)]
pub struct ExecuteResult {
    pub names: Vec<String>,
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
}

fn parse_quack_uri(input: &str) -> Result<Url, ClientError> {
    // Accept `quack:host`, `quack:host:port`, `quacks:host[:port]`, or a
    // fully-qualified `http://host:port/quack` URL. The first three forms
    // are DuckDB's canonical wire URI; the last is what the live server
    // exposes via `quack_serve()`.
    if let Ok(parsed) = Url::parse(input) {
        if parsed.scheme().starts_with("http") {
            return Ok(parsed);
        }
    }
    let (scheme_https, rest) = match input.strip_prefix("quacks:") {
        Some(r) => (true, r),
        None => match input.strip_prefix("quack:") {
            Some(r) => (false, r),
            None => return Err(ClientError::InvalidUri(input.to_string())),
        },
    };
    let (host_port, default_port) = if rest.contains(':') {
        (rest.to_string(), None)
    } else {
        let port = if scheme_https { 443u16 } else { 9494u16 };
        (format!("{rest}:{port}"), Some(port))
    };
    let scheme = if scheme_https { "https" } else { "http" };
    let raw = format!("{scheme}://{host_port}/quack");
    Url::parse(&raw).map_err(|_| {
        ClientError::InvalidUri(format!(
            "could not normalise {input} -> {raw} (default port {default_port:?})"
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guard_decode_turns_panic_into_client_error() {
        // Silence the default hook's stderr spew for this test only; the hook
        // is process-global, so restore it afterwards.
        let previous = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let result: Result<(), ClientError> = guard_decode("unit", || {
            panic!("hostile peer bytes: {}", 42);
        });
        std::panic::set_hook(previous);
        match result {
            Err(ClientError::DecodePanic { stage, message }) => {
                assert_eq!(stage, "unit");
                assert_eq!(message, "hostile peer bytes: 42");
            }
            other => panic!("expected DecodePanic, got {other:?}"),
        }
    }

    #[test]
    fn guard_decode_passes_results_through() {
        assert_eq!(guard_decode("unit", || Ok(7)).unwrap(), 7);
        let err = guard_decode::<()>("unit", || Err(ClientError::NotConnected)).unwrap_err();
        assert!(matches!(err, ClientError::NotConnected));
    }

    #[test]
    fn parse_quack_uri_table() {
        // (label, input, serialised form (None = not asserted; Err rows use
        // `reject`), (scheme, host, port, path) when asserted)
        type Parts = (&'static str, &'static str, u16, &'static str);
        type Case<'a> = (&'a str, &'a str, Option<&'a str>, Option<Parts>, bool);
        let cases: [Case; 5] = [
            (
                "parse_quack_uri_strips_scheme_and_defaults_port",
                "quack:localhost",
                Some("http://localhost:9494/quack"),
                None,
                false,
            ),
            (
                "parse_quack_uri_keeps_explicit_port",
                "quack:127.0.0.1:9495",
                Some("http://127.0.0.1:9495/quack"),
                None,
                false,
            ),
            // The `url` crate normalises the explicit default port (:443 for
            // https) out of the serialised form.
            (
                "parse_quack_uri_accepts_https_via_quacks_scheme",
                "quacks:example.com",
                None,
                Some(("https", "example.com", 443, "/quack")),
                false,
            ),
            (
                "parse_quack_uri_accepts_full_http_url_unchanged",
                "http://localhost:9494/quack",
                Some("http://localhost:9494/quack"),
                None,
                false,
            ),
            (
                "parse_quack_uri_rejects_garbage",
                "not-a-uri",
                None,
                None,
                true,
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, want_str, want_parts, reject) in cases {
            let parsed = parse_quack_uri(input);
            if reject {
                if parsed.is_ok() {
                    failures.push(format!("{label}: {input:?} was accepted"));
                }
                continue;
            }
            let u = match parsed {
                Ok(u) => u,
                Err(e) => {
                    failures.push(format!("{label}: {input:?} rejected: {e}"));
                    continue;
                }
            };
            if let Some(want) = want_str {
                if u.as_str() != want {
                    failures.push(format!("{label}: got {}, want {want}", u.as_str()));
                }
            }
            if let Some((scheme, host, port, path)) = want_parts {
                if u.scheme() != scheme
                    || u.host_str() != Some(host)
                    || u.port_or_known_default() != Some(port)
                    || u.path() != path
                {
                    failures.push(format!("{label}: unexpected parts in {u}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
