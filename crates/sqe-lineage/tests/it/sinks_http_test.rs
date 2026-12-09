use sqe_lineage::event::*;
use sqe_lineage::sinks::http::{AuthMode, HttpConfig, HttpSink};
use sqe_lineage::*;
use wiremock::{matchers, Mock, MockServer, ResponseTemplate};

fn dummy_event() -> RunEvent {
    RunEvent {
        eventType: EventType::Start,
        eventTime: "2026-05-08T10:00:00Z".into(),
        producer: "test".into(),
        schemaURL: SCHEMA_URL.into(),
        run: Run::new(uuid::Uuid::nil()),
        job: Job {
            namespace: "sqe".into(),
            name: "query:test".into(),
            facets: Default::default(),
        },
        inputs: vec![],
        outputs: vec![],
    }
}

#[tokio::test]
async fn http_sink_posts_auth_table() {
    // (label, auth mode, Authorization header the mock must see)
    let cases = vec![
        ("http_sink_posts_with_no_auth", AuthMode::None, None),
        (
            "http_sink_posts_with_static_bearer",
            AuthMode::Bearer(sqe_core::SecretString::new("secret".into())),
            Some("Bearer secret"),
        ),
    ];
    for (label, auth, want_header) in cases {
        let server = MockServer::start().await;
        let mut mock = Mock::given(matchers::method("POST")).and(matchers::path("/api/v1/lineage"));
        if let Some(h) = want_header {
            mock = mock.and(matchers::header("Authorization", h));
        }
        mock.respond_with(ResponseTemplate::new(200))
            .expect(1)
            .mount(&server)
            .await;

        let sink = HttpSink::new(HttpConfig {
            endpoint: format!("{}/api/v1/lineage", server.uri()),
            auth,
            timeout_ms: 5000,
            retry_attempts: 1,
        })
        .unwrap();

        sink.send(&dummy_event())
            .await
            .unwrap_or_else(|e| panic!("{label}: send failed: {e:?}"));
    }
}

#[tokio::test]
async fn http_sink_retries_once_on_503_then_succeeds() {
    let server = MockServer::start().await;
    // First call returns 503, then 200
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(503))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;

    let sink = HttpSink::new(HttpConfig {
        endpoint: format!("{}/api/v1/lineage", server.uri()),
        auth: AuthMode::None,
        timeout_ms: 5000,
        retry_attempts: 1,
    })
    .unwrap();

    sink.send(&dummy_event()).await.unwrap();
}

#[tokio::test]
async fn http_sink_returns_error_after_exhausting_retries() {
    let server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(503))
        .mount(&server)
        .await;

    let sink = HttpSink::new(HttpConfig {
        endpoint: format!("{}/api/v1/lineage", server.uri()),
        auth: AuthMode::None,
        timeout_ms: 5000,
        retry_attempts: 0, // no retries; first 503 fails immediately
    })
    .unwrap();

    let err = sink.send(&dummy_event()).await.unwrap_err();
    assert!(matches!(err, SinkError::Http(_)));
}
