use sqe_lineage::event::*;
use sqe_lineage::sink::Sink;
use sqe_lineage::sinks::http::{AuthMode, HttpConfig, HttpSink};
use sqe_lineage::sinks::spool::{SpoolConfig, SpoolSink};
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;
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
async fn spool_passes_through_on_success() {
    let server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;

    let dir = tempdir().unwrap();
    let http = HttpSink::new(HttpConfig {
        endpoint: format!("{}/api/v1/lineage", server.uri()),
        auth: AuthMode::None,
        timeout_ms: 5000,
        retry_attempts: 0,
    })
    .unwrap();

    let spool = SpoolSink::wrap(
        Arc::new(http),
        SpoolConfig {
            path: dir.path().to_path_buf(),
            max_bytes: 10 * 1024 * 1024,
            replay_interval: Duration::from_secs(60),
        },
    );

    spool.send(&dummy_event()).await.unwrap();

    // Spool dir should be empty (or contain only an empty live file)
    let live = dir.path().join("spool.jsonl");
    let live_size = std::fs::metadata(&live).map(|m| m.len()).unwrap_or(0);
    assert_eq!(live_size, 0, "no spool write on success");
}

#[tokio::test]
async fn spool_drops_an_event_larger_than_the_cap() {
    let server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    let dir = tempdir().unwrap();
    let http = HttpSink::new(HttpConfig {
        endpoint: format!("{}/api/v1/lineage", server.uri()),
        auth: AuthMode::None,
        timeout_ms: 5000,
        retry_attempts: 0,
    })
    .unwrap();

    // A cap smaller than one event (~250 bytes serialised). Dropping the
    // oldest cannot make room, so each event is dropped and counted.
    // `sink_outage_chaos_test` covers the drop-oldest policy itself.
    let spool = SpoolSink::wrap(
        Arc::new(http),
        SpoolConfig {
            path: dir.path().to_path_buf(),
            max_bytes: 200,
            replay_interval: Duration::from_secs(60),
        },
    );

    spool.send(&dummy_event()).await.unwrap();
    spool.send(&dummy_event()).await.unwrap();

    let live = dir.path().join("spool.jsonl");
    let spooled = std::fs::read_to_string(&live).unwrap_or_default();
    assert!(spooled.is_empty(), "nothing over the cap is written");
    assert_eq!(spool.dropped_count(), 2);
}
