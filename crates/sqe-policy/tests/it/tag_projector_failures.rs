//! Failure paths of the Ranger tag projector: a failed import or read is an
//! error, never a silent success, and the follow-up delete never runs after a
//! failed add (a delete first would unmask the column in between).

use sqe_core::config::RangerPolicyConfig;
use sqe_core::SqeErrorCode;
use sqe_policy::tag_projector::{ColumnTags, RangerTagProjector, TagProjector, TagTableKey};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SENTINEL: &str = "SECRET-BODY-123";
const IMPORT: &str = "/service/tags/importservicetags";
const DOWNLOAD: &str = "/service/tags/secure/download/hive";
/// Nothing listens on port 1.
const DEAD: &str = "http://127.0.0.1:1";

fn projector(url: &str) -> RangerTagProjector {
    RangerTagProjector::new(&RangerPolicyConfig {
        url: url.to_string(),
        service_name: "hive".to_string(),
        ..RangerPolicyConfig::default()
    })
    .unwrap()
}

fn tags(pairs: &[(&str, &[&str])]) -> ColumnTags {
    pairs
        .iter()
        .map(|(c, t)| {
            (
                (*c).to_string(),
                t.iter().map(|x| (*x).to_string()).collect(),
            )
        })
        .collect()
}

fn key() -> TagTableKey {
    TagTableKey::new("sales", "orders")
}

async fn imports(server: &MockServer) -> usize {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method == wiremock::http::Method::PUT)
        .count()
}

#[tokio::test]
async fn a_failed_import_is_an_error_for_every_failure_kind() {
    let statuses = [401u16, 403, 404, 500];
    let mut failures = Vec::new();
    for status in statuses {
        let server = MockServer::start().await;
        Mock::given(method("PUT"))
            .and(path(IMPORT))
            .respond_with(ResponseTemplate::new(status))
            .mount(&server)
            .await;
        let p = projector(&server.uri());
        let (new_tags, table_tags) = (tags(&[("ssn", &["pii"])]), ["pii".to_string()]);
        let col = p.project(&key(), &ColumnTags::new(), &new_tags).await;
        let table = p.project_table_level(&key(), &[], &table_tags).await;
        for (what, result) in [("column", col), ("table", table)] {
            match result {
                Ok(()) => failures.push(format!("HTTP {status} {what}: returned Ok")),
                Err(e) => {
                    if e.error_code() != SqeErrorCode::ExecutionFailed
                        || !e.to_string().contains(&status.to_string())
                    {
                        failures.push(format!("HTTP {status} {what}: {e}"));
                    }
                }
            }
        }
    }
    // Connection refused.
    let p = projector(DEAD);
    assert!(p
        .project(&key(), &ColumnTags::new(), &tags(&[("ssn", &["pii"])]))
        .await
        .is_err());
    assert!(p
        .project_table_level(&key(), &[], &["pii".to_string()])
        .await
        .is_err());
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn a_failed_add_stops_before_the_delete() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(IMPORT))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let p = projector(&server.uri());
    // `ssn` is re-tagged (add) and `old` loses its last tag (delete).
    let err = p
        .project(
            &key(),
            &tags(&[("old", &["pii"]), ("ssn", &["a"])]),
            &tags(&[("ssn", &["pii"])]),
        )
        .await
        .expect_err("a failed add must fail the statement");
    assert!(err.to_string().contains("500"), "{err}");
    assert_eq!(
        imports(&server).await,
        1,
        "the delete must not run after a failed add"
    );
}

#[tokio::test]
async fn a_failed_delete_is_an_error() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(IMPORT))
        .respond_with(ResponseTemplate::new(204))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .and(path(IMPORT))
        .respond_with(ResponseTemplate::new(500))
        .with_priority(2)
        .mount(&server)
        .await;
    let p = projector(&server.uri());
    let err = p
        .project(
            &key(),
            &tags(&[("old", &["pii"]), ("ssn", &["a"])]),
            &tags(&[("ssn", &["pii"])]),
        )
        .await
        .expect_err("a failed delete must fail the statement");
    assert!(err.to_string().contains("500"), "{err}");
    assert_eq!(imports(&server).await, 2);
}

#[tokio::test]
async fn reading_held_tags_errors_rather_than_answering_empty() {
    let mut failures = Vec::new();
    let cases: [(&str, ResponseTemplate); 6] = [
        ("401", ResponseTemplate::new(401).set_body_string(SENTINEL)),
        ("403", ResponseTemplate::new(403).set_body_string(SENTINEL)),
        ("404", ResponseTemplate::new(404).set_body_string(SENTINEL)),
        ("500", ResponseTemplate::new(500).set_body_string(SENTINEL)),
        (
            "malformed",
            ResponseTemplate::new(200).set_body_string(format!("<<{SENTINEL}>>")),
        ),
        (
            "truncated",
            ResponseTemplate::new(200).set_body_string(r#"{"serviceResources": ["#),
        ),
    ];
    for (label, resp) in cases {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(DOWNLOAD))
            .respond_with(resp)
            .mount(&server)
            .await;
        match projector(&server.uri()).held_table_level(&key()).await {
            Ok(held) => failures.push(format!("{label}: Ok({held:?}), must be an error")),
            Err(e) => {
                if e.error_code() != SqeErrorCode::ExecutionFailed
                    || e.to_string().contains(SENTINEL)
                {
                    failures.push(format!("{label}: {e}"));
                }
            }
        }
    }
    assert!(
        projector(DEAD).held_table_level(&key()).await.is_err(),
        "connection refused"
    );
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn a_service_without_a_tag_store_holds_nothing() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(DOWNLOAD))
        .respond_with(ResponseTemplate::new(204))
        .mount(&server)
        .await;
    let held = projector(&server.uri())
        .held_table_level(&key())
        .await
        .expect("204 means an empty tag store");
    assert!(held.is_empty());
}

#[tokio::test]
async fn a_failed_import_does_not_echo_the_upstream_body() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(IMPORT))
        .respond_with(ResponseTemplate::new(500).set_body_string(SENTINEL))
        .mount(&server)
        .await;
    let err = projector(&server.uri())
        .project(&key(), &ColumnTags::new(), &tags(&[("ssn", &["pii"])]))
        .await
        .expect_err("500 must fail");
    assert!(!err.to_string().contains(SENTINEL), "{err}");
}
