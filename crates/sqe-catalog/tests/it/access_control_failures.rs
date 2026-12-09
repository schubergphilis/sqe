//! Failure paths of the platform access-control client: every endpoint must
//! turn a refusal, an outage or a wrong-shaped answer into an error, never into
//! an empty list or an `allowed: true`.

use sqe_catalog::access_control::{
    AccessControlClient, CheckAccessRequest, GrantRequest, ShowGrantsParams,
};
use sqe_core::SqeErrorCode;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SENTINEL: &str = "SECRET-BODY-123";
const TOKEN: &str = "TOKEN-ABC-789";
/// Nothing listens on port 1.
const DEAD: &str = "http://127.0.0.1:1/access";

fn grant() -> GrantRequest {
    GrantRequest {
        privilege: "SELECT".into(),
        catalog: Some("c".into()),
        namespace: Some("s".into()),
        table: Some("t".into()),
        grantee_type: "ROLE".into(),
        grantee_name: "analyst".into(),
        effect: None,
    }
}

fn show() -> ShowGrantsParams {
    ShowGrantsParams {
        catalog: None,
        namespace: None,
        table: None,
        grantee_type: None,
        grantee_name: None,
    }
}

fn check() -> CheckAccessRequest {
    CheckAccessRequest {
        user: "alice".into(),
        privilege: "SELECT".into(),
        catalog: Some("c".into()),
        namespace: Some("s".into()),
        table: Some("t".into()),
    }
}

/// Every endpoint, as (verb path, HTTP method, call). The call returns
/// `Ok(())` when the client reported success, so a fail-open client is caught
/// by one predicate.
async fn call(client: &AccessControlClient, endpoint: &str) -> sqe_core::Result<String> {
    match endpoint {
        "grant" => client.grant(TOKEN, &grant()).await.map(|()| "ok".into()),
        "revoke" => client.revoke(TOKEN, &grant()).await.map(|()| "ok".into()),
        "grants" => client
            .show_grants(TOKEN, &show())
            .await
            .map(|v| format!("{} entries", v.len())),
        "effective" => client
            .show_effective(TOKEN, "alice")
            .await
            .map(|v| format!("{} entries", v.len())),
        "check" => client
            .check_access(TOKEN, &check())
            .await
            .map(|r| format!("allowed={}", r.allowed)),
        other => panic!("unknown endpoint {other}"),
    }
}

const ENDPOINTS: [(&str, &str); 5] = [
    ("grant", "POST"),
    ("revoke", "POST"),
    ("grants", "GET"),
    ("effective", "GET"),
    ("check", "POST"),
];

#[tokio::test]
async fn every_endpoint_errors_on_a_refusal_or_an_outage() {
    let statuses = [401u16, 403, 404, 500];
    let mut failures = Vec::new();
    for (endpoint, verb) in ENDPOINTS {
        for status in statuses {
            let server = MockServer::start().await;
            Mock::given(method(verb))
                .and(path(format!("/access/{endpoint}")))
                .respond_with(ResponseTemplate::new(status))
                .mount(&server)
                .await;
            let client = AccessControlClient::new(&format!("{}/access", server.uri())).unwrap();
            match call(&client, endpoint).await {
                Ok(answer) => failures.push(format!("{endpoint} HTTP {status}: {answer}")),
                Err(e) => {
                    if e.error_code() != SqeErrorCode::ExecutionFailed
                        || !e.to_string().contains(&status.to_string())
                    {
                        failures.push(format!("{endpoint} HTTP {status}: {e}"));
                    }
                }
            }
        }
        let client = AccessControlClient::new(DEAD).unwrap();
        if let Ok(answer) = call(&client, endpoint).await {
            failures.push(format!("{endpoint} refused: {answer}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn read_endpoints_error_on_malformed_or_wrong_shaped_json() {
    let bodies: [(&str, ResponseTemplate); 4] = [
        (
            "malformed",
            ResponseTemplate::new(200).set_body_string(format!("<<{SENTINEL}>>")),
        ),
        (
            "object where a list is expected",
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"message": SENTINEL})),
        ),
        (
            "entries missing required fields",
            ResponseTemplate::new(200).set_body_json(serde_json::json!([{"privilege": "SELECT"}])),
        ),
        ("empty body", ResponseTemplate::new(200)),
    ];
    let mut failures = Vec::new();
    for (label, resp) in &bodies {
        for (endpoint, verb) in [("grants", "GET"), ("effective", "GET")] {
            let server = MockServer::start().await;
            Mock::given(method(verb))
                .and(path(format!("/access/{endpoint}")))
                .respond_with(resp.clone())
                .mount(&server)
                .await;
            let client = AccessControlClient::new(&format!("{}/access", server.uri())).unwrap();
            match call(&client, endpoint).await {
                Ok(answer) => failures.push(format!("{endpoint} {label}: {answer}")),
                Err(e) => {
                    if e.error_code() != SqeErrorCode::ExecutionFailed
                        || e.to_string().contains(SENTINEL)
                    {
                        failures.push(format!("{endpoint} {label}: {e}"));
                    }
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn check_access_never_reads_a_malformed_answer_as_allowed() {
    let bodies: [(&str, serde_json::Value); 4] = [
        ("no allowed field", serde_json::json!({"reason": "x"})),
        (
            "allowed as a string",
            serde_json::json!({"allowed": "true"}),
        ),
        ("allowed null", serde_json::json!({"allowed": null})),
        ("a list", serde_json::json!([{"allowed": true}])),
    ];
    for (label, body) in bodies {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/access/check"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&server)
            .await;
        let client = AccessControlClient::new(&format!("{}/access", server.uri())).unwrap();
        let result = client.check_access(TOKEN, &check()).await;
        assert!(result.is_err(), "{label}: got {result:?}");
    }
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/access/check"))
        .respond_with(ResponseTemplate::new(200).set_body_string("<<not json>>"))
        .mount(&server)
        .await;
    let client = AccessControlClient::new(&format!("{}/access", server.uri())).unwrap();
    assert!(client.check_access(TOKEN, &check()).await.is_err());
}

#[tokio::test]
async fn the_bearer_token_is_sent_but_never_appears_in_an_error() {
    let mut failures = Vec::new();
    for (endpoint, verb) in ENDPOINTS {
        let server = MockServer::start().await;
        Mock::given(method(verb))
            .and(path(format!("/access/{endpoint}")))
            .and(header("authorization", format!("Bearer {TOKEN}").as_str()))
            .respond_with(ResponseTemplate::new(500))
            .expect(1)
            .mount(&server)
            .await;
        let client = AccessControlClient::new(&format!("{}/access", server.uri())).unwrap();
        let err = call(&client, endpoint).await.expect_err("500 must fail");
        if err.to_string().contains(TOKEN) {
            failures.push(format!("{endpoint}: token in error: {err}"));
        }
        let dead = AccessControlClient::new(DEAD).unwrap();
        let err = call(&dead, endpoint).await.expect_err("refused must fail");
        if err.to_string().contains(TOKEN) {
            failures.push(format!("{endpoint} refused: token in error: {err}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn a_failed_call_does_not_echo_the_upstream_body() {
    let mut failures = Vec::new();
    for (endpoint, verb) in ENDPOINTS {
        let server = MockServer::start().await;
        Mock::given(method(verb))
            .and(path(format!("/access/{endpoint}")))
            .respond_with(ResponseTemplate::new(500).set_body_string(SENTINEL))
            .mount(&server)
            .await;
        let client = AccessControlClient::new(&format!("{}/access", server.uri())).unwrap();
        let err = call(&client, endpoint).await.expect_err("500 must fail");
        if err.to_string().contains(SENTINEL) {
            failures.push(format!("{endpoint}: {err}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
