//! Failure paths of the Ranger policy store: DDL against a faulty Ranger Admin
//! must refuse and write nothing; bundle faults must deny and never be cached.

use datafusion::logical_expr::Expr;
use datafusion::scalar::ScalarValue;
use sqe_core::config::RangerPolicyConfig;
use sqe_core::{SessionUser, SqeErrorCode};
use sqe_policy::ranger_store::RangerStore;
use sqe_policy::PolicyStore;
use std::collections::HashSet;
use wiremock::matchers::{method, path, query_param};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SENTINEL: &str = "SECRET-BODY-123";
const BUNDLE_PATH: &str = "/service/plugins/secure/policies/download/hive";
const LINK_PATH: &str = "/service/public/v2/api/service/name/hive";
const POLICY_PATH: &str = "/service/public/v2/api/policy";
/// Nothing listens on port 1.
const DEAD: &str = "http://127.0.0.1:1";

fn cfg(url: &str) -> RangerPolicyConfig {
    RangerPolicyConfig {
        url: url.to_string(),
        service_name: "hive".to_string(),
        cache_ttl_secs: 0,
        ..RangerPolicyConfig::default()
    }
}

fn analyst() -> SessionUser {
    SessionUser {
        username: "alice".into(),
        roles: vec!["analyst".into()],
        subject: None,
        email: None,
        groups: vec![],
    }
}

fn create_stmt(sql: &str) -> sqe_sql::policy_ddl::CreatePolicyStatement {
    let parsed = sqe_sql::policy_ddl::try_parse_policy_ddl(sql)
        .unwrap()
        .unwrap();
    let sqe_sql::policy_ddl::PolicyDdlStatement::Create(stmt) = parsed else {
        panic!("expected CREATE POLICY")
    };
    stmt
}

const MASK_SQL: &str = "CREATE POLICY p ON TABLE c.sales.orders COLUMN MASK MASK_NULL \
                        TO ROLE analyst ON COLUMN amount";

/// One way an upstream endpoint can misbehave.
#[derive(Clone, Copy, Debug)]
enum Fault {
    Refused,
    Unauthorized,
    Forbidden,
    NotFound,
    ServerError,
    MalformedJson,
    WrongShape,
}

const FAULTS: [Fault; 7] = [
    Fault::Refused,
    Fault::Unauthorized,
    Fault::Forbidden,
    Fault::NotFound,
    Fault::ServerError,
    Fault::MalformedJson,
    Fault::WrongShape,
];

impl Fault {
    fn response(self) -> Option<ResponseTemplate> {
        Some(match self {
            Fault::Refused => return None,
            Fault::Unauthorized => ResponseTemplate::new(401).set_body_string(SENTINEL),
            Fault::Forbidden => ResponseTemplate::new(403).set_body_string(SENTINEL),
            Fault::NotFound => ResponseTemplate::new(404).set_body_string(SENTINEL),
            Fault::ServerError => ResponseTemplate::new(500).set_body_string(SENTINEL),
            Fault::MalformedJson => {
                ResponseTemplate::new(200).set_body_string(format!("<<{SENTINEL}>>"))
            }
            Fault::WrongShape => ResponseTemplate::new(200).set_body_json(serde_json::json!(
                {"message": SENTINEL}
            )),
        })
    }
}

async fn writes(server: &MockServer) -> usize {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.method != wiremock::http::Method::GET)
        .count()
}

async fn mount_link(server: &MockServer, body: serde_json::Value) {
    Mock::given(method("GET"))
        .and(path(LINK_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

async fn mount_list(server: &MockServer, service: &str, body: serde_json::Value) {
    Mock::given(method("GET"))
        .and(path(POLICY_PATH))
        .and(query_param("serviceName", service))
        .respond_with(ResponseTemplate::new(200).set_body_json(body))
        .mount(server)
        .await;
}

fn assert_refused(err: &sqe_core::SqeError, label: &str) {
    assert_eq!(err.error_code(), SqeErrorCode::ExecutionFailed, "{label}");
    assert!(
        !err.to_string().contains(SENTINEL),
        "{label}: upstream body leaked: {err}"
    );
}

/// A server that answers the service lookup with `fault`, plus the URL to use.
async fn server_with_faulty_link(fault: Fault) -> (Option<MockServer>, String) {
    match fault.response() {
        None => (None, DEAD.to_string()),
        Some(resp) => {
            let server = MockServer::start().await;
            Mock::given(method("GET"))
                .and(path(LINK_PATH))
                .respond_with(resp)
                .mount(&server)
                .await;
            let uri = server.uri();
            (Some(server), uri)
        }
    }
}

#[tokio::test]
async fn ddl_refuses_and_writes_nothing_when_the_service_lookup_is_unusable() {
    let mut failures = Vec::new();
    for fault in FAULTS {
        let (server, url) = server_with_faulty_link(fault).await;
        let store = RangerStore::from_config(&cfg(&url)).unwrap();
        let create = store.create_policy(&create_stmt(MASK_SQL)).await;
        let drop = store
            .drop_policy(&sqe_sql::policy_ddl::DropPolicyStatement {
                name: "p".into(),
                if_exists: true,
            })
            .await;
        for (what, result) in [("create", create), ("drop", drop)] {
            match result {
                Ok(()) => failures.push(format!("{fault:?} {what}: returned Ok")),
                Err(e) => {
                    if e.error_code() != SqeErrorCode::ExecutionFailed
                        || e.to_string().contains(SENTINEL)
                    {
                        failures.push(format!("{fault:?} {what}: {e}"));
                    }
                }
            }
        }
        if let Some(server) = server {
            let n = writes(&server).await;
            if n != 0 {
                failures.push(format!("{fault:?}: {n} write(s) issued"));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn a_service_without_a_component_type_is_refused() {
    let bodies = [
        serde_json::json!({}),
        serde_json::json!({"type": ""}),
        serde_json::json!({"type": 7}),
        serde_json::json!({"tagService": "hive_tag"}),
    ];
    for body in bodies {
        let server = MockServer::start().await;
        mount_link(&server, body.clone()).await;
        let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
        let err = store
            .create_policy(&create_stmt(MASK_SQL))
            .await
            .expect_err(&format!("{body} must be refused"));
        assert_refused(&err, &body.to_string());
        assert!(err.to_string().contains("omitted its type"), "{err}");
        assert_eq!(writes(&server).await, 0, "{body}");
    }
}

#[tokio::test]
async fn ddl_refuses_and_writes_nothing_when_the_policy_list_is_unusable() {
    let mut failures = Vec::new();
    for fault in FAULTS {
        let (server, url) = match fault.response() {
            None => {
                // The lookup works, the list endpoint is unreachable: use a
                // server that answers the lookup only after we point the list
                // at a dead host is impossible, so refuse at the lookup too.
                (None, DEAD.to_string())
            }
            Some(resp) => {
                let server = MockServer::start().await;
                mount_link(
                    &server,
                    serde_json::json!({"type": "hive", "tagService": "hive_tag"}),
                )
                .await;
                Mock::given(method("GET"))
                    .and(path(POLICY_PATH))
                    .respond_with(resp)
                    .mount(&server)
                    .await;
                let uri = server.uri();
                (Some(server), uri)
            }
        };
        let store = RangerStore::from_config(&cfg(&url)).unwrap();
        let create = store.create_policy(&create_stmt(MASK_SQL)).await;
        let drop = store
            .drop_policy(&sqe_sql::policy_ddl::DropPolicyStatement {
                name: "p".into(),
                if_exists: true,
            })
            .await;
        for (what, result) in [("create", create), ("drop", drop)] {
            match result {
                Ok(()) => failures.push(format!("{fault:?} {what}: returned Ok")),
                Err(e) => {
                    if e.error_code() != SqeErrorCode::ExecutionFailed
                        || e.to_string().contains(SENTINEL)
                    {
                        failures.push(format!("{fault:?} {what}: {e}"));
                    }
                }
            }
        }
        if let Some(server) = server {
            let n = writes(&server).await;
            if n != 0 {
                failures.push(format!("{fault:?}: {n} write(s) issued"));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[tokio::test]
async fn a_failing_tag_service_policy_list_aborts_a_drop_before_any_delete() {
    let server = MockServer::start().await;
    mount_link(
        &server,
        serde_json::json!({"type": "hive", "tagService": "hive_tag"}),
    )
    .await;
    mount_list(
        &server,
        "hive",
        serde_json::json!([{"id": 42, "name": "p"}]),
    )
    .await;
    Mock::given(method("GET"))
        .and(path(POLICY_PATH))
        .and(query_param("serviceName", "hive_tag"))
        .respond_with(ResponseTemplate::new(500).set_body_string(SENTINEL))
        .mount(&server)
        .await;

    let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
    let err = store
        .drop_policy(&sqe_sql::policy_ddl::DropPolicyStatement {
            name: "p".into(),
            if_exists: false,
        })
        .await
        .expect_err("a half-visible policy set must not be dropped");
    assert_refused(&err, "tag list 500");
    assert_eq!(writes(&server).await, 0);
}

#[tokio::test]
async fn a_refused_policy_mutation_fails_the_statement() {
    for status in [401u16, 403, 409, 500] {
        let server = MockServer::start().await;
        mount_link(&server, serde_json::json!({"type": "hive"})).await;
        mount_list(&server, "hive", serde_json::json!([])).await;
        Mock::given(method("POST"))
            .and(path(POLICY_PATH))
            .respond_with(ResponseTemplate::new(status))
            .mount(&server)
            .await;
        let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
        let err = store
            .create_policy(&create_stmt(MASK_SQL))
            .await
            .expect_err(&format!("HTTP {status} must fail the CREATE"));
        assert_eq!(err.error_code(), SqeErrorCode::ExecutionFailed);
        assert!(err.to_string().contains(&status.to_string()), "{err}");
    }
}

#[tokio::test]
async fn a_refused_policy_delete_fails_the_statement() {
    let server = MockServer::start().await;
    mount_link(&server, serde_json::json!({"type": "hive"})).await;
    mount_list(
        &server,
        "hive",
        serde_json::json!([{"id": 42, "name": "p"}]),
    )
    .await;
    Mock::given(method("DELETE"))
        .and(path(format!("{POLICY_PATH}/42")))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
    let err = store
        .drop_policy(&sqe_sql::policy_ddl::DropPolicyStatement {
            name: "p".into(),
            if_exists: false,
        })
        .await
        .expect_err("a failed DELETE must not read as success");
    assert!(err.to_string().contains("500"), "{err}");
}

#[tokio::test]
async fn a_failed_policy_mutation_does_not_echo_the_upstream_body() {
    let server = MockServer::start().await;
    mount_link(&server, serde_json::json!({"type": "hive"})).await;
    mount_list(&server, "hive", serde_json::json!([])).await;
    Mock::given(method("POST"))
        .and(path(POLICY_PATH))
        .respond_with(ResponseTemplate::new(500).set_body_string(SENTINEL))
        .mount(&server)
        .await;
    let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
    let err = store
        .create_policy(&create_stmt(MASK_SQL))
        .await
        .expect_err("500 must fail");
    assert!(!err.to_string().contains(SENTINEL), "{err}");
}

#[tokio::test]
async fn create_without_or_replace_refuses_an_existing_policy() {
    let server = MockServer::start().await;
    mount_link(&server, serde_json::json!({"type": "hive"})).await;
    mount_list(
        &server,
        "hive",
        serde_json::json!([{"id": 41, "name": "p"}]),
    )
    .await;
    let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
    let err = store
        .create_policy(&create_stmt(MASK_SQL))
        .await
        .expect_err("must not overwrite");
    assert!(err.to_string().contains("CREATE OR REPLACE"), "{err}");
    assert_eq!(writes(&server).await, 0);
}

#[tokio::test]
async fn dropping_a_missing_policy_errors_unless_if_exists() {
    for (if_exists, ok) in [(false, false), (true, true)] {
        let server = MockServer::start().await;
        mount_link(&server, serde_json::json!({"type": "hive"})).await;
        mount_list(&server, "hive", serde_json::json!([])).await;
        let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
        let result = store
            .drop_policy(&sqe_sql::policy_ddl::DropPolicyStatement {
                name: "p".into(),
                if_exists,
            })
            .await;
        assert_eq!(result.is_ok(), ok, "if_exists={if_exists}: {result:?}");
        if let Err(e) = result {
            assert!(e.to_string().contains("not found"), "{e}");
        }
        assert_eq!(writes(&server).await, 0);
    }
}

#[tokio::test]
async fn a_table_policy_needs_a_schema_qualified_name() {
    let server = MockServer::start().await;
    mount_link(&server, serde_json::json!({"type": "hive"})).await;
    mount_list(&server, "hive", serde_json::json!([])).await;
    let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
    let err = store
        .create_policy(&create_stmt(
            "CREATE POLICY p ON TABLE orders COLUMN MASK MASK_NULL \
             TO ROLE analyst ON COLUMN amount",
        ))
        .await
        .expect_err("a bare table name cannot name a Ranger resource");
    assert!(err.to_string().contains("<schema>.<table>"), "{err}");
    assert_eq!(writes(&server).await, 0);
}

#[tokio::test]
async fn a_catalog_scoped_store_refuses_a_two_part_name() {
    let server = MockServer::start().await;
    mount_link(&server, serde_json::json!({"type": "hive"})).await;
    mount_list(&server, "hive", serde_json::json!([])).await;
    let config = RangerPolicyConfig {
        catalog_scoped: true,
        ..cfg(&server.uri())
    };
    let store = RangerStore::from_config(&config).unwrap();
    let err = store
        .create_policy(&create_stmt(
            "CREATE POLICY p ON TABLE sales.orders COLUMN MASK MASK_NULL \
             TO ROLE analyst ON COLUMN amount",
        ))
        .await
        .expect_err("two-part name must be refused when catalog_scoped");
    assert!(err.to_string().contains("catalog_scoped"), "{err}");
    assert_eq!(writes(&server).await, 0);
}

fn is_deny(e: &Expr) -> bool {
    matches!(e, Expr::Literal(ScalarValue::Boolean(Some(false)), _))
}

#[tokio::test]
async fn bundle_faults_deny_and_are_never_cached() {
    // Every fault must fail `resolve`, deny every tagged row, and leave no
    // permissive entry behind: the next call must reach the network again.
    for fault in FAULTS {
        if matches!(fault, Fault::WrongShape) {
            // Covered by `a_json_object_without_policies_is_not_an_empty_bundle`.
            continue;
        }
        let (server, url) = match fault.response() {
            None => (None, DEAD.to_string()),
            Some(resp) => {
                let server = MockServer::start().await;
                Mock::given(method("GET"))
                    .and(path(BUNDLE_PATH))
                    .respond_with(resp)
                    .mount(&server)
                    .await;
                let uri = server.uri();
                (Some(server), uri)
            }
        };
        let config = RangerPolicyConfig {
            cache_ttl_secs: 60,
            // Keep the breaker out of the way so each call really fetches.
            breaker_failure_threshold: 1000,
            ..cfg(&url)
        };
        let store = RangerStore::from_config(&config).unwrap();
        for _ in 0..2 {
            let err = store
                .resolve(&analyst(), "orders", "sales")
                .await
                .expect_err(&format!("{fault:?}: resolve must fail closed"));
            assert_eq!(err.error_code(), SqeErrorCode::ExecutionFailed, "{fault:?}");
            assert!(!err.to_string().contains(SENTINEL), "{fault:?}: {err}");

            let tags: HashSet<String> = ["PII".to_string()].into_iter().collect();
            let (masks, filters, _) = store.resolve_tags(&analyst(), &tags).await;
            assert!(masks.is_empty(), "{fault:?}");
            assert!(
                filters.len() == 1 && is_deny(&filters[0]),
                "{fault:?}: tags must deny, got {filters:?}"
            );
        }
        if let Some(server) = server {
            let n = server.received_requests().await.unwrap().len();
            assert_eq!(n, 4, "{fault:?}: a failed download must not be cached");
        }
    }
}

#[tokio::test]
async fn a_bundle_with_the_wrong_shape_for_its_policies_is_refused() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(BUNDLE_PATH))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"policies": SENTINEL})),
        )
        .mount(&server)
        .await;
    let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
    let err = store
        .resolve(&analyst(), "orders", "sales")
        .await
        .expect_err("a bundle whose policies are not a list must be refused");
    assert!(err.to_string().contains("parse"), "{err}");
}

#[tokio::test]
async fn with_caching_off_an_outage_after_a_good_download_denies() {
    // First download succeeds; once it is dropped from the cache window the
    // store must not turn a later outage into an allow: with ttl 0 nothing is
    // retained, so the failing second download denies.
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(BUNDLE_PATH))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"policyVersion": 1, "policies": []})),
        )
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(BUNDLE_PATH))
        .respond_with(ResponseTemplate::new(500))
        .with_priority(2)
        .mount(&server)
        .await;
    let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
    store
        .resolve(&analyst(), "orders", "sales")
        .await
        .expect("first download succeeds");
    assert!(
        store.resolve(&analyst(), "orders", "sales").await.is_err(),
        "with caching off a later outage must deny"
    );
}

#[tokio::test]
async fn an_unparseable_tag_row_filter_denies_instead_of_dropping_the_filter() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(BUNDLE_PATH))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "policyVersion": 1,
            "policies": [],
            "tagPolicies": {"serviceName": "tag", "policies": [{
                "id": 9, "policyType": 2, "isEnabled": true,
                "resources": {"tag": {"values": ["PII"]}},
                "rowFilterPolicyItems": [{
                    "roles": ["analyst"],
                    "rowFilterInfo": {"filterExpr": "region = = ((("}
                }]
            }]}
        })))
        .mount(&server)
        .await;
    let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
    let tags: HashSet<String> = ["PII".to_string()].into_iter().collect();
    let (masks, filters, _) = store.resolve_tags(&analyst(), &tags).await;
    assert!(masks.is_empty());
    assert!(
        !filters.is_empty() && filters.iter().all(is_deny),
        "an unparseable filter must deny, got {filters:?}"
    );
}

// A 200 JSON object without `policies` once read as an empty bundle: no row
// filters and no masks, failing open.
#[tokio::test]
async fn a_json_object_without_policies_is_not_an_empty_bundle() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(BUNDLE_PATH))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(serde_json::json!({"message": SENTINEL})),
        )
        .mount(&server)
        .await;
    let store = RangerStore::from_config(&cfg(&server.uri())).unwrap();
    let result = store.resolve(&analyst(), "orders", "sales").await;
    assert!(
        result.is_err(),
        "a bundle with no `policies` key must be refused, got {result:?}"
    );
}
