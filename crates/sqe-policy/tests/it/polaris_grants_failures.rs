//! Failure paths of `PolarisGrantBackend` against a misbehaving Polaris.
//!
//! Every case asks whether the statement FAILS CLOSED: an error with the expected
//! variant, no later step of the multi-call chain attempted, no upstream body in
//! the message (Polaris bodies can name internal roles and catalogs, AUTH-06), and
//! no permissive answer from `CHECK ACCESS`.

use sqe_core::SqeErrorCode;
use sqe_policy::grants::polaris::PolarisGrantBackend;
use sqe_policy::grants::{
    AccessCheck, GrantBackend, GrantFilter, GrantStatement, Grantee, RevokeStatement,
};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SENTINEL: &str = "SECRET-BODY-123";
const MGMT: &str = "/api/management/v1";
const TOKEN_PATH: &str = "/api/catalog/v1/oauth/tokens";

fn backend(server_uri: &str) -> PolarisGrantBackend {
    PolarisGrantBackend::new(&format!("{server_uri}{MGMT}"), None, None).unwrap()
}

fn backend_with_service_creds(server_uri: &str) -> PolarisGrantBackend {
    PolarisGrantBackend::new(
        &format!("{server_uri}{MGMT}"),
        Some("svc-id".to_string()),
        Some("svc-secret".to_string()),
    )
    .unwrap()
}

/// A URL nothing listens on. Port 1 is privileged and never handed out as an
/// ephemeral port, so a dropped-then-reused mock server port cannot answer it.
async fn dead_uri() -> String {
    "http://127.0.0.1:1".to_string()
}

fn grant_stmt() -> GrantStatement {
    GrantStatement {
        privilege: "SELECT".to_string(),
        catalog: Some("wh".to_string()),
        namespace: Some("sales".to_string()),
        table: Some("orders".to_string()),
        grantee: Grantee::Role("analyst".to_string()),
        grantor: Some("carol".to_string()),
        with_grant_option: false,
        object: Default::default(),
        grantor_is_admin: false,
    }
}

fn revoke_stmt() -> RevokeStatement {
    RevokeStatement {
        privilege: "SELECT".to_string(),
        catalog: Some("wh".to_string()),
        namespace: Some("sales".to_string()),
        table: Some("orders".to_string()),
        grantee: Grantee::Role("analyst".to_string()),
        grantor: Some("carol".to_string()),
        object: Default::default(),
        grantor_is_admin: false,
    }
}

fn leaky(status: u16) -> ResponseTemplate {
    ResponseTemplate::new(status).set_body_string(format!("internal role {SENTINEL}"))
}

fn ok_json() -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(serde_json::json!({}))
}

async fn requests(server: &MockServer) -> Vec<(String, String)> {
    server
        .received_requests()
        .await
        .unwrap_or_default()
        .iter()
        .map(|r| (r.method.to_string(), r.url.path().to_string()))
        .collect()
}

// ── service token ────────────────────────────────────────────────────────────

/// The client-credentials token endpoint fails. The statement is refused with an
/// `Auth` error, the management API is never called, and the IdP body stays out of
/// the message (#202).
#[tokio::test]
async fn a_failing_service_token_fetch_refuses_the_statement() {
    let cases: [(&str, Option<ResponseTemplate>); 5] = [
        ("401", Some(leaky(401))),
        ("500", Some(leaky(500))),
        (
            "200 not json",
            Some(ResponseTemplate::new(200).set_body_string(format!("<html>{SENTINEL}</html>"))),
        ),
        (
            "200 without access_token",
            Some(
                ResponseTemplate::new(200)
                    .set_body_json(serde_json::json!({"error": SENTINEL, "token_type": "bearer"})),
            ),
        ),
        ("connection refused", None),
    ];
    for (case, response) in cases {
        let (server, uri) = match response {
            Some(r) => {
                let s = MockServer::start().await;
                Mock::given(method("POST"))
                    .and(path(TOKEN_PATH))
                    .respond_with(r)
                    .mount(&s)
                    .await;
                Mock::given(wiremock::matchers::any())
                    .respond_with(ok_json())
                    .mount(&s)
                    .await;
                let u = s.uri();
                (Some(s), u)
            }
            None => (None, dead_uri().await),
        };
        let b = backend_with_service_creds(&uri);

        let results = [
            ("grant", b.grant("user-jwt", &grant_stmt()).await.err()),
            ("revoke", b.revoke("user-jwt", &revoke_stmt()).await.err()),
            (
                "show_grants",
                b.show_grants(
                    "user-jwt",
                    &GrantFilter::OnResource {
                        catalog: Some("wh".into()),
                        namespace: None,
                        table: None,
                    },
                )
                .await
                .err(),
            ),
            (
                "show_effective",
                b.show_effective("user-jwt", "alice").await.err(),
            ),
        ];
        for (what, err) in results {
            let err = err.unwrap_or_else(|| panic!("{what}, {case}: must be refused"));
            assert!(
                matches!(err, sqe_core::SqeError::Auth(_)),
                "{what}, {case}: want Auth, got {err:?}"
            );
            assert!(
                !err.to_string().contains(SENTINEL),
                "{what}, {case}: IdP body leaked into: {err}"
            );
        }
        if let Some(s) = server {
            assert!(
                requests(&s).await.iter().all(|(_, p)| p == TOKEN_PATH),
                "{case}: the management API was called without a token"
            );
        }
    }
}

/// A failed token fetch must not poison the cache: the next call fetches again
/// and succeeds once the IdP recovers.
#[tokio::test]
async fn a_failed_token_fetch_is_not_cached() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(TOKEN_PATH))
        .respond_with(leaky(500))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(TOKEN_PATH))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"access_token": "svc-tok", "expires_in": 3600})),
        )
        .with_priority(2)
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ok_json())
        .mount(&server)
        .await;
    let b = backend_with_service_creds(&server.uri());

    b.revoke("u", &revoke_stmt())
        .await
        .expect_err("first call hits the failing IdP");
    b.revoke("u", &revoke_stmt())
        .await
        .expect("second call must fetch a fresh token and succeed");

    let tokens = requests(&server)
        .await
        .iter()
        .filter(|(_, p)| p == TOKEN_PATH)
        .count();
    assert_eq!(tokens, 2, "the failure must not have been cached");
}

/// A token whose advertised lifetime is inside the safety margin is never reused:
/// a cached credential must not outlive the IdP's word.
#[tokio::test]
async fn a_token_expiring_inside_the_safety_margin_is_not_reused() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(TOKEN_PATH))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"access_token": "svc-tok", "expires_in": 5})),
        )
        .mount(&server)
        .await;
    Mock::given(method("DELETE"))
        .respond_with(ok_json())
        .mount(&server)
        .await;
    let b = backend_with_service_creds(&server.uri());
    b.revoke("u", &revoke_stmt()).await.unwrap();
    b.revoke("u", &revoke_stmt()).await.unwrap();
    let tokens = requests(&server)
        .await
        .iter()
        .filter(|(_, p)| p == TOKEN_PATH)
        .count();
    assert_eq!(tokens, 2, "a 5s token with a 30s margin must be refetched");
}

// ── GRANT chain ─────────────────────────────────────────────────────────────

/// GRANT is three calls. Whichever one fails, the statement fails with
/// `ExecutionFailed`, names the HTTP status but not the body, and the remaining
/// calls are not attempted (an assignment without its grant is a partial state).
#[tokio::test]
async fn grant_stops_at_the_first_failing_step() {
    // (case, step that fails, response)
    #[derive(Clone, Copy, PartialEq)]
    enum Step {
        CreateRole,
        PutGrant,
        Assign,
    }
    let cases: [(&str, Step, Option<u16>); 7] = [
        ("create role 403", Step::CreateRole, Some(403)),
        ("create role 500", Step::CreateRole, Some(500)),
        ("put grant 404", Step::PutGrant, Some(404)),
        ("put grant 500", Step::PutGrant, Some(500)),
        ("assign 403", Step::Assign, Some(403)),
        ("assign 500", Step::Assign, Some(500)),
        ("create role unreachable", Step::CreateRole, None),
    ];
    for (case, step, status) in cases {
        let (server, uri) = match status {
            None => (None, dead_uri().await),
            Some(code) => {
                let s = MockServer::start().await;
                let pick = |this: Step| if this == step { leaky(code) } else { ok_json() };
                let create = pick(Step::CreateRole);
                let put = pick(Step::PutGrant);
                let assign = pick(Step::Assign);
                Mock::given(method("POST"))
                    .and(path(format!("{MGMT}/catalogs/wh/catalog-roles")))
                    .respond_with(create)
                    .mount(&s)
                    .await;
                Mock::given(method("PUT"))
                    .and(path(format!(
                        "{MGMT}/catalogs/wh/catalog-roles/sqe_analyst/grants"
                    )))
                    .respond_with(put)
                    .mount(&s)
                    .await;
                Mock::given(method("PUT"))
                    .and(path(format!(
                        "{MGMT}/principal-roles/analyst/catalog-roles/wh"
                    )))
                    .respond_with(assign)
                    .mount(&s)
                    .await;
                let u = s.uri();
                (Some(s), u)
            }
        };
        let err = backend(&uri)
            .grant("tok", &grant_stmt())
            .await
            .expect_err(case);
        assert_eq!(
            err.error_code(),
            SqeErrorCode::ExecutionFailed,
            "{case}: {err}"
        );
        assert!(
            !err.to_string().contains(SENTINEL),
            "{case}: body leaked: {err}"
        );
        if let Some(code) = status {
            assert!(err.to_string().contains(&code.to_string()), "{case}: {err}");
        }
        if let Some(s) = server {
            let reqs = requests(&s).await;
            let expected_calls = match step {
                Step::CreateRole => 1,
                Step::PutGrant => 2,
                Step::Assign => 3,
            };
            assert_eq!(reqs.len(), expected_calls, "{case}: {reqs:?}");
        }
    }
}

/// 409 on role creation means "already exists" and the chain continues.
#[tokio::test]
async fn grant_treats_an_existing_catalog_role_as_success() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(409))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .respond_with(ok_json())
        .mount(&server)
        .await;
    backend(&server.uri())
        .grant("tok", &grant_stmt())
        .await
        .expect("409 on create is idempotent");
    assert_eq!(requests(&server).await.len(), 3);
}

/// Statements that cannot be mapped to Polaris are refused before any request.
#[tokio::test]
async fn unmappable_statements_are_refused_before_any_request() {
    let server = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ok_json())
        .mount(&server)
        .await;
    let b = backend(&server.uri());

    let mut no_catalog = grant_stmt();
    no_catalog.catalog = None;
    let err = b
        .grant("t", &no_catalog)
        .await
        .expect_err("grant, no catalog");
    assert_eq!(err.error_code(), SqeErrorCode::ExecutionFailed);

    let mut user = grant_stmt();
    user.grantee = Grantee::User("alice".into());
    let err = b.grant("t", &user).await.expect_err("grant to a user");
    assert!(
        matches!(err, sqe_core::SqeError::NotImplemented(_)),
        "{err:?}"
    );

    let mut hostile = grant_stmt();
    hostile.grantee = Grantee::Role("a/../b".into());
    let err = b.grant("t", &hostile).await.expect_err("hostile role name");
    assert_eq!(err.error_code(), SqeErrorCode::ExecutionFailed);

    let mut no_catalog = revoke_stmt();
    no_catalog.catalog = None;
    let err = b
        .revoke("t", &no_catalog)
        .await
        .expect_err("revoke, no catalog");
    assert_eq!(err.error_code(), SqeErrorCode::ExecutionFailed);

    let mut user = revoke_stmt();
    user.grantee = Grantee::User("alice".into());
    let err = b.revoke("t", &user).await.expect_err("revoke from a user");
    assert!(
        matches!(err, sqe_core::SqeError::NotImplemented(_)),
        "{err:?}"
    );

    let mut hostile = revoke_stmt();
    hostile.grantee = Grantee::Role("a b".into());
    b.revoke("t", &hostile)
        .await
        .expect_err("hostile role name");

    let err = b
        .show_grants(
            "t",
            &GrantFilter::OnResource {
                catalog: None,
                namespace: None,
                table: None,
            },
        )
        .await
        .expect_err("show grants on, no catalog");
    assert_eq!(err.error_code(), SqeErrorCode::ExecutionFailed);

    let err = b
        .show_effective("t", "al/ice")
        .await
        .expect_err("hostile user name");
    assert_eq!(err.error_code(), SqeErrorCode::ExecutionFailed);

    assert!(requests(&server).await.is_empty(), "a request was sent");
}

// ── REVOKE ──────────────────────────────────────────────────────────────────

/// A revoke Polaris refuses or cannot answer is an error: reporting success would
/// tell an operator that access was withdrawn when it was not.
#[tokio::test]
async fn a_failed_revoke_is_an_error_not_a_success() {
    let cases: [(&str, Option<u16>); 4] = [
        ("403", Some(403)),
        ("404", Some(404)),
        ("500", Some(500)),
        ("connection refused", None),
    ];
    for (case, status) in cases {
        let mut keep: Option<MockServer> = None;
        let uri = match status {
            Some(code) => {
                let s = MockServer::start().await;
                Mock::given(method("DELETE"))
                    .respond_with(leaky(code))
                    .mount(&s)
                    .await;
                let u = s.uri();
                keep = Some(s); // keep serving for the call below
                u
            }
            None => dead_uri().await,
        };
        let err = backend(&uri)
            .revoke("tok", &revoke_stmt())
            .await
            .expect_err(case);
        assert_eq!(
            err.error_code(),
            SqeErrorCode::ExecutionFailed,
            "{case}: {err}"
        );
        assert!(
            !err.to_string().contains(SENTINEL),
            "{case}: body leaked: {err}"
        );
        drop(keep);
    }
}

// ── SHOW GRANTS / SHOW EFFECTIVE / CHECK ACCESS ─────────────────────────────

fn on_wh() -> GrantFilter {
    GrantFilter::OnResource {
        catalog: Some("wh".into()),
        namespace: None,
        table: None,
    }
}

/// If the catalog-role list is unusable, SHOW GRANTS ON errors: no empty list.
#[tokio::test]
async fn show_grants_on_errors_when_the_role_list_is_unusable() {
    let cases: [(&str, Option<ResponseTemplate>); 5] = [
        ("401", Some(leaky(401))),
        ("500", Some(leaky(500))),
        (
            "200 roles is not a list",
            Some(ResponseTemplate::new(200).set_body_json(serde_json::json!({"roles": SENTINEL}))),
        ),
        (
            "200 not json",
            Some(ResponseTemplate::new(200).set_body_string(SENTINEL)),
        ),
        ("connection refused", None),
    ];
    for (case, response) in cases {
        let (server, uri) = match response {
            Some(r) => {
                let s = MockServer::start().await;
                Mock::given(method("GET"))
                    .and(path(format!("{MGMT}/catalogs/wh/catalog-roles")))
                    .respond_with(r)
                    .mount(&s)
                    .await;
                let u = s.uri();
                (Some(s), u)
            }
            None => (None, dead_uri().await),
        };
        let err = backend(&uri)
            .show_grants("tok", &on_wh())
            .await
            .expect_err(case);
        assert_eq!(
            err.error_code(),
            SqeErrorCode::ExecutionFailed,
            "{case}: {err}"
        );
        assert!(
            !err.to_string().contains(SENTINEL),
            "{case}: body leaked: {err}"
        );
        drop(server);
    }
}

/// SHOW EFFECTIVE GRANTS: a 403 is reported as an authorisation failure; any other
/// non-2xx or garbage is an execution failure. Never an empty "no access" list.
#[tokio::test]
async fn show_effective_errors_when_principal_roles_are_unusable() {
    let cases: [(&str, Option<ResponseTemplate>, &str); 5] = [
        ("403", Some(leaky(403)), "Insufficient privileges"),
        ("500", Some(leaky(500)), "(HTTP 500"),
        ("404", Some(leaky(404)), "(HTTP 404"),
        (
            "200 roles is not a list",
            Some(ResponseTemplate::new(200).set_body_json(serde_json::json!({"roles": SENTINEL}))),
            "parse",
        ),
        ("connection refused", None, "request failed"),
    ];
    for (case, response, expect) in cases {
        let (server, uri) = match response {
            Some(r) => {
                let s = MockServer::start().await;
                Mock::given(method("GET"))
                    .and(path(format!("{MGMT}/principals/alice/principal-roles")))
                    .respond_with(r)
                    .mount(&s)
                    .await;
                let u = s.uri();
                (Some(s), u)
            }
            None => (None, dead_uri().await),
        };
        let err = backend(&uri)
            .show_effective("tok", "alice")
            .await
            .expect_err(case);
        assert!(err.to_string().contains(expect), "{case}: got {err}");
        assert!(
            !err.to_string().contains(SENTINEL),
            "{case}: body leaked: {err}"
        );
        if case == "403" {
            assert!(matches!(err, sqe_core::SqeError::Auth(_)), "{err:?}");
        }
        drop(server);
    }
}

fn check() -> AccessCheck {
    AccessCheck {
        user: "alice".into(),
        privilege: "SELECT".into(),
        catalog: Some("wh".into()),
        namespace: Some("sales".into()),
        table: Some("orders".into()),
    }
}

/// Mount a full effective-grants chain: alice -> analyst -> wh -> sqe_analyst ->
/// TABLE_READ_DATA on wh.sales.orders. `break_at` makes one link of it fail.
async fn chain(break_at: Option<&str>) -> MockServer {
    let s = MockServer::start().await;
    let link = |name: &str, ok: serde_json::Value| -> ResponseTemplate {
        if break_at == Some(name) {
            leaky(500)
        } else {
            ResponseTemplate::new(200).set_body_json(ok)
        }
    };
    let routes = [
        (
            "principal-roles",
            format!("{MGMT}/principals/alice/principal-roles"),
            serde_json::json!({"roles": [{"name": "analyst"}]}),
        ),
        (
            "catalogs",
            format!("{MGMT}/catalogs"),
            serde_json::json!({"catalogs": [{"name": "wh"}]}),
        ),
        (
            "assignment",
            format!("{MGMT}/principal-roles/analyst/catalog-roles/wh"),
            serde_json::json!({"roles": [{"name": "sqe_analyst"}]}),
        ),
        (
            "grants",
            format!("{MGMT}/catalogs/wh/catalog-roles/sqe_analyst/grants"),
            serde_json::json!({"grants": [{"type": "table", "privilege": "TABLE_READ_DATA",
                "namespace": ["sales"], "tableName": "orders"}]}),
        ),
    ];
    for (name, p, body) in routes {
        Mock::given(method("GET"))
            .and(path(p))
            .respond_with(link(name, body))
            .mount(&s)
            .await;
    }
    s
}

/// CHECK ACCESS answers from the whole chain. When any link of the chain fails,
/// the answer is "not allowed" (or an error), never "allowed", and the reason does
/// not carry the upstream body.
#[tokio::test]
async fn check_access_never_allows_when_a_link_of_the_chain_fails() {
    let ok = chain(None).await;
    let r = backend(&ok.uri())
        .check_access("tok", &check())
        .await
        .unwrap();
    assert!(r.allowed, "control: the intact chain allows");

    for link in ["catalogs", "assignment", "grants"] {
        let s = chain(Some(link)).await;
        let r = backend(&s.uri())
            .check_access("tok", &check())
            .await
            .unwrap_or_else(|e| panic!("{link}: swallowed links give a denial: {e}"));
        assert!(!r.allowed, "{link}: a broken chain must not allow");
        assert!(
            !r.reason.unwrap_or_default().contains(SENTINEL),
            "{link}: body leaked"
        );
    }

    let s = chain(Some("principal-roles")).await;
    let err = backend(&s.uri())
        .check_access("tok", &check())
        .await
        .expect_err("no principal roles: an error, not an answer");
    assert_eq!(err.error_code(), SqeErrorCode::ExecutionFailed);

    // Garbage instead of a grants list reads as "no grants", i.e. not allowed.
    let s = chain(None).await;
    s.reset().await;
    for (p, body) in [
        (
            format!("{MGMT}/principals/alice/principal-roles"),
            serde_json::json!({"roles": [{"name": "analyst"}]}),
        ),
        (
            format!("{MGMT}/catalogs"),
            serde_json::json!({"catalogs": [{"name": "wh"}]}),
        ),
        (
            format!("{MGMT}/principal-roles/analyst/catalog-roles/wh"),
            serde_json::json!({"roles": [{"name": "sqe_analyst"}]}),
        ),
    ] {
        Mock::given(method("GET"))
            .and(path(p))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(&s)
            .await;
    }
    Mock::given(method("GET"))
        .and(path(format!(
            "{MGMT}/catalogs/wh/catalog-roles/sqe_analyst/grants"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_string("<html>not json</html>"))
        .mount(&s)
        .await;
    let r = backend(&s.uri())
        .check_access("tok", &check())
        .await
        .unwrap();
    assert!(!r.allowed, "an unparseable grants list must not allow");

    // A grant for a different table is not a grant for this one.
    let mut other = check();
    other.table = Some("customers".into());
    let ok = chain(None).await;
    let r = backend(&ok.uri())
        .check_access("tok", &other)
        .await
        .unwrap();
    assert!(!r.allowed, "a grant on orders does not allow customers");
}
