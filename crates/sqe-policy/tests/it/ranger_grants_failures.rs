//! Failure paths of `RangerGrantBackend` against a misbehaving Ranger Admin.
//!
//! The question every case asks: when Ranger refuses, errors, answers garbage or
//! is unreachable, does the statement FAIL CLOSED? For DDL that means an `Err`
//! with `ExecutionFailed`, and no write reaching Ranger afterwards (a half-made
//! policy is worse than none). For `SHOW GRANTS` it means an `Err`, never an empty
//! list that hides real grants. For `CHECK ACCESS` it means the answer can lose
//! role-derived access but never gain any.
//!
//! The success paths live in `ranger_grants_wiremock.rs`.

use sqe_core::SqeErrorCode;
use sqe_policy::grants::ranger::RangerGrantBackend;
use sqe_policy::grants::{
    AccessCheck, GrantBackend, GrantFilter, GrantStatement, Grantee, RevokeStatement,
};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const SERVICE: &str = "polaris";
/// A marker planted in upstream bodies; it must never reach an error that is
/// shown for a *read* of Ranger state.
const SENTINEL: &str = "SECRET-BODY-123";

fn backend(url: &str, authority: sqe_core::config::GrantAuthority) -> RangerGrantBackend {
    RangerGrantBackend::new(
        url, SERVICE, "admin", "admin-pw", "POLARIS", 30, false, authority,
    )
    .unwrap()
}

fn policy_api(url: &str) -> RangerGrantBackend {
    backend(url, sqe_core::config::GrantAuthority::AdminRole)
}

fn delegate(url: &str) -> RangerGrantBackend {
    backend(url, sqe_core::config::GrantAuthority::RangerDelegate)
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

fn revoke_stmt(privilege: &str) -> RevokeStatement {
    RevokeStatement {
        privilege: privilege.to_string(),
        catalog: Some("wh".to_string()),
        namespace: Some("sales".to_string()),
        table: Some("orders".to_string()),
        grantee: Grantee::Role("analyst".to_string()),
        grantor: Some("carol".to_string()),
        object: Default::default(),
        grantor_is_admin: false,
    }
}

/// A URL nothing listens on. Port 1 is privileged and never handed out as an
/// ephemeral port, so a dropped-then-reused mock server port cannot answer it.
async fn dead_url() -> String {
    "http://127.0.0.1:1".to_string()
}

/// How a mocked Ranger endpoint misbehaves.
#[derive(Clone, Copy)]
enum Fault {
    Status(u16),
    /// 200 with a JSON object where Ranger promises an array.
    WrongShape,
    /// 200 with a body that is not JSON.
    NotJson,
    /// Nothing is listening.
    Unreachable,
}

impl Fault {
    fn response(self) -> ResponseTemplate {
        match self {
            Fault::Status(code) => {
                ResponseTemplate::new(code).set_body_string(format!("upstream said {SENTINEL}"))
            }
            Fault::WrongShape => ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"policies": [], "note": SENTINEL})),
            Fault::NotJson | Fault::Unreachable => {
                ResponseTemplate::new(200).set_body_string(format!("<html>{SENTINEL}</html>"))
            }
        }
    }
}

const LIST_FAULTS: [(&str, Fault); 7] = [
    ("401 unauthorized", Fault::Status(401)),
    ("403 forbidden", Fault::Status(403)),
    ("404 not found", Fault::Status(404)),
    ("500 server error", Fault::Status(500)),
    ("200 object instead of array", Fault::WrongShape),
    ("200 not json", Fault::NotJson),
    ("connection refused", Fault::Unreachable),
];

/// Start a server whose policy LIST misbehaves as `fault`, plus catch-all
/// writers so a stray write would be recorded. Returns the server and its URL.
async fn server_with_faulty_list(fault: Fault) -> (Option<MockServer>, String) {
    if matches!(fault, Fault::Unreachable) {
        return (None, dead_url().await);
    }
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/service/public/v2/api/policy"))
        .respond_with(fault.response())
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 1})))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 1})))
        .mount(&server)
        .await;
    let url = server.uri();
    (Some(server), url)
}

/// Requests that would have changed Ranger.
async fn writes(server: &Option<MockServer>) -> usize {
    match server {
        None => 0,
        Some(s) => s
            .received_requests()
            .await
            .unwrap_or_default()
            .iter()
            .filter(|r| r.method != wiremock::http::Method::GET)
            .count(),
    }
}

fn assert_execution_failed(case: &str, err: &sqe_core::SqeError) {
    assert_eq!(
        err.error_code(),
        SqeErrorCode::ExecutionFailed,
        "{case}: wrong error code ({err})"
    );
}

/// When Ranger cannot tell SQE what policies exist, GRANT, REVOKE and DENY refuse.
/// Guessing "none" would create a second policy for the resource; guessing a
/// stale one would overwrite it. Nothing may be written.
#[tokio::test]
async fn ddl_refuses_and_writes_nothing_when_the_policy_list_is_unusable() {
    for (case, fault) in LIST_FAULTS {
        let (server, url) = server_with_faulty_list(fault).await;
        let b = policy_api(&url);

        let err = b
            .grant("t", &grant_stmt())
            .await
            .expect_err(&format!("grant, {case}: must be refused"));
        assert_execution_failed(&format!("grant, {case}"), &err);
        assert!(
            !err.to_string().contains(SENTINEL),
            "grant, {case}: upstream body leaked into: {err}"
        );

        let err = b
            .revoke("t", &revoke_stmt("SELECT"))
            .await
            .expect_err(&format!("revoke, {case}: must be refused"));
        assert_execution_failed(&format!("revoke, {case}"), &err);

        let err = b
            .revoke("t", &revoke_stmt("ALL PRIVILEGES"))
            .await
            .expect_err(&format!("revoke all, {case}: must be refused"));
        assert_execution_failed(&format!("revoke all, {case}"), &err);

        let err = b
            .deny("t", &grant_stmt())
            .await
            .expect_err(&format!("deny, {case}: must be refused"));
        assert_execution_failed(&format!("deny, {case}"), &err);
        assert!(
            !err.to_string().contains(SENTINEL),
            "deny, {case}: upstream body leaked into: {err}"
        );

        assert_eq!(writes(&server).await, 0, "{case}: a write reached Ranger");
    }
}

/// SHOW GRANTS and SHOW EFFECTIVE GRANTS must error, not answer with an empty
/// list, when the policy list is unusable: an empty list reads as "nobody has
/// access", and an auditor would act on it.
#[tokio::test]
async fn show_grants_errors_rather_than_answering_empty_when_the_policy_list_is_unusable() {
    for (case, fault) in LIST_FAULTS {
        let (_server, url) = server_with_faulty_list(fault).await;
        let b = policy_api(&url);

        let err = b
            .show_grants(
                "t",
                &GrantFilter::ToGrantee(Grantee::Role("analyst".to_string())),
            )
            .await
            .expect_err(&format!("show_grants, {case}: must be an error"));
        assert_execution_failed(&format!("show_grants, {case}"), &err);
        assert!(
            !err.to_string().contains(SENTINEL),
            "show_grants, {case}: upstream body leaked into: {err}"
        );

        let err = b
            .show_effective("t", "alice")
            .await
            .expect_err(&format!("show_effective, {case}: must be an error"));
        assert_execution_failed(&format!("show_effective, {case}"), &err);
    }
}

/// Ranger answers the policy list, then refuses the write. The statement fails
/// and says which HTTP status Ranger returned; it does not report success.
#[tokio::test]
async fn a_refused_policy_write_fails_the_statement() {
    let cases: [(&str, u16); 4] = [
        ("401", 401),
        ("403", 403),
        ("409 conflict", 409),
        ("500", 500),
    ];
    for (case, status) in cases {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/service/public/v2/api/policy"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/service/public/v2/api/policy"))
            .respond_with(ResponseTemplate::new(status).set_body_string("refused"))
            .mount(&server)
            .await;
        let b = policy_api(&server.uri());

        for (what, err) in [
            ("grant", b.grant("t", &grant_stmt()).await),
            ("deny", b.deny("t", &grant_stmt()).await),
        ] {
            let err = err.expect_err(&format!("{what}, {case}: a refused write must be an Err"));
            assert_execution_failed(&format!("{what}, {case}"), &err);
            assert!(
                err.to_string().contains(&status.to_string()),
                "{what}, {case}: the status must be named, got: {err}"
            );
        }
    }
}

/// A refused or unreachable POST on the update path (policy already exists) also
/// fails the statement.
#[tokio::test]
async fn a_failed_policy_update_fails_the_statement() {
    let existing = serde_json::json!([{
        "id": 42,
        "isEnabled": true,
        "policyLabels": [],
        "resources": {
            "root": {"values": ["POLARIS"]},
            "catalog": {"values": ["wh"]},
            "namespace": {"values": ["sales"]},
            "table": {"values": ["orders"]}
        },
        "policyItems": [{"roles": ["analyst"],
            "accesses": [{"type": "table-data-read", "isAllowed": true}]}]
    }]);
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/service/public/v2/api/policy"))
        .respond_with(ResponseTemplate::new(200).set_body_json(existing))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(500).set_body_string("disk full"))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 1})))
        .mount(&server)
        .await;
    let b = policy_api(&server.uri());

    // INSERT adds an access type, so the table policy is rewritten.
    let mut stmt = grant_stmt();
    stmt.privilege = "INSERT".to_string();
    let err = b
        .grant("t", &stmt)
        .await
        .expect_err("a failed update must fail the grant");
    assert_execution_failed("grant update", &err);
    assert!(err.to_string().contains("500"), "got: {err}");

    let err = b
        .revoke("t", &revoke_stmt("SELECT"))
        .await
        .expect_err("a failed update must fail the revoke");
    assert_execution_failed("revoke update", &err);

    let err = b
        .deny("t", &grant_stmt())
        .await
        .expect_err("a failed update must fail the deny");
    assert_execution_failed("deny update", &err);
}

/// A policy Ranger returns without an `id` cannot be updated. Refuse; do not
/// fall back to creating a second policy for the same resource.
#[tokio::test]
async fn a_matching_policy_without_an_id_is_refused_not_duplicated() {
    let no_id = serde_json::json!([{
        "isEnabled": true,
        "resources": {
            "root": {"values": ["POLARIS"]},
            "catalog": {"values": ["wh"]},
            "namespace": {"values": ["sales"]},
            "table": {"values": ["orders"]}
        },
        "policyItems": []
    }]);
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/service/public/v2/api/policy"))
        .respond_with(ResponseTemplate::new(200).set_body_json(no_id))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 1})))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 1})))
        .mount(&server)
        .await;
    let b = policy_api(&server.uri());

    let err = b
        .deny("t", &grant_stmt())
        .await
        .expect_err("a policy with no id cannot be updated");
    assert!(err.to_string().contains("no id"), "got: {err}");

    let mut stmt = grant_stmt();
    stmt.privilege = "INSERT".to_string();
    let err = b
        .grant("t", &stmt)
        .await
        .expect_err("a policy with no id cannot be updated");
    assert!(err.to_string().contains("no id"), "got: {err}");

    // Only the traversal levels (catalog, namespace) may have been created; the
    // named table level must not have been re-created next to the id-less policy.
    let posts: Vec<serde_json::Value> = server
        .received_requests()
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|r| r.method == wiremock::http::Method::POST)
        .filter_map(|r| serde_json::from_slice(&r.body).ok())
        .collect();
    assert!(
        posts.iter().all(|p| p["resources"].get("table").is_none()),
        "a duplicate table policy was created: {posts:?}"
    );
}

/// The secure grant/revoke endpoint (ranger-delegate mode): every way it can
/// fail is an Err, and the policy API is never used as a fallback (it would
/// authorize the REST admin instead of the grantor).
#[tokio::test]
async fn delegate_mode_fails_closed_and_never_falls_back_to_the_policy_api() {
    let cases: [(&str, Fault); 4] = [
        ("401", Fault::Status(401)),
        ("404", Fault::Status(404)),
        ("500", Fault::Status(500)),
        ("connection refused", Fault::Unreachable),
    ];
    for (case, fault) in cases {
        let (server, url) = if matches!(fault, Fault::Unreachable) {
            (None, dead_url().await)
        } else {
            let s = MockServer::start().await;
            Mock::given(method("POST"))
                .and(path(format!(
                    "/service/plugins/secure/services/grant/{SERVICE}"
                )))
                .respond_with(fault.response())
                .mount(&s)
                .await;
            Mock::given(method("POST"))
                .and(path(format!(
                    "/service/plugins/secure/services/revoke/{SERVICE}"
                )))
                .respond_with(fault.response())
                .mount(&s)
                .await;
            Mock::given(method("GET"))
                .and(path("/service/public/v2/api/policy"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
                .mount(&s)
                .await;
            let u = s.uri();
            (Some(s), u)
        };
        let b = delegate(&url);

        let err = b
            .grant("t", &grant_stmt())
            .await
            .expect_err(&format!("grant, {case}: must fail"));
        assert_execution_failed(&format!("grant, {case}"), &err);

        let err = b
            .revoke("t", &revoke_stmt("SELECT"))
            .await
            .expect_err(&format!("revoke, {case}: must fail"));
        assert_execution_failed(&format!("revoke, {case}"), &err);

        if let Some(s) = &server {
            let hit_policy_api = s
                .received_requests()
                .await
                .unwrap_or_default()
                .iter()
                .any(|r| {
                    r.method != wiremock::http::Method::GET
                        && r.url.path().starts_with("/service/public/v2/api/policy")
                });
            assert!(
                !hit_policy_api,
                "{case}: delegate mode wrote through the policy API"
            );
        }
    }
}

/// A grant plan that fails after its outer levels landed rolls them back and says
/// so. Here the catalog level lands, the namespace level is refused.
#[tokio::test]
async fn a_failing_inner_level_rolls_back_the_outer_levels_and_says_so() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/service/public/v2/api/policy"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
        .mount(&server)
        .await;
    // First grant POST (catalog) succeeds, every later one is refused; rollback
    // revokes succeed.
    Mock::given(method("POST"))
        .and(path(format!(
            "/service/plugins/secure/services/grant/{SERVICE}"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!(
            "/service/plugins/secure/services/grant/{SERVICE}"
        )))
        .respond_with(ResponseTemplate::new(403))
        .with_priority(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!(
            "/service/plugins/secure/services/revoke/{SERVICE}"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;

    let err = delegate(&server.uri())
        .grant("t", &grant_stmt())
        .await
        .expect_err("the namespace level is refused");
    let msg = err.to_string();
    assert!(msg.contains("403"), "got: {msg}");
    assert!(msg.contains("rolled back"), "got: {msg}");

    // Now the rollback itself fails: the message must warn, not claim a clean undo.
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/service/public/v2/api/policy"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!(
            "/service/plugins/secure/services/grant/{SERVICE}"
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .up_to_n_times(1)
        .with_priority(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!(
            "/service/plugins/secure/services/grant/{SERVICE}"
        )))
        .respond_with(ResponseTemplate::new(403))
        .with_priority(2)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path(format!(
            "/service/plugins/secure/services/revoke/{SERVICE}"
        )))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let err = delegate(&server.uri())
        .grant("t", &grant_stmt())
        .await
        .expect_err("the namespace level is refused");
    assert!(
        err.to_string().contains("could NOT be rolled back"),
        "an unclean rollback must be reported, got: {err}"
    );
}

/// Identifiers that could inject into the resource map are refused before any
/// request is sent.
#[tokio::test]
async fn hostile_identifiers_are_refused_before_any_request() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
        .mount(&server)
        .await;
    let b = policy_api(&server.uri());

    /// (label, catalog, namespace, table)
    type Case<'a> = (&'a str, Option<&'a str>, Option<&'a str>, Option<&'a str>);
    let cases: [Case; 5] = [
        ("empty catalog", Some(""), Some("sales"), Some("orders")),
        (
            "slash in namespace",
            Some("wh"),
            Some("a/b"),
            Some("orders"),
        ),
        ("space in table", Some("wh"), Some("sales"), Some("or ders")),
        ("percent in catalog", Some("w%2fh"), None, None),
        (
            "newline in table",
            Some("wh"),
            Some("sales"),
            Some("o\nrders"),
        ),
    ];
    for (case, catalog, namespace, table) in cases {
        let mut stmt = grant_stmt();
        stmt.catalog = catalog.map(String::from);
        stmt.namespace = namespace.map(String::from);
        stmt.table = table.map(String::from);
        let err = b
            .deny("t", &stmt)
            .await
            .expect_err(&format!("deny, {case}: must be refused"));
        assert_execution_failed(&format!("deny, {case}"), &err);
    }

    let mut stmt = grant_stmt();
    stmt.grantee = Grantee::Role(String::new());
    let err = b.deny("t", &stmt).await.expect_err("empty grantee");
    assert!(err.to_string().contains("must not be empty"), "got: {err}");

    let mut stmt = grant_stmt();
    stmt.catalog = None;
    let err = b.deny("t", &stmt).await.expect_err("deny needs a catalog");
    assert!(err.to_string().contains("requires a catalog"), "got: {err}");

    let sent = server.received_requests().await.unwrap_or_default().len();
    assert_eq!(sent, 0, "a hostile identifier reached Ranger");
}

// ── SHOW GRANTS provenance is best effort, the grants themselves are not ────

fn one_listed_policy() -> serde_json::Value {
    serde_json::json!([{
        "name": "p1",
        "resources": {
            "catalog": {"values": ["wh"]},
            "namespace": {"values": ["sales"]},
            "table": {"values": ["orders"]}
        },
        "policyItems": [
            {"users": [], "roles": ["analyst"],
             "accesses": [{"type": "table-data-read", "isAllowed": true}]}
        ]
    }])
}

/// The per-policy provenance lookup failing blanks `granted_by`/`granted_at` and
/// nothing else: the grant rows are still returned.
#[tokio::test]
async fn show_grants_survives_a_failing_provenance_lookup() {
    let faults: [(&str, Fault); 3] = [
        ("500", Fault::Status(500)),
        ("200 not json", Fault::NotJson),
        ("404", Fault::Status(404)),
    ];
    for (case, fault) in faults {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/service/public/v2/api/policy"))
            .respond_with(ResponseTemplate::new(200).set_body_json(one_listed_policy()))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path(format!(
                "/service/public/v2/api/service/{SERVICE}/policy/p1"
            )))
            .respond_with(fault.response())
            .mount(&server)
            .await;

        let entries = policy_api(&server.uri())
            .show_grants(
                "t",
                &GrantFilter::ToGrantee(Grantee::Role("analyst".to_string())),
            )
            .await
            .unwrap_or_else(|e| panic!("{case}: grants must still be listed: {e}"));
        assert_eq!(entries.len(), 1, "{case}");
        assert_eq!(entries[0].privilege, "table-data-read", "{case}");
        assert!(entries[0].granted_by.is_none(), "{case}: nothing invented");
        assert!(entries[0].granted_at.is_none(), "{case}");
    }
}

// ── CHECK ACCESS never widens when the role lookup fails ────────────────────

fn check(user: &str) -> AccessCheck {
    AccessCheck {
        user: user.to_string(),
        privilege: "SELECT".to_string(),
        catalog: Some("wh".to_string()),
        namespace: Some("sales".to_string()),
        table: Some("orders".to_string()),
    }
}

fn role_only_policy() -> serde_json::Value {
    serde_json::json!([{
        "name": "p1",
        "isEnabled": true,
        "resources": {
            "catalog": {"values": ["wh"]},
            "namespace": {"values": ["sales"]},
            "table": {"values": ["orders"]}
        },
        "policyItems": [
            {"users": [], "roles": ["analyst"],
             "accesses": [{"type": "table-data-read", "isAllowed": true}]},
            {"users": ["bob"], "roles": [],
             "accesses": [{"type": "table-data-read", "isAllowed": true}]}
        ]
    }])
}

/// The role lookup fails. CHECK ACCESS reports the degradation instead of a
/// confident answer, and never grants access that only a role would confer. A
/// direct user grant is still honoured.
#[tokio::test]
async fn check_access_degrades_to_direct_grants_when_the_role_lookup_fails() {
    let faults: [(&str, Fault); 4] = [
        ("401", Fault::Status(401)),
        ("500", Fault::Status(500)),
        ("200 object instead of array", Fault::WrongShape),
        ("200 not json", Fault::NotJson),
    ];
    for (case, fault) in faults {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/service/public/v2/api/policy"))
            .respond_with(ResponseTemplate::new(200).set_body_json(role_only_policy()))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/service/public/v2/api/roles"))
            .respond_with(fault.response())
            .mount(&server)
            .await;
        let b = policy_api(&server.uri());

        // alice is in role `analyst` in Ranger, but that cannot be looked up.
        let r = b
            .check_access("t", &check("alice"))
            .await
            .unwrap_or_else(|e| panic!("{case}: degraded answer expected: {e}"));
        assert!(
            !r.allowed,
            "{case}: role-derived access must not be assumed"
        );
        let reason = r.reason.unwrap_or_default();
        assert!(
            reason.contains("could NOT be checked"),
            "{case}: the degradation must be stated, got: {reason}"
        );
        assert!(!reason.contains(SENTINEL), "{case}: upstream body leaked");

        let r = b
            .check_access("t", &check("bob"))
            .await
            .unwrap_or_else(|e| panic!("{case}: {e}"));
        assert!(r.allowed, "{case}: a direct grant still counts");
    }
}

/// With the policy list unusable there is nothing to answer from: an error, not
/// "denied" and certainly not "allowed". A missing catalog is refused up front.
#[tokio::test]
async fn check_access_errors_when_the_policy_list_is_unusable() {
    for (case, fault) in LIST_FAULTS {
        let (_server, url) = server_with_faulty_list(fault).await;
        let err = policy_api(&url)
            .check_access("t", &check("alice"))
            .await
            .expect_err(&format!("{case}: must be an error"));
        assert_execution_failed(case, &err);
        assert!(!err.to_string().contains(SENTINEL), "{case}: body leaked");
    }

    let mut no_catalog = check("alice");
    no_catalog.catalog = None;
    let err = policy_api("http://127.0.0.1:1")
        .check_access("t", &no_catalog)
        .await
        .expect_err("catalog is required");
    assert!(err.to_string().contains("requires a catalog"), "got: {err}");
}

// ── Revoke provenance ────────────────────────────────────────────────────────

/// A policy whose labels include junk is still revoked from, and the junk does not
/// make the revoke hold anything back: under-revoking is the direction that
/// leaves access in place.
#[tokio::test]
async fn unparseable_provenance_labels_do_not_hold_access_back_from_a_revoke() {
    let policy = serde_json::json!([{
        "id": 7,
        "isEnabled": true,
        "policyLabels": [
            "chm:ROLE:analyst:SELECT",
            "chm:ROLE:analyst:NOT-A-PRIVILEGE",
            "totally-unrelated",
            "chm:ROBOT:analyst:INSERT"
        ],
        "resources": {
            "root": {"values": ["POLARIS"]},
            "catalog": {"values": ["wh"]},
            "namespace": {"values": ["sales"]},
            "table": {"values": ["orders"]}
        },
        "policyItems": [
            {"roles": ["analyst"], "accesses": [
                {"type": "table-data-read", "isAllowed": true}
            ]}
        ]
    }]);
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/service/public/v2/api/policy"))
        .respond_with(ResponseTemplate::new(200).set_body_json(policy))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"id": 7})))
        .mount(&server)
        .await;

    policy_api(&server.uri())
        .revoke("t", &revoke_stmt("SELECT"))
        .await
        .expect("revoke proceeds despite junk labels");

    let puts: Vec<serde_json::Value> = server
        .received_requests()
        .await
        .unwrap_or_default()
        .into_iter()
        .filter(|r| r.method == wiremock::http::Method::PUT)
        .filter_map(|r| serde_json::from_slice(&r.body).ok())
        .collect();
    let table_put = puts
        .iter()
        .find(|b| b["resources"]["table"]["values"] == serde_json::json!(["orders"]))
        .expect("the table policy was rewritten");
    let still_there = table_put["policyItems"].as_array().is_some_and(|items| {
        items
            .iter()
            .any(|i| i["roles"] == serde_json::json!(["analyst"]))
    });
    assert!(
        !still_there,
        "the analyst item must be gone, got: {table_put}"
    );
}

/// Best-effort label bookkeeping must not turn a successful revoke into an error
/// or leave access behind: the policy PUT that clears labels fails here.
#[tokio::test]
async fn revoke_all_survives_a_failing_label_cleanup() {
    let policy = serde_json::json!([{
        "id": 7,
        "isEnabled": true,
        "policyLabels": ["chm:ROLE:analyst:SELECT"],
        "resources": {
            "root": {"values": ["POLARIS"]},
            "catalog": {"values": ["wh"]},
            "namespace": {"values": ["sales"]},
            "table": {"values": ["orders"]}
        },
        "policyItems": [
            {"roles": ["analyst"], "accesses": [
                {"type": "table-data-read", "isAllowed": true}
            ]}
        ]
    }]);
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/service/public/v2/api/policy"))
        .respond_with(ResponseTemplate::new(200).set_body_json(policy))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({})))
        .mount(&server)
        .await;
    Mock::given(method("PUT"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;

    // Delegate mode so the revoke itself (POST) succeeds and only the label PUT fails.
    delegate(&server.uri())
        .revoke("t", &revoke_stmt("ALL PRIVILEGES"))
        .await
        .expect("label cleanup failure must not fail the revoke");
}
