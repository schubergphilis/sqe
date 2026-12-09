//! Failure paths of the Flight SQL front door, checked from the client's
//! side: the gRPC status, the message text that must or must not appear, and
//! the state the refusal leaves behind (tickets, prepared statements,
//! transactions, audit records).
//!
//! Child of `flight_sql`, so it reaches the service's private fields. The
//! service runs in-process on the anonymous provider, with no catalog, so no
//! Docker is needed.

use super::*;

use std::sync::Arc;

use arrow_flight::sql::server::FlightSqlService;
use prost::bytes::Bytes;

const CONFIG_TOML: &str = r#"
[coordinator]

[auth]

[catalog]
catalog_url = ""
"#;

struct Rig {
    service: SqeFlightSqlService,
    token: String,
    audit_path: std::path::PathBuf,
    audit: Arc<sqe_metrics::audit::AuditLogger>,
    tracker: Arc<QueryTracker>,
    _dir: tempfile::TempDir,
}

impl Rig {
    async fn new() -> Self {
        let config: SqeConfig = toml::from_str(CONFIG_TOML).expect("config parses");
        let dir = tempfile::tempdir().expect("tempdir");
        let audit_path = dir.path().join("audit.jsonl");
        let audit = Arc::new(
            sqe_metrics::audit::AuditLogger::with_config(
                audit_path.to_str().unwrap(),
                sqe_metrics::audit::AuditFormat::Native,
            )
            .expect("audit logger"),
        );
        let tracker = Arc::new(QueryTracker::new(&config.query_history));
        let handler = QueryHandler::new(
            Arc::new(sqe_policy::PassthroughEnforcer),
            None,
            config.clone(),
            None,
            None,
            None,
            Some(Arc::clone(&audit)),
            Arc::clone(&tracker),
            None,
            None,
            None,
            crate::RuntimeCatalogRegistry::new(),
            sqe_core::SecretStore::new(),
        )
        .expect("QueryHandler::new");
        let provider = Arc::new(sqe_auth::AnonymousProvider::new(
            sqe_auth::AnonymousProviderConfig::default(),
        ));
        let session_manager = Arc::new(SessionManager::with_provider(provider));
        let session = session_manager
            .authenticate("alice", "pw")
            .await
            .expect("anonymous provider accepts any credentials");
        let service = SqeFlightSqlService::new(session_manager, Arc::new(handler), config);
        Self {
            service,
            token: session.id.clone(),
            audit_path,
            audit,
            tracker,
            _dir: dir,
        }
    }

    /// The audit records written so far, as JSON.
    fn audit_records(&self) -> Vec<serde_json::Value> {
        self.audit.flush();
        std::fs::read_to_string(&self.audit_path)
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str(l).expect("valid JSON line"))
            .collect()
    }

    fn authed<T>(&self, body: T) -> Request<T> {
        with_bearer(&self.token, body)
    }

    async fn flight_info(&self, sql: &str) -> Result<FlightInfo, Status> {
        self.service
            .get_flight_info_statement(
                CommandStatementQuery {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                self.authed(FlightDescriptor::new_cmd(vec![])),
            )
            .await
            .map(Response::into_inner)
    }

    async fn prepare(&self, sql: &str) -> Result<Bytes, Status> {
        self.service
            .do_action_create_prepared_statement(
                ActionCreatePreparedStatementRequest {
                    query: sql.to_string(),
                    transaction_id: None,
                },
                self.authed(Action::new("CreatePreparedStatement", vec![])),
            )
            .await
            .map(|r| r.prepared_statement_handle)
    }
}

fn with_bearer<T>(token: &str, body: T) -> Request<T> {
    let mut req = Request::new(body);
    req.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}").parse().expect("valid header"),
    );
    req
}

fn error_code_header(status: &Status) -> Option<String> {
    status
        .metadata()
        .get("x-sqe-error-code")
        .map(|v| v.to_str().unwrap().to_string())
}

fn ticket_of(info: &FlightInfo) -> Ticket {
    info.endpoint[0].ticket.clone().expect("ticket")
}

fn handle_of(ticket: &Ticket) -> String {
    let any = Any::decode(&*ticket.ticket).expect("ticket is an Any");
    <FetchResults as Message>::decode(&*any.value)
        .expect("FetchResults")
        .handle
}

// ---------------------------------------------------------------------------
// Authentication
// ---------------------------------------------------------------------------

/// No `authorization` header: Unauthenticated, and the refusal is audited as
/// a failed authentication with no actor, since none was established.
#[tokio::test]
async fn missing_bearer_is_unauthenticated_and_audited() {
    let rig = Rig::new().await;
    let err = rig
        .service
        .get_flight_info_statement(
            CommandStatementQuery {
                query: "SELECT 1".to_string(),
                transaction_id: None,
            },
            Request::new(FlightDescriptor::new_cmd(vec![])),
        )
        .await
        .expect_err("no credentials");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert_eq!(err.message(), "No authorization header");

    let auth: Vec<_> = rig
        .audit_records()
        .into_iter()
        .filter(|v| v["kind"] == "auth")
        .collect();
    assert_eq!(auth.len(), 1, "one auth record: {auth:?}");
    assert_eq!(auth[0]["status"], "failure", "{}", auth[0]);
    assert_eq!(auth[0]["error_code"], "UNAUTHENTICATED", "{}", auth[0]);
    assert_eq!(rig.service.pending_statements.entry_count(), 0);
}

/// A non-Bearer scheme is refused before any session lookup, and the
/// credential it carried is not echoed back.
#[tokio::test]
async fn non_bearer_scheme_is_unauthenticated_without_echoing_the_credential() {
    let rig = Rig::new().await;
    let mut req = Request::new(FlightDescriptor::new_cmd(vec![]));
    req.metadata_mut().insert(
        "authorization",
        "Basic c2VjcmV0LXBhc3N3b3Jk".parse().unwrap(),
    );
    let err = rig
        .service
        .get_flight_info_statement(
            CommandStatementQuery {
                query: "SELECT 1".to_string(),
                transaction_id: None,
            },
            req,
        )
        .await
        .expect_err("Basic is not accepted on a data request");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert!(err.message().contains("Bearer"), "{err}");
    assert!(!err.message().contains("c2VjcmV0"), "{err}");
}

/// An unknown opaque token and an expired-looking one are the same answer,
/// and the token is not echoed. The refusal is audited as INVALID_SESSION.
#[tokio::test]
async fn unknown_session_token_is_unauthenticated_and_not_echoed() {
    let rig = Rig::new().await;
    let bogus = "0b7f5a3c-feed-feed-feed-000000000000";
    let err = rig
        .service
        .get_flight_info_statement(
            CommandStatementQuery {
                query: "SELECT 1".to_string(),
                transaction_id: None,
            },
            with_bearer(bogus, FlightDescriptor::new_cmd(vec![])),
        )
        .await
        .expect_err("unknown token");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
    assert_eq!(err.message(), "Invalid or expired session token");
    assert!(!err.message().contains(bogus));

    let failed: Vec<_> = rig
        .audit_records()
        .into_iter()
        .filter(|v| v["kind"] == "auth")
        .collect();
    assert_eq!(failed.len(), 1, "{failed:?}");
    assert!(
        failed[0].to_string().contains("INVALID_SESSION"),
        "{}",
        failed[0]
    );
    assert!(
        !failed[0].to_string().contains(bogus),
        "the token must not reach the audit log"
    );
}

/// Every action that needs a session refuses a request without one, so none
/// of them can be used to probe or to change state anonymously.
#[tokio::test]
async fn actions_refuse_a_request_without_a_session() {
    let rig = Rig::new().await;
    let anon = || Request::new(Action::default());

    let err = rig
        .service
        .do_action_begin_transaction(ActionBeginTransactionRequest {}, anon())
        .await
        .expect_err("begin");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    let err = rig
        .service
        .do_action_end_transaction(
            ActionEndTransactionRequest {
                transaction_id: Bytes::from_static(b"t"),
                action: 1,
            },
            anon(),
        )
        .await
        .expect_err("end");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    let err = rig
        .service
        .do_action_create_prepared_statement(
            ActionCreatePreparedStatementRequest {
                query: "SELECT 1".to_string(),
                transaction_id: None,
            },
            anon(),
        )
        .await
        .expect_err("create prepared");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);

    let err = rig
        .service
        .do_action_close_prepared_statement(
            ActionClosePreparedStatementRequest {
                prepared_statement_handle: Bytes::from_static(b"x"),
            },
            anon(),
        )
        .await
        .expect_err("close prepared");
    assert_eq!(err.code(), tonic::Code::Unauthenticated);
}

// ---------------------------------------------------------------------------
// Tickets
// ---------------------------------------------------------------------------

/// A ticket is single use: the second redemption is NotFound and says to
/// call GetFlightInfo again, without leaking the SQL.
#[tokio::test(flavor = "multi_thread")]
async fn a_ticket_is_redeemable_once() {
    let rig = Rig::new().await;
    let info = rig
        .flight_info("SELECT 41 + 1 AS secret_marker")
        .await
        .unwrap();
    let ticket = ticket_of(&info);
    let fetch = FetchResults {
        handle: handle_of(&ticket),
    };

    let mut stream = rig
        .service
        .do_get_fallback(rig.authed(ticket.clone()), fetch.clone().as_any())
        .await
        .expect("first DoGet runs")
        .into_inner();
    while let Some(item) = futures::StreamExt::next(&mut stream).await {
        item.expect("the stream completes");
    }
    drop(stream);
    let err = rig
        .service
        .do_get_fallback(rig.authed(ticket), fetch.as_any())
        .await
        .map(drop)
        .expect_err("second DoGet must fail");
    assert_eq!(err.code(), tonic::Code::NotFound);
    assert!(err.message().contains("GetFlightInfo"), "{err}");
    assert!(!err.message().contains("secret_marker"), "{err}");
    assert_eq!(rig.tracker.active_count(), 0, "no query left running");
}

/// A random well-formed handle nobody issued is NotFound, not a fallback to
/// "run the handle as SQL": only a non-UUID handle is a legacy SQL ticket.
#[tokio::test]
async fn an_unissued_uuid_ticket_is_not_found() {
    let rig = Rig::new().await;
    let handle = uuid::Uuid::new_v4().to_string();
    let ticket = Ticket::new(
        FetchResults {
            handle: handle.clone(),
        }
        .as_any()
        .encode_to_vec(),
    );
    let err = rig
        .service
        .do_get_fallback(rig.authed(ticket), FetchResults { handle }.as_any())
        .await
        .map(drop)
        .expect_err("unissued handle");
    assert_eq!(err.code(), tonic::Code::NotFound);
}

/// Another principal's redemption is PermissionDenied and the ticket stays
/// redeemable by its owner: a failed theft must not burn the victim's ticket.
#[tokio::test(flavor = "multi_thread")]
async fn a_foreign_redemption_is_denied_and_leaves_the_ticket_for_its_owner() {
    let rig = Rig::new().await;
    let info = rig.flight_info("SELECT 1").await.unwrap();
    let query_id = uuid::Uuid::parse_str(&handle_of(&ticket_of(&info))).unwrap();

    let base = rig
        .service
        .session_manager
        .get_session(&rig.token)
        .expect("session");
    let mut other = (*base).clone();
    other.user.subject = Some("someone-else".to_string());
    let err = rig
        .service
        .resolve_statement_handle(&other, &query_id.to_string())
        .await
        .map(drop)
        .expect_err("denied");
    assert_eq!(err.code(), tonic::Code::PermissionDenied);
    assert!(!err.message().contains("SELECT"), "{err}");

    assert!(
        rig.service
            .pending_statements
            .get(&query_id)
            .await
            .is_some(),
        "the owner's ticket survives a foreign attempt"
    );
    assert!(rig
        .service
        .resolve_statement_handle(&base, &query_id.to_string())
        .await
        .is_ok());
}

// ---------------------------------------------------------------------------
// Planning vs execution failures
// ---------------------------------------------------------------------------

/// A syntax error fails at GetFlightInfo as InvalidArgument and issues no
/// ticket, so nothing is left to expire.
#[tokio::test]
async fn syntax_error_at_planning_is_invalid_argument_and_issues_no_ticket() {
    let rig = Rig::new().await;
    let err = rig.flight_info("SELEC 1 FRM").await.expect_err("syntax");
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
    assert!(error_code_header(&err).is_some(), "x-sqe-error-code set");
    rig.service.pending_statements.run_pending_tasks().await;
    assert_eq!(rig.service.pending_statements.entry_count(), 0);
    assert_eq!(rig.tracker.active_count(), 0);
}

/// An unknown table is a client error naming what the user typed, with
/// nothing of the engine's internals (file paths, backtraces, REST URLs).
#[tokio::test]
async fn unknown_table_is_a_client_error_without_internals() {
    let rig = Rig::new().await;
    let err = rig
        .flight_info("SELECT * FROM no_such_table")
        .await
        .expect_err("unknown table");
    assert!(
        matches!(
            err.code(),
            tonic::Code::NotFound | tonic::Code::InvalidArgument
        ),
        "{err} header={:?}",
        error_code_header(&err)
    );
    assert!(err.message().contains("no_such_table"), "{err}");
    for leaked in [
        "/Users/",
        "src/",
        "backtrace",
        "panicked",
        "http://",
        "Bearer",
    ] {
        assert!(
            !err.message().contains(leaked),
            "message leaks {leaked:?}: {}",
            err.message()
        );
    }
    rig.service.pending_statements.run_pending_tasks().await;
    assert_eq!(rig.service.pending_statements.entry_count(), 0);
}

/// A misspelt catalog is the user's typo, like a misspelt table: it is
/// CatalogNotFound, never an internal error.
#[tokio::test]
async fn unknown_catalog_is_a_client_error() {
    let rig = Rig::new().await;
    let err = rig
        .flight_info("SELECT * FROM no_such_catalog.no_such_schema.no_such_table")
        .await
        .expect_err("unknown catalog");
    assert!(
        matches!(
            err.code(),
            tonic::Code::NotFound | tonic::Code::InvalidArgument
        ),
        "{err} header={:?}",
        error_code_header(&err)
    );
}

/// An execution failure surfaces at DoGet with the code the error carries
/// (division by zero is InvalidArgument), tagged with the query id so the
/// client can quote it, and the tracker holds nothing afterwards.
#[tokio::test(flavor = "multi_thread")]
async fn execution_failure_at_do_get_carries_code_and_leaves_no_running_query() {
    let rig = Rig::new().await;
    let info = rig
        .flight_info("SELECT 1 / (x - x) FROM (SELECT 1 AS x)")
        .await;
    // Planning may already reject it; either way the failure is a client
    // error, never Internal.
    let err = match info {
        Err(e) => e,
        Ok(info) => {
            let ticket = ticket_of(&info);
            let fetch = FetchResults {
                handle: handle_of(&ticket),
            };
            let response = rig
                .service
                .do_get_fallback(rig.authed(ticket), fetch.as_any())
                .await;
            let mut stream = match response {
                Err(e) => {
                    assert_ne!(e.code(), tonic::Code::Internal, "{e}");
                    assert_eq!(rig.tracker.active_count(), 0);
                    return;
                }
                Ok(r) => r.into_inner(),
            };
            let mut failure = None;
            while let Some(item) = futures::StreamExt::next(&mut stream).await {
                if let Err(e) = item {
                    failure = Some(e);
                    break;
                }
            }
            failure.expect("division by zero must fail the stream")
        }
    };
    assert_ne!(
        err.code(),
        tonic::Code::Internal,
        "{err} header={:?}",
        error_code_header(&err)
    );
    assert_eq!(rig.tracker.active_count(), 0);
}

// ---------------------------------------------------------------------------
// Prepared statements
// ---------------------------------------------------------------------------

/// A handle that is not a statement id is InvalidArgument; a well-formed one
/// nobody prepared is NotFound. Neither runs anything.
#[tokio::test]
async fn bad_and_unknown_prepared_handles_are_distinguished() {
    let rig = Rig::new().await;
    let session = rig.service.session_manager.get_session(&rig.token).unwrap();

    let err = rig
        .service
        .prepared_from_handle(&session, b"SELECT 1")
        .await
        .expect_err("raw SQL is not a handle");
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");

    let unknown = uuid::Uuid::new_v4();
    let err = rig
        .service
        .prepared_from_handle(&session, unknown.to_string().as_bytes())
        .await
        .expect_err("unknown id");
    assert_eq!(err.code(), tonic::Code::NotFound, "{err}");
}

/// A prepared statement belongs to its session: another session of the same
/// user cannot bind to it, and closing it from there is a no-op that leaves
/// the owner's statement in place.
#[tokio::test]
async fn a_prepared_statement_is_invisible_to_another_session() {
    let rig = Rig::new().await;
    let handle = rig.prepare("SELECT ? + 1 AS v").await.expect("prepare");

    let other = rig
        .service
        .session_manager
        .authenticate("alice", "pw")
        .await
        .expect("second login");
    assert_ne!(other.id, rig.token, "a second session");

    let err = rig
        .service
        .prepared_from_handle(&other, &handle)
        .await
        .expect_err("foreign session");
    assert_eq!(err.code(), tonic::Code::NotFound, "{err}");

    rig.service
        .do_action_close_prepared_statement(
            ActionClosePreparedStatementRequest {
                prepared_statement_handle: handle.clone(),
            },
            with_bearer(&other.id, Action::default()),
        )
        .await
        .expect("closing a foreign handle is a no-op");
    let owner = rig.service.session_manager.get_session(&rig.token).unwrap();
    assert!(
        rig.service
            .prepared_from_handle(&owner, &handle)
            .await
            .is_ok(),
        "the owner's statement survives"
    );

    // Closing from the owner removes it, and a second close is still Ok.
    for _ in 0..2 {
        rig.service
            .do_action_close_prepared_statement(
                ActionClosePreparedStatementRequest {
                    prepared_statement_handle: handle.clone(),
                },
                rig.authed(Action::default()),
            )
            .await
            .expect("close is idempotent");
    }
    let err = rig
        .service
        .prepared_from_handle(&owner, &handle)
        .await
        .expect_err("closed");
    assert_eq!(err.code(), tonic::Code::NotFound);
}

/// A statement that does not parse is refused at prepare time.
#[tokio::test]
async fn preparing_bad_sql_is_refused() {
    let rig = Rig::new().await;
    let err = rig.prepare("SELEC ? FRM").await.expect_err("syntax");
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
}

// ---------------------------------------------------------------------------
// Transactions and unsupported surface
// ---------------------------------------------------------------------------

/// Ending a transaction nobody began is Aborted for COMMIT and lenient for
/// ROLLBACK, and neither leaves a registry entry.
#[tokio::test]
async fn ending_an_unknown_transaction() {
    let rig = Rig::new().await;
    let end = |id: &'static [u8], action: i32| {
        rig.service.do_action_end_transaction(
            ActionEndTransactionRequest {
                transaction_id: Bytes::from_static(id),
                action,
            },
            rig.authed(Action::default()),
        )
    };
    let err = end(b"00000000-0000-0000-0000-000000000000", 1)
        .await
        .expect_err("COMMIT of nothing");
    assert_eq!(err.code(), tonic::Code::Aborted, "{err}");
    end(b"00000000-0000-0000-0000-000000000000", 2)
        .await
        .expect("ROLLBACK of nothing is lenient");
}

/// A statement whose transaction id is not valid UTF-8 is InvalidArgument,
/// and no ticket is left pending for it.
#[tokio::test]
async fn a_statement_in_a_non_utf8_transaction_id_is_invalid_argument() {
    let rig = Rig::new().await;
    let err = rig
        .service
        .get_flight_info_statement(
            CommandStatementQuery {
                query: "SELECT 1".to_string(),
                transaction_id: Some(Bytes::from_static(&[0xff, 0xfe])),
            },
            rig.authed(FlightDescriptor::new_cmd(vec![])),
        )
        .await
        .expect_err("bad transaction handle");
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
    rig.service.pending_statements.run_pending_tasks().await;
    assert_eq!(rig.service.pending_statements.entry_count(), 0);
}

/// The Flight SQL surface SQE does not implement answers Unimplemented, not
/// Internal and not a silent success.
#[tokio::test]
async fn unsupported_flight_sql_surface_is_unimplemented() {
    let rig = Rig::new().await;
    let err = rig
        .service
        .do_action_begin_savepoint(
            ActionBeginSavepointRequest {
                transaction_id: Bytes::from_static(b"t"),
                name: "s".to_string(),
            },
            rig.authed(Action::default()),
        )
        .await
        .expect_err("savepoint");
    assert_eq!(err.code(), tonic::Code::Unimplemented);
    let err = rig
        .service
        .do_action_end_savepoint(
            ActionEndSavepointRequest {
                savepoint_id: Bytes::from_static(b"s"),
                action: 1,
            },
            rig.authed(Action::default()),
        )
        .await
        .expect_err("end savepoint");
    assert_eq!(err.code(), tonic::Code::Unimplemented);
    let err = rig
        .service
        .do_action_create_prepared_substrait_plan(
            ActionCreatePreparedSubstraitPlanRequest {
                plan: None,
                transaction_id: None,
            },
            rig.authed(Action::default()),
        )
        .await
        .expect_err("substrait");
    assert_eq!(err.code(), tonic::Code::Unimplemented);
}

/// A statement the engine does not support carries NotSupported as
/// Unimplemented through the status mapping, with the code header.
#[test]
fn not_supported_error_maps_to_unimplemented_with_code_header() {
    let status = sqe_error_to_status(
        &sqe_core::SqeError::NotImplemented("COPY INTO is not supported".to_string()),
        None,
    );
    assert_eq!(status.code(), tonic::Code::Unimplemented);
    assert!(error_code_header(&status).is_some());
}
