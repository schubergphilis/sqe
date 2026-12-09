#![cfg(feature = "test-sqlite")]
//! A policy engine that refuses at planning time, seen through the handler
//! over an in-process sqlite Iceberg catalog: every statement kind that
//! reads or writes the table is refused `AccessDenied` (gRPC PermissionDenied)
//! without the table changing, and the message does not echo the plan.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::logical_expr::LogicalPlan;
use sqe_coordinator::{query_tracker::QueryTracker, QueryHandler, RuntimeCatalogRegistry};
use sqe_core::{SecretStore, Session, SessionUser, SqeError, SqeErrorCode};
use sqe_policy::{PolicyEnforcer, PolicySummary};
use sqe_write::test_support::sqlite_rig::{id_v_batch, id_v_schema, SqliteRig};

/// Denies every plan, the way a policy engine denies at planning time.
struct DenyEnforcer;

#[async_trait]
impl PolicyEnforcer for DenyEnforcer {
    async fn evaluate(
        &self,
        _user: &SessionUser,
        _scope: &sqe_policy::TableScope,
        _plan: LogicalPlan,
    ) -> sqe_core::Result<(LogicalPlan, PolicySummary)> {
        Err(SqeError::with_code(
            SqeErrorCode::AccessDenied,
            "access denied by policy",
        ))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_denied_statement_is_access_denied_and_writes_nothing() {
    let rig = SqliteRig::new().await;
    let config = rig.config.clone();
    let handler = QueryHandler::new(
        Arc::new(DenyEnforcer),
        None,
        config.clone(),
        None,
        None,
        None,
        None,
        Arc::new(QueryTracker::new(&config.query_history)),
        None,
        None,
        None,
        RuntimeCatalogRegistry::new(),
        SecretStore::new(),
    )
    .expect("QueryHandler::new");
    let table = rig.local_fs_table("t", &id_v_schema(), None).await;
    rig.commit_rows(&table, vec![id_v_batch(&[(1, "seed")])])
        .await;
    let ident = rig.ident("t");
    let snapshot = |t: &iceberg::table::Table| t.metadata().current_snapshot_id();
    let before = snapshot(&rig.load(&ident).await);
    let rows_before = rig.scan_id_v(&ident).await;

    let mut session: Session = rig.session();
    session.user.roles = vec!["service_admin".to_string()];
    for sql in [
        "SELECT * FROM t",
        "INSERT INTO t VALUES (2, 'x')",
        "DELETE FROM t WHERE id = 1",
        "UPDATE t SET v = 'x'",
        "TRUNCATE TABLE t",
    ] {
        let err = match handler.execute(&session, sql, None).await {
            Ok(_) => panic!("{sql} must be refused"),
            Err(e) => e,
        };
        assert_eq!(err.error_code(), SqeErrorCode::AccessDenied, "{sql}: {err}");
        let message = err.client_message();
        assert!(
            !message.contains("LogicalPlan") && !message.contains("TableScan"),
            "{sql}: plan text in the client message: {message}"
        );
    }

    assert_eq!(snapshot(&rig.load(&ident).await), before, "no new snapshot");
    assert_eq!(rig.scan_id_v(&ident).await, rows_before, "no rows changed");
}
