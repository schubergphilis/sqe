#![cfg(feature = "test-sqlite")]
//! What a client sees when an explicit transaction cannot be committed, and
//! what the coordinator keeps afterwards.
//!
//! `QueryHandler` over an in-process sqlite Iceberg catalog (no Docker).
//! The transaction is the Flight SQL kind (`begin_client_transaction`): the
//! session carries the id, `COMMIT` is the SQL statement. The conflict is
//! made by moving `main` through the rig's own catalog handle after the
//! transaction's first write bound its branch; the non-conflict failure by
//! dropping the table out from under the open transaction.

use std::sync::Arc;

use serde_json::Value;
use sqe_coordinator::{query_tracker::QueryTracker, QueryHandler, RuntimeCatalogRegistry};
use sqe_core::{SecretStore, Session, SqeErrorCode};
use sqe_metrics::audit::{AuditFormat, AuditLogger};
use sqe_policy::PassthroughEnforcer;
use sqe_write::test_support::sqlite_rig::{id_v_batch, id_v_schema, SqliteRig};

struct Fixture {
    rig: SqliteRig,
    handler: QueryHandler,
    audit: Arc<AuditLogger>,
    audit_path: std::path::PathBuf,
}

impl Fixture {
    /// A handler over the rig with an audit log, and a table `t (id, v)`
    /// holding one row, committed straight to the catalog.
    async fn new() -> Self {
        let rig = SqliteRig::new().await;
        let audit_path = rig.root.join("audit.jsonl");
        let audit = Arc::new(
            AuditLogger::with_config(audit_path.to_str().unwrap(), AuditFormat::Native)
                .expect("audit logger"),
        );
        let config = rig.config.clone();
        let tracker = Arc::new(QueryTracker::new(&config.query_history));
        let handler = QueryHandler::new(
            Arc::new(PassthroughEnforcer),
            None,
            config,
            None,
            None,
            None,
            Some(Arc::clone(&audit)),
            tracker,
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
        Self {
            rig,
            handler,
            audit,
            audit_path,
        }
    }

    /// A session of `user` in the transaction `txn`.
    fn session(&self, user: &str, txn: Option<&str>) -> Session {
        let mut session = Session::new(
            user.to_string(),
            sqe_core::SecretString::new(self.rig.bearer.clone()),
            None,
            chrono::Utc::now() + chrono::Duration::hours(1),
            vec!["service_admin".to_string()],
        );
        session.default_schema = self.rig.session().default_schema;
        match txn {
            Some(id) => session.with_client_transaction_id(id.to_string()),
            None => session,
        }
    }

    fn begin(&self, user: &str) -> String {
        self.handler
            .begin_client_transaction(&self.session(user, None), None)
            .expect("begin")
    }

    /// `(id, v)` rows of `t` on main, sorted by id.
    async fn rows(&self) -> Vec<(i64, Option<String>)> {
        let mut rows = self.rig.scan_id_v(&self.rig.ident("t")).await;
        rows.sort();
        rows
    }

    fn records(&self, kind: &str) -> Vec<Value> {
        self.audit.flush();
        std::fs::read_to_string(&self.audit_path)
            .unwrap_or_default()
            .lines()
            .map(|l| serde_json::from_str::<Value>(l).expect("valid JSON line"))
            .filter(|v| v["kind"] == kind)
            .collect()
    }

    /// The `(action, reason)` of every transaction lifecycle record.
    fn lifecycle(&self) -> Vec<(String, Option<String>)> {
        self.records("transaction")
            .iter()
            .map(|v| {
                let t = &v["transaction"];
                (
                    t["action"].as_str().unwrap().to_string(),
                    t["reason"].as_str().map(str::to_string),
                )
            })
            .collect()
    }
}

fn seed_only() -> Vec<(i64, Option<String>)> {
    vec![(1, Some("seed".to_string()))]
}

/// The transaction lost a race for `main`: COMMIT fails with
/// `TransactionConflict`, the transaction is over (a second COMMIT says so,
/// a ROLLBACK is lenient), nothing the transaction wrote reached `main`, and
/// the lifecycle records the conflict.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_that_loses_the_race_is_a_conflict_and_ends_the_transaction() {
    let fx = Fixture::new().await;
    let id = fx.begin("conflict_user");
    let session = fx.session("conflict_user", Some(&id));

    fx.handler
        .execute(&session, "INSERT INTO t VALUES (2, 'in-txn')", None)
        .await
        .expect("a write inside the transaction");
    assert_eq!(
        fx.rows().await,
        seed_only(),
        "uncommitted: main is unchanged"
    );

    // Someone else commits to main after the transaction bound its branch.
    let table = fx.rig.load(&fx.rig.ident("t")).await;
    fx.rig
        .commit_rows(&table, vec![id_v_batch(&[(3, "other")])])
        .await;

    let err = fx
        .handler
        .execute(&session, "COMMIT", None)
        .await
        .expect_err("the commit must lose");
    assert_eq!(err.error_code(), SqeErrorCode::TransactionConflict, "{err}");
    assert!(
        !err.client_message().is_empty() && !err.client_message().contains("/iceberg/"),
        "no warehouse path in the client message: {}",
        err.client_message()
    );

    // Main holds the seed and the other writer's row, not the transaction's.
    assert_eq!(
        fx.rows().await,
        vec![
            (1, Some("seed".to_string())),
            (3, Some("other".to_string()))
        ]
    );

    // The transaction is over: COMMIT again is refused, ROLLBACK is lenient.
    let again = fx
        .handler
        .execute(&session, "COMMIT", None)
        .await
        .expect_err("already ended");
    assert_eq!(
        again.error_code(),
        SqeErrorCode::TransactionConflict,
        "{again}"
    );
    fx.handler
        .execute(&session, "ROLLBACK", None)
        .await
        .expect("ROLLBACK of an ended transaction is lenient");

    let lifecycle = fx.lifecycle();
    assert_eq!(
        lifecycle,
        vec![
            ("begin".to_string(), None),
            ("commit".to_string(), Some("conflict".to_string())),
        ],
        "one begin, one commit that ended in conflict, nothing for the re-sent COMMIT"
    );
}

/// A commit failing for a reason that is not a conflict (here: the table is
/// gone) is reported as something else and leaves the transaction OPEN, so
/// the client can retry the COMMIT or ROLLBACK. Nothing is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_that_fails_for_another_reason_keeps_the_transaction_open() {
    let fx = Fixture::new().await;
    let id = fx.begin("open_user");
    let session = fx.session("open_user", Some(&id));
    fx.handler
        .execute(&session, "INSERT INTO t VALUES (2, 'in-txn')", None)
        .await
        .expect("a write inside the transaction");

    fx.rig
        .catalog
        .drop_table(&fx.rig.ident("t"))
        .await
        .expect("drop the table under the open transaction");

    let err = fx
        .handler
        .execute(&session, "COMMIT", None)
        .await
        .expect_err("the publish cannot find its table");
    assert_ne!(
        err.error_code(),
        SqeErrorCode::TransactionConflict,
        "a missing table is not a race: {err}"
    );

    // Still open: a second COMMIT is attempted again (same class of failure),
    // not answered with "already ended".
    let retry = fx
        .handler
        .execute(&session, "COMMIT", None)
        .await
        .expect_err("still failing");
    assert_ne!(
        retry.error_code(),
        SqeErrorCode::TransactionConflict,
        "{retry}"
    );
    assert!(
        !retry.to_string().to_lowercase().contains("already"),
        "the transaction must still be open: {retry}"
    );

    // ROLLBACK ends it cleanly; after that the id is spent.
    fx.handler
        .execute(&session, "ROLLBACK", None)
        .await
        .expect("ROLLBACK of the open transaction");
    let lifecycle = fx.lifecycle();
    assert_eq!(
        lifecycle,
        vec![
            ("begin".to_string(), None),
            ("rollback".to_string(), Some("rolled_back".to_string())),
        ],
        "the failed COMMITs ended nothing; only the ROLLBACK did"
    );
}

/// COMMIT and ROLLBACK with no transaction are accepted (DB-API clients send
/// COMMIT after autocommit statements) and change nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_and_rollback_without_a_transaction_are_lenient_no_ops() {
    let fx = Fixture::new().await;
    let session = fx.session("autocommit_user", None);
    for sql in ["COMMIT", "ROLLBACK"] {
        fx.handler
            .execute(&session, sql, None)
            .await
            .unwrap_or_else(|e| panic!("{sql} without a transaction: {e}"));
    }
    assert_eq!(fx.rows().await, seed_only());
    assert!(
        fx.lifecycle().is_empty(),
        "no transaction began or ended: {:?}",
        fx.lifecycle()
    );
}

/// `BEGIN` inside a transaction is refused as unsupported and does not touch
/// the open one: its earlier write still commits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn begin_inside_a_transaction_is_refused_and_leaves_it_open() {
    let fx = Fixture::new().await;
    let id = fx.begin("nested_user");
    let session = fx.session("nested_user", Some(&id));
    fx.handler
        .execute(&session, "INSERT INTO t VALUES (2, 'in-txn')", None)
        .await
        .expect("write");

    let err = fx
        .handler
        .execute(&session, "BEGIN", None)
        .await
        .expect_err("nested BEGIN");
    assert_eq!(err.error_code(), SqeErrorCode::NotSupported, "{err}");
    assert!(err.to_string().contains("Nested"), "{err}");

    // Flight's BeginTransaction refuses the same way.
    let err = fx
        .handler
        .begin_client_transaction(&session, None)
        .expect_err("nested BeginTransaction");
    assert_eq!(err.error_code(), SqeErrorCode::NotSupported, "{err}");

    fx.handler
        .execute(&session, "COMMIT", None)
        .await
        .expect("the original transaction still commits");
    assert_eq!(
        fx.rows().await,
        vec![
            (1, Some("seed".to_string())),
            (2, Some("in-txn".to_string()))
        ]
    );
}

/// Another user cannot end, join or write into someone else's transaction,
/// and the owner's transaction is unaffected by the attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_users_transaction_id_is_refused_and_stays_open() {
    let fx = Fixture::new().await;
    let id = fx.begin("owner_user");
    let owner = fx.session("owner_user", Some(&id));
    fx.handler
        .execute(&owner, "INSERT INTO t VALUES (2, 'mine')", None)
        .await
        .expect("owner write");

    let thief = fx.session("thief_user", Some(&id));
    for sql in ["COMMIT", "INSERT INTO t VALUES (9, 'stolen')"] {
        let err = fx
            .handler
            .execute(&thief, sql, None)
            .await
            .expect_err("someone else's transaction");
        assert!(
            !matches!(err.error_code(), SqeErrorCode::InternalError),
            "{sql}: {err}"
        );
    }
    assert_eq!(fx.rows().await, seed_only(), "nothing reached main");

    fx.handler
        .execute(&owner, "COMMIT", None)
        .await
        .expect("the owner commits");
    assert_eq!(
        fx.rows().await,
        vec![(1, Some("seed".to_string())), (2, Some("mine".to_string()))],
        "the thief's row never landed"
    );
}
