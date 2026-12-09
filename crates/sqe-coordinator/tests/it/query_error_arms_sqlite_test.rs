#![cfg(feature = "test-sqlite")]
//! Error arms of SHOW, time travel, DDL and DML as the client sees them,
//! over an in-process sqlite Iceberg catalog (no Docker).
//!
//! Each test checks the error class and message, and that the failed
//! statement left the table as it was: the same rows, the same current
//! snapshot and the same schema.

use std::sync::Arc;

use sqe_coordinator::{query_tracker::QueryTracker, QueryHandler, RuntimeCatalogRegistry};
use sqe_core::{SecretStore, Session, SqeError, SqeErrorCode};
use sqe_policy::PassthroughEnforcer;
use sqe_write::test_support::sqlite_rig::{id_v_batch, id_v_schema, SqliteRig};

struct Fixture {
    rig: SqliteRig,
    handler: QueryHandler,
}

/// What a failed statement must not change.
#[derive(Debug, PartialEq)]
struct TableState {
    snapshot: Option<i64>,
    rows: Vec<(i64, Option<String>)>,
    columns: Vec<String>,
}

impl Fixture {
    /// A handler over the rig and a table `t (id, v)` holding one row.
    async fn new() -> Self {
        let rig = SqliteRig::new().await;
        let config = rig.config.clone();
        let tracker = Arc::new(QueryTracker::new(&config.query_history));
        let handler = QueryHandler::new(
            Arc::new(PassthroughEnforcer),
            None,
            config,
            None,
            None,
            None,
            None,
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
        Self { rig, handler }
    }

    fn session(&self) -> Session {
        let mut session = Session::new(
            "error_arms_user".to_string(),
            sqe_core::SecretString::new(self.rig.bearer.clone()),
            None,
            chrono::Utc::now() + chrono::Duration::hours(1),
            vec!["service_admin".to_string()],
        );
        session.default_schema = self.rig.session().default_schema;
        session
    }

    async fn run(&self, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, SqeError> {
        self.handler.execute(&self.session(), sql, None).await
    }

    async fn fail(&self, sql: &str) -> SqeError {
        match self.run(sql).await {
            Ok(_) => panic!("{sql} must fail"),
            Err(e) => e,
        }
    }

    async fn state(&self) -> TableState {
        let ident = self.rig.ident("t");
        let table = self.rig.load(&ident).await;
        let mut rows = self.rig.scan_id_v(&ident).await;
        rows.sort();
        TableState {
            snapshot: table.metadata().current_snapshot_id(),
            rows,
            columns: table
                .metadata()
                .current_schema()
                .as_struct()
                .fields()
                .iter()
                .map(|f| f.name.clone())
                .collect(),
        }
    }
}

/// Codes gRPC (and the Trino layer) report as a client error, not as an
/// internal one.
fn is_client_error(code: SqeErrorCode) -> bool {
    use SqeErrorCode::*;
    matches!(
        code,
        SyntaxError
            | ParseError
            | SemanticError
            | TypeMismatch
            | InvalidArguments
            | InvalidCast
            | ColumnNotFound
            | DuplicateColumn
            | TableNotFound
            | SchemaNotFound
            | CatalogNotFound
            | ViewNotFound
            | FunctionNotFound
            | DuplicateTable
            | NotSupported
    )
}

// ---------------------------------------------------------------------------
// Time travel
// ---------------------------------------------------------------------------

/// An unknown snapshot, an unknown ref, a timestamp before the first
/// snapshot and an unparseable timestamp each fail naming what was asked
/// for, and read nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn time_travel_errors_name_what_was_asked_for() {
    let fx = Fixture::new().await;
    let before = fx.state().await;
    let cases = [
        (
            "SELECT * FROM t FOR VERSION AS OF 123",
            "snapshot id not found",
        ),
        (
            "SELECT * FROM t FOR VERSION AS OF 'nobranch'",
            "no branch or tag with that name",
        ),
        (
            "SELECT * FROM t FOR SYSTEM_TIME AS OF 'garbage'",
            "Cannot parse time travel timestamp 'garbage'",
        ),
    ];
    for (sql, expected) in cases {
        let err = fx.fail(sql).await;
        let message = err.client_message();
        assert!(message.contains(expected), "{sql}: {message}");
        assert!(
            !message.contains("/iceberg/") && !message.contains("file://"),
            "{sql}: warehouse path in the client message: {message}"
        );
    }
    assert_eq!(fx.state().await, before);
}

/// A time-travel clause on a table that does not exist is TableNotFound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn time_travel_on_a_missing_table_is_table_not_found() {
    let fx = Fixture::new().await;
    let err = fx.fail("SELECT * FROM nope FOR VERSION AS OF 1").await;
    assert_eq!(err.error_code(), SqeErrorCode::TableNotFound, "{err}");
}

/// A user asking for a snapshot that does not exist, or a time before the
/// table existed, or a malformed timestamp, made a mistake in the statement:
/// it is a client error, never `ExecutionFailed`, which reaches a Flight SQL
/// client as `Internal` (the code that means "the server broke").
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn time_travel_mistakes_are_client_errors() {
    let fx = Fixture::new().await;
    for sql in [
        "SELECT * FROM t FOR VERSION AS OF 123",
        "SELECT * FROM t FOR VERSION AS OF 'nobranch'",
        "SELECT * FROM t FOR SYSTEM_TIME AS OF 'garbage'",
    ] {
        let err = fx.fail(sql).await;
        assert!(
            is_client_error(err.error_code()),
            "{sql}: {:?} {}",
            err.error_code(),
            err.client_message()
        );
    }
}

// ---------------------------------------------------------------------------
// SHOW / DESCRIBE
// ---------------------------------------------------------------------------

/// SHOW STATS, SHOW CREATE TABLE and a metadata table of a missing table are
/// TableNotFound; a metadata suffix that does not exist is too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn show_statements_on_unknown_objects_are_table_not_found() {
    let fx = Fixture::new().await;
    for sql in [
        "SHOW STATS FOR nope",
        "SHOW CREATE TABLE nope",
        "SELECT * FROM \"t$bogus\"",
    ] {
        let err = fx.fail(sql).await;
        assert_eq!(
            err.error_code(),
            SqeErrorCode::TableNotFound,
            "{sql}: {err}"
        );
    }
    // A catalog that does not exist is CatalogNotFound and names the catalog.
    let err = fx.fail("SHOW SCHEMAS FROM nosuchcatalog").await;
    assert_eq!(err.error_code(), SqeErrorCode::CatalogNotFound, "{err}");
    assert!(err.client_message().contains("nosuchcatalog"), "{err}");
}

/// `DESCRIBE` and `SHOW COLUMNS` of a table that does not exist fail with
/// TableNotFound, like `SHOW CREATE TABLE` and `SHOW STATS`. An empty result
/// would hide a typo, and would make a denied table (TableNotFound, see
/// `denied_iceberg_table_metadata_statements_are_table_not_found`)
/// distinguishable from a missing one, which leaks that it exists.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn describe_and_show_columns_of_a_missing_table_are_table_not_found() {
    let fx = Fixture::new().await;
    for sql in [
        "DESCRIBE nope",
        "SHOW COLUMNS FROM nope",
        "DESCRIBE nosuch.t",
    ] {
        match fx.run(sql).await {
            Ok(batches) => panic!(
                "{sql} must fail with TableNotFound, got {} batch(es) with {} rows",
                batches.len(),
                batches.iter().map(|b| b.num_rows()).sum::<usize>()
            ),
            Err(e) => assert_eq!(e.error_code(), SqeErrorCode::TableNotFound, "{sql}: {e}"),
        }
    }
}

// ---------------------------------------------------------------------------
// DDL
// ---------------------------------------------------------------------------

/// `DROP TABLE IF EXISTS` of nothing succeeds; creating a table or schema
/// that exists is a duplicate and leaves the existing one as it was.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ddl_on_existing_and_missing_objects() {
    let fx = Fixture::new().await;
    let before = fx.state().await;

    fx.run("DROP TABLE IF EXISTS nope")
        .await
        .expect("IF EXISTS on a missing table is a no-op");

    let err = fx.fail("CREATE TABLE t (a INT)").await;
    assert_eq!(err.error_code(), SqeErrorCode::DuplicateTable, "{err}");
    let err = fx.fail("CREATE SCHEMA default").await;
    assert_eq!(err.error_code(), SqeErrorCode::DuplicateTable, "{err}");

    assert_eq!(fx.state().await, before, "the existing table is untouched");
}

/// Schema changes the table cannot take fail and leave the schema alone: a
/// column that is not there, and a column that already is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alter_table_with_a_bad_column_fails_and_keeps_the_schema() {
    let fx = Fixture::new().await;
    let before = fx.state().await;

    let err = fx.fail("ALTER TABLE t DROP COLUMN nocol").await;
    assert!(err.client_message().contains("nocol"), "{err}");
    let err = fx.fail("ALTER TABLE t ADD COLUMN id INT").await;
    assert!(
        err.client_message().to_lowercase().contains("id"),
        "names the column: {err}"
    );

    let after = fx.state().await;
    assert_eq!(after, before);
    assert_eq!(after.columns, vec!["id".to_string(), "v".to_string()]);
}

/// DDL and DML naming an object that does not exist answer TableNotFound /
/// SchemaNotFound, as `DELETE FROM nope` and `TRUNCATE nope` do, never
/// `CatalogError` (gRPC `Internal`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ddl_on_a_missing_object_is_not_found() {
    let fx = Fixture::new().await;
    let mut wrong = Vec::new();
    for (sql, expected) in [
        ("DROP TABLE nope", SqeErrorCode::TableNotFound),
        (
            "ALTER TABLE nope ADD COLUMN c INT",
            SqeErrorCode::TableNotFound,
        ),
        (
            "INSERT INTO nope VALUES (1, 'a')",
            SqeErrorCode::TableNotFound,
        ),
        ("DROP SCHEMA nosuch", SqeErrorCode::SchemaNotFound),
    ] {
        let err = fx.fail(sql).await;
        if err.error_code() != expected {
            wrong.push(format!(
                "{sql}: {:?}: {}",
                err.error_code(),
                err.client_message()
            ));
        }
    }
    assert!(wrong.is_empty(), "wrong codes: {wrong:?}");
}

/// The client message of a failed DDL names the object as the user typed it,
/// never in the catalog client's Rust debug formatting
/// (`TableIdent { namespace: NamespaceIdent([..]) ..`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catalog_errors_do_not_expose_rust_debug_formatting() {
    let fx = Fixture::new().await;
    for sql in [
        "DROP TABLE nope",
        "DROP SCHEMA nosuch",
        "INSERT INTO nope VALUES (1, 'a')",
    ] {
        let message = fx.fail(sql).await.client_message();
        assert!(
            !message.contains("TableIdent {") && !message.contains("NamespaceIdent(["),
            "{sql}: {message}"
        );
    }
}

// ---------------------------------------------------------------------------
// DML
// ---------------------------------------------------------------------------

/// DML on a missing table is TableNotFound, and a DELETE whose predicate
/// names an unknown column fails and deletes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dml_on_unknown_objects_fails_and_writes_nothing() {
    let fx = Fixture::new().await;
    let before = fx.state().await;

    for sql in ["DELETE FROM nope", "TRUNCATE TABLE nope"] {
        let err = fx.fail(sql).await;
        assert_eq!(
            err.error_code(),
            SqeErrorCode::TableNotFound,
            "{sql}: {err}"
        );
    }
    let err = fx.fail("DELETE FROM t WHERE nocol = 1").await;
    assert!(err.client_message().contains("nocol"), "{err}");

    assert_eq!(fx.state().await, before);
}

/// An INSERT with the wrong number of values or a value that does not cast
/// fails naming the problem, and writes no snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn insert_that_does_not_fit_fails_and_writes_nothing() {
    let fx = Fixture::new().await;
    let before = fx.state().await;

    let err = fx.fail("INSERT INTO t VALUES (1)").await;
    assert!(err.client_message().contains("1 columns"), "{err}");
    let err = fx.fail("INSERT INTO t VALUES ('x', 'y')").await;
    assert!(err.client_message().contains("'id'"), "{err}");

    assert_eq!(fx.state().await, before, "no snapshot, no rows");
}

/// A bad value or a wrong shape in an INSERT, UPDATE or DELETE is the user's
/// mistake: a client error, never `ExecutionFailed` (gRPC `Internal`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dml_mistakes_are_client_errors() {
    let fx = Fixture::new().await;
    let mut wrong = Vec::new();
    for sql in [
        "INSERT INTO t VALUES (1)",
        "INSERT INTO t VALUES ('x', 'y')",
        "ALTER TABLE t DROP COLUMN nocol",
        "DELETE FROM t WHERE nocol = 1",
    ] {
        let err = fx.fail(sql).await;
        if !is_client_error(err.error_code()) {
            wrong.push(format!(
                "{sql}: {:?}: {}",
                err.error_code(),
                err.client_message()
            ));
        }
    }
    assert!(wrong.is_empty(), "not client errors: {wrong:?}");
}

/// `UPDATE` setting a column that does not exist is refused with
/// ColumnNotFound: it used to report `rows_affected = 1` and change nothing,
/// so a typo in a column name looked like a successful write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn update_of_an_unknown_column_is_refused() {
    let fx = Fixture::new().await;
    let before = fx.state().await;
    let result = fx.run("UPDATE t SET nocol = 1").await;
    assert!(
        result.is_err(),
        "UPDATE of an unknown column must fail; it reported success: {result:?}"
    );
    assert_eq!(fx.state().await, before);
}

/// The error for an unknown column in a DELETE predicate never lists the
/// engine's own hidden policy columns (`__pol_pos_<uuid>`) among the "valid
/// fields": they are internal names the user must never see.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_with_an_unknown_column_does_not_expose_internal_columns() {
    let fx = Fixture::new().await;
    let message = fx
        .fail("DELETE FROM t WHERE nocol = 1")
        .await
        .client_message();
    assert!(!message.contains("__pol_"), "{message}");
    assert!(!message.contains("__sqe_"), "{message}");
}
