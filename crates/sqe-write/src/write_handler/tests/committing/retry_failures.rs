//! The commit retry loops of `commit_rewrite_with_retry` (CoW DELETE, UPDATE,
//! MERGE, INSERT OVERWRITE) and `commit_with_retry` (INSERT, via
//! `commit_written_files`) when the catalog keeps refusing: retry exhaustion,
//! a non-retryable error, and an unknown outcome on a table that did or did
//! not move. Each test asserts that nothing partial is left on `main`.

use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use super::fault_catalog::{Fault, FaultCatalog, Op};
use super::*;
use crate::write_handler::{commit_with_retry, RewriteAttempt};

fn unknown_state(err: &dyn std::fmt::Display) -> bool {
    err.to_string().contains("commit state is unknown")
}

type Rows = Vec<(i64, Option<String>)>;

fn seed() -> Rows {
    vec![(1, s("a")), (2, s("b")), (3, s("c"))]
}

struct Fixture {
    rig: SqliteRig,
    ident: TableIdent,
    main: Option<i64>,
    faults: Arc<FaultCatalog>,
}

async fn fixture(name: &str) -> Fixture {
    let rig = SqliteRig::new().await;
    let ident = seeded_id_v(&rig, name).await;
    let main = rig.load(&ident).await.metadata().current_snapshot_id();
    let faults = Arc::new(FaultCatalog::new(rig.catalog.clone()));
    Fixture {
        rig,
        ident,
        main,
        faults,
    }
}

impl Fixture {
    async fn assert_untouched(&self) {
        let table = self.rig.load(&self.ident).await;
        assert_eq!(table.metadata().current_snapshot_id(), self.main);
        assert_eq!(rows_of(table).await, seed());
    }

    /// `(4, 'd')` through `commit_rewrite_with_retry`; returns how many times
    /// the rewrite was built.
    async fn rewrite(&self) -> (sqe_core::Result<Option<()>>, usize) {
        let h = handler(&self.rig);
        let builds = Arc::new(AtomicUsize::new(0));
        let counted = builds.clone();
        let result = h
            .commit_rewrite_with_retry(
                self.faults.as_ref(),
                &self.ident,
                "retry-failures",
                "DELETE",
                move |table| {
                    counted.fetch_add(1, AtomicOrdering::SeqCst);
                    async move {
                        let add = crate::writer::write_data_files(
                            &table,
                            vec![id_v_batch(&[(4, "d")])],
                            "rf",
                            crate::writer::parse_parquet_compression("zstd"),
                            crate::writer::new_upload_tracker(),
                        )
                        .await?;
                        Ok(Some(RewriteAttempt {
                            add,
                            remove: Vec::new(),
                            cleanup: None,
                            value: (),
                        }))
                    }
                },
            )
            .await;
        (result, builds.load(AtomicOrdering::SeqCst))
    }

    /// An append of the same row through `commit_with_retry`, the INSERT arm
    /// of `commit_written_files`.
    async fn append(&self) -> iceberg::Result<IcebergTable> {
        let faults = self.faults.clone();
        commit_with_retry(
            self.faults.as_ref(),
            &self.ident,
            "retry-failures",
            move |table| {
                let faults = faults.clone();
                async move {
                    let files = crate::writer::write_data_files(
                        &table,
                        vec![id_v_batch(&[(4, "d")])],
                        "rf",
                        crate::writer::parse_parquet_compression("zstd"),
                        crate::writer::new_upload_tracker(),
                    )
                    .await
                    .map_err(|e| {
                        iceberg::Error::new(iceberg::ErrorKind::Unexpected, e.to_string())
                    })?;
                    let tx = Transaction::new(&table);
                    let tx = tx.fast_append().add_data_files(files).apply(tx)?;
                    tx.commit(faults.as_ref()).await
                }
            },
        )
        .await
    }
}

// --- commit_rewrite_with_retry ----------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_that_loses_every_race_stops_after_four_attempts() {
    let f = fixture("rf_exhaust").await;
    f.faults.arm(
        Op::UpdateTable,
        Fault::conflict_not_retried_inside_commit().always(),
    );

    let (result, builds) = f.rewrite().await;
    let err = result.expect_err("every attempt conflicts");
    assert_eq!(err.error_code(), sqe_core::SqeErrorCode::ExecutionFailed);
    assert!(err.to_string().contains("Failed to commit DELETE"), "{err}");
    assert_eq!(builds, 4, "the rewrite is rebuilt on every attempt");
    assert_eq!(f.faults.calls(Op::UpdateTable), 4);
    f.assert_untouched().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_with_a_non_retryable_commit_error_is_not_retried() {
    let f = fixture("rf_fatal").await;
    f.faults.arm(Op::UpdateTable, Fault::unsupported().always());

    let (result, builds) = f.rewrite().await;
    let err = result.expect_err("a non-retryable error");
    assert!(err.to_string().contains("Failed to commit DELETE"), "{err}");
    assert_eq!(builds, 1);
    assert_eq!(f.faults.calls(Op::UpdateTable), 1);
    f.assert_untouched().await;
}

/// A 5xx that applied nothing: the table did not move, so the rewrite is
/// built again and commits.
#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_with_an_unknown_outcome_on_an_unmoved_table_commits_once() {
    let f = fixture("rf_unk_unmoved").await;
    f.faults.arm(Op::UpdateTable, Fault::server_error());

    let (result, builds) = f.rewrite().await;
    result.expect("the retry commits");
    assert_eq!(builds, 2);
    assert_eq!(f.faults.calls(Op::UpdateTable), 2);
    let mut rows = rows_of(f.rig.load(&f.ident).await).await;
    rows.sort();
    assert_eq!(
        rows.iter().filter(|(id, _)| *id == 4).count(),
        1,
        "{rows:?}"
    );
}

/// A 5xx after the commit landed: the table moved, so the rewrite is not
/// sent again (that would add the rows twice) and the caller gets the error.
#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_with_an_unknown_outcome_on_a_moved_table_is_not_repeated() {
    let f = fixture("rf_unk_moved").await;
    f.faults
        .arm(Op::UpdateTable, Fault::server_error().applied());

    let (result, builds) = f.rewrite().await;
    let err = result.expect_err("outcome unknown");
    assert!(unknown_state(&err), "{err}");
    assert_eq!(builds, 1);
    assert_eq!(f.faults.calls(Op::UpdateTable), 1);
    let rows = rows_of(f.rig.load(&f.ident).await).await;
    assert_eq!(
        rows.iter().filter(|(id, _)| *id == 4).count(),
        1,
        "the landed commit is there exactly once: {rows:?}"
    );
}

// --- commit_with_retry (INSERT, commit_written_files) ------------------

#[tokio::test(flavor = "multi_thread")]
async fn an_append_that_loses_every_race_stops_after_four_attempts() {
    let f = fixture("ap_exhaust").await;
    f.faults.arm(
        Op::UpdateTable,
        Fault::conflict_not_retried_inside_commit().always(),
    );

    f.append().await.expect_err("every attempt conflicts");
    assert_eq!(f.faults.calls(Op::UpdateTable), 4);
    f.assert_untouched().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_append_with_a_non_retryable_commit_error_is_not_retried() {
    let f = fixture("ap_fatal").await;
    f.faults.arm(Op::UpdateTable, Fault::unsupported().always());

    f.append().await.expect_err("a non-retryable error");
    assert_eq!(f.faults.calls(Op::UpdateTable), 1);
    f.assert_untouched().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn an_append_with_an_unknown_outcome_on_a_moved_table_is_not_repeated() {
    let f = fixture("ap_unk_moved").await;
    f.faults
        .arm(Op::UpdateTable, Fault::server_error().applied());

    let err = f.append().await.expect_err("outcome unknown");
    assert!(unknown_state(&err), "{err}");
    assert_eq!(f.faults.calls(Op::UpdateTable), 1);
    let rows = rows_of(f.rig.load(&f.ident).await).await;
    assert_eq!(
        rows.iter().filter(|(id, _)| *id == 4).count(),
        1,
        "{rows:?}"
    );
}
