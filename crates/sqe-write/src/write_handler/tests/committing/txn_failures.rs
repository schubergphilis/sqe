//! COMMIT and the first write of a transaction when the catalog misbehaves:
//! 409s, 5xx with an unknown outcome, no multi-table support. Every test
//! asserts what is left behind (rows on `main`, `main`'s snapshot id, the
//! `sqe-txn-*` refs), not only the error code.

use std::collections::HashMap;

use super::fault_catalog::{bind_faults, Fault, FaultCatalog, Op};
use super::*;
use sqe_catalog::txn::TxnScope;

type Rows = Vec<(i64, Option<String>)>;

/// Retries without waiting, so an exhausted retry loop is quick.
fn fast_retries() -> HashMap<String, String> {
    HashMap::from([
        ("commit.retry.num-retries".to_string(), "1".to_string()),
        ("commit.retry.min-wait-ms".to_string(), "1".to_string()),
        ("commit.retry.max-wait-ms".to_string(), "1".to_string()),
    ])
}

fn seed() -> Rows {
    vec![(1, s("a")), (2, s("b")), (3, s("c"))]
}

fn seed_plus_four() -> Rows {
    let mut rows = seed();
    rows.push((4, s("d")));
    rows
}

/// A transaction that inserted `(4, 'd')` into each of `names` (seeded
/// `(id, v)` tables), committed nothing yet, publishing through a
/// [`FaultCatalog`].
struct Open {
    rig: SqliteRig,
    txn: Arc<TxnScope>,
    idents: Vec<TableIdent>,
    /// `main` of each table before the transaction.
    mains: Vec<Option<i64>>,
    faults: Arc<FaultCatalog>,
}

async fn open(names: &[&str]) -> Open {
    let rig = SqliteRig::new().await;
    let h = handler(&rig);
    let txn = new_txn();
    let mut idents = Vec::new();
    let mut mains = Vec::new();
    for name in names {
        let ident = seeded_id_v_with(&rig, name, fast_retries()).await;
        mains.push(rig.load(&ident).await.metadata().current_snapshot_id());
        insert_in(
            &h,
            &rig,
            &txn,
            &format!("INSERT INTO default.{name} VALUES (4, 'd')"),
        )
        .await
        .expect("INSERT inside the transaction");
        idents.push(ident);
    }
    let faults = bind_faults(&rig, &txn).await;
    Open {
        rig,
        txn,
        idents,
        mains,
        faults,
    }
}

impl Open {
    async fn publish(&self) -> sqe_core::Result<()> {
        sqe_catalog::txn::publish(&self.txn).await
    }

    /// Branches left on each table.
    async fn branches(&self) -> Vec<usize> {
        let mut out = Vec::new();
        for ident in &self.idents {
            out.push(txn_refs(&self.rig.load(ident).await).len());
        }
        out
    }

    /// `main` is where it was and holds the seed rows only.
    async fn assert_main_unmoved(&self) {
        for (ident, main) in self.idents.iter().zip(&self.mains) {
            let table = self.rig.load(ident).await;
            assert_eq!(table.metadata().current_snapshot_id(), *main, "{ident}");
            assert_eq!(rows_of(table).await, seed(), "{ident}");
        }
    }

    /// `main` holds the seed rows plus the transaction's row, and no branch
    /// is left.
    async fn assert_published(&self) {
        for ident in &self.idents {
            let table = self.rig.load(ident).await;
            assert!(txn_refs(&table).is_empty(), "{ident}: branch removed");
            assert_eq!(rows_of(table).await, seed_plus_four(), "{ident}");
        }
    }
}

fn assert_not_a_conflict(err: &sqe_core::SqeError) {
    assert_ne!(
        err.error_code(),
        sqe_core::SqeErrorCode::TransactionConflict,
        "{err}"
    );
    assert!(!err.to_string().contains("rolled back"), "{err}");
}

// --- 1. A 5xx after the commit landed ---------------------------------

/// The catalog persisted the publish and then answered 5xx. The first COMMIT
/// cannot know; it reports a catalog error, not a conflict. The data is on
/// `main` and the branch is gone, because the commit that removed it landed.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_commit_state_on_one_table_reports_a_catalog_error() {
    let t = open(&["tx_unk1"]).await;
    t.faults.arm(
        Op::UpdateTable,
        Fault::server_error().applied().publish_only(),
    );

    let err = t.publish().await.expect_err("5xx on the publish");
    assert_not_a_conflict(&err);
    assert_eq!(t.faults.calls(Op::UpdateTable), 1, "a 5xx is not retried");
    t.assert_published().await;
}

/// Same for two tables, through `commit_transaction`.
#[tokio::test(flavor = "multi_thread")]
async fn an_unknown_commit_state_on_two_tables_reports_a_catalog_error() {
    let t = open(&["tx_unk2_a", "tx_unk2_b"]).await;
    t.faults.arm(
        Op::CommitTransaction,
        Fault::server_error().applied().publish_only(),
    );

    let err = t.publish().await.expect_err("5xx on the publish");
    assert_not_a_conflict(&err);
    assert_eq!(t.faults.calls(Op::CommitTransaction), 1);
    t.assert_published().await;
}

/// The client sends COMMIT again after the 5xx. The transaction's data is
/// on `main` already, so the second COMMIT must not tell the client the
/// transaction was rolled back: it finds the head the first attempt sent
/// on `main`, ends Ok, and the data is on `main` exactly once.
#[tokio::test(flavor = "multi_thread")]
async fn a_second_commit_after_an_unknown_state_on_one_table_does_not_claim_a_rollback() {
    let t = open(&["tx_unk1_retry"]).await;
    t.faults.arm(
        Op::UpdateTable,
        Fault::server_error().applied().publish_only(),
    );
    t.publish().await.expect_err("5xx on the publish");
    t.faults.clear(Op::UpdateTable);

    t.publish()
        .await
        .expect("the second COMMIT finds the first one landed");
    t.assert_published().await;
    assert!(
        !t.txn.published().is_empty(),
        "the published heads are reported"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_commit_after_an_unknown_state_on_two_tables_does_not_claim_a_rollback() {
    let t = open(&["tx_unk2_retry_a", "tx_unk2_retry_b"]).await;
    t.faults.arm(
        Op::CommitTransaction,
        Fault::server_error().applied().publish_only(),
    );
    t.publish().await.expect_err("5xx on the publish");
    t.faults.clear(Op::CommitTransaction);

    t.publish()
        .await
        .expect("the second COMMIT finds the first one landed");
    t.assert_published().await;
    assert!(
        !t.txn.published().is_empty(),
        "the published heads are reported"
    );
}

// --- 2. Publish failure classes --------------------------------------

/// One 409 that the commit's own retry absorbs.
#[tokio::test(flavor = "multi_thread")]
async fn one_retryable_409_on_one_table_is_retried_and_commits() {
    let t = open(&["tx_409_once1"]).await;
    t.faults
        .arm(Op::UpdateTable, Fault::conflict().publish_only());

    t.publish().await.expect("COMMIT after one 409");
    assert!(
        t.faults.calls(Op::UpdateTable) >= 2,
        "the commit was retried"
    );
    t.assert_published().await;
}

/// One 409 that reaches publish's own retry loop (the commit does not retry
/// it): publish reloads and sends the commit again.
#[tokio::test(flavor = "multi_thread")]
async fn one_409_reaching_the_publish_loop_on_one_table_is_retried_and_commits() {
    let t = open(&["tx_409_loop1"]).await;
    t.faults.arm(
        Op::UpdateTable,
        Fault::conflict_not_retried_inside_commit().publish_only(),
    );

    t.publish().await.expect("COMMIT after one 409");
    t.assert_published().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_409_on_two_tables_is_retried_and_commits() {
    let t = open(&["tx_409_once2_a", "tx_409_once2_b"]).await;
    t.faults
        .arm(Op::CommitTransaction, Fault::conflict().publish_only());

    t.publish().await.expect("COMMIT after one 409");
    assert_eq!(t.faults.calls(Op::CommitTransaction), 2, "retried once");
    t.assert_published().await;
}

/// A 409 on every attempt is a lost transaction: conflict, every branch
/// dropped, `main` untouched.
#[tokio::test(flavor = "multi_thread")]
async fn a_409_on_every_attempt_rolls_one_table_back() {
    let t = open(&["tx_409_all1"]).await;
    t.faults
        .arm(Op::UpdateTable, Fault::conflict().always().publish_only());

    let err = t.publish().await.expect_err("409 every time");
    assert_eq!(
        err.error_code(),
        sqe_core::SqeErrorCode::TransactionConflict,
        "{err}"
    );
    assert_eq!(t.branches().await, vec![0], "the branch is dropped");
    t.assert_main_unmoved().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_409_on_every_attempt_rolls_the_publish_loop_back() {
    let t = open(&["tx_409_loop_all1"]).await;
    t.faults.arm(
        Op::UpdateTable,
        Fault::conflict_not_retried_inside_commit()
            .always()
            .publish_only(),
    );

    let err = t.publish().await.expect_err("409 every time");
    assert_eq!(
        err.error_code(),
        sqe_core::SqeErrorCode::TransactionConflict,
        "{err}"
    );
    assert!(t.faults.calls(Op::UpdateTable) >= 4, "four attempts");
    assert_eq!(t.branches().await, vec![0]);
    t.assert_main_unmoved().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_409_on_every_attempt_rolls_two_tables_back() {
    let t = open(&["tx_409_all2_a", "tx_409_all2_b"]).await;
    t.faults.arm(
        Op::CommitTransaction,
        Fault::conflict().always().publish_only(),
    );

    let err = t.publish().await.expect_err("409 every time");
    assert_eq!(
        err.error_code(),
        sqe_core::SqeErrorCode::TransactionConflict,
        "{err}"
    );
    assert_eq!(t.faults.calls(Op::CommitTransaction), 4, "four attempts");
    assert_eq!(t.branches().await, vec![0, 0], "both branches are dropped");
    t.assert_main_unmoved().await;
}

/// A 5xx that did not land: a catalog error, the branch is kept, and COMMIT
/// sent again with the fault gone succeeds.
#[tokio::test(flavor = "multi_thread")]
async fn a_5xx_that_did_not_land_keeps_the_branch_and_a_second_commit_succeeds() {
    let t = open(&["tx_5xx1"]).await;
    t.faults
        .arm(Op::UpdateTable, Fault::server_error().publish_only());

    let err = t.publish().await.expect_err("5xx on the publish");
    assert_not_a_conflict(&err);
    assert_eq!(t.branches().await, vec![1], "the transaction is still open");
    t.assert_main_unmoved().await;

    t.publish().await.expect("second COMMIT");
    t.assert_published().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_5xx_that_did_not_land_keeps_both_branches_and_a_second_commit_succeeds() {
    let t = open(&["tx_5xx2_a", "tx_5xx2_b"]).await;
    t.faults
        .arm(Op::CommitTransaction, Fault::server_error().publish_only());

    let err = t.publish().await.expect_err("5xx on the publish");
    assert_not_a_conflict(&err);
    assert_eq!(t.branches().await, vec![1, 1]);
    t.assert_main_unmoved().await;

    t.publish().await.expect("second COMMIT");
    t.assert_published().await;
}

/// A failed `load_table` while preparing the publish is a catalog error too,
/// and the branch stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_load_before_the_publish_keeps_the_branch() {
    let t = open(&["tx_load1"]).await;
    t.faults.arm(Op::LoadTable, Fault::server_error());

    let err = t.publish().await.expect_err("load fails");
    assert_not_a_conflict(&err);
    assert_eq!(t.branches().await, vec![1]);
    t.assert_main_unmoved().await;

    t.publish().await.expect("second COMMIT");
    t.assert_published().await;
}

/// A catalog that cannot commit several tables at once: `NotSupported`, the
/// transaction stays open, `main` is untouched.
#[tokio::test(flavor = "multi_thread")]
async fn a_catalog_without_multi_table_commit_leaves_the_transaction_open() {
    let t = open(&["tx_unsup_a", "tx_unsup_b"]).await;
    t.faults
        .arm(Op::CommitTransaction, Fault::unsupported().publish_only());

    let err = t.publish().await.expect_err("no atomic commit");
    assert_eq!(
        err.error_code(),
        sqe_core::SqeErrorCode::NotSupported,
        "{err}"
    );
    assert_eq!(t.branches().await, vec![1, 1], "branches kept");
    t.assert_main_unmoved().await;
}

// --- 3. The first write's branch creation ------------------------------

/// The commit that creates the transaction branch fails: the statement gets
/// the error, the transaction does not claim the table, no `sqe-txn-*` ref
/// exists, and COMMIT has nothing to publish. A later attempt claims it.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_branch_creation_claims_nothing_and_commit_is_a_no_op() {
    let rig = SqliteRig::new().await;
    let ident = seeded_id_v_with(&rig, "tx_branch_fail", fast_retries()).await;
    let main = rig.load(&ident).await.metadata().current_snapshot_id();
    let txn = new_txn();
    let faults = FaultCatalog::new(rig.session_catalog().await.as_catalog());
    faults.arm(Op::UpdateTable, Fault::server_error());
    let table = rig.load(&ident).await;

    let err = sqe_catalog::txn::scope(
        Some(Arc::clone(&txn)),
        sqe_catalog::txn::target_branch(&faults, &table),
    )
    .await
    .expect_err("branch creation fails");
    assert!(
        err.to_string()
            .contains("Failed to create transaction branch"),
        "{err}"
    );
    assert!(txn.tables().is_empty(), "the table is not recorded");
    assert!(txn_refs(&rig.load(&ident).await).is_empty());

    sqe_catalog::txn::publish(&txn)
        .await
        .expect("nothing to publish");
    let after = rig.load(&ident).await;
    assert_eq!(after.metadata().current_snapshot_id(), main);
    assert_eq!(rows_of(after).await, seed());

    // The fault was one-shot: the same statement can claim the table now.
    let branch = sqe_catalog::txn::scope(
        Some(Arc::clone(&txn)),
        sqe_catalog::txn::target_branch(&faults, &table),
    )
    .await
    .expect("second attempt");
    assert_eq!(branch, Some(txn.branch_name()));
    assert_eq!(txn.tables().len(), 1);
    assert_eq!(txn_refs(&rig.load(&ident).await), vec![txn.branch_name()]);
}
