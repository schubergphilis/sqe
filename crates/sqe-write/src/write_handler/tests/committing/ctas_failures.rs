//! CTAS that fails after the table was created: the rollback must leave no
//! table behind, and when the rollback itself fails the error must say so.

use super::fault_catalog::{Fault, FaultCatalog, Op};
use super::*;
use crate::write_handler::ctas_rollback::roll_back;
use arrow_array::{ArrayRef, StringArray};

/// A `src(v STRING)` table whose second row cannot be cast to INT, so the
/// SELECT fails while it is being executed, after `create_table` ran.
fn failing_source() -> DFSessionContext {
    let schema = Arc::new(arrow_schema::Schema::new(vec![Field::new(
        "v",
        DataType::Utf8,
        true,
    )]));
    let col: ArrayRef = Arc::new(StringArray::from(vec!["1", "not a number"]));
    let batch = RecordBatch::try_new(schema, vec![col]).expect("source batch");
    let ctx = DFSessionContext::new();
    ctx.register_batch("src", batch).expect("register src");
    ctx
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ctas_whose_select_fails_leaves_no_table_and_the_name_is_reusable() {
    let rig = SqliteRig::new().await;
    let h = handler(&rig);
    let ident = rig.ident("ctas_fail");

    let stmt = parse_one("CREATE TABLE default.ctas_fail AS SELECT CAST(v AS INT) AS n FROM src");
    let select_sql = ctas_select_sql(&stmt);
    let err = h
        .handle_ctas_streaming(
            &rig.session(),
            &stmt,
            &failing_source(),
            &select_sql,
            &mut None,
            &mut None,
        )
        .await
        .expect_err("the SELECT cannot be executed");
    assert!(
        !err.to_string().contains("stays registered"),
        "the rollback succeeded, so no orphan is reported: {err}"
    );
    assert!(
        !rig.catalog.table_exists(&ident).await.expect("exists"),
        "no table is left behind"
    );

    // The name is free again.
    run_ctas(&h, &rig, "CREATE TABLE default.ctas_fail AS SELECT 1 AS n").await;
    assert!(rig.catalog.table_exists(&ident).await.expect("exists"));
}

/// A rollback whose `drop_table` fails keeps the CTAS error's code and cause,
/// names the entry that stays registered, and still deletes the data.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_whose_drop_fails_names_the_orphan_and_deletes_the_data() {
    let rig = SqliteRig::new().await;
    let ident = seeded_id_v(&rig, "rb_drop_fails").await;
    let table = rig.load(&ident).await;
    let location = table.metadata().location().to_string();
    let data_files = rig.live_files(&ident).await;
    assert!(!data_files.is_empty(), "the seed wrote data files");

    let faults = Arc::new(FaultCatalog::new(rig.catalog.clone()));
    faults.arm(Op::DropTable, Fault::server_error());
    let catalog: Arc<dyn Catalog> = faults.clone();

    let cause =
        sqe_core::SqeError::with_code(sqe_core::SqeErrorCode::ExecutionFailed, "the SELECT failed");
    let err = roll_back(&catalog, &table, &ident, cause).await;

    assert_eq!(err.error_code(), sqe_core::SqeErrorCode::ExecutionFailed);
    let text = err.to_string();
    assert!(text.contains("the SELECT failed"), "{text}");
    assert!(text.contains("stays registered"), "{text}");
    assert!(text.contains("rb_drop_fails"), "{text}");
    assert_eq!(faults.calls(Op::DropTable), 1);
    assert!(
        rig.catalog.table_exists(&ident).await.expect("exists"),
        "the entry the rollback could not drop is still there"
    );
    for file in &data_files {
        assert!(
            !std::path::Path::new(file.file_path().trim_start_matches("file://")).exists(),
            "{} deleted under {location}",
            file.file_path()
        );
    }
}

/// A rollback whose drop works returns the CTAS error unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn a_rollback_whose_drop_works_returns_the_error_unchanged() {
    let rig = SqliteRig::new().await;
    let ident = seeded_id_v(&rig, "rb_drop_ok").await;
    let table = rig.load(&ident).await;
    let catalog: Arc<dyn Catalog> = Arc::new(FaultCatalog::new(rig.catalog.clone()));

    let cause =
        sqe_core::SqeError::with_code(sqe_core::SqeErrorCode::ExecutionFailed, "the SELECT failed");
    let err = roll_back(&catalog, &table, &ident, cause).await;

    assert_eq!(err.error_code(), sqe_core::SqeErrorCode::ExecutionFailed);
    assert!(!err.to_string().contains("stays registered"), "{err}");
    assert!(!rig.catalog.table_exists(&ident).await.expect("exists"));
}
