//! MERGE where one target row matches several source rows: the statement is
//! refused and the table is untouched, on both write modes.

use super::*;

const MERGE_SQL: &str = "MERGE INTO default.{t} AS t USING src AS s ON t.id = s.id \
     WHEN MATCHED THEN UPDATE SET v = s.v";

fn duplicates() -> Vec<RecordBatch> {
    vec![id_v_batch(&[(2, "x"), (2, "y")])]
}

async fn refused_and_untouched(props: std::collections::HashMap<String, String>, name: &str) {
    let rig = SqliteRig::new().await;
    let h = handler(&rig);
    let ident = seeded_id_v_with(&rig, name, props).await;
    let before = rig.load(&ident).await;
    let main = before.metadata().current_snapshot_id();
    let snapshots = snapshot_count(&before);

    let err = run_merge(
        &h,
        &rig,
        &MERGE_SQL.replace("{t}", name),
        duplicates(),
        None,
    )
    .await
    .expect_err("two source rows match id 2");
    assert_eq!(err.error_code(), sqe_core::SqeErrorCode::InvalidArguments);
    assert!(err.to_string().contains("cardinality violation"), "{err}");

    let after = rig.load(&ident).await;
    assert_eq!(after.metadata().current_snapshot_id(), main);
    assert_eq!(snapshot_count(&after), snapshots);
    assert_eq!(
        rows_of(after).await,
        vec![(1, s("a")), (2, s("b")), (3, s("c"))]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn cow_merge_with_duplicate_source_matches_is_refused() {
    refused_and_untouched(std::collections::HashMap::new(), "card_cow").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn mor_merge_with_duplicate_source_matches_is_refused() {
    let mut props = mor_props();
    props.insert("write.merge.mode".to_string(), "merge-on-read".to_string());
    refused_and_untouched(props, "card_mor").await;
}

/// With the check off the merge goes through; this pins what it leaves
/// behind, so a change to the opt-out shows up.
#[tokio::test(flavor = "multi_thread")]
async fn with_the_check_off_a_duplicate_match_is_not_refused() {
    let mut rig = SqliteRig::new().await;
    rig.config.query.merge_cardinality_check = false;
    let h = handler(&rig);
    let ident = seeded_id_v(&rig, "card_off").await;

    run_merge(
        &h,
        &rig,
        &MERGE_SQL.replace("{t}", "card_off"),
        duplicates(),
        None,
    )
    .await
    .expect("no cardinality check");

    let rows = rows_of(rig.load(&ident).await).await;
    assert!(
        rows.iter().filter(|(id, _)| *id == 2).count() >= 1,
        "id 2 survives the merge: {rows:?}"
    );
    assert_eq!(rows.iter().filter(|(id, _)| *id != 2).count(), 2);
}
