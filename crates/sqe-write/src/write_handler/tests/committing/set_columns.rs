//! The column an UPDATE or MERGE `SET` writes. A quoted or qualified name
//! writes that column; an unknown, repeated or tuple target is refused with
//! the table unchanged. An unknown column used to be dropped without a word,
//! so `UPDATE t SET nocol = 1` reported a row updated and wrote nothing.

use super::*;

fn seed_rows() -> Vec<(i64, Option<String>)> {
    vec![(1, s("a")), (2, s("b")), (3, s("c"))]
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quoted_or_qualified_set_column_is_written() {
    let rig = SqliteRig::new().await;
    let h = handler(&rig);
    for (name, set) in [
        ("set_plain", "v = 'z'"),
        ("set_quoted", "\"v\" = 'z'"),
        ("set_qualified", "set_qualified.v = 'z'"),
    ] {
        let ident = seeded_id_v(&rig, name).await;
        let n = run_update(
            &h,
            &rig,
            &format!("UPDATE default.{name} SET {set} WHERE id = 1"),
        )
        .await
        .unwrap_or_else(|e| panic!("{set}: {e}"));
        assert_eq!(n, 1, "{set}");
        assert_eq!(
            rows_of(rig.load(&ident).await).await,
            vec![(1, s("z")), (2, s("b")), (3, s("c"))],
            "{set}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bad_set_list_is_refused_and_writes_nothing() {
    let rig = SqliteRig::new().await;
    let h = handler(&rig);
    let ident = seeded_id_v(&rig, "set_bad").await;
    let main = rig.load(&ident).await.metadata().current_snapshot_id();
    for (set, code, text) in [
        ("nocol = 'z'", SqeErrorCode::ColumnNotFound, "\"nocol\""),
        ("\"V\" = 'z'", SqeErrorCode::ColumnNotFound, "\"V\""),
        (
            "v = 'y', v = 'z'",
            SqeErrorCode::InvalidArguments,
            "more than once",
        ),
        ("(id, v) = (9, 'z')", SqeErrorCode::NotSupported, "tuple"),
    ] {
        let err = run_update(
            &h,
            &rig,
            &format!("UPDATE default.set_bad SET {set} WHERE id = 1"),
        )
        .await
        .expect_err(set);
        assert_eq!(err.error_code(), code, "{set}: {err}");
        assert!(err.to_string().contains(text), "{set}: {err}");
    }
    let after = rig.load(&ident).await;
    assert_eq!(after.metadata().current_snapshot_id(), main);
    assert_eq!(rows_of(after).await, seed_rows());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_set_of_an_unknown_column_is_refused_and_writes_nothing() {
    let rig = SqliteRig::new().await;
    let h = handler(&rig);
    let ident = seeded_id_v(&rig, "set_merge").await;
    let main = rig.load(&ident).await.metadata().current_snapshot_id();
    for clause in [
        "WHEN MATCHED THEN UPDATE SET nocol = s.v",
        "WHEN NOT MATCHED BY SOURCE THEN UPDATE SET nocol = 'z'",
    ] {
        let err = run_merge(
            &h,
            &rig,
            &format!("MERGE INTO default.set_merge AS t USING src AS s ON t.id = s.id {clause}"),
            vec![id_v_batch(&[(2, "B")])],
            None,
        )
        .await
        .expect_err(clause);
        assert_eq!(
            err.error_code(),
            SqeErrorCode::ColumnNotFound,
            "{clause}: {err}"
        );
    }
    let after = rig.load(&ident).await;
    assert_eq!(after.metadata().current_snapshot_id(), main);
    assert_eq!(rows_of(after).await, seed_rows());
}
