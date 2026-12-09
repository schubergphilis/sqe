//! End-to-end verification that `write.{delete,update,merge}.mode` set via
//! CTAS `TBLPROPERTIES` is honored at write time, not just persisted (#371).
//!
//! MR !557 fixed both CTAS handlers silently dropping user `TBLPROPERTIES`,
//! so the mode strings now reach Iceberg table metadata. These tests close
//! the remaining gap: proving the DML dispatchers read the property at
//! MERGE/DELETE/UPDATE time and produce the matching file layout.
//!
//! Dispatch semantics under test (write_handler.rs):
//!
//! - DELETE + `merge-on-read`: equality deletes when the table declares
//!   identifier-field-ids, otherwise position deletes. Never rewrites
//!   data files.
//! - UPDATE/MERGE + `merge-on-read`: equality deletes when the table
//!   declares identifier-field-ids, otherwise a DOCUMENTED fallback to
//!   CoW (a CTAS table has no identifier fields until
//!   `ALTER TABLE ... SET IDENTIFIER FIELDS`, so this fallback is the
//!   expected behaviour right after CTAS).
//! - Property absent: CoW everywhere (Iceberg spec default).
//!
//! Every test is `#[ignore]` because each needs the running stack:
//!
//! ```text
//! docker compose -f docker-compose.test.yml up -d
//! ./scripts/bootstrap-test.sh
//! cargo test -p sqe-coordinator --test it -- --ignored ctas_write_modes
//! ```
//!
//! File-level evidence comes from the `table_files` TVF (live data files
//! only; delete files are invisible to it) and the latest snapshot's
//! `summary` JSON from `table_snapshots`.

use arrow_array::{Array, Int64Array, StringArray};
use std::collections::HashMap;

/// Count live data files via the `table_files` TVF (`content = 0` drops
/// position/equality delete files), so this measures exactly the
/// "did the engine rewrite data files" question.
async fn live_data_file_count(
    handler: &sqe_coordinator::QueryHandler,
    session: &sqe_core::Session,
    namespace: &str,
    table: &str,
) -> i64 {
    let batches = handler
        .execute(
            session,
            &format!(
                "SELECT COUNT(*) FROM table_files('{namespace}', '{table}') WHERE content = 0"
            ),
            None,
        )
        .await
        .expect("table_files scan");
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64Array")
        .value(0)
}

/// Fetch `(operation, summary-json)` of the most recent snapshot.
async fn latest_snapshot(
    handler: &sqe_coordinator::QueryHandler,
    session: &sqe_core::Session,
    namespace: &str,
    table: &str,
) -> (String, HashMap<String, String>) {
    let batches = handler
        .execute(
            session,
            &format!(
                "SELECT operation, summary \
                 FROM table_snapshots('{namespace}', '{table}') \
                 ORDER BY committed_at DESC, snapshot_id DESC LIMIT 1"
            ),
            None,
        )
        .await
        .expect("table_snapshots scan");
    let op = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("operation column")
        .value(0)
        .to_string();
    let summary_json = batches[0]
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("summary column")
        .value(0)
        .to_string();
    let summary: HashMap<String, String> = serde_json::from_str(&summary_json).unwrap_or_default();
    (op, summary)
}

/// Numeric summary key lookup; missing key counts as 0 (Iceberg omits
/// zero-valued counters from the snapshot summary).
fn summary_count(summary: &HashMap<String, String>, key: &str) -> i64 {
    summary.get(key).and_then(|v| v.parse().ok()).unwrap_or(0)
}

async fn exec(
    handler: &sqe_coordinator::QueryHandler,
    session: &sqe_core::Session,
    sql: &str,
) -> Vec<arrow_array::RecordBatch> {
    handler
        .execute(session, sql, None)
        .await
        .unwrap_or_else(|e| panic!("query failed: {sql}: {e}"))
}

async fn scalar_i64(
    handler: &sqe_coordinator::QueryHandler,
    session: &sqe_core::Session,
    sql: &str,
) -> i64 {
    let batches = exec(handler, session, sql).await;
    crate::common::i64s(batches[0].column(0)).value(0)
}

/// CTAS seed + two single-row INSERTs -> three live data files, one row
/// each, ids 1..=3. Single-row files make CoW-vs-MoR discrimination a
/// plain file-count check.
async fn seed_three_files(
    handler: &sqe_coordinator::QueryHandler,
    session: &sqe_core::Session,
    fq: &str,
    tblproperties: &str,
) {
    let _ = exec(handler, session, &format!("DROP TABLE IF EXISTS {fq}")).await;
    let props = if tblproperties.is_empty() {
        String::new()
    } else {
        format!(" TBLPROPERTIES ({tblproperties})")
    };
    exec(
        handler,
        session,
        &format!("CREATE TABLE {fq}{props} AS SELECT 1 AS id, 10 AS v"),
    )
    .await;
    exec(
        handler,
        session,
        &format!("INSERT INTO {fq} VALUES (2, 20)"),
    )
    .await;
    exec(
        handler,
        session,
        &format!("INSERT INTO {fq} VALUES (3, 30)"),
    )
    .await;
}

// ─────────────────────────────────────────────────────────────────────────
// DELETE: merge-on-read via CTAS property -> position deletes, no rewrite
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn ctas_delete_mode_mor_writes_position_deletes() {
    let (session, handler) = crate::common::setup_handler().await;
    let ns = "default";
    let name = "ctas_del_mor_371";
    let fq = format!("{ns}.{name}");

    // V2: the position-delete path; V3 writes deletion vectors (v3_e2e).
    seed_three_files(
        &handler,
        &session,
        &fq,
        "'write.delete.mode' = 'merge-on-read', 'format-version' = '2'",
    )
    .await;
    assert_eq!(live_data_file_count(&handler, &session, ns, name).await, 3);

    exec(
        &handler,
        &session,
        &format!("DELETE FROM {fq} WHERE id = 1"),
    )
    .await;

    // MoR must not rewrite data files: all three stay live, the delete
    // lands as a delete file in the delete manifest.
    assert_eq!(
        live_data_file_count(&handler, &session, ns, name).await,
        3,
        "MoR DELETE on a CTAS table must NOT rewrite data files"
    );
    let (op, summary) = latest_snapshot(&handler, &session, ns, name).await;
    assert!(
        summary_count(&summary, "added-delete-files") >= 1,
        "MoR DELETE must commit at least one delete file; \
         operation={op} summary={summary:?}"
    );
    assert_eq!(
        summary_count(&summary, "deleted-data-files"),
        0,
        "MoR DELETE must not remove data files; summary={summary:?}"
    );

    assert_eq!(
        scalar_i64(&handler, &session, &format!("SELECT COUNT(*) FROM {fq}")).await,
        2,
        "deleted row must be invisible through the read path"
    );

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
}

// ─────────────────────────────────────────────────────────────────────────
// DELETE: property absent -> documented default is copy-on-write
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn ctas_delete_mode_default_is_cow() {
    let (session, handler) = crate::common::setup_handler().await;
    let ns = "default";
    let name = "ctas_del_cow_371";
    let fq = format!("{ns}.{name}");

    seed_three_files(&handler, &session, &fq, "").await;
    assert_eq!(live_data_file_count(&handler, &session, ns, name).await, 3);

    exec(
        &handler,
        &session,
        &format!("DELETE FROM {fq} WHERE id = 1"),
    )
    .await;

    // CoW rewrites: the single-row file holding id=1 disappears and no
    // replacement is written (nothing survives the predicate in it).
    assert_eq!(
        live_data_file_count(&handler, &session, ns, name).await,
        2,
        "default (CoW) DELETE must rewrite the affected data file away"
    );
    let (op, summary) = latest_snapshot(&handler, &session, ns, name).await;
    assert_eq!(
        summary_count(&summary, "added-delete-files"),
        0,
        "CoW DELETE must not write delete files; operation={op} summary={summary:?}"
    );

    assert_eq!(
        scalar_i64(&handler, &session, &format!("SELECT COUNT(*) FROM {fq}")).await,
        2
    );

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
}

// ─────────────────────────────────────────────────────────────────────────
// UPDATE: merge-on-read via CTAS property. A CTAS table has no identifier
// fields until `ALTER TABLE ... SET IDENTIFIER FIELDS` declares them, so
// the dispatcher's documented fallback to CoW must kick in: correct
// results, no delete files.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn ctas_update_mode_mor_without_pk_falls_back_to_cow() {
    let (session, handler) = crate::common::setup_handler().await;
    let ns = "default";
    let name = "ctas_upd_mor_371";
    let fq = format!("{ns}.{name}");

    seed_three_files(
        &handler,
        &session,
        &fq,
        "'write.update.mode' = 'merge-on-read'",
    )
    .await;

    exec(
        &handler,
        &session,
        &format!("UPDATE {fq} SET v = 99 WHERE id = 2"),
    )
    .await;

    assert_eq!(
        scalar_i64(
            &handler,
            &session,
            &format!("SELECT v FROM {fq} WHERE id = 2")
        )
        .await,
        99,
        "UPDATE result must be visible regardless of mode"
    );
    assert_eq!(
        scalar_i64(&handler, &session, &format!("SELECT COUNT(*) FROM {fq}")).await,
        3
    );

    // No PK -> the MoR request must degrade to CoW: a rewrite commit
    // with zero delete files.
    let (op, summary) = latest_snapshot(&handler, &session, ns, name).await;
    assert_eq!(
        summary_count(&summary, "added-delete-files"),
        0,
        "MoR UPDATE without identifier-field-ids must fall back to CoW \
         (no delete files); operation={op} summary={summary:?}"
    );

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
}

// ─────────────────────────────────────────────────────────────────────────
// MERGE: merge-on-read via CTAS property, same no-PK fallback contract.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn ctas_merge_mode_mor_without_pk_falls_back_to_cow() {
    let (session, handler) = crate::common::setup_handler().await;
    let ns = "default";
    let name = "ctas_merge_mor_371";
    let fq = format!("{ns}.{name}");

    seed_three_files(
        &handler,
        &session,
        &fq,
        "'write.merge.mode' = 'merge-on-read'",
    )
    .await;

    exec(
        &handler,
        &session,
        &format!(
            "MERGE INTO {fq} t \
             USING (SELECT 2 AS id, 200 AS v UNION ALL SELECT 4 AS id, 40 AS v) src \
             ON t.id = src.id \
             WHEN MATCHED THEN UPDATE SET v = src.v \
             WHEN NOT MATCHED THEN INSERT (id, v) VALUES (src.id, src.v)"
        ),
    )
    .await;

    assert_eq!(
        scalar_i64(
            &handler,
            &session,
            &format!("SELECT v FROM {fq} WHERE id = 2")
        )
        .await,
        200,
        "MATCHED UPDATE branch must surface the new value"
    );
    assert_eq!(
        scalar_i64(
            &handler,
            &session,
            &format!("SELECT v FROM {fq} WHERE id = 4")
        )
        .await,
        40,
        "NOT MATCHED INSERT branch must surface the new row"
    );
    assert_eq!(
        scalar_i64(&handler, &session, &format!("SELECT COUNT(*) FROM {fq}")).await,
        4
    );

    let (op, summary) = latest_snapshot(&handler, &session, ns, name).await;
    assert_eq!(
        summary_count(&summary, "added-delete-files"),
        0,
        "MoR MERGE without identifier-field-ids must fall back to CoW \
         (no delete files); operation={op} summary={summary:?}"
    );

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
}

// ─────────────────────────────────────────────────────────────────────────
// Persistence: all three mode properties set on a CTAS survive to table
// metadata and surface through SHOW CREATE TABLE (the !557 fix itself).
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn ctas_write_mode_properties_survive_to_metadata() {
    let (session, handler) = crate::common::setup_handler().await;
    let fq = "default.ctas_props_371";

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
    exec(
        &handler,
        &session,
        &format!(
            "CREATE TABLE {fq} TBLPROPERTIES ( \
                 'write.delete.mode' = 'merge-on-read', \
                 'write.update.mode' = 'merge-on-read', \
                 'write.merge.mode'  = 'merge-on-read' \
             ) AS SELECT 1 AS id, 10 AS v"
        ),
    )
    .await;

    let batches = exec(&handler, &session, &format!("SHOW CREATE TABLE {fq}")).await;
    let ddl = batches
        .iter()
        .flat_map(|b| {
            let col = b
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("ddl");
            (0..col.len())
                .map(|i| col.value(i).to_string())
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>()
        .join("\n");
    for key in ["write.delete.mode", "write.update.mode", "write.merge.mode"] {
        assert!(
            ddl.contains(key),
            "SHOW CREATE TABLE lost the {key} property set via CTAS: {ddl}"
        );
    }

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
}

/// The single DDL string `SHOW CREATE TABLE` returns.
async fn show_create(
    handler: &sqe_coordinator::QueryHandler,
    session: &sqe_core::Session,
    table: &str,
) -> String {
    let batches = exec(handler, session, &format!("SHOW CREATE TABLE {table}")).await;
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("ddl")
        .value(0)
        .to_string()
}

// ─────────────────────────────────────────────────────────────────────────
// SHOW CREATE TABLE straight after a commit lists the columns (#850). Every
// table commit drops the namespace's listing snapshot, and SHOW CREATE TABLE
// read `information_schema.columns` without the pre-plan refresh that fills
// it, so the body came back empty until some other query re-listed.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn show_create_table_right_after_ctas_lists_columns_850() {
    let (session, handler) = crate::common::setup_handler().await;
    let src = "default.show_create_src_850";
    let dst = "default.show_create_ctas_850";
    for t in [src, dst] {
        let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
    }
    exec(
        &handler,
        &session,
        &format!("CREATE TABLE {src} (id INT, s VARCHAR)"),
    )
    .await;
    exec(
        &handler,
        &session,
        &format!("INSERT INTO {src} VALUES (1, 'a')"),
    )
    .await;
    exec(
        &handler,
        &session,
        &format!("CREATE TABLE {dst} AS SELECT id, s FROM {src}"),
    )
    .await;

    let ddl = show_create(&handler, &session, dst).await;
    assert!(
        ddl.contains("   id ") && ddl.contains("   s "),
        "SHOW CREATE TABLE right after CTAS: {ddl}"
    );

    // ALTER and INSERT are commits too; neither may empty the next SHOW CREATE.
    exec(
        &handler,
        &session,
        &format!("ALTER TABLE {dst} ADD COLUMN n BIGINT"),
    )
    .await;
    exec(
        &handler,
        &session,
        &format!("INSERT INTO {dst} VALUES (2, 'b', 3)"),
    )
    .await;
    let ddl = show_create(&handler, &session, dst).await;
    assert!(
        ddl.contains("   id ") && ddl.contains("   s ") && ddl.contains("   n "),
        "SHOW CREATE TABLE right after ALTER + INSERT: {ddl}"
    );

    for t in [src, dst] {
        let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
    }
}

/// `column|data_type` for every column of `table`, from DESCRIBE.
async fn describe(
    handler: &sqe_coordinator::QueryHandler,
    session: &sqe_core::Session,
    table: &str,
) -> Vec<String> {
    let batches = exec(handler, session, &format!("DESCRIBE {table}")).await;
    let mut out = Vec::new();
    for b in &batches {
        let names = b
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("name");
        let types = b
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("type");
        for i in 0..b.num_rows() {
            out.push(format!("{}|{}", names.value(i), types.value(i)));
        }
    }
    out
}

// ─────────────────────────────────────────────────────────────────────────
// SHOW CREATE TABLE writes Trino types that CREATE TABLE takes back. It
// printed Arrow display strings (`Int32`, `Timestamp(ns)`), which no
// CREATE TABLE parses, and an empty statement for a missing table.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn show_create_table_round_trips_its_column_types() {
    let (session, handler) = crate::common::setup_handler().await;
    let src = "default.show_create_types_src";
    let copy = "default.show_create_types_copy";
    for t in [src, copy] {
        let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
    }
    let ctas = format!(
        "CREATE TABLE {src} AS SELECT CAST(1 AS INT) AS i, CAST(2 AS BIGINT) AS b, \
         CAST(1.5 AS DECIMAL(10,2)) AS d, CAST(1 AS DOUBLE) AS f, true AS t, \
         TIMESTAMP '2024-01-01 00:00:00' AS ts, 'x' AS s, DATE '2024-01-01' AS dt, \
         named_struct('x', 1, 'y', 'a') AS r"
    );
    exec(&handler, &session, &ctas).await;

    let ddl = show_create(&handler, &session, src).await;
    for column in [
        "   i integer",
        "   b bigint",
        "   d decimal(10,2)",
        "   f double",
        "   t boolean",
        "   ts timestamp(6)",
        "   s varchar",
        "   dt date",
        "   r row(x integer,y varchar)",
    ] {
        assert!(ddl.contains(column), "missing `{column}` in: {ddl}");
    }
    let copy_ddl = ddl.replacen("show_create_types_src", "show_create_types_copy", 1);
    exec(&handler, &session, &copy_ddl).await;
    assert_eq!(
        describe(&handler, &session, copy).await,
        describe(&handler, &session, src).await
    );

    let missing_sql = "SHOW CREATE TABLE default.show_create_no_such";
    let missing = handler
        .execute(&session, missing_sql, None)
        .await
        .expect_err("SHOW CREATE TABLE of a missing table");
    assert_eq!(
        missing.error_code(),
        sqe_core::SqeErrorCode::TableNotFound,
        "err: {missing}"
    );

    for t in [src, copy] {
        let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
    }
}

// ─────────────────────────────────────────────────────────────────────────
// CREATE TABLE and ALTER TABLE ADD COLUMN take Trino's nested types
// (`array(T)`, `map(K, V)`, `row(f T)` with parameterized fields), and
// SHOW CREATE TABLE quotes the column names that need it, so the DDL it
// prints creates the same table again.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn nested_type_ddl_round_trips_through_show_create() {
    let (session, handler) = crate::common::setup_handler().await;
    let src = "default.nested_type_ddl_src";
    let copy = "default.nested_type_ddl_copy";
    for t in [src, copy] {
        let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
    }
    let create = format!(
        "CREATE TABLE {src} (id integer, a array(integer), b ARRAY(INT), \
         m map(varchar, bigint), m2 MAP<VARCHAR, BIGINT>, \
         r row(x decimal(10,2), y varchar), \"select\" varchar, \"My Col\" bigint)"
    );
    exec(&handler, &session, &create).await;
    let expected = [
        "id|integer",
        "a|array(integer)",
        "b|array(integer)",
        "m|map(varchar,bigint)",
        "m2|map(varchar,bigint)",
        "r|row(x decimal(10,2),y varchar)",
        "select|varchar",
        "My Col|bigint",
    ];
    assert_eq!(describe(&handler, &session, src).await, expected);

    let insert = format!(
        "INSERT INTO {src} SELECT 1, make_array(1, 2), make_array(3), map(['k'], [7]), \
         map(['j'], [8]), named_struct('x', CAST(1.5 AS DECIMAL(10,2)), 'y', 'v'), 's', 9"
    );
    exec(&handler, &session, &insert).await;
    let sum = format!(
        "SELECT CAST(cardinality(a) + a[2] + m['k'] + m2['j'] + \"My Col\" AS BIGINT) FROM {src}"
    );
    assert_eq!(
        scalar_i64(&handler, &session, &sum).await,
        2 + 2 + 7 + 8 + 9
    );

    let ddl = show_create(&handler, &session, src).await;
    for column in [
        "   a array(integer)",
        "   m map(varchar,bigint)",
        "   r row(x decimal(10,2),y varchar)",
        "   \"select\" varchar",
        "   \"My Col\" bigint",
    ] {
        assert!(ddl.contains(column), "missing `{column}` in: {ddl}");
    }
    let copy_ddl = ddl.replacen("nested_type_ddl_src", "nested_type_ddl_copy", 1);
    exec(&handler, &session, &copy_ddl).await;
    assert_eq!(describe(&handler, &session, copy).await, expected);

    // ADD COLUMN with a nested type assigns fresh ids to the nested fields.
    for add in ["l array(bigint)", "p row(q integer, t timestamp(6))"] {
        let alter = format!("ALTER TABLE {src} ADD COLUMN {add}");
        exec(&handler, &session, &alter).await;
    }
    let described = describe(&handler, &session, src).await;
    assert_eq!(
        described[expected.len()..],
        ["l|array(bigint)", "p|row(q integer,t timestamp(6))"]
    );
    let insert = format!(
        "INSERT INTO {src} (id, l, p) SELECT 2, make_array(40, 2), \
         named_struct('q', 5, 't', TIMESTAMP '2024-01-01 00:00:00')"
    );
    exec(&handler, &session, &insert).await;
    let sum = format!("SELECT CAST(l[1] + l[2] + p['q'] AS BIGINT) FROM {src} WHERE id = 2");
    assert_eq!(scalar_i64(&handler, &session, &sum).await, 47);

    for t in [src, copy] {
        let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
    }
}

// ─────────────────────────────────────────────────────────────────────────
// Round trip over the upstream #179 path: a CoW rewrite on a table that
// already carries delete manifests (from a prior MoR DELETE) must fold
// the deletes into the rewrite instead of resurrecting or dropping rows.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn mor_delete_then_cow_update_round_trip() {
    let (session, handler) = crate::common::setup_handler().await;
    let ns = "default";
    let name = "ctas_179_roundtrip_371";
    let fq = format!("{ns}.{name}");

    // delete.mode=MoR only; UPDATE stays on the default CoW path.
    seed_three_files(
        &handler,
        &session,
        &fq,
        "'write.delete.mode' = 'merge-on-read'",
    )
    .await;

    // 1. MoR DELETE id=1 -> delete manifest, 3 live data files.
    exec(
        &handler,
        &session,
        &format!("DELETE FROM {fq} WHERE id = 1"),
    )
    .await;
    assert_eq!(live_data_file_count(&handler, &session, ns, name).await, 3);

    // 2. CoW UPDATE id=2 -> rewrite while a delete manifest is live.
    exec(
        &handler,
        &session,
        &format!("UPDATE {fq} SET v = 222 WHERE id = 2"),
    )
    .await;

    // 3. Full read-back: id=1 stays deleted, id=2 updated, id=3 intact.
    assert_eq!(
        scalar_i64(&handler, &session, &format!("SELECT COUNT(*) FROM {fq}")).await,
        2,
        "CoW rewrite over a live delete manifest must not resurrect the deleted row"
    );
    assert_eq!(
        scalar_i64(
            &handler,
            &session,
            &format!("SELECT v FROM {fq} WHERE id = 2")
        )
        .await,
        222
    );
    assert_eq!(
        scalar_i64(
            &handler,
            &session,
            &format!("SELECT v FROM {fq} WHERE id = 3")
        )
        .await,
        30
    );

    // 4. Second MoR DELETE keeps composing.
    exec(
        &handler,
        &session,
        &format!("DELETE FROM {fq} WHERE id = 3"),
    )
    .await;
    assert_eq!(
        scalar_i64(&handler, &session, &format!("SELECT COUNT(*) FROM {fq}")).await,
        1
    );
    assert_eq!(
        scalar_i64(
            &handler,
            &session,
            &format!("SELECT v FROM {fq} WHERE id = 2")
        )
        .await,
        222
    );

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
}

// ─────────────────────────────────────────────────────────────────────────
// #376: a copy-on-write rewrite that fully supersedes a MoR position-delete
// file must drop that delete file in the same commit, leaving no dangling
// manifest debris. Reads stayed correct before the fix; the cost was extra
// delete-manifest entries accumulating per CoW commit on MoR-touched tables.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn cow_rewrite_drops_superseded_position_deletes_376() {
    let (session, handler) = crate::common::setup_handler().await;
    let ns = "default";
    let name = "cow_debris_376";
    let fq = format!("{ns}.{name}");

    // MoR table: DELETE writes a position-delete file without rewriting data.
    // V2, since V3 writes a deletion vector instead.
    seed_three_files(
        &handler,
        &session,
        &fq,
        "'write.delete.mode' = 'merge-on-read', 'format-version' = '2'",
    )
    .await;
    exec(
        &handler,
        &session,
        &format!("DELETE FROM {fq} WHERE id = 1"),
    )
    .await;
    let (_, del_summary) = latest_snapshot(&handler, &session, ns, name).await;
    assert!(
        summary_count(&del_summary, "added-delete-files") >= 1,
        "MoR DELETE must write a position-delete file; summary={del_summary:?}"
    );

    // UPDATE on a CTAS table (no primary key) falls back to CoW and rewrites
    // the data files. The step-above delete file targets a rewritten data
    // file, so it is fully superseded and must be removed in the same commit.
    exec(&handler, &session, &format!("UPDATE {fq} SET v = v + 1")).await;
    let (op, upd_summary) = latest_snapshot(&handler, &session, ns, name).await;
    assert!(
        summary_count(&upd_summary, "removed-delete-files") >= 1
            || summary_count(&upd_summary, "removed-position-delete-files") >= 1,
        "CoW rewrite must drop the superseded position-delete file (#376); \
         operation={op} summary={upd_summary:?}"
    );

    // Read correctness: the deleted row must not resurrect, and the update
    // must have applied to the survivors.
    assert_eq!(
        scalar_i64(&handler, &session, &format!("SELECT COUNT(*) FROM {fq}")).await,
        2,
        "deleted row must stay deleted after the CoW rewrite"
    );
    assert_eq!(
        scalar_i64(
            &handler,
            &session,
            &format!("SELECT COUNT(*) FROM {fq} WHERE id = 1")
        )
        .await,
        0,
        "id=1 was deleted; the CoW rewrite must not bring it back"
    );

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
}

// ─────────────────────────────────────────────────────────────────────────
// CTAS from `CAST(.. AS TIMESTAMP WITH TIME ZONE)` writes a zoned Iceberg
// column and keeps the instant. With no session zone the cast was naive,
// so the column came out as `timestamp`.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn ctas_cast_with_time_zone_keeps_the_zone() {
    let (session, handler) = crate::common::setup_handler().await;
    let t = "default.ctas_cast_with_time_zone";
    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
    let ctas = format!(
        "CREATE TABLE {t} AS SELECT 1 AS id, \
         CAST('2024-01-02 03:04:05+02:00' AS TIMESTAMP WITH TIME ZONE) AS ts"
    );
    exec(&handler, &session, &ctas).await;

    let sql = format!("SELECT arrow_typeof(ts) AS t, ts FROM {t}");
    let batches = exec(&handler, &session, &sql).await;
    let out = arrow::util::pretty::pretty_format_batches(&batches)
        .unwrap()
        .to_string();
    assert!(out.contains("\"+00:00\")"), "zoned column expected:\n{out}");
    assert!(
        out.contains("2024-01-02T01:04:05Z"),
        "instant changed:\n{out}"
    );

    let sql = format!(
        "SELECT COUNT(*) FROM {t} \
         WHERE ts = CAST('2024-01-02 01:04:05' AS TIMESTAMP WITH TIME ZONE)"
    );
    assert_eq!(scalar_i64(&handler, &session, &sql).await, 1);

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
}

// ─────────────────────────────────────────────────────────────────────────
// A filter on a cast column is pushed to Iceberg only when the cast is
// exact. Pushed as `col = literal`, a lossy cast such as
// `CAST(f AS INT) = 3` failed the query: "Can't convert datum from int
// type to float type".
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn ctas_cast_filter_keeps_rows_a_lossy_cast_matches() {
    let (session, handler) = crate::common::setup_handler().await;
    let t = "default.ctas_cast_filter_lossy";
    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
    let ctas = format!(
        "CREATE TABLE {t} AS \
         SELECT CAST(3.25 AS REAL) AS f, CAST(3.25 AS DOUBLE) AS x, '03' AS s, \
         TIMESTAMP '2024-01-02 10:00:00' AS ts, 1 AS i \
         UNION ALL SELECT CAST(3.4 AS REAL), CAST(3.4 AS DOUBLE), '3', \
         TIMESTAMP '2024-01-02 23:00:00', 2"
    );
    exec(&handler, &session, &ctas).await;

    for (filter, want) in [
        ("CAST(f AS INT) = 3", 2),
        ("CAST(x AS INT) = 3", 2),
        ("CAST(s AS INT) = 3", 2),
        ("CAST(ts AS DATE) = DATE '2024-01-02'", 2),
        // A widening cast is still pushed and still exact.
        ("CAST(i AS BIGINT) = 2", 1),
    ] {
        let sql = format!("SELECT COUNT(*) FROM {t} WHERE {filter}");
        assert_eq!(scalar_i64(&handler, &session, &sql).await, want, "{filter}");
    }

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
}

// ─────────────────────────────────────────────────────────────────────────
// #888: ranking window functions return UInt64, which Iceberg has no type
// for. CTAS failed with "UInt64 is not supported"; it now makes a bigint
// column, and a value above i64::MAX fails the write instead of wrapping.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn ctas_ranking_functions_make_bigint_columns_888() {
    let (session, handler) = crate::common::setup_handler().await;
    let t = "default.ctas_ranking_uint64";
    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
    let ranked = "SELECT g, \
         row_number() OVER (ORDER BY g) AS rn, rank() OVER (ORDER BY g) AS rk, \
         dense_rank() OVER (ORDER BY g) AS dr, ntile(2) OVER (ORDER BY g) AS nt \
         FROM (VALUES (1), (1), (2)) AS v(g)";
    // CREATE, then CREATE OR REPLACE over the same schema (the in-place path).
    for verb in ["CREATE TABLE", "CREATE OR REPLACE TABLE"] {
        exec(&handler, &session, &format!("{verb} {t} AS {ranked}")).await;
        let types = describe(&handler, &session, t).await;
        for col in ["rn", "rk", "dr", "nt"] {
            let want = format!("{col}|bigint");
            assert!(types.contains(&want), "{verb}: {types:?}");
        }
        let sql = format!("SELECT SUM(rn * 1000 + rk * 100 + dr * 10 + nt) FROM {t}");
        // rn 1,2,3; rk 1,1,3; dr 1,1,2; nt 1,1,2.
        let want = 6000 + 500 + 40 + 4;
        assert_eq!(scalar_i64(&handler, &session, &sql).await, want);
    }

    let too_big = format!(
        "CREATE OR REPLACE TABLE {t} AS SELECT arrow_cast(18446744073709551615, 'UInt64') AS u"
    );
    let err = match handler.execute(&session, &too_big, None).await {
        Ok(_) => panic!("u64::MAX must not fit a bigint column"),
        Err(e) => e.to_string(),
    };
    let want = "Can't cast value 18446744073709551615";
    assert!(err.contains(want), "{err}");
    // The failed replace leaves the previous table in place.
    let count = format!("SELECT COUNT(*) FROM {t}");
    assert_eq!(scalar_i64(&handler, &session, &count).await, 3);
    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {t}")).await;
}

// ─────────────────────────────────────────────────────────────────────────
// An in-place CREATE OR REPLACE sets the statement's TBLPROPERTIES (#894).
// It kept the live ones, while a schema-changing replace applied them, so a dbt model re-run with new properties depended on its schema.
// Keys the statement does not name stay, as in an Iceberg replace.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn ctas_replace_in_place_sets_tblproperties_894() {
    let (session, handler) = crate::common::setup_handler().await;
    let fq = "default.ctas_replace_props_894";
    let prop = |k: &str, v: &str| format!("'{k}' = '{v}'");

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
    let create = format!(
        "CREATE TABLE {fq} TBLPROPERTIES ('write.merge.mode' = 'merge-on-read', \
         'sqe_test.a' = '1', 'sqe_test.keep' = 'x') AS SELECT 1 AS id"
    );
    exec(&handler, &session, &create).await;
    let snapshots = "SELECT COUNT(*) FROM table_snapshots('default', 'ctas_replace_props_894')";
    let before = scalar_i64(&handler, &session, snapshots).await;

    // Same schema: replaced in place, in one commit with the properties.
    let replace = format!(
        "CREATE OR REPLACE TABLE {fq} TBLPROPERTIES ('write.merge.mode' = 'copy-on-write', \
         'sqe_test.a' = '2') AS SELECT 2 AS id"
    );
    exec(&handler, &session, &replace).await;
    let ddl = show_create(&handler, &session, fq).await;
    for want in [
        prop("write.merge.mode", "copy-on-write"),
        prop("sqe_test.a", "2"),
        prop("sqe_test.keep", "x"),
    ] {
        assert!(ddl.contains(&want), "missing {want}: {ddl}");
    }
    let after = scalar_i64(&handler, &session, snapshots).await;
    assert_eq!(after, before + 1, "one snapshot for swap and properties");
    let ids = format!("SELECT CAST(SUM(id) AS BIGINT) FROM {fq}");
    assert_eq!(scalar_i64(&handler, &session, &ids).await, 2);

    // Empty table replaced by an empty SELECT: no rewrite to ride on.
    exec(&handler, &session, &format!("DELETE FROM {fq}")).await;
    let empty = format!(
        "CREATE OR REPLACE TABLE {fq} TBLPROPERTIES ('sqe_test.a' = '3') \
         AS SELECT 1 AS id WHERE false"
    );
    exec(&handler, &session, &empty).await;
    let ddl = show_create(&handler, &session, fq).await;
    let want = prop("sqe_test.a", "3");
    assert!(ddl.contains(&want), "empty replace: {ddl}");

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
}

/// `(column, tag, value)` rows of `SHOW TAGS ON table`.
async fn show_tags(
    handler: &sqe_coordinator::QueryHandler,
    session: &sqe_core::Session,
    table: &str,
) -> Vec<(String, String, String)> {
    let batches = exec(handler, session, &format!("SHOW TAGS ON {table}")).await;
    let mut rows = Vec::new();
    for b in &batches {
        let col = |i: usize| {
            b.column(i)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("utf8")
        };
        for r in 0..b.num_rows() {
            let cell = |i: usize| col(i).value(r).to_string();
            rows.push((cell(0), cell(1), cell(2)));
        }
    }
    rows
}

// ─────────────────────────────────────────────────────────────────────────
// A schema-changing CREATE OR REPLACE keeps the table's properties (#896).
// It was staged under a temporary name and renamed into place, and the
// staged table took only the statement's options, so the live properties
// went, `sqe.column-tags` among them. Since #892 it is one commit on the
// table itself; the tags of dropped columns still go.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn ctas_replace_with_a_new_schema_keeps_properties_and_tags_896() {
    let (session, handler) = crate::common::setup_handler().await;
    let fq = "default.ctas_replace_tags_896";
    let prop = |k: &str, v: &str| format!("'{k}' = '{v}'");

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
    let create = format!(
        "CREATE TABLE {fq} TBLPROPERTIES ('sqe_test.keep' = 'x', 'sqe_test.a' = '1') \
         AS SELECT 1 AS id, 'a@b' AS email, 'x' AS gone"
    );
    exec(&handler, &session, &create).await;
    // SET TAG is admin-only; same token, with an admin role.
    let admin = sqe_core::Session::new(
        "root".to_string(),
        session.access_token().clone(),
        None,
        chrono::Utc::now() + chrono::Duration::hours(1),
        vec!["service_admin".to_string()],
    );
    for column in ["email", "gone"] {
        let tag = format!("ALTER TABLE {fq} MODIFY COLUMN {column} SET TAG pii_896 = 'true'");
        exec(&handler, &admin, &tag).await;
    }
    let tagged: Vec<String> = show_tags(&handler, &session, fq)
        .await
        .into_iter()
        .map(|(c, ..)| c)
        .collect();
    assert_eq!(tagged, ["email", "gone"], "tags set");

    // `gone` dropped and `extra` added: a schema change.
    let replace = format!(
        "CREATE OR REPLACE TABLE {fq} TBLPROPERTIES ('sqe_test.a' = '2') \
         AS SELECT 2 AS id, 'c@d' AS email, 3 AS extra"
    );
    exec(&handler, &session, &replace).await;

    let tags = show_tags(&handler, &session, fq).await;
    assert_eq!(tags.len(), 1, "only email keeps a tag: {tags:?}");
    assert_eq!(tags[0].0, "email", "{tags:?}");
    let ddl = show_create(&handler, &session, fq).await;
    for want in [prop("sqe_test.keep", "x"), prop("sqe_test.a", "2")] {
        assert!(ddl.contains(&want), "missing {want}: {ddl}");
    }
    assert!(ddl.contains("extra"), "the new schema: {ddl}");

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
}

// ─────────────────────────────────────────────────────────────────────────
// SHOW TAGS lists each tag's value (#923). A key-only tag shows an empty
// value, the form `information_schema.column_tags` uses.
// ─────────────────────────────────────────────────────────────────────────
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn show_tags_lists_tag_values_923() {
    let (session, handler) = crate::common::setup_handler().await;
    let fq = "default.show_tags_values_923";

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
    let create = format!("CREATE TABLE {fq} AS SELECT 1 AS id, '123-45-6789' AS ssn");
    exec(&handler, &session, &create).await;
    // SET TAGS is admin-only; same token, with an admin role.
    let admin = sqe_core::Session::new(
        "root".to_string(),
        session.access_token().clone(),
        None,
        chrono::Utc::now() + chrono::Duration::hours(1),
        vec!["service_admin".to_string()],
    );
    let set = format!("ALTER TABLE {fq} ALTER COLUMN ssn SET TAGS ('pii_923' = 'ssn', 'gdpr_923')");
    exec(&handler, &admin, &set).await;

    let row = |t: &str, v: &str| ("ssn".to_string(), t.to_string(), v.to_string());
    let want = vec![row("gdpr_923", ""), row("pii_923", "ssn")];
    assert_eq!(show_tags(&handler, &session, fq).await, want);

    let _ = exec(&handler, &session, &format!("DROP TABLE IF EXISTS {fq}")).await;
}
