//! Iceberg V3 variants across engines (#849): SQE and Spark 4.1 with
//! Iceberg 1.12 share the Polaris catalog, so each reads the other's
//! format-version 3 tables. Needs the integration stack and the Spark
//! container (`./scripts/start-spark-interop.sh`); without the container the
//! tests skip with the reason.

use crate::common::spark_interop::{spark_sql, spark_stack_skip_reason};
use object_store::ObjectStoreExt;

/// Every row of `sql` as `col|col|...`, a variant cell as its JSON text.
pub(crate) async fn sqe_rows(
    handler: &sqe_coordinator::QueryHandler,
    session: &sqe_core::Session,
    sql: &str,
) -> Vec<String> {
    let batches = handler.execute(session, sql, None).await.expect(sql);
    let mut out = Vec::new();
    for batch in &batches {
        let columns: Vec<_> = batch
            .columns()
            .iter()
            .map(|c| {
                if sqe_core::variant::is_variant_storage(c.data_type()) {
                    sqe_core::variant::to_json(c.as_ref()).expect("variant to JSON")
                } else {
                    c.clone()
                }
            })
            .collect();
        for r in 0..batch.num_rows() {
            let cells: Vec<String> = columns
                .iter()
                .map(|c| crate::common::fmt_val(c.as_ref(), r))
                .collect();
            out.push(cells.join("|"));
        }
    }
    out
}

/// Spark's TSV output as `col|col|...` rows.
pub(crate) fn spark_rows(sql: &str) -> Vec<String> {
    spark_sql(sql)
        .unwrap_or_else(|e| panic!("spark: {sql}: {e}"))
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.replace('\t', "|"))
        .collect()
}

/// A plain `CREATE TABLE` is V3 under the default configuration, so its
/// `JSON` column is a variant. Spark reads the variant and the deletion
/// vector a merge-on-read DELETE wrote.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn spark_reads_an_sqe_json_variant_table() {
    if let Some(reason) = spark_stack_skip_reason() {
        eprintln!("skipping spark_reads_an_sqe_json_variant_table: {reason}");
        return;
    }
    let (session, handler) = crate::common::setup_handler().await;
    let fq = "default.variant_to_spark";
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {fq}"), None)
        .await;
    for sql in [
        format!(
            "CREATE TABLE {fq} (id INT, j JSON) \
             WITH ('write.delete.mode' = 'merge-on-read')"
        ),
        format!(
            r#"INSERT INTO {fq} VALUES (1, '{{"a": {{"b": 2}}, "s": "x"}}'), (2, '[1, 2]'), (3, NULL), (4, '"gone"')"#
        ),
        format!("DELETE FROM {fq} WHERE id = 4"),
    ] {
        handler.execute(&session, &sql, None).await.expect(&sql);
    }

    let spark = spark_rows(&format!(
        "SELECT id, to_json(j), variant_get(j, '$.a.b', 'int'), \
                typeof(j) \
         FROM rest.{fq} ORDER BY id"
    ));
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {fq}"), None)
        .await;
    assert_eq!(
        spark,
        vec![
            r#"1|{"a":{"b":2},"s":"x"}|2|variant"#,
            "2|[1,2]|NULL|variant",
            "3|NULL|NULL|variant",
        ],
        "Spark's rows of the SQE-written V3 table"
    );
}

/// Spark writes a V3 table with a `VARIANT` column; SQE reads the values as
/// JSON and the JSON functions take them.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn sqe_reads_a_spark_variant_table() {
    if let Some(reason) = spark_stack_skip_reason() {
        eprintln!("skipping sqe_reads_a_spark_variant_table: {reason}");
        return;
    }
    let fq = "default.variant_from_spark";
    spark_sql(&format!(
        r#"DROP TABLE IF EXISTS rest.{fq};
           CREATE TABLE rest.{fq} (id INT, v VARIANT) USING iceberg
             TBLPROPERTIES ('format-version' = '3');
           INSERT INTO rest.{fq} VALUES
             (1, parse_json('{{"a": {{"b": 2}}, "s": "x"}}')),
             (2, parse_json('[1, 2]')),
             (3, NULL);"#
    ))
    .expect("spark writes the variant table");

    let (session, handler) = crate::common::setup_handler().await;
    let read = sqe_rows(
        &handler,
        &session,
        &format!("SELECT id, v, json_get_int(v, 'a', 'b') FROM {fq} ORDER BY id"),
    )
    .await;
    let _ = spark_sql(&format!("DROP TABLE IF EXISTS rest.{fq}"));
    assert_eq!(
        read,
        vec![
            r#"1|{"a":{"b":2},"s":"x"}|2"#,
            "2|[1,2]|NULL",
            "3|NULL|NULL"
        ],
        "SQE's rows of the Spark-written V3 table"
    );
}

/// Spark 4.1 with `write.parquet.shred-variants` writes consistently shaped
/// objects with a `typed_value` group beside `value`. SQE reads the shredded
/// fields back, not just the residual binary.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn sqe_reads_a_spark_shredded_variant_table() {
    if let Some(reason) = spark_stack_skip_reason() {
        eprintln!("skipping sqe_reads_a_spark_shredded_variant_table: {reason}");
        return;
    }
    let fq = "default.variant_shredded_from_spark";
    spark_sql(&format!(
        r#"DROP TABLE IF EXISTS rest.{fq};
           CREATE TABLE rest.{fq} (id INT, v VARIANT) USING iceberg
             TBLPROPERTIES ('format-version' = '3',
                            'write.parquet.shred-variants' = 'true');
           INSERT INTO rest.{fq} VALUES
             (1, parse_json('{{"a": 1, "s": "x"}}')),
             (2, parse_json('{{"a": 2, "s": "y"}}')),
             (3, parse_json('{{"a": 3, "s": "z", "extra": true}}')),
             (4, parse_json('[1, 2]')),
             (5, NULL);"#
    ))
    .expect("spark writes the shredded variant table");

    // The data file must really be shredded, or this test proves nothing.
    let files = spark_rows(&format!("SELECT file_path FROM rest.{fq}.files"));
    let mut shredded = false;
    for path in &files {
        shredded |= parquet_schema(path).await.contains("typed_value");
    }

    let (session, handler) = crate::common::setup_handler().await;
    let read = sqe_rows(
        &handler,
        &session,
        &format!("SELECT id, v, json_get_int(v, 'a'), json_get_str(v, 's') FROM {fq} ORDER BY id"),
    )
    .await;
    // Shredded statistics may prune these filters (#870); on a Spark-written
    // file they must still return the rows a full scan returns.
    let mut filtered = Vec::new();
    for filter in [
        "variant_get(v, '$.a', 'bigint') >= 2",
        "2 > try_variant_get(v, '$.a', 'int')",
        "variant_get(v, '$.s', 'string') = 'z'",
        "variant_get(v, '$.a', 'bigint') > 100",
    ] {
        let sql = format!("SELECT count(*), min(id) FROM {fq} WHERE {filter}");
        filtered.push(sqe_rows(&handler, &session, &sql).await.join(","));
    }
    let _ = spark_sql(&format!("DROP TABLE IF EXISTS rest.{fq}"));
    assert_eq!(filtered, vec!["2|2", "1|1", "1|3", "0|NULL"]);
    assert!(
        shredded,
        "Spark did not shred the variant column in {files:?}"
    );
    assert_eq!(
        read,
        vec![
            r#"1|{"a":1,"s":"x"}|1|x"#,
            r#"2|{"a":2,"s":"y"}|2|y"#,
            r#"3|{"a":3,"extra":true,"s":"z"}|3|z"#,
            "4|[1,2]|NULL|NULL",
            "5|NULL|NULL|NULL",
        ],
        "SQE's rows of the shredded Spark-written V3 table"
    );
}

/// Spark 4.1 / Iceberg 1.12 writes variant bounds into the manifest: per
/// shredded path, the min and max over the file, and none for a path whose
/// values mix types. SQE skips the files those bounds exclude (#870), and
/// keeps a file without bounds.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn sqe_prunes_spark_files_on_variant_bounds() {
    if let Some(reason) = spark_stack_skip_reason() {
        eprintln!("skipping sqe_prunes_spark_files_on_variant_bounds: {reason}");
        return;
    }
    let fq = "default.variant_bounds_from_spark";
    // `COALESCE(1)`: one data file per INSERT, so three files.
    let insert = |rows: &str| {
        format!(
            "INSERT INTO rest.{fq} SELECT /*+ COALESCE(1) */ id, parse_json(j) \
             FROM VALUES {rows} AS t(id, j);"
        )
    };
    spark_sql(&format!(
        r#"DROP TABLE IF EXISTS rest.{fq};
           CREATE TABLE rest.{fq} (id INT, v VARIANT) USING iceberg
             TBLPROPERTIES ('format-version' = '3',
                            'write.parquet.shred-variants' = 'true');
           {}
           {}
           {}"#,
        insert(r#"(1, '{"a": 1, "s": "a"}'), (2, '{"a": 3, "s": "b"}')"#),
        insert(r#"(3, '{"a": 10, "s": "c"}'), (4, '{"a": 12, "s": "d"}')"#),
        // `$.a` mixes types: Spark writes no bound for it.
        insert(r#"(5, '{"a": 7}'), (6, '{"a": "seven"}')"#),
    ))
    .expect("spark writes the variant table");

    let (session, handler) = crate::common::setup_handler().await;
    let mut got = Vec::new();
    for filter in [
        "try_variant_get(v, '$.a', 'bigint') >= 9",
        // `+ 0` is not a shape the scan prunes on: the full-scan baseline.
        "try_variant_get(v, '$.a', 'bigint') + 0 >= 9",
        "variant_get(v, '$.s', 'string') = 'd'",
        "try_variant_get(v, '$.a', 'int') < 2",
    ] {
        let sql = format!("SELECT count(*), min(id) FROM {fq} WHERE {filter}");
        let rows = sqe_rows(&handler, &session, &sql).await.join(",");
        let (scanned, total) = scan_files(&handler, &session, &sql).await;
        got.push(format!("{rows} files {scanned}/{total}"));
    }
    let _ = spark_sql(&format!("DROP TABLE IF EXISTS rest.{fq}"));
    assert_eq!(
        got,
        vec![
            // The first file's bounds [1, 3] exclude it; the mixed file stays.
            "2|3 files 2/3",
            "2|3 files 3/3",
            // The third file has no `$.s` at all, so no bound: it stays.
            "1|4 files 2/3",
            "1|1 files 2/3",
        ]
    );
}

/// `files_scanned` and `files_total` of the single Iceberg scan in
/// `EXPLAIN FULL sql`.
async fn scan_files(
    handler: &sqe_coordinator::QueryHandler,
    session: &sqe_core::Session,
    sql: &str,
) -> (i32, i32) {
    use arrow::array::AsArray;
    let explain = format!("EXPLAIN FULL {sql}");
    let batches = handler
        .execute(session, &explain, None)
        .await
        .expect(&explain);
    let mut out = None;
    for batch in &batches {
        let ops = batch
            .column_by_name("operation")
            .expect("operation")
            .as_string::<i32>();
        let scanned = batch
            .column_by_name("files_scanned")
            .expect("files_scanned");
        let scanned = scanned.as_primitive::<arrow::datatypes::Int32Type>();
        let total = batch.column_by_name("files_total").expect("files_total");
        let total = total.as_primitive::<arrow::datatypes::Int32Type>();
        for r in 0..batch.num_rows() {
            if ops.value(r) == "IcebergScanExec" {
                assert!(out.is_none(), "one scan in {sql}");
                out = Some((scanned.value(r), total.value(r)));
            }
        }
    }
    out.unwrap_or_else(|| panic!("no IcebergScanExec in {explain}"))
}

/// SQE writes variant manifest bounds for its shredded files (#870): its own
/// files are pruned like Spark's, `rewrite_data_files` writes bounds for the
/// merged file, and Spark 4.1 reads the table with the bounds in place.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn sqe_prunes_its_own_files_on_variant_bounds() {
    if let Some(reason) = spark_stack_skip_reason() {
        eprintln!("skipping sqe_prunes_its_own_files_on_variant_bounds: {reason}");
        return;
    }
    let (session, handler) = crate::common::setup_handler().await;
    let fq = "default.variant_bounds_from_sqe";
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {fq}"), None)
        .await;
    for sql in [
        format!(
            "CREATE TABLE {fq} (id INT, v JSON) \
             WITH ('write.parquet.shred-variants' = 'true')"
        ),
        format!(
            r#"INSERT INTO {fq} VALUES (1, '{{"a": 1, "s": "a"}}'), (2, '{{"a": 3, "s": "b"}}')"#
        ),
        format!(
            r#"INSERT INTO {fq} VALUES (3, '{{"a": 10, "s": "c"}}'), (4, '{{"a": 12, "s": "d"}}')"#
        ),
        // `$.a` mixes types: no bound for it, `$.s` still gets one.
        format!(
            r#"INSERT INTO {fq} VALUES (5, '{{"a": 7, "s": "e"}}'), (6, '{{"a": "seven", "s": "f"}}')"#
        ),
    ] {
        handler.execute(&session, &sql, None).await.expect(&sql);
    }

    let mut got = Vec::new();
    let filters = [
        "try_variant_get(v, '$.a', 'bigint') >= 9",
        // `+ 0` is not a shape the scan prunes on: the full-scan baseline.
        "try_variant_get(v, '$.a', 'bigint') + 0 >= 9",
        "variant_get(v, '$.s', 'string') = 'd'",
        "try_variant_get(v, '$.a', 'int') < 2",
    ];
    for filter in filters {
        let sql = format!("SELECT count(*), min(id) FROM {fq} WHERE {filter}");
        let rows = sqe_rows(&handler, &session, &sql).await.join(",");
        let (scanned, total) = scan_files(&handler, &session, &sql).await;
        got.push(format!("{rows} files {scanned}/{total}"));
    }
    let spark_count =
        |filter: &str| format!("SELECT count(*), min(id) FROM rest.{fq} WHERE {filter};");
    let spark = spark_rows(&format!(
        "{} {}",
        spark_count(filters[0]),
        spark_count(filters[2])
    ));

    handler
        .execute(
            &session,
            &format!("CALL system.rewrite_data_files(table => '{fq}', min_input_files => 2)"),
            None,
        )
        .await
        .expect("rewrite_data_files on a shredded variant table");
    for filter in [
        "variant_get(v, '$.s', 'string') = 'd'",
        "variant_get(v, '$.s', 'string') = 'z'",
    ] {
        let sql = format!("SELECT count(*), min(id) FROM {fq} WHERE {filter}");
        let rows = sqe_rows(&handler, &session, &sql).await.join(",");
        let (scanned, total) = scan_files(&handler, &session, &sql).await;
        got.push(format!("rewritten {rows} files {scanned}/{total}"));
    }
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {fq}"), None)
        .await;

    assert_eq!(
        got,
        vec![
            // The first file's bounds [1, 3] exclude it; the mixed file stays.
            "2|3 files 2/3",
            "2|3 files 3/3",
            // `$.s` bounds [a, b] and [e, f] exclude two files.
            "1|4 files 1/3",
            "1|1 files 2/3",
            // The merged file's `$.s` bounds are [a, f].
            "rewritten 1|4 files 1/1",
            "rewritten 0|NULL files 0/1",
        ]
    );
    assert_eq!(spark, vec!["2|3", "1|4"], "Spark's rows with SQE's bounds");
}

/// A shredded double path gets variant bounds (#870). SQE writes -0.0 as
/// the lower bound of a file holding a zero, and Spark 4.1 writes +0.0 over
/// a -0.0 row; SQE widens a zero bound on read either way, so `< 0.0` keeps
/// the file holding -0.0. A path holding a NaN gets no bound from either
/// writer, so `> c` keeps that file and finds the NaN row, which SQL orders
/// above every number.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn sqe_prunes_on_double_variant_bounds() {
    if let Some(reason) = spark_stack_skip_reason() {
        eprintln!("skipping sqe_prunes_on_double_variant_bounds: {reason}");
        return;
    }
    let (session, handler) = crate::common::setup_handler().await;
    let ours = "default.variant_double_bounds_sqe";
    let theirs = "default.variant_double_bounds_spark";
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {ours}"), None)
        .await;
    for sql in [
        format!(
            "CREATE TABLE {ours} (id INT, v JSON) \
             WITH ('write.parquet.shred-variants' = 'true')"
        ),
        format!(r#"INSERT INTO {ours} VALUES (1, '{{"d": 1.5}}'), (2, '{{"d": 2.5}}')"#),
        format!(r#"INSERT INTO {ours} VALUES (3, '{{"d": 10.5}}'), (4, '{{"d": 12.5}}')"#),
        format!(r#"INSERT INTO {ours} VALUES (5, '{{"d": -0.0}}'), (6, '{{"d": 0.5}}')"#),
    ] {
        handler.execute(&session, &sql, None).await.expect(&sql);
    }
    // `to_variant_object` of a DOUBLE shreds as double; `parse_json('1.5')`
    // would shred as a decimal. `COALESCE(1)`: one data file per INSERT.
    let insert = |rows: &str| {
        format!(
            "INSERT INTO rest.{theirs} SELECT /*+ COALESCE(1) */ id, \
             to_variant_object(named_struct('d', CAST(d AS DOUBLE))) \
             FROM VALUES {rows} AS t(id, d);"
        )
    };
    spark_sql(&format!(
        r#"DROP TABLE IF EXISTS rest.{theirs};
           CREATE TABLE rest.{theirs} (id INT, v VARIANT) USING iceberg
             TBLPROPERTIES ('format-version' = '3',
                            'write.parquet.shred-variants' = 'true');
           {}
           {}
           {}"#,
        insert("(1, '1.5'), (2, '2.5')"),
        insert("(3, '1.5'), (4, '-0.0'), (5, '3.0')"),
        // A NaN: Spark writes no bound for `$.d`.
        insert("(6, '1.5'), (7, 'NaN')"),
    ))
    .expect("spark writes the double variant table");

    // `9.0` is a decimal literal, as in Trino, and a double compared with a
    // decimal compares as a double, so it prunes like `9`. `-0.0 < 0` is
    // false in SQE and in Spark, so `< 0` finds no row but must still keep
    // the file holding -0.0.
    let d = "variant_get(v, '$.d', 'double')";
    let mut got = Vec::new();
    for (fq, filter) in [
        (ours, format!("{d} > 9")),
        (ours, format!("{d} < 0")),
        (ours, format!("{d} <= 0")),
        (ours, format!("{d} = CAST(0.5 AS DOUBLE)")),
        (ours, format!("{d} + 0 > 9")),
        (ours, format!("{d} > 9.0")),
        (theirs, format!("{d} > 5")),
        // A decimal literal against the NaN row: NaN is above every number.
        (theirs, format!("{d} > 5.0")),
        (theirs, format!("{d} < 0")),
        // Spark's lower bound is +0.0 over a -0.0 row: only the widening
        // keeps that file for a -0.0 literal.
        (theirs, format!("{d} = CAST('-0.0' AS DOUBLE)")),
        (theirs, format!("{d} = CAST(3.0 AS DOUBLE)")),
    ] {
        let sql = format!("SELECT count(*), min(id) FROM {fq} WHERE {filter}");
        let rows = sqe_rows(&handler, &session, &sql).await.join(",");
        let (scanned, total) = scan_files(&handler, &session, &sql).await;
        got.push(format!("{rows} files {scanned}/{total}"));
    }
    let spark = spark_rows(&format!(
        "SELECT count(*), min(id) FROM rest.{ours} WHERE {d} > 9; \
         SELECT count(*), min(id) FROM rest.{ours} WHERE {d} <= 0;"
    ));
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {ours}"), None)
        .await;
    let _ = spark_sql(&format!("DROP TABLE IF EXISTS rest.{theirs}"));

    assert_eq!(
        got,
        vec![
            // SQE's files: bounds [1.5, 2.5], [10.5, 12.5], [-0.0, 0.5].
            "2|3 files 1/3",
            "0|NULL files 1/3",
            "1|5 files 1/3",
            "1|6 files 1/3",
            "2|3 files 3/3",
            "2|3 files 1/3",
            // Spark's files: [1.5, 2.5], [+0.0, 3.0], and the NaN file with
            // no bound, which every filter keeps.
            "1|7 files 1/3",
            "1|7 files 1/3",
            "0|NULL files 2/3",
            "1|4 files 2/3",
            "1|5 files 2/3",
        ]
    );
    assert_eq!(
        spark,
        vec!["2|3", "1|5"],
        "Spark's rows with SQE's double bounds"
    );
}

/// A string longer than 16 characters gets a truncated variant bound, as
/// Iceberg Java writes it (#870): the lower bound is the 16-character prefix
/// and the upper is cut and rounded up. Both still bound every value, so a
/// file is pruned only when no row can match, and Spark 4.1 reads the same
/// rows with these bounds in the manifest.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn sqe_prunes_on_truncated_string_variant_bounds() {
    if let Some(reason) = spark_stack_skip_reason() {
        eprintln!("skipping sqe_prunes_on_truncated_string_variant_bounds: {reason}");
        return;
    }
    let (session, handler) = crate::common::setup_handler().await;
    let fq = "default.variant_truncated_bounds";
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {fq}"), None)
        .await;
    for sql in [
        format!(
            "CREATE TABLE {fq} (id INT, v JSON) \
             WITH ('write.parquet.shred-variants' = 'true')"
        ),
        // Bounds [customer-0000000, customer-0000001].
        format!(
            r#"INSERT INTO {fq} VALUES (1, '{{"s": "customer-0000000000-alpha"}}'), (2, '{{"s": "customer-0000000000-beta"}}')"#
        ),
        // Bounds [supplier-0000000, supplier-0000001].
        format!(
            r#"INSERT INTO {fq} VALUES (3, '{{"s": "supplier-0000000000-gamma"}}'), (4, '{{"s": "supplier-0000000000-delta"}}')"#
        ),
    ] {
        handler.execute(&session, &sql, None).await.expect(&sql);
    }

    let filters = [
        "variant_get(v, '$.s', 'string') = 'customer-0000000000-beta'",
        "variant_get(v, '$.s', 'string') = 'supplier-0000000000-delta'",
        // Inside the first file's truncated range, but no row has it.
        "variant_get(v, '$.s', 'string') = 'customer-0000000000-zeta'",
        "variant_get(v, '$.s', 'string') > 'customer-0000001'",
        "variant_get(v, '$.s', 'string') = 'vendor-0000000000-x'",
    ];
    let mut got = Vec::new();
    for filter in filters {
        let sql = format!("SELECT count(*), min(id) FROM {fq} WHERE {filter}");
        let rows = sqe_rows(&handler, &session, &sql).await.join(",");
        let (scanned, total) = scan_files(&handler, &session, &sql).await;
        got.push(format!("{rows} files {scanned}/{total}"));
    }
    let spark_count =
        |filter: &str| format!("SELECT count(*), min(id) FROM rest.{fq} WHERE {filter};");
    let spark = spark_rows(&format!(
        "{} {}",
        spark_count(filters[0]),
        spark_count(filters[1])
    ));
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {fq}"), None)
        .await;

    assert_eq!(
        got,
        vec![
            "1|2 files 1/2",
            "1|4 files 1/2",
            "0|NULL files 1/2",
            "2|3 files 1/2",
            "0|NULL files 0/2",
        ]
    );
    assert_eq!(
        spark,
        vec!["1|2", "1|4"],
        "Spark's rows with truncated bounds"
    );
}

/// SQE writes shredded variants when the table sets
/// `write.parquet.shred-variants` (#858). Each data file infers its own
/// shredding from its first batch, so the second INSERT shreds `a` as a
/// string where the first shredded it as an integer. Spark 4.1 and SQE read
/// every value back unchanged, and `rewrite_data_files` keeps the shredding.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn spark_reads_an_sqe_shredded_variant_table() {
    if let Some(reason) = spark_stack_skip_reason() {
        eprintln!("skipping spark_reads_an_sqe_shredded_variant_table: {reason}");
        return;
    }
    let (session, handler) = crate::common::setup_handler().await;
    let fq = "default.variant_shredded_to_spark";
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {fq}"), None)
        .await;
    for sql in [
        format!(
            "CREATE TABLE {fq} (id INT, j JSON) \
             WITH ('write.parquet.shred-variants' = 'true')"
        ),
        format!(
            r#"INSERT INTO {fq} VALUES
                 (1, '{{"a": 1, "s": "x", "o": {{"b": true}}}}'),
                 (2, '{{"a": 2, "s": "y", "extra": [1, 2]}}'),
                 (3, '[1, 2]'),
                 (4, NULL)"#
        ),
        format!(r#"INSERT INTO {fq} VALUES (5, '{{"a": "five", "s": "z"}}')"#),
    ] {
        handler.execute(&session, &sql, None).await.expect(&sql);
    }

    let files = sqe_rows(
        &handler,
        &session,
        "SELECT file_path FROM table_files('default', 'variant_shredded_to_spark') WHERE content = 0",
    )
    .await;
    let mut unshredded = Vec::new();
    for path in &files {
        if !parquet_schema(path).await.contains("typed_value") {
            unshredded.push(path.clone());
        }
    }

    let want = vec![
        r#"1|{"a":1,"o":{"b":true},"s":"x"}|1|true"#.to_string(),
        r#"2|{"a":2,"extra":[1,2],"s":"y"}|2|NULL"#.to_string(),
        "3|[1,2]|NULL|NULL".to_string(),
        "4|NULL|NULL|NULL".to_string(),
        r#"5|{"a":"five","s":"z"}|NULL|NULL"#.to_string(),
    ];
    let spark = spark_rows(&format!(
        "SELECT id, to_json(j), try_variant_get(j, '$.a', 'int'), \
                variant_get(j, '$.o.b', 'boolean') \
         FROM rest.{fq} ORDER BY id"
    ));
    let sqe_sql = format!(
        "SELECT id, j, json_get_int(j, 'a'), json_get_bool(j, 'o', 'b') FROM {fq} ORDER BY id"
    );
    let sqe = sqe_rows(&handler, &session, &sqe_sql).await;

    handler
        .execute(
            &session,
            &format!("CALL system.rewrite_data_files(table => '{fq}', min_input_files => 2)"),
            None,
        )
        .await
        .expect("rewrite_data_files on a shredded variant table");
    let rewritten = sqe_rows(
        &handler,
        &session,
        "SELECT file_path FROM table_files('default', 'variant_shredded_to_spark') WHERE content = 0",
    )
    .await;
    let mut rewritten_shredded = true;
    for path in &rewritten {
        rewritten_shredded &= parquet_schema(path).await.contains("typed_value");
    }
    let after = sqe_rows(&handler, &session, &sqe_sql).await;
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {fq}"), None)
        .await;

    assert_eq!(files.len(), 2, "one data file per INSERT: {files:?}");
    assert!(unshredded.is_empty(), "not shredded: {unshredded:?}");
    assert_eq!(spark, want, "Spark's rows of the shredded SQE table");
    assert_eq!(sqe, want, "SQE's rows of its shredded table");
    assert_eq!(rewritten.len(), 1, "the two files merge: {rewritten:?}");
    assert!(rewritten_shredded, "the rewrite shreds: {rewritten:?}");
    assert_eq!(after, want, "rows after rewrite_data_files");
}

/// A variant in a struct, a list or a map shreds too (#870): SQE writes a
/// `typed_value` group under each nested variant, and both SQE and Spark 4.1
/// read every value back. Spark itself shreds only top-level variants, so
/// the nested shredded files here are SQE's.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs:polaris"]
async fn spark_reads_an_sqe_nested_shredded_variant_table() {
    if let Some(reason) = spark_stack_skip_reason() {
        eprintln!("skipping spark_reads_an_sqe_nested_shredded_variant_table: {reason}");
        return;
    }
    let (session, handler) = crate::common::setup_handler().await;
    let fq = "default.variant_nested_shredded_to_spark";
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {fq}"), None)
        .await;
    for sql in [
        format!(
            "CREATE TABLE {fq} (id INT, s STRUCT<v JSON>, l ARRAY<JSON>, m MAP<VARCHAR, JSON>) \
             WITH ('write.parquet.shred-variants' = 'true')"
        ),
        format!(
            r#"INSERT INTO {fq} VALUES
                 (1, named_struct('v', '{{"a": 1, "s": "x"}}'), make_array('{{"a": 1}}', '{{"a": 2}}'), map(['k'], ['{{"a": 1}}'])),
                 (2, named_struct('v', '{{"a": 2, "s": "y"}}'), make_array('{{"a": 3}}'), map(['k'], ['{{"a": 4}}'])),
                 (3, NULL, NULL, NULL)"#
        ),
    ] {
        handler.execute(&session, &sql, None).await.expect(&sql);
    }

    let files = sqe_rows(
        &handler,
        &session,
        "SELECT file_path FROM table_files('default', 'variant_nested_shredded_to_spark') WHERE content = 0",
    )
    .await;
    let mut schemas = Vec::new();
    for path in &files {
        schemas.push(parquet_schema(path).await);
    }

    let want = vec![
        r#"1|{"a":1,"s":"x"}|{"a":1}|{"a":1}|1"#.to_string(),
        r#"2|{"a":2,"s":"y"}|{"a":3}|{"a":4}|2"#.to_string(),
        "3|NULL|NULL|NULL|NULL".to_string(),
    ];
    let spark = spark_rows(&format!(
        "SELECT id, to_json(s.v), to_json(l[0]), to_json(m['k']), \
                variant_get(s.v, '$.a', 'int') \
         FROM rest.{fq} ORDER BY id"
    ));
    let sqe = sqe_rows(
        &handler,
        &session,
        &format!(
            "SELECT id, s['v'], l[1], map_extract(m, 'k')[1], json_get_int(s['v'], 'a') \
             FROM {fq} ORDER BY id"
        ),
    )
    .await;
    let _ = handler
        .execute(&session, &format!("DROP TABLE IF EXISTS {fq}"), None)
        .await;

    assert_eq!(files.len(), 1, "one data file: {files:?}");
    // One `typed_value` group per nested variant: in `s`, `l` and `m`.
    let typed = schemas[0].matches("typed_value").count();
    assert!(typed >= 3, "nested variants not shredded:\n{}", schemas[0]);
    assert_eq!(sqe, want, "SQE's rows of its nested shredded table");
    assert_eq!(spark, want, "Spark's rows of the nested shredded SQE table");
}

/// The Parquet schema of the data file at `path`, as debug text.
async fn parquet_schema(path: &str) -> String {
    let (bucket, key) = split_s3(path);
    let store = test_store(&bucket);
    let bytes = store
        .get(&object_store::path::Path::from(key.as_str()))
        .await
        .expect("get data file")
        .bytes()
        .await
        .expect("read data file");
    let reader =
        parquet::file::serialized_reader::SerializedFileReader::new(bytes).expect("parquet footer");
    let schema = parquet::file::reader::FileReader::metadata(&reader)
        .file_metadata()
        .schema_descr()
        .root_schema()
        .clone();
    format!("{schema:?}")
}

/// A plain client on the test stack's RustFS, independent of SQE's reader.
pub(crate) fn test_store(bucket: &str) -> object_store::aws::AmazonS3 {
    object_store::aws::AmazonS3Builder::new()
        .with_bucket_name(bucket)
        .with_endpoint("http://localhost:19000")
        .with_region("us-east-1")
        .with_access_key_id("s3admin")
        .with_secret_access_key("s3adminpw")
        .with_virtual_hosted_style_request(false)
        .with_allow_http(true)
        .build()
        .expect("build test S3 client")
}

/// Split `s3://bucket/key` into the bucket and the key.
pub(crate) fn split_s3(uri: &str) -> (String, String) {
    let rest = uri
        .strip_prefix("s3://")
        .unwrap_or_else(|| panic!("not an s3 uri: {uri}"));
    let (bucket, key) = rest.split_once('/').expect("s3 uri has a key");
    (bucket.to_string(), key.to_string())
}
