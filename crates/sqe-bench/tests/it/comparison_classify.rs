//! The compare verdict logic, exercised from outside the crate (review 706:
//! `comparison::classify::classify_status` used to be unreachable from
//! `tests/`). Every arm of `classify_status` is pinned here.

use sqe_bench::comparison::classify::{canonical_rows, classify_status, is_dml, ExpectedRows};
use std::collections::HashMap;

fn ok() -> Option<String> {
    None
}
fn err() -> Option<String> {
    Some("boom".to_string())
}

#[test]
fn classify_status_arms() {
    // (label, sqe_err, trino_err, sqe_rows, trino_rows, canonical, want)
    type Case<'a> = (
        &'a str,
        Option<String>,
        Option<String>,
        usize,
        usize,
        Option<i64>,
        &'a str,
    );
    let cases: Vec<Case> = vec![
        (
            "both_succeed_same_rows_is_match",
            ok(),
            ok(),
            5,
            5,
            None,
            "Match",
        ),
        // canonical is irrelevant once rows are non-zero and equal
        (
            "both_succeed_same_rows_is_match/canonical_ignored",
            ok(),
            ok(),
            5,
            5,
            Some(0),
            "Match",
        ),
        (
            "both_empty_without_canonical_is_vacuous",
            ok(),
            ok(),
            0,
            0,
            None,
            "Vacuous",
        ),
        (
            "both_empty_with_canonical_zero_is_expected_empty",
            ok(),
            ok(),
            0,
            0,
            Some(0),
            "ExpectedEmpty",
        ),
        (
            "both_empty_with_canonical_nonzero_is_vacuous_bug",
            ok(),
            ok(),
            0,
            0,
            Some(12),
            "VacuousBug",
        ),
        (
            "row_diff_where_sqe_matches_canonical_is_dialect_diff",
            ok(),
            ok(),
            6,
            1,
            Some(6),
            "DialectDiff",
        ),
        // no canonical
        (
            "row_diff_otherwise_stays_row_diff/no_canonical",
            ok(),
            ok(),
            6,
            1,
            None,
            "RowDiff",
        ),
        // canonical present but SQE is also off
        (
            "row_diff_otherwise_stays_row_diff/sqe_also_off",
            ok(),
            ok(),
            5,
            1,
            Some(6),
            "RowDiff",
        ),
        // Trino matches canonical, SQE does not: SQE is the outlier, not a pass
        (
            "row_diff_otherwise_stays_row_diff/sqe_is_the_outlier",
            ok(),
            ok(),
            1,
            6,
            Some(6),
            "RowDiff",
        ),
        (
            "engine_failures_map_to_their_arms/sqe",
            err(),
            ok(),
            0,
            0,
            Some(0),
            "SqeFailed",
        ),
        (
            "engine_failures_map_to_their_arms/trino",
            ok(),
            err(),
            0,
            0,
            Some(7),
            "TrinoFailed",
        ),
        (
            "engine_failures_map_to_their_arms/both",
            err(),
            err(),
            0,
            0,
            None,
            "BothFailed",
        ),
        // A failure with a stray row count on the other side is still a failure.
        (
            "engine_failures_map_to_their_arms/stray_rows",
            err(),
            ok(),
            0,
            9,
            None,
            "SqeFailed",
        ),
    ];
    let mut failures = Vec::new();
    for (label, sqe_err, trino_err, sqe_rows, trino_rows, canonical, want) in cases {
        let got = format!(
            "{:?}",
            classify_status(&sqe_err, &trino_err, sqe_rows, trino_rows, canonical)
        );
        if got != want {
            failures.push(format!("{label}: got {got:?}, want {want:?}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn canonical_rows_resolves_scale_keys() {
    let mut manifest: ExpectedRows = HashMap::new();
    let mut tpch = HashMap::new();
    let mut q01 = HashMap::new();
    q01.insert("sf1_official_rows".to_string(), 4i64);
    q01.insert("sf10_official_rows".to_string(), 4i64);
    tpch.insert("q01".to_string(), q01);
    manifest.insert("tpch".to_string(), tpch);

    assert_eq!(canonical_rows(Some(&manifest), "tpch", "q01", 1.0), Some(4));
    assert_eq!(
        canonical_rows(Some(&manifest), "tpch", "q01", 10.0),
        Some(4)
    );
    assert_eq!(canonical_rows(Some(&manifest), "tpch", "q01", 0.01), None);
    assert_eq!(canonical_rows(Some(&manifest), "tpch", "q02", 1.0), None);
    assert_eq!(canonical_rows(None, "tpch", "q01", 1.0), None);
}

#[test]
fn dml_detection_sees_through_header_comments() {
    assert!(is_dml("UPDATE t SET a = 1"));
    assert!(is_dml(
        "-- name: x\n-- timeout: 5s\nDELETE FROM t WHERE 1=1"
    ));
    assert!(is_dml("  insert into t values (1)"));
    assert!(is_dml(
        "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE"
    ));
    assert!(!is_dml("SELECT * FROM t"));
    assert!(!is_dml("-- UPDATE in a comment only\nSELECT 1"));
}
