//! `PARTITIONED BY` / `ADD PARTITION FIELD` transform vocabulary: every
//! malformed form is refused with a client-error code that names what was
//! wrong, and the well-formed forms parse to the transform they spell.

use super::*;
use iceberg::spec::Transform;

/// `(transform SQL, text the error must contain)`.
type Refusal = (&'static str, &'static str);

#[test]
fn malformed_partition_transforms_are_refused() {
    let cases: &[Refusal] = &[
        // Arity.
        ("year()", "year(): expected exactly one column"),
        ("year(a, b)", "year(): expected exactly one column"),
        ("month()", "month(): expected exactly one column"),
        ("day(a, b)", "day(): expected exactly one column"),
        ("hour()", "hour(): expected exactly one column"),
        ("void()", "void(col): expected exactly one column"),
        (
            "bucket(a)",
            "bucket(N, col): expected exactly two arguments",
        ),
        (
            "bucket(4, a, b)",
            "bucket(N, col): expected exactly two arguments",
        ),
        (
            "truncate(a)",
            "truncate(L, col): expected exactly two arguments",
        ),
        (
            "truncate(1, 2, a)",
            "truncate(L, col): expected exactly two arguments",
        ),
        // Width parameters.
        ("bucket(a, a)", "expected integer literal"),
        ("bucket('x', a)", "expected integer"),
        ("bucket(-4, a)", "expected integer literal"),
        ("bucket(1.5, a)", "integer parameter"),
        ("truncate(a, a)", "expected integer literal"),
        ("truncate(-1, a)", "expected integer literal"),
        ("truncate(99999999999, a)", "integer parameter"),
        // Column argument.
        ("year(1)", "expected column name"),
        ("bucket(4, 'a')", "expected column name"),
        ("truncate(2, a + b)", "expected column name"),
        // Unknown transform and unsupported shapes.
        ("fortnight(a)", "unsupported transform 'fortnight'"),
        ("a + b", "unsupported expression form"),
        ("1", "unsupported expression form"),
        ("(a)", "unsupported expression form"),
        // Not an expression at all.
        ("year(", "Failed to parse partition transform"),
    ];
    for (sql, expected) in cases {
        let err =
            parse_partition_transform_sql(sql).expect_err(&format!("{sql:?} must be refused"));
        let code = if expected.contains("unsupported") {
            SqeErrorCode::NotSupported
        } else if expected.contains("Failed to parse") {
            SqeErrorCode::ParseError
        } else {
            SqeErrorCode::InvalidArguments
        };
        assert_eq!(err.error_code(), code, "{sql}: {err}");
        assert!(
            err.to_string().contains(expected),
            "{sql:?}: expected {expected:?} in {err}"
        );
    }
}

#[test]
fn well_formed_partition_transforms_parse() {
    let cases: &[(&str, &str, &str, Transform)] = &[
        ("a", "a", "a", Transform::Identity),
        ("t.a", "a", "a", Transform::Identity),
        ("year(a)", "a", "a_year", Transform::Year),
        ("MONTHS(a)", "a", "a_month", Transform::Month),
        ("days(a)", "a", "a_day", Transform::Day),
        ("hour(a)", "a", "a_hour", Transform::Hour),
        ("bucket(16, a)", "a", "a_bucket_16", Transform::Bucket(16)),
        (
            "truncate(10, a)",
            "a",
            "a_trunc_10",
            Transform::Truncate(10),
        ),
        ("void(a)", "a", "a_null", Transform::Void),
    ];
    for (sql, source, target, transform) in cases {
        let parsed = parse_partition_transform_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(
            parsed,
            (source.to_string(), target.to_string(), *transform),
            "{sql}"
        );
    }
}
