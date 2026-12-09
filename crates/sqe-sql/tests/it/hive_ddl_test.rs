use sqe_sql::hive_ddl::{secret_name, try_extract_hive_table};
use sqe_sql::{parse_and_classify, CatalogKind, StatementKind};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;

fn spec(sql: &str) -> sqe_sql::hive_ddl::HiveTableSpec {
    let stmts = Parser::parse_sql(&GenericDialect {}, sql).expect("parse");
    try_extract_hive_table(&stmts[0])
        .expect("extract ok")
        .expect("is an external table")
}

fn err(sql: &str) -> String {
    let stmts = Parser::parse_sql(&GenericDialect {}, sql).expect("parse");
    try_extract_hive_table(&stmts[0])
        .expect_err("should reject")
        .to_string()
}

const FULL: &str = "CREATE EXTERNAL TABLE lake.sales.orders \
(id BIGINT, amount DOUBLE COMMENT 'cents') \
PARTITIONED BY (dt string, region string) \
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde' \
WITH SERDEPROPERTIES ('separatorChar' = ',') \
STORED AS TEXTFILE LOCATION 's3://raw/orders/' \
TBLPROPERTIES ('skip.header.line.count' = '1', 'sqe.secret' = 'partner')";

#[test]
fn extracts_every_clause_of_the_full_form() {
    let s = spec(FULL);
    assert_eq!(s.catalog.as_deref(), Some("lake"));
    assert_eq!(s.database.as_deref(), Some("sales"));
    assert_eq!(s.name, "orders");
    assert_eq!(
        s.columns
            .iter()
            .map(|c| (c.name.as_str(), c.sql_type.as_str()))
            .collect::<Vec<_>>(),
        vec![("id", "bigint"), ("amount", "double")]
    );
    assert_eq!(s.columns[1].comment.as_deref(), Some("cents"));
    assert_eq!(
        s.partition_keys
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        vec!["dt", "region"]
    );
    assert_eq!(s.location, "s3://raw/orders/");
    assert_eq!(
        s.serde_class.as_deref(),
        Some("org.apache.hadoop.hive.serde2.OpenCSVSerde")
    );
    assert_eq!(
        s.serde_properties.get("separatorChar").map(String::as_str),
        Some(",")
    );
    assert_eq!(s.stored_as.as_deref(), Some("TEXTFILE"));
    assert_eq!(
        s.table_properties
            .get("skip.header.line.count")
            .map(String::as_str),
        Some("1")
    );
    assert_eq!(secret_name(&s), Some("partner"));
}

/// One row per serde property: (label, sql, property key, decoded bytes).
///
/// - Octal: '\001' is Hive's own spelling of FIELDS TERMINATED BY ctrl-A,
///   the most common delimiter idiom in real Hive DDL (ctrl-A is Hive's
///   default). The decoded byte must be 0x01 specifically, the same value
///   sqe-catalog's HIVE_DEFAULT_DELIM uses; not just "some decoding".
/// - Backslash escape: sqlparser-rs's GenericDialect does not process
///   backslash escapes in a single-quoted literal, so `'\\'` arrives as two
///   raw backslashes. Undecoded, the 2-byte value would persist in the
///   manifest where real Hive/Glue holds exactly one backslash.
/// - Unrecognized sequence: must not be silently rewritten, so a manifest
///   written by hand or by real Glue keeps meaning what it says.
#[test]
fn serde_property_decoding_table() {
    let rows: &[(&str, &str, &str, &[u8])] = &[
        (
            "octal_field_delimiter_decodes_to_hives_own_ctrl_a_default_byte",
            "CREATE EXTERNAL TABLE t (id INT) ROW FORMAT DELIMITED FIELDS TERMINATED BY '\\001' \
             STORED AS TEXTFILE LOCATION 's3://b/p/'",
            "field.delim",
            b"\x01",
        ),
        (
            "escape_char_backslash_escape_decodes_to_one_byte",
            "CREATE EXTERNAL TABLE t (id INT) ROW FORMAT SERDE \
             'org.apache.hadoop.hive.serde2.OpenCSVSerde' WITH SERDEPROPERTIES \
             ('escapeChar' = '\\\\') LOCATION 's3://b/p/'",
            "escapeChar",
            b"\\",
        ),
        (
            "an_unrecognized_backslash_sequence_passes_through_unchanged",
            "CREATE EXTERNAL TABLE t (id INT) ROW FORMAT SERDE \
             'org.apache.hadoop.hive.serde2.OpenCSVSerde' WITH SERDEPROPERTIES \
             ('escapeChar' = '\\x') LOCATION 's3://b/p/'",
            "escapeChar",
            b"\\x",
        ),
        (
            "a_plain_single_character_property_is_left_untouched",
            "CREATE EXTERNAL TABLE t (id INT) ROW FORMAT SERDE \
             'org.apache.hadoop.hive.serde2.OpenCSVSerde' WITH SERDEPROPERTIES \
             ('separatorChar' = ';') LOCATION 's3://b/p/'",
            "separatorChar",
            b";",
        ),
    ];
    let mut failures = Vec::new();
    for (label, sql, key, want) in rows {
        let s = spec(sql);
        match s.serde_properties.get(*key) {
            Some(v) if v.as_bytes() == *want => {}
            other => failures.push(format!("{label}: {key}: want {want:?}, got {other:?}")),
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn row_format_delimited_becomes_lazy_simple_serde_with_field_delim() {
    let s = spec(
        "CREATE EXTERNAL TABLE t (id INT) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' \
         STORED AS TEXTFILE LOCATION 's3://b/p/'",
    );
    assert_eq!(
        s.serde_class.as_deref(),
        Some("org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe")
    );
    assert_eq!(
        s.serde_properties.get("field.delim").map(String::as_str),
        Some(",")
    );
}

#[test]
fn input_output_format_is_captured() {
    let s = spec(
        "CREATE EXTERNAL TABLE t (id INT) STORED AS INPUTFORMAT \
         'org.apache.hadoop.mapred.TextInputFormat' OUTPUTFORMAT \
         'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat' LOCATION 's3://b/p/'",
    );
    assert_eq!(
        s.input_format.as_deref(),
        Some("org.apache.hadoop.mapred.TextInputFormat")
    );
    assert!(s.stored_as.is_none());
}

#[test]
fn non_external_create_table_is_not_ours() {
    let stmts = Parser::parse_sql(&GenericDialect {}, "CREATE TABLE t (id INT)").expect("parse");
    assert!(try_extract_hive_table(&stmts[0]).expect("ok").is_none());
}

#[test]
fn unquoted_identifiers_fold_to_lowercase_quoted_ones_do_not() {
    let s = spec(
        "CREATE EXTERNAL TABLE MyTab (ID INT, \"KeepMe\" INT) STORED AS PARQUET LOCATION 's3://b/p/'",
    );
    assert_eq!(s.name, "mytab");
    assert_eq!(s.columns[0].name, "id");
    assert_eq!(s.columns[1].name, "KeepMe");
}

#[test]
fn unknown_unprefixed_property_is_kept_not_rejected() {
    let s = spec(
        "CREATE EXTERNAL TABLE t (id INT) STORED AS PARQUET LOCATION 's3://b/p/' \
         TBLPROPERTIES ('classification' = 'parquet', 'EXTERNAL' = 'TRUE')",
    );
    assert_eq!(
        s.table_properties.get("classification").map(String::as_str),
        Some("parquet")
    );
}

/// One row per rejected DDL: (label, sql, strings the message must contain).
///
/// ARRAY<...> and STRUCT<...> parse under GenericDialect (struct literals
/// are supported there) and reach column_of, so the rejection happens in
/// hive_ddl, not at the parser.
#[test]
fn hive_ddl_rejects_table() {
    let rows: &[(&str, &str, &[&str])] = &[
        (
            "missing_location_is_rejected",
            "CREATE EXTERNAL TABLE t (id INT) STORED AS PARQUET",
            &["LOCATION"],
        ),
        (
            "unknown_sqe_prefixed_property_is_rejected_by_name",
            "CREATE EXTERNAL TABLE t (id INT) STORED AS PARQUET LOCATION 's3://b/p/' \
             TBLPROPERTIES ('sqe.nope' = '1')",
            &["sqe.nope"],
        ),
        (
            "partition_key_repeated_in_column_list_is_rejected",
            "CREATE EXTERNAL TABLE t (id INT, dt STRING) PARTITIONED BY (dt STRING) \
             STORED AS PARQUET LOCATION 's3://b/p/'",
            &["dt"],
        ),
        (
            "array_nested_type_is_rejected_and_named",
            "CREATE EXTERNAL TABLE t (id INT, tags ARRAY<STRING>) \
             STORED AS PARQUET LOCATION 's3://b/p/'",
            &["array<string>", "tags"],
        ),
        (
            "struct_nested_type_is_rejected_and_named",
            "CREATE EXTERNAL TABLE t (id INT, s STRUCT<x:INT>) \
             STORED AS PARQUET LOCATION 's3://b/p/'",
            &["struct<x int>", "`s`"],
        ),
    ];
    let mut failures = Vec::new();
    for (label, sql, needles) in rows {
        let msg = err(sql);
        for n in *needles {
            if !msg.contains(n) {
                failures.push(format!("{label}: message should contain {n:?}, got: {msg}"));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn map_nested_type_is_rejected_by_the_parser_not_this_module() {
    // MAP<...> with angle brackets is not reachable here: GenericDialect's
    // supports_map_literal_with_angle_brackets() is false (true only for
    // SparkDialect), so `Parser::parse_sql` itself fails on the `<` before
    // any CreateTable AST exists for try_extract_hive_table to inspect.
    // This pins that boundary rather than implying hive_ddl handles it.
    let result = Parser::parse_sql(
        &GenericDialect {},
        "CREATE EXTERNAL TABLE t (id INT, m MAP<STRING,INT>) \
         STORED AS PARQUET LOCATION 's3://b/p/'",
    );
    assert!(
        result.is_err(),
        "expected a parse error for MAP<...> under GenericDialect, got: {result:?}"
    );
}

#[test]
fn classifier_routes_external_create_away_from_the_iceberg_path() {
    let kind = parse_and_classify(
        "CREATE EXTERNAL TABLE lake.sales.orders (id INT) STORED AS PARQUET LOCATION 's3://b/p/'",
    )
    .expect("classify");
    match kind {
        StatementKind::CreateExternalTable(spec) => assert_eq!(spec.name, "orders"),
        other => panic!("expected CreateExternalTable, got {other:?}"),
    }
}

#[test]
fn classifier_leaves_plain_create_table_on_the_iceberg_path() {
    let kind = parse_and_classify("CREATE TABLE t (id INT)").expect("classify");
    assert!(matches!(kind, StatementKind::CreateTable(_)));
}

#[test]
fn hive_external_is_its_own_attach_kind_and_hive_still_means_hms() {
    assert_eq!(
        CatalogKind::parse("hive_external"),
        Some(CatalogKind::HiveExternal)
    );
    assert_eq!(CatalogKind::parse("hive"), Some(CatalogKind::Hms));
    assert_eq!(CatalogKind::HiveExternal.name(), "hive_external");
}

#[test]
fn create_external_table_as_select_does_not_parse_under_generic_dialect() {
    // Pins the actual boundary rather than asserting a CTAS-specific
    // rejection message: sqlparser's GenericDialect rejects `external: true`
    // combined with a trailing `AS SELECT` at the parser level, for every
    // clause ordering tried, well before `classify` ever sees a `CreateTable`
    // AST. The classifier's EXTERNAL-before-CTAS ordering is defensive for a
    // future sqlparser version that accepts the combination; today it is
    // unreachable.
    for sql in [
        "CREATE EXTERNAL TABLE t (id INT) STORED AS PARQUET LOCATION 's3://b/p/' AS SELECT 1",
        "CREATE EXTERNAL TABLE t AS SELECT 1",
        "CREATE EXTERNAL TABLE t (id INT) AS SELECT 1",
        "CREATE EXTERNAL TABLE t LOCATION 's3://b/p/' AS SELECT 1",
    ] {
        let result = parse_and_classify(sql);
        assert!(
            result.is_err(),
            "expected a parse error for `{sql}`, got: {result:?}"
        );
    }
}
