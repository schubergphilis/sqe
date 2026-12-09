use sqe_sql::classifier::{parse_and_classify, StatementKind};
use sqe_sql::hive_partitions::{try_parse_hive_partition_ddl, HivePartitionAction};

fn add_of(sql: &str) -> (String, HivePartitionAction) {
    let ddl = try_parse_hive_partition_ddl(sql)
        .expect("parse")
        .expect("is an ADD/DROP PARTITION statement");
    match ddl.action {
        a @ HivePartitionAction::Add { .. } => (ddl.table, a),
        other => panic!("expected ADD, got {other:?}"),
    }
}

fn drop_of(sql: &str) -> (String, HivePartitionAction) {
    let ddl = try_parse_hive_partition_ddl(sql)
        .expect("parse")
        .expect("is an ADD/DROP PARTITION statement");
    match ddl.action {
        a @ HivePartitionAction::Drop { .. } => (ddl.table, a),
        other => panic!("expected DROP, got {other:?}"),
    }
}

/// Expected partitions: (key/value pairs, optional location).
type Parts = &'static [(
    &'static [(&'static str, &'static str)],
    Option<&'static str>,
)];

/// One row per ADD PARTITION statement: (label, sql, table, if_not_exists,
/// partitions). `None` means the original test did not assert that field.
#[test]
fn add_partition_parse_table() {
    type Row<'a> = (
        &'a str,
        &'a str,
        Option<&'a str>,
        Option<bool>,
        Option<Parts>,
    );
    let rows: &[Row] = &[
        (
            "parses_add_partition_with_location",
            "ALTER TABLE lake.sales.orders ADD PARTITION (dt = '2026-01-02') \
             LOCATION 's3://raw/orders/dt=2026-01-02/'",
            Some("lake.sales.orders"),
            Some(false),
            Some(&[(
                &[("dt", "2026-01-02")],
                Some("s3://raw/orders/dt=2026-01-02/"),
            )]),
        ),
        (
            "parses_add_if_not_exists_without_location",
            "ALTER TABLE orders ADD IF NOT EXISTS PARTITION (dt = '2026-01-02', region = 'eu')",
            Some("orders"),
            Some(true),
            Some(&[(&[("dt", "2026-01-02"), ("region", "eu")], None)]),
        ),
        (
            "parses_multiple_added_partitions_with_and_without_locations",
            "ALTER TABLE orders ADD \
             PARTITION (dt = '2026-01-01') LOCATION 's3://a/dt=2026-01-01/', \
             PARTITION (dt = '2026-01-02')",
            None,
            None,
            Some(&[
                (&[("dt", "2026-01-01")], Some("s3://a/dt=2026-01-01/")),
                (&[("dt", "2026-01-02")], None),
            ]),
        ),
        (
            "parses_unquoted_and_numeric_values",
            "ALTER TABLE t ADD PARTITION (bucket = 42, dt = 2026-01-02)",
            None,
            None,
            Some(&[(&[("bucket", "42"), ("dt", "2026-01-02")], None)]),
        ),
        (
            "parses_negative_number_values",
            "ALTER TABLE t ADD PARTITION (offset = -7)",
            None,
            None,
            Some(&[(&[("offset", "-7")], None)]),
        ),
        (
            "quoted_identifiers_survive_the_table_reference",
            r#"ALTER TABLE "MyDb"."My Table" ADD PARTITION (dt = 'x')"#,
            Some(r#""MyDb"."My Table""#),
            None,
            None,
        ),
        (
            "comments_and_a_trailing_semicolon_are_ignored",
            "ALTER TABLE t /* note */ ADD PARTITION (dt = 'x');",
            None,
            None,
            Some(&[(&[("dt", "x")], None)]),
        ),
        (
            "mixed_case_keywords_parse",
            "alter table t add if not exists partition (dt = 'x')",
            None,
            Some(true),
            None,
        ),
        (
            "escaped_quote_in_a_partition_value_survives",
            "ALTER TABLE t ADD PARTITION (dt = 'o''brien')",
            None,
            None,
            Some(&[(&[("dt", "o'brien")], None)]),
        ),
        (
            "newlines_between_clauses_are_fine",
            "ALTER TABLE t ADD\nPARTITION (dt = 'x')\nLOCATION 's3://raw/dt=x/'",
            None,
            None,
            Some(&[(&[("dt", "x")], Some("s3://raw/dt=x/"))]),
        ),
    ];
    let mut failures = Vec::new();
    for (label, sql, want_table, want_ine, want_parts) in rows {
        let (table, action) = add_of(sql);
        let HivePartitionAction::Add {
            if_not_exists,
            partitions,
        } = action
        else {
            failures.push(format!("{label}: not an ADD"));
            continue;
        };
        if let Some(t) = want_table {
            if table != *t {
                failures.push(format!("{label}: table {table:?}, want {t:?}"));
            }
        }
        if let Some(b) = want_ine {
            if if_not_exists != *b {
                failures.push(format!("{label}: if_not_exists {if_not_exists}, want {b}"));
            }
        }
        if let Some(parts) = want_parts {
            type Partition = (Vec<(String, String)>, Option<String>);
            let got: Vec<Partition> = partitions
                .iter()
                .map(|p| (p.values.clone(), p.location.clone()))
                .collect();
            let want: Vec<Partition> = parts
                .iter()
                .map(|(vals, loc)| {
                    (
                        vals.iter()
                            .map(|(k, v)| (k.to_string(), v.to_string()))
                            .collect(),
                        loc.map(str::to_string),
                    )
                })
                .collect();
            if got != want {
                failures.push(format!("{label}: partitions {got:?}, want {want:?}"));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// One row per DROP PARTITION statement: (label, sql, table, if_exists,
/// purge, first partition key). PURGE must be recognized so the rejection
/// downstream is precise.
#[test]
fn drop_partition_parse_table() {
    type Row<'a> = (
        &'a str,
        &'a str,
        Option<&'a str>,
        bool,
        bool,
        Option<&'a str>,
    );
    let rows: &[Row] = &[
        (
            "parses_drop_partition",
            "ALTER TABLE lake.sales.orders DROP PARTITION (dt = '2026-01-02')",
            Some("lake.sales.orders"),
            false,
            false,
            Some("dt"),
        ),
        (
            "parses_drop_if_exists_and_purge",
            "ALTER TABLE t DROP IF EXISTS PARTITION (dt = 'x') PURGE",
            None,
            true,
            true,
            None,
        ),
    ];
    let mut failures = Vec::new();
    for (label, sql, want_table, want_ie, want_purge, want_key) in rows {
        let (table, action) = drop_of(sql);
        let HivePartitionAction::Drop {
            if_exists,
            partitions,
            purge,
        } = action
        else {
            failures.push(format!("{label}: not a DROP"));
            continue;
        };
        if let Some(t) = want_table {
            if table != *t {
                failures.push(format!("{label}: table {table:?}, want {t:?}"));
            }
        }
        if if_exists != *want_ie || purge != *want_purge {
            failures.push(format!(
                "{label}: if_exists {if_exists} purge {purge}, want {want_ie} {want_purge}"
            ));
        }
        if let Some(k) = want_key {
            if partitions[0].values[0].0 != *k {
                failures.push(format!(
                    "{label}: first key {:?}, want {k:?}",
                    partitions[0].values[0].0
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn non_partition_alter_falls_through() {
    for sql in [
        "ALTER TABLE t ADD COLUMN c INT",
        "ALTER TABLE t ADD PARTITION FIELD year(ts)",
        "ALTER TABLE t RENAME TO u",
        "CREATE TABLE t (a INT)",
        // drop_without_a_partition_clause_is_not_a_hive_partition_ddl
        "ALTER TABLE t DROP COLUMN c",
    ] {
        let parsed = try_parse_hive_partition_ddl(sql).expect("no error");
        assert!(parsed.is_none(), "{sql} must fall through, got {parsed:?}");
    }
}

/// One row per statement the Hive partition parser itself refuses:
/// (label, sql, lowercase the message first, any-of needles).
#[test]
fn hive_partition_ddl_error_table() {
    let rows: &[(&str, &str, bool, &[&str])] = &[
        (
            "add_partition_with_empty_spec_is_an_error",
            "ALTER TABLE t ADD PARTITION ()",
            true,
            &["partition", "value", "empty"],
        ),
        (
            "location_must_be_a_single_quoted_string",
            "ALTER TABLE t ADD PARTITION (dt = 'x') LOCATION not_a_string",
            false,
            &["LOCATION"],
        ),
        (
            "drop_partition_rejects_a_trailing_location",
            "ALTER TABLE t DROP PARTITION (dt = 'x') LOCATION 's3://x/'",
            false,
            &["trailing"],
        ),
        (
            "missing_equals_in_the_spec_is_an_error",
            "ALTER TABLE t ADD PARTITION (dt)",
            false,
            &["="],
        ),
        (
            "trailing_garbage_is_an_error_not_a_silent_accept",
            "ALTER TABLE t ADD PARTITION (dt = 'x') SOMETHING ELSE",
            false,
            &["trailing"],
        ),
    ];
    let mut failures = Vec::new();
    for (label, sql, lower, needles) in rows {
        match try_parse_hive_partition_ddl(sql) {
            Ok(v) => failures.push(format!("{label}: {sql}: accepted as {v:?}")),
            Err(e) => {
                let msg = if *lower {
                    e.to_string().to_lowercase()
                } else {
                    e.to_string()
                };
                if !needles.iter().any(|n| msg.contains(n)) {
                    failures.push(format!("{label}: want one of {needles:?}, got {msg}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

// --- classifier wiring ---

/// One row per refused statement at the classifier:
/// (label, sql, lowercase the message first, any-of needles).
#[test]
fn hive_classifier_reject_table() {
    let rows: &[(&str, &str, bool, &[&str])] = &[
        (
            "bare_msck_and_partition_action_forms_get_precise_rejections/bare",
            "MSCK TABLE t",
            true,
            &["msck"],
        ),
        (
            "bare_msck_and_partition_action_forms_get_precise_rejections/add_partitions",
            "MSCK REPAIR TABLE t ADD PARTITIONS",
            true,
            &["msck"],
        ),
        (
            "classifier_routes_show_partitions/bare",
            "SHOW PARTITIONS",
            false,
            &["SHOW PARTITIONS <table>"],
        ),
        (
            "msck_repair_requires_a_table",
            "MSCK REPAIR TABLE",
            true,
            &["identifier", "msck", "table"],
        ),
        (
            "show_partitions_rejects_trailing_garbage",
            "SHOW PARTITIONS t LIKE 'dt%'",
            false,
            &["LIKE", "extra clauses"],
        ),
    ];
    let mut failures = Vec::new();
    for (label, sql, lower, needles) in rows {
        match parse_and_classify(sql) {
            Ok(k) => failures.push(format!("{label}: {sql}: accepted as {k:?}")),
            Err(e) => {
                let msg = if *lower {
                    e.to_string().to_lowercase()
                } else {
                    e.to_string()
                };
                if !needles.iter().any(|n| msg.contains(n)) {
                    failures.push(format!("{label}: want one of {needles:?}, got {msg}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// One row per routed statement: (label, sql, variant tag, table payload).
#[test]
fn hive_classifier_route_table() {
    let rows: &[(&str, &str, &str, Option<&str>)] = &[
        (
            "classifier_routes_add_partition_to_the_hive_variant",
            "ALTER TABLE lake.sales.orders ADD PARTITION (dt = '2026-01-02')",
            "hive",
            None,
        ),
        (
            "classifier_routes_drop_partition",
            "ALTER TABLE lake.sales.orders DROP PARTITION (dt = 'x')",
            "hive",
            None,
        ),
        (
            "classifier_routes_msck_repair_table",
            "MSCK REPAIR TABLE lake.sales.orders",
            "msck",
            Some("lake.sales.orders"),
        ),
        (
            "classifier_routes_mixed_case_msck",
            "msck repair table lake.sales.orders",
            "msck",
            Some("lake.sales.orders"),
        ),
        (
            "classifier_routes_show_partitions",
            "SHOW PARTITIONS lake.sales.orders",
            "show",
            Some("lake.sales.orders"),
        ),
        (
            "show_partitions_accepts_a_trailing_semicolon",
            "SHOW PARTITIONS lake.sales.orders;",
            "show",
            Some("lake.sales.orders"),
        ),
        (
            "show_partitions_is_case_insensitive",
            "show partitions lake.sales.orders",
            "show",
            None,
        ),
        (
            "partition_field_evolution_still_reaches_its_own_variant",
            "ALTER TABLE events ADD PARTITION FIELD year(ts)",
            "evolution",
            None,
        ),
    ];
    let mut failures = Vec::new();
    for (label, sql, want_tag, want_table) in rows {
        let kind = match parse_and_classify(sql) {
            Ok(k) => k,
            Err(e) => {
                failures.push(format!("{label}: {sql}: {e}"));
                continue;
            }
        };
        let name = kind.name();
        let (tag, table) = match kind {
            StatementKind::HivePartitionDdl(_) => ("hive", None),
            StatementKind::MsckRepairTable(t) => ("msck", Some(t)),
            StatementKind::ShowPartitions(t) => ("show", Some(t)),
            StatementKind::PartitionEvolution(_) => ("evolution", None),
            other => {
                failures.push(format!("{label}: unexpected {other:?}"));
                continue;
            }
        };
        if tag != *want_tag {
            failures.push(format!("{label}: variant {tag}, want {want_tag}"));
        }
        if let Some(w) = want_table {
            if table.as_deref() != Some(*w) {
                failures.push(format!("{label}: table {table:?}, want {w:?}"));
            }
        }
        if tag == "hive" && name != "hivepartitionddl" {
            failures.push(format!("{label}: name {name}"));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn add_if_not_exists_in_the_wrong_place_is_not_ours() {
    // `ADD PARTITION IF NOT EXISTS` (IF after PARTITION) is not the Hive form
    // we accept; sqlparser / Iceberg own that shape.
    let parsed =
        try_parse_hive_partition_ddl("ALTER TABLE t ADD PARTITION IF NOT EXISTS (dt = 'x')")
            .expect("no error");
    // Either fall-through or a precise error; must not silently accept as ADD.
    if let Some(ddl) = parsed {
        match ddl.action {
            HivePartitionAction::Add { if_not_exists, .. } => {
                assert!(
                    !if_not_exists,
                    "IF NOT EXISTS after PARTITION must not be treated as the prefix form"
                );
            }
            other => panic!("{other:?}"),
        }
    }
}
