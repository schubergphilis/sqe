//! Integration tests for the ATTACH/DETACH/CREATE SECRET/DROP SECRET/SHOW SECRETS
//! post-parse hooks in `parse_and_classify`.
//!
//! Spec: docs/superpowers/specs/2026-05-09-attach-catalog-and-secrets-design.md.

use sqe_sql::{parse_and_classify, CatalogKind, OptionValue, SecretKind, StatementKind};

// ---------------------------------------------------------------------------
// ATTACH
// ---------------------------------------------------------------------------

#[test]
fn attach_iceberg_rest_with_warehouse() {
    let kind = parse_and_classify(
        "ATTACH 'https://polaris.example.com/api/catalog' AS polaris \
         (TYPE iceberg_rest, WAREHOUSE 'my_wh')",
    )
    .expect("parses");
    let attach = match kind {
        StatementKind::Attach(a) => *a,
        other => panic!("expected Attach, got {other:?}"),
    };
    assert_eq!(attach.name, "polaris");
    assert_eq!(attach.location, "https://polaris.example.com/api/catalog");
    assert_eq!(attach.kind, CatalogKind::IcebergRest);
    assert_eq!(
        attach.options.get("WAREHOUSE"),
        Some(&OptionValue::String("my_wh".to_string()))
    );
    // TYPE was consumed by the classifier; it should not surface as a generic option.
    assert!(!attach.options.contains_key("TYPE"));
}

#[test]
fn attach_glue_with_region_and_secret() {
    let kind = parse_and_classify(
        "ATTACH 'arn:aws:glue:us-east-1:123:catalog/sales' AS glue \
         (TYPE glue, REGION 'us-east-1', SECRET aws_prod)",
    )
    .expect("parses");
    let attach = match kind {
        StatementKind::Attach(a) => *a,
        other => panic!("expected Attach, got {other:?}"),
    };
    assert_eq!(attach.name, "glue");
    assert_eq!(attach.kind, CatalogKind::Glue);
    assert_eq!(
        attach.options.get("REGION"),
        Some(&OptionValue::String("us-east-1".to_string()))
    );
    assert_eq!(
        attach.options.get("SECRET"),
        Some(&OptionValue::SecretRef("aws_prod".to_string()))
    );
}

/// One row per statement: (label, sql, `StatementKind::name()`). The
/// semicolon rows also pin the parsed name where the original did.
#[test]
fn attach_family_classifier_name_table() {
    let rows: &[(&str, &str, &str)] = &[
        (
            "attach_classifier_name_is_attach",
            "ATTACH 'sqlite:///tmp/local.db' AS local (TYPE sqlite, WAREHOUSE '/tmp/wh')",
            "attach",
        ),
        (
            "attach_trailing_semicolon_is_accepted",
            "ATTACH 'https://polaris/api' AS polaris (TYPE iceberg_rest, WAREHOUSE 'wh');",
            "attach",
        ),
        (
            "detach_classifier_name_is_detach",
            "DETACH polaris",
            "detach",
        ),
        (
            "detach_trailing_semicolon_is_accepted",
            "DETACH polaris;",
            "detach",
        ),
        (
            "create_secret_classifier_name_is_create_secret",
            "CREATE SECRET t (TYPE bearer, TOKEN 'x')",
            "create_secret",
        ),
        (
            "drop_secret_classifier_name_is_drop_secret",
            "DROP SECRET aws_prod",
            "drop_secret",
        ),
        (
            "drop_secret_trailing_semicolon_is_accepted",
            "DROP SECRET aws_prod;",
            "drop_secret",
        ),
        ("show_secrets_classifies", "SHOW SECRETS", "show_secrets"),
        (
            "show_secrets_classifier_name_is_show_secrets",
            "SHOW SECRETS",
            "show_secrets",
        ),
        (
            "show_secrets_case_insensitive",
            "show secrets",
            "show_secrets",
        ),
        (
            "show_secrets_trailing_semicolon_is_accepted",
            "SHOW SECRETS;",
            "show_secrets",
        ),
    ];
    let mut failures = Vec::new();
    for (label, sql, want) in rows {
        match parse_and_classify(sql) {
            Ok(kind) if kind.name() == *want => {
                if *label == "detach_trailing_semicolon_is_accepted" {
                    match kind {
                        StatementKind::Detach(d) if d.name == "polaris" => {}
                        other => failures.push(format!("{label}: wrong payload: {other:?}")),
                    }
                }
            }
            other => failures.push(format!("{label}: {sql}: want {want}, got {other:?}")),
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// One row per refused statement: (label, sql, words the error must hold,
/// any one of which is enough).
#[test]
fn attach_family_rejects_table() {
    let rows: &[(&str, &str, &[&str])] = &[
        (
            "attach_with_unknown_type_is_rejected",
            "ATTACH 'arn:aws:glue:us-east-1:123:catalog/x' AS x (TYPE not_a_real_backend)",
            &["type"],
        ),
        (
            "attach_without_type_option_is_rejected",
            "ATTACH 'https://polaris/api' AS polaris (WAREHOUSE 'my_wh')",
            &["type"],
        ),
        (
            "create_secret_unknown_type_is_rejected",
            "CREATE SECRET t (TYPE oauth, TOKEN 'x')",
            &["type", "oauth"],
        ),
        (
            "create_secret_missing_type_is_rejected",
            "CREATE SECRET t (TOKEN 'x')",
            &[],
        ),
    ];
    let mut failures = Vec::new();
    for (label, sql, words) in rows {
        match parse_and_classify(sql) {
            Ok(kind) => failures.push(format!("{label}: {sql}: accepted as {kind:?}")),
            Err(e) => {
                let err = e.to_string().to_ascii_lowercase();
                if !words.is_empty() && !words.iter().any(|w| err.contains(w)) {
                    failures.push(format!("{label}: error should mention {words:?}: {err}"));
                }
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn attach_option_keys_are_case_insensitive() {
    // Both `type=...` and `TYPE=...` must classify the same way.
    let kind_lower =
        parse_and_classify("ATTACH 'https://polaris/api' AS p (type iceberg_rest, warehouse 'wh')")
            .expect("lowercase parses");
    let kind_upper =
        parse_and_classify("ATTACH 'https://polaris/api' AS p (TYPE iceberg_rest, WAREHOUSE 'wh')")
            .expect("uppercase parses");
    let lower = match kind_lower {
        StatementKind::Attach(a) => *a,
        _ => panic!("expected Attach"),
    };
    let upper = match kind_upper {
        StatementKind::Attach(a) => *a,
        _ => panic!("expected Attach"),
    };
    assert_eq!(lower, upper);
    assert_eq!(
        lower.options.get("WAREHOUSE"),
        Some(&OptionValue::String("wh".to_string()))
    );
}

#[test]
fn attach_legacy_sqlite_form_does_not_classify_as_attach() {
    // Plain SQLite-style `ATTACH '<file>' AS <name>` (no SQE option list)
    // must not be hijacked by our pre-scan. It should fall through to the
    // existing default behaviour. Today that default is `NotImplemented`,
    // because sqlparser produces `Statement::AttachDatabase` and the
    // classifier has no arm for it. The exact error type is not the point
    // here; the important contract is: not StatementKind::Attach.
    let result = parse_and_classify("ATTACH 'foo.db' AS foo");
    if let Ok(StatementKind::Attach(_)) = result {
        panic!("legacy ATTACH must not be classified as the SQE Attach variant");
    }
}

// ---------------------------------------------------------------------------
// DETACH
// ---------------------------------------------------------------------------

#[test]
fn detach_extracts_name() {
    let kind = parse_and_classify("DETACH polaris").expect("parses");
    let detach = match kind {
        StatementKind::Detach(d) => *d,
        other => panic!("expected Detach, got {other:?}"),
    };
    assert_eq!(detach.name, "polaris");
}

// ---------------------------------------------------------------------------
// CREATE SECRET
// ---------------------------------------------------------------------------

#[test]
fn create_secret_aws_with_explicit_credentials() {
    let kind = parse_and_classify(
        "CREATE SECRET aws_prod (TYPE aws, ACCESS_KEY 'AKIA...', \
         SECRET_KEY 'shh', REGION 'us-east-1')",
    )
    .expect("parses");
    let stmt = match kind {
        StatementKind::CreateSecret(s) => *s,
        other => panic!("expected CreateSecret, got {other:?}"),
    };
    assert_eq!(stmt.name, "aws_prod");
    assert_eq!(stmt.kind, SecretKind::Aws);
    assert_eq!(
        stmt.options.get("ACCESS_KEY"),
        Some(&OptionValue::String("AKIA...".to_string()))
    );
    assert_eq!(
        stmt.options.get("SECRET_KEY"),
        Some(&OptionValue::String("shh".to_string()))
    );
    assert_eq!(
        stmt.options.get("REGION"),
        Some(&OptionValue::String("us-east-1".to_string()))
    );
    // TYPE keyword was consumed; it must not appear as an option.
    assert!(!stmt.options.contains_key("TYPE"));
}

#[test]
fn create_secret_bearer_with_token() {
    let kind =
        parse_and_classify("CREATE SECRET polaris_jwt (TYPE bearer, TOKEN 'xyz')").expect("parses");
    let stmt = match kind {
        StatementKind::CreateSecret(s) => *s,
        other => panic!("expected CreateSecret, got {other:?}"),
    };
    assert_eq!(stmt.kind, SecretKind::Bearer);
    assert_eq!(
        stmt.options.get("TOKEN"),
        Some(&OptionValue::String("xyz".to_string()))
    );
}

#[test]
fn create_secret_basic_with_username_password() {
    let kind = parse_and_classify(
        "CREATE SECRET hms_basic (TYPE basic, USERNAME 'alice', PASSWORD 'p@ss')",
    )
    .expect("parses");
    let stmt = match kind {
        StatementKind::CreateSecret(s) => *s,
        other => panic!("expected CreateSecret, got {other:?}"),
    };
    assert_eq!(stmt.kind, SecretKind::Basic);
    assert_eq!(
        stmt.options.get("USERNAME"),
        Some(&OptionValue::String("alice".to_string()))
    );
    assert_eq!(
        stmt.options.get("PASSWORD"),
        Some(&OptionValue::String("p@ss".to_string()))
    );
}

#[test]
fn create_secret_string_value_with_single_quotes() {
    // Confirm the value extractor strips outer quotes and keeps inner content verbatim.
    let kind = parse_and_classify("CREATE SECRET t (TYPE bearer, TOKEN 'a/b/c=')").expect("parses");
    if let StatementKind::CreateSecret(stmt) = kind {
        assert_eq!(
            stmt.options.get("TOKEN"),
            Some(&OptionValue::String("a/b/c=".to_string()))
        );
    } else {
        panic!("expected CreateSecret");
    }
}

// ---------------------------------------------------------------------------
// DROP SECRET
// ---------------------------------------------------------------------------

#[test]
fn drop_secret_extracts_name() {
    let kind = parse_and_classify("DROP SECRET aws_prod").expect("parses");
    let stmt = match kind {
        StatementKind::DropSecret(d) => *d,
        other => panic!("expected DropSecret, got {other:?}"),
    };
    assert_eq!(stmt.name, "aws_prod");
}
