//! Integration tests for `sqe_catalog::build_catalog` with `CatalogKind::Jdbc`.
//!
//! `backends_integration::jdbc_postgres_namespace_roundtrip` already drives
//! `SqlCatalogBuilder` DIRECTLY against live Postgres. What it does not cover is
//! the `ATTACH ... TYPE jdbc` surface in front of it: prefix stripping, the
//! `WAREHOUSE` contract, and splicing a `basic` secret into the connection URL.
//! Those are what this file tests.
//!
//! The contract cases need no database. They assert on errors raised BEFORE the
//! builder opens a connection, so they run under a normal
//! `cargo test -p sqe-catalog --features sql-sqlite`. The live roundtrip is
//! `#[ignore]`d:
//!
//! ```bash
//! docker compose -f docker-compose.test.yml up -d postgres
//! cargo test -p sqe-catalog --features sql-postgres --test it mount_jdbc_test -- --ignored
//! ```

#![cfg(any(feature = "sql", feature = "sql-postgres", feature = "sql-sqlite"))]

use std::collections::BTreeMap;

use sqe_catalog::build_catalog;
use sqe_core::{Secret, SecretStore};
use sqe_sql::{CatalogKind, OptionValue};

fn warehouse_opt(path: &str) -> BTreeMap<String, OptionValue> {
    let mut o = BTreeMap::new();
    o.insert(
        "WAREHOUSE".to_string(),
        OptionValue::String(path.to_string()),
    );
    o
}

/// Contract errors raised BEFORE the builder opens a connection.
/// - missing `WAREHOUSE`: a SQL catalog stores metadata pointers, not the data,
///   so the data root cannot be inferred from the URL; an error, not a guess.
/// - a secret of the wrong kind is a configuration mistake worth naming;
///   silently ignoring it would connect unauthenticated and fail later with a
///   confusing database error.
#[tokio::test]
async fn jdbc_build_catalog_option_errors() {
    let url = "jdbc:postgresql://127.0.0.1:1/db";
    let bearer = || Secret::Bearer {
        token: "not-a-basic-secret".to_string(),
    };
    let secret_opt = |name: &str| {
        let mut o = warehouse_opt("/tmp/sqe-jdbc-test");
        o.insert(
            "SECRET".to_string(),
            OptionValue::SecretRef(name.to_string()),
        );
        o
    };
    // (label, location, secret to create, options, substring the error must carry)
    let cases: Vec<(
        &str,
        &str,
        Option<(&str, Secret)>,
        BTreeMap<String, OptionValue>,
        &str,
    )> = vec![
        (
            "warehouse_is_required",
            url,
            None,
            BTreeMap::new(),
            "WAREHOUSE",
        ),
        (
            "empty_location_is_rejected",
            "   ",
            None,
            warehouse_opt("/tmp/sqe-jdbc-test"),
            "location",
        ),
        (
            "a_non_basic_secret_is_refused_by_kind",
            url,
            Some(("wrong_kind", bearer())),
            secret_opt("wrong_kind"),
            "basic",
        ),
        (
            // An unresolvable secret must fail with some message.
            "an_unknown_secret_reference_is_refused",
            url,
            None,
            secret_opt("no_such_secret"),
            "",
        ),
    ];

    let mut failures: Vec<String> = Vec::new();
    for (label, location, secret, options, want) in cases {
        let secrets = SecretStore::new();
        if let Some((name, sec)) = secret {
            secrets.create(name, sec).expect("create secret");
        }
        match build_catalog(location, CatalogKind::Jdbc, &options, &secrets).await {
            Ok(_) => failures.push(format!("{label}: expected an error, got Ok")),
            Err(e) if e.is_empty() || !e.contains(want) => {
                failures.push(format!("{label}: error {e:?} should contain {want:?}"))
            }
            Err(_) => {}
        }
    }
    assert!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
}

/// The ATTACH surface end to end against a real database: prefix stripping, the
/// spliced secret, and a namespace round-trip proving the handle actually works.
///
/// last verified: never in this tree
#[tokio::test]
#[ignore = "needs:postgres"]
async fn jdbc_attach_roundtrip_against_live_postgres() {
    // `Catalog` itself is not imported: build_catalog returns `Arc<dyn Catalog>`,
    // so the trait methods are already reachable through the trait object.
    use iceberg::NamespaceIdent;

    let host =
        std::env::var("SQE_TEST_PG_HOSTPORT").unwrap_or_else(|_| "localhost:15432".to_string());
    let warehouse = std::env::var("SQE_TEST_PG_WAREHOUSE")
        .unwrap_or_else(|_| "/tmp/sqe-jdbc-attach-warehouse".to_string());
    std::fs::create_dir_all(&warehouse).expect("warehouse dir");

    // Credentials arrive through the SECRET, not inline in the URL: that is the
    // path ATTACH users take and the one that does the splicing.
    let secrets = SecretStore::new();
    secrets
        .create(
            "pg_cat",
            Secret::Basic {
                username: "iceberg".to_string(),
                password: "iceberg".to_string(),
            },
        )
        .expect("create secret");

    let mut options = warehouse_opt(&warehouse);
    options.insert(
        "SECRET".to_string(),
        OptionValue::SecretRef("pg_cat".to_string()),
    );

    // `jdbc:` prefix included deliberately: SQL users write the Java form.
    let catalog = build_catalog(
        &format!("jdbc:postgresql://{host}/iceberg_catalog"),
        CatalogKind::Jdbc,
        &options,
        &secrets,
    )
    .await
    .expect("ATTACH TYPE jdbc should build against live Postgres");

    let ns = NamespaceIdent::new(format!(
        "sqe_jdbc_attach_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    catalog
        .create_namespace(&ns, Default::default())
        .await
        .expect("create_namespace through the attached catalog");
    assert!(
        catalog
            .namespace_exists(&ns)
            .await
            .expect("namespace_exists"),
        "the namespace just created must be visible"
    );
    catalog.drop_namespace(&ns).await.expect("drop_namespace");
}
