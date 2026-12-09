//! Integration tests for `sqe_catalog::mount::build_catalog` with
//! `CatalogKind::Sqlite`.
//!
//! These tests construct an actual SQLite-backed Iceberg catalog over
//! a tempdir warehouse and verify the resulting handle can run
//! `list_namespaces`. Either SQLite engine serves `TYPE sqlite`: the
//! pure-Rust `sql-sqlite-rs` (default) or sqlx's driver behind
//! `sql-sqlite`; the file is gated on having one of them so a build with
//! neither still passes `cargo test -p sqe-catalog`.

#![cfg(any(feature = "sql-sqlite", feature = "sql-sqlite-rs"))]

use std::collections::BTreeMap;

use sqe_catalog::build_catalog;
use sqe_core::SecretStore;
use sqe_sql::{CatalogKind, OptionValue};
use tempfile::tempdir;

#[tokio::test]
async fn build_sqlite_with_filesystem_path() {
    let dir = tempdir().expect("tempdir");
    let secrets = SecretStore::new();
    let options: BTreeMap<String, OptionValue> = BTreeMap::new();

    let catalog = build_catalog(
        dir.path().to_str().unwrap(),
        CatalogKind::Sqlite,
        &options,
        &secrets,
    )
    .await
    .expect("build_catalog should succeed for tempdir warehouse");

    // The freshly-created catalog has no namespaces. Listing returns
    // an empty Vec, which exercises the sqlx -> SQLite path end to end.
    let namespaces = catalog
        .list_namespaces(None)
        .await
        .expect("list_namespaces against empty catalog should succeed");
    assert!(
        namespaces.is_empty(),
        "expected no namespaces in fresh catalog, got {:?}",
        namespaces
    );

    // A second build over the same path must succeed too — the SQLite
    // file is reusable and the data dir already exists.
    let _again = build_catalog(
        dir.path().to_str().unwrap(),
        CatalogKind::Sqlite,
        &options,
        &secrets,
    )
    .await
    .expect("second build_catalog over the same warehouse path");
}

#[tokio::test]
async fn build_sqlite_warehouse_option_overrides_default() {
    let dir = tempdir().expect("tempdir");
    let secrets = SecretStore::new();

    // Point the data dir at a sibling directory; the default would
    // be `<dir>/iceberg/`. We pick `<dir>/custom-data/` to prove the
    // option threaded through.
    let custom = dir.path().join("custom-data");
    std::fs::create_dir_all(&custom).unwrap();
    let warehouse_url = format!("file://{}", custom.display());

    let mut options = BTreeMap::new();
    options.insert(
        "WAREHOUSE".to_string(),
        OptionValue::String(warehouse_url.clone()),
    );

    let catalog = build_catalog(
        dir.path().to_str().unwrap(),
        CatalogKind::Sqlite,
        &options,
        &secrets,
    )
    .await
    .expect("build_catalog with explicit WAREHOUSE option");

    let namespaces = catalog
        .list_namespaces(None)
        .await
        .expect("list_namespaces against custom-warehouse catalog");
    assert!(namespaces.is_empty());
}

#[tokio::test]
async fn sqlite_build_catalog_option_errors() {
    let dir = tempdir().expect("tempdir");
    // sqlite:// shape skips the auto-derived warehouse path. Without a
    // WAREHOUSE option, the call must fail with a clear message.
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("explicit.db").display()
    );
    let cases: Vec<(&str, &str, &str)> = vec![
        (
            "build_sqlite_rejects_empty_location",
            "",
            "location must not be empty",
        ),
        (
            "build_sqlite_url_form_requires_warehouse",
            url.as_str(),
            "WAREHOUSE",
        ),
    ];
    let mut failures: Vec<String> = Vec::new();
    for (label, location, want) in cases {
        let secrets = SecretStore::new();
        let options: BTreeMap<String, OptionValue> = BTreeMap::new();
        match build_catalog(location, CatalogKind::Sqlite, &options, &secrets).await {
            Ok(_) => failures.push(format!("{label}: expected an error, got Ok")),
            Err(e) if !e.contains(want) => {
                failures.push(format!("{label}: error {e:?} should contain {want:?}"))
            }
            Err(_) => {}
        }
    }
    assert!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
}
