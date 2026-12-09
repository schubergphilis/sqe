//! DROP SCHEMA on the sqlite rig: what a refused or cascading drop leaves.

use super::*;
use crate::catalog_ops::CatalogOps;

async fn drop_schema(rig: &SqliteRig, sql: &str) -> sqe_core::Result<()> {
    let stmt = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, sql)
        .expect("parse")
        .remove(0);
    CatalogOps::new(rig.config.clone())
        .drop_schema(&rig.session(), &stmt)
        .await
}

async fn schema_with_two_tables(rig: &SqliteRig, schema: &str) -> Vec<TableIdent> {
    let h = handler(rig);
    rig.ensure_namespace(schema).await;
    let mut idents = Vec::new();
    for table in ["t1", "t2"] {
        run_ctas(
            &h,
            rig,
            &format!("CREATE TABLE {schema}.{table} AS SELECT 1 AS n"),
        )
        .await;
        idents.push(TableIdent::new(
            iceberg::NamespaceIdent::new(schema.to_string()),
            table.to_string(),
        ));
    }
    idents
}

async fn assert_all_exist(rig: &SqliteRig, idents: &[TableIdent], expected: bool) {
    for ident in idents {
        assert_eq!(
            rig.catalog.table_exists(ident).await.expect("exists"),
            expected,
            "{ident}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_a_non_empty_schema_without_cascade_leaves_everything() {
    let rig = SqliteRig::new().await;
    let idents = schema_with_two_tables(&rig, "drop_plain").await;

    let err = drop_schema(&rig, "DROP SCHEMA drop_plain")
        .await
        .expect_err("not empty");
    assert!(err.to_string().contains("not empty"), "{err}");

    assert_all_exist(&rig, &idents, true).await;
    assert!(rig
        .catalog
        .namespace_exists(&iceberg::NamespaceIdent::new("drop_plain".to_string()))
        .await
        .expect("namespace_exists"));
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_schema_cascade_removes_the_tables_and_the_schema() {
    let rig = SqliteRig::new().await;
    let idents = schema_with_two_tables(&rig, "drop_cascade").await;

    drop_schema(&rig, "DROP SCHEMA drop_cascade CASCADE")
        .await
        .expect("cascade");

    assert_all_exist(&rig, &idents, false).await;
    assert!(!rig
        .catalog
        .namespace_exists(&iceberg::NamespaceIdent::new("drop_cascade".to_string()))
        .await
        .expect("namespace_exists"));
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_schema_cascade_of_a_missing_schema_is_an_error_unless_if_exists() {
    let rig = SqliteRig::new().await;

    let err = drop_schema(&rig, "DROP SCHEMA nope CASCADE")
        .await
        .expect_err("missing");
    assert!(err.to_string().contains("does not exist"), "{err}");
    drop_schema(&rig, "DROP SCHEMA IF EXISTS nope CASCADE")
        .await
        .expect("IF EXISTS");
}
