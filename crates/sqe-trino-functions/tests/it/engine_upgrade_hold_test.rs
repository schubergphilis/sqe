//! Results that must hold across a DataFusion upgrade.
//!
//! Each case pins what SQE returns today for a function or comparison whose
//! DataFusion default has moved between releases, so a dependency bump that
//! changes one fails here instead of in a client. The Hive default partition
//! is held by `hive_provider_test` in sqe-catalog.

use datafusion::arrow::util::display::array_value_to_string;
use datafusion::prelude::*;

fn ctx() -> SessionContext {
    let mut ctx = SessionContext::new();
    sqe_trino_functions::register_trino_functions(&ctx);
    datafusion_functions_json::register_all(&mut ctx).expect("register JSON functions");
    sqe_trino_functions::register_extended_trino_functions(&ctx);
    ctx
}

/// First row as (column name, rendered value) pairs; NULL renders as "NULL".
async fn row(ctx: &SessionContext, sql: &str) -> Vec<(String, String)> {
    let batches = ctx.sql(sql).await.unwrap().collect().await.unwrap();
    let batch = &batches[0];
    (0..batch.num_columns())
        .map(|c| {
            let col = batch.column(c);
            let value = if col.is_null(0) {
                "NULL".to_string()
            } else {
                array_value_to_string(col, 0).unwrap()
            };
            (batch.schema().field(c).name().clone(), value)
        })
        .collect()
}

async fn values(ctx: &SessionContext, sql: &str) -> Vec<String> {
    row(ctx, sql).await.into_iter().map(|(_, v)| v).collect()
}

/// Trino semantics, reached over the Trino protocol (its front door renames
/// `element_at` to `trino_element_at`).
#[tokio::test]
async fn trino_element_at_on_a_map_returns_the_value_or_null() {
    let ctx = ctx();
    assert_eq!(
        values(
            &ctx,
            "SELECT trino_element_at(MAP(ARRAY['a'], ARRAY[1]), 'missing'), \
             trino_element_at(MAP(ARRAY['a'], ARRAY[1]), 'a'), \
             trino_element_at(MAP(ARRAY['a'], ARRAY[CAST(NULL AS BIGINT)]), 'a')",
        )
        .await,
        ["NULL", "1", "NULL"]
    );
}

/// DataFusion semantics on the other protocols: a list, `[]` for a missing
/// key, as `map_extract` returns.
#[tokio::test]
async fn element_at_on_a_map_returns_a_list() {
    let ctx = ctx();
    assert_eq!(
        values(
            &ctx,
            "SELECT element_at(MAP(ARRAY['a'], ARRAY[1]), 'missing'), \
             element_at(MAP(ARRAY['a'], ARRAY[1]), 'a')",
        )
        .await,
        ["[]", "[1]"]
    );
}

#[tokio::test]
async fn element_at_on_an_array_indexes_from_one() {
    let ctx = ctx();
    assert_eq!(
        values(&ctx, "SELECT element_at(ARRAY[10, 20, 30], 2)").await,
        ["20"]
    );
}

#[tokio::test]
async fn json_operators_and_functions_keep_their_results() {
    let ctx = ctx();
    let doc = r#"'{"a": {"b": 2}, "s": "x"}'"#;
    assert_eq!(
        values(
            &ctx,
            &format!(
                "SELECT {doc} -> 'a', {doc} ->> 's', json_get_int({doc}, 'a', 'b'), \
                 json_get_str({doc}, 's'), json_get_json({doc}, 'a')"
            ),
        )
        .await,
        ["{object={\"b\": 2}}", "x", "2", "x", "{\"b\": 2}"]
    );
}

#[tokio::test]
async fn json_arrow_column_names_under_a_cast() {
    let ctx = ctx();
    let name = |sql: &'static str| {
        let ctx = ctx.clone();
        async move { row(&ctx, sql).await.remove(0).0 }
    };
    assert_eq!(
        name(r#"SELECT ('{"n": 7}' ->> 'n')::int"#).await,
        r#"'{"n": 7}' ->> 'n'"#
    );
    assert_eq!(
        name(r#"SELECT '{"n": 7}' ->> 'n'"#).await,
        r#"'{"n": 7}' ->> 'n'"#
    );
}

/// Since DataFusion 56 the naive side is read in the session zone, as Trino
/// reads it (12:00 in Amsterdam is 11:00 UTC). DataFusion 55 read it as UTC,
/// which gave `["false", "true"]`; the changelog lists the change.
#[tokio::test]
async fn naive_timestamp_compared_with_an_aware_one_under_a_session_zone() {
    let ctx = ctx();
    ctx.sql("SET datafusion.execution.time_zone = 'Europe/Amsterdam'")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    assert_eq!(
        values(
            &ctx,
            "SELECT arrow_cast('2024-01-01T11:00:00Z', 'Timestamp(Second, Some(\"UTC\"))') \
                 = TIMESTAMP '2024-01-01 12:00:00', \
             arrow_cast('2024-01-01T12:00:00Z', 'Timestamp(Second, Some(\"UTC\"))') \
                 = TIMESTAMP '2024-01-01 12:00:00'",
        )
        .await,
        ["true", "false"]
    );
}
