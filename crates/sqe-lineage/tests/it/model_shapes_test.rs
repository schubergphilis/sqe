//! Column lineage on the shapes a dbt mart model takes: a CTE over UNNEST,
//! a fact table joined on its keys, and an aggregate grouped by those keys.
//!
//! Each test plans a small query the way the coordinator sees it (the
//! unoptimized plan under the CTAS INSERT wrapper) and checks the edges
//! against the OpenLineage taxonomy: data flowing into a value is DIRECT,
//! columns that only decide which rows meet or group are INDIRECT.

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::TableReference;
use datafusion::datasource::{provider_as_source, MemTable};
use datafusion::logical_expr::{dml::InsertOp, LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude::{SessionConfig, SessionContext};
use sqe_lineage::extract::{self, CatalogInfo, CatalogLookup};
use std::collections::BTreeSet;
use std::sync::Arc;

fn lookup() -> CatalogLookup {
    Arc::new(|name: &str| CatalogInfo::new(name, None))
}

fn mem(cols: &[(&str, DataType)]) -> Arc<MemTable> {
    let schema = Arc::new(Schema::new(
        cols.iter()
            .map(|(n, t)| Field::new(*n, t.clone(), true))
            .collect::<Vec<_>>(),
    ));
    Arc::new(MemTable::try_new(schema, vec![vec![]]).unwrap())
}

/// `events`, `orders`, `items`, `products` and `customers`, shaped like a
/// small retail mart.
fn session() -> SessionContext {
    let config = SessionConfig::new().with_default_catalog_and_schema("lake", "shop");
    let ctx = SessionContext::new_with_config(config);
    let list = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true)));
    ctx.register_table(
        "events",
        mem(&[
            ("event_id", DataType::Int64),
            ("session_id", DataType::Utf8),
            ("payload", DataType::Utf8),
            ("tags", list),
            ("cart_items", DataType::Int64),
        ]),
    )
    .unwrap();
    ctx.register_table(
        "orders",
        mem(&[
            ("order_id", DataType::Int64),
            ("customer_id", DataType::Int64),
            ("channel", DataType::Utf8),
        ]),
    )
    .unwrap();
    ctx.register_table(
        "items",
        mem(&[
            ("order_id", DataType::Int64),
            ("product_id", DataType::Int64),
            ("quantity", DataType::Int64),
            ("unit_price", DataType::Float64),
        ]),
    )
    .unwrap();
    ctx.register_table(
        "products",
        mem(&[
            ("product_id", DataType::Int64),
            ("category", DataType::Utf8),
            ("unit_cost", DataType::Float64),
        ]),
    )
    .unwrap();
    ctx.register_table(
        "customers",
        mem(&[
            ("customer_id", DataType::Int64),
            ("segment", DataType::Utf8),
        ]),
    )
    .unwrap();
    ctx
}

/// The CTAS INSERT wrapper over `sql`, target columns named after the
/// query's output.
async fn ctas(ctx: &SessionContext, sql: &str) -> LogicalPlan {
    let source = ctx.sql(sql).await.unwrap().logical_plan().clone();
    let target = Schema::new(
        source
            .schema()
            .fields()
            .iter()
            .map(|f| Field::new(f.name(), f.data_type().clone(), true))
            .collect::<Vec<_>>(),
    );
    let stub = MemTable::try_new(Arc::new(target), vec![vec![]]).unwrap();
    LogicalPlanBuilder::insert_into(
        source,
        TableReference::full("lake", "shop", "mart"),
        provider_as_source(Arc::new(stub)),
        InsertOp::Append,
    )
    .unwrap()
    .build()
    .unwrap()
}

/// `(table.field, TYPE/SUBTYPE)` edges of one output column.
fn edges(plan: &LogicalPlan, column: &str) -> BTreeSet<(String, String)> {
    let (_, outputs) = extract::extract_lineage(plan, &lookup());
    let cl = outputs[0]
        .facets
        .columnLineage
        .as_ref()
        .expect("CTAS carries column lineage");
    let Some(field) = cl.fields.get(column) else {
        return BTreeSet::new();
    };
    field
        .inputFields
        .iter()
        .flat_map(|f| {
            let name = format!("{}.{}", f.name.rsplit('.').next().unwrap(), f.field);
            f.transformations
                .iter()
                .map(move |t| (name.clone(), format!("{}/{}", t.kind, t.subtype)))
        })
        .collect()
}

fn direct_fields(set: &BTreeSet<(String, String)>) -> BTreeSet<String> {
    set.iter()
        .filter(|(_, k)| k.starts_with("DIRECT/"))
        .map(|(f, _)| f.clone())
        .collect()
}

fn set(items: &[&str]) -> BTreeSet<String> {
    items.iter().map(|s| s.to_string()).collect()
}

// --- UNNEST ---------------------------------------------------------------

#[tokio::test]
async fn unnest_in_a_cte_keeps_column_edges() {
    let ctx = session();
    let plan = ctas(
        &ctx,
        "WITH exploded AS ( \
             SELECT event_id, session_id, unnest(tags) AS tag \
             FROM events WHERE cart_items > 0) \
         SELECT event_id, session_id, upper(tag) AS tag_name, tag AS tag_raw \
         FROM exploded",
    )
    .await;

    let event_id = edges(&plan, "event_id");
    assert!(
        event_id.contains(&("events.event_id".into(), "DIRECT/IDENTITY".into())),
        "a column passed beside the unnest keeps its identity edge, got {event_id:?}"
    );
    assert!(
        event_id.contains(&("events.cart_items".into(), "INDIRECT/FILTER".into())),
        "the CTE's WHERE still shows as a filter, got {event_id:?}"
    );
    assert_eq!(
        direct_fields(&edges(&plan, "session_id")),
        set(&["events.session_id"])
    );

    let tag_name = edges(&plan, "tag_name");
    assert_eq!(
        direct_fields(&tag_name),
        set(&["events.tags"]),
        "the unnested element comes from the list column, got {tag_name:?}"
    );
    assert!(
        !tag_name.contains(&("events.tags".into(), "DIRECT/IDENTITY".into())),
        "an unnested element is not the list itself, got {tag_name:?}"
    );
    assert_eq!(
        direct_fields(&edges(&plan, "tag_raw")),
        set(&["events.tags"])
    );
}

#[tokio::test]
async fn unnest_over_an_expression_names_the_expression_inputs() {
    let ctx = session();
    let plan = ctas(
        &ctx,
        "WITH exploded AS ( \
             SELECT event_id, unnest(string_to_array(payload, ',')) AS item \
             FROM events) \
         SELECT event_id, cast(item AS bigint) AS sku FROM exploded",
    )
    .await;

    assert_eq!(
        direct_fields(&edges(&plan, "event_id")),
        set(&["events.event_id"])
    );
    assert_eq!(
        direct_fields(&edges(&plan, "sku")),
        set(&["events.payload"])
    );
}

// --- Selected join keys ---------------------------------------------------

#[tokio::test]
async fn a_selected_join_key_keeps_its_direct_edge() {
    let ctx = session();
    let plan = ctas(
        &ctx,
        "SELECT o.order_id, o.customer_id, p.product_id, i.quantity, \
                round(i.quantity * p.unit_cost, 2) AS cost \
         FROM items i \
         JOIN orders o ON o.order_id = i.order_id \
         JOIN products p ON p.product_id = i.product_id",
    )
    .await;

    let order_id = edges(&plan, "order_id");
    assert!(
        order_id.contains(&("orders.order_id".into(), "DIRECT/IDENTITY".into())),
        "order_id <- orders.order_id DIRECT, got {order_id:?}"
    );
    assert_eq!(direct_fields(&order_id), set(&["orders.order_id"]));
    assert!(
        order_id.contains(&("items.order_id".into(), "INDIRECT/JOIN".into())),
        "the other side of the key is a JOIN edge, got {order_id:?}"
    );

    let product_id = edges(&plan, "product_id");
    assert!(
        product_id.contains(&("products.product_id".into(), "DIRECT/IDENTITY".into())),
        "product_id <- products.product_id DIRECT, got {product_id:?}"
    );
    assert!(
        product_id.contains(&("products.product_id".into(), "INDIRECT/JOIN".into())),
        "the same column also joins, got {product_id:?}"
    );
}

#[tokio::test]
async fn a_left_join_key_keeps_its_direct_edge() {
    let ctx = session();
    let plan = ctas(
        &ctx,
        "SELECT c.customer_id, c.segment, count(o.order_id) AS orders \
         FROM customers c LEFT JOIN orders o ON o.customer_id = c.customer_id \
         GROUP BY c.customer_id, c.segment",
    )
    .await;

    let customer_id = edges(&plan, "customer_id");
    assert!(
        customer_id.contains(&("customers.customer_id".into(), "DIRECT/IDENTITY".into())),
        "customer_id <- customers.customer_id DIRECT, got {customer_id:?}"
    );
    assert_eq!(direct_fields(&customer_id), set(&["customers.customer_id"]));
}

/// Staging models are views: SQE plans and optimizes a view's body, then
/// wraps it in a `ViewTable` (`sqe_catalog::schema_provider::view_table`).
async fn register_view(ctx: &SessionContext, name: &str, sql: &str) {
    use datafusion::datasource::ViewTable;
    let (state, plan) = ctx.sql(sql).await.unwrap().into_parts();
    let plan = state.optimize(&plan).unwrap();
    ctx.register_table(name, Arc::new(ViewTable::new(plan, Some(sql.into()))))
        .unwrap();
}

#[tokio::test]
async fn a_join_key_selected_through_staging_views_keeps_its_direct_edge() {
    let ctx = session();
    register_view(
        &ctx,
        "stg_orders",
        "SELECT order_id, customer_id, lower(channel) AS channel FROM orders",
    )
    .await;
    register_view(
        &ctx,
        "stg_items",
        "SELECT order_id, product_id, quantity, unit_price FROM items WHERE quantity > 0",
    )
    .await;
    let plan = ctas(
        &ctx,
        "SELECT o.order_id, o.channel, i.product_id, i.quantity \
         FROM stg_items i JOIN stg_orders o ON o.order_id = i.order_id",
    )
    .await;

    let order_id = edges(&plan, "order_id");
    assert!(
        direct_fields(&order_id)
            .iter()
            .any(|f| f.ends_with("orders.order_id")),
        "order_id keeps a DIRECT edge, got {order_id:?}"
    );
    assert!(
        !direct_fields(&order_id)
            .iter()
            .any(|f| f.ends_with("items.order_id")),
        "the other side of the key is never DIRECT, got {order_id:?}"
    );
}

// --- Keys that only group or join -----------------------------------------

#[tokio::test]
async fn group_keys_are_indirect_on_an_aggregate_inside_an_expression() {
    let ctx = session();
    let plan = ctas(
        &ctx,
        "SELECT order_id, product_id, sum(quantity) AS units, \
                round(sum(quantity * unit_price), 2) AS revenue \
         FROM items GROUP BY order_id, product_id",
    )
    .await;

    for column in ["units", "revenue"] {
        let e = edges(&plan, column);
        assert!(
            e.contains(&("items.order_id".into(), "INDIRECT/GROUP_BY".into()))
                && e.contains(&("items.product_id".into(), "INDIRECT/GROUP_BY".into())),
            "{column}: group keys are GROUP_BY edges, got {e:?}"
        );
        assert!(
            !direct_fields(&e).contains("items.order_id")
                && !direct_fields(&e).contains("items.product_id"),
            "{column}: a group key is never DIRECT, got {e:?}"
        );
    }
    assert_eq!(
        direct_fields(&edges(&plan, "revenue")),
        set(&["items.quantity", "items.unit_price"])
    );
    assert_eq!(
        direct_fields(&edges(&plan, "order_id")),
        set(&["items.order_id"])
    );
}

#[tokio::test]
async fn join_keys_are_indirect_on_a_computed_value() {
    let ctx = session();
    let plan = ctas(
        &ctx,
        "SELECT c.segment, round(sum(i.quantity * i.unit_price), 2) AS revenue \
         FROM items i \
         JOIN orders o ON o.order_id = i.order_id \
         JOIN customers c ON c.customer_id = o.customer_id \
         WHERE o.channel = 'web' \
         GROUP BY c.segment",
    )
    .await;

    let revenue = edges(&plan, "revenue");
    assert_eq!(
        direct_fields(&revenue),
        set(&["items.quantity", "items.unit_price"]),
        "only the summed columns flow into revenue, got {revenue:?}"
    );
    for (field, kind) in [
        ("items.order_id", "INDIRECT/JOIN"),
        ("orders.order_id", "INDIRECT/JOIN"),
        ("orders.customer_id", "INDIRECT/JOIN"),
        ("customers.customer_id", "INDIRECT/JOIN"),
        ("orders.channel", "INDIRECT/FILTER"),
        ("customers.segment", "INDIRECT/GROUP_BY"),
    ] {
        assert!(
            revenue.contains(&(field.into(), kind.into())),
            "revenue <- {field} {kind}, got {revenue:?}"
        );
    }
}

#[tokio::test]
async fn a_filter_column_stays_indirect_through_a_computed_projection() {
    let ctx = session();
    let plan = ctas(
        &ctx,
        "SELECT order_id, quantity * unit_price AS revenue \
         FROM (SELECT * FROM items WHERE quantity > 0) t",
    )
    .await;

    let revenue = edges(&plan, "revenue");
    assert_eq!(
        direct_fields(&revenue),
        set(&["items.quantity", "items.unit_price"])
    );
    assert!(
        revenue.contains(&("items.quantity".into(), "INDIRECT/FILTER".into())),
        "got {revenue:?}"
    );
}
