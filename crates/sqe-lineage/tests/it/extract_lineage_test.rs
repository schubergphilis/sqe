//! E14 — full `extract_lineage` integration: inputs + outputs + columnLineage facet.

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::TableReference;
use datafusion::datasource::{provider_as_source, MemTable};
use datafusion::logical_expr::{col, LogicalPlanBuilder};
use sqe_lineage::extract;
use std::sync::Arc;

fn lookup() -> extract::CatalogLookup {
    Arc::new(|n: &str| match n {
        "polaris" => sqe_lineage::extract::CatalogInfo::new(
            "polaris",
            Some("https://polaris.example/api/catalog".into()),
        ),
        other => sqe_lineage::extract::CatalogInfo::new(other, None),
    })
}

#[test]
fn select_only_plan_yields_inputs_no_outputs() {
    // SELECT id FROM polaris.sales.orders → inputs but no outputs (read-only).
    let arrow_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let mem = Arc::new(MemTable::try_new(arrow_schema, vec![vec![]]).unwrap());

    let plan = LogicalPlanBuilder::scan(
        TableReference::full("polaris", "sales", "orders"),
        provider_as_source(mem),
        None,
    )
    .unwrap()
    .project(vec![col("id")])
    .unwrap()
    .build()
    .unwrap();

    let (inputs, outputs) = extract::extract_lineage(&plan, &lookup());
    assert_eq!(inputs.len(), 1);
    assert!(outputs.is_empty(), "SELECT-only plan has no output target");
}
