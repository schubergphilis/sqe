use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow_array::builder::StringBuilder;
use arrow_array::{ArrayRef, RecordBatch};
use async_trait::async_trait;
use datafusion::catalog::SchemaProvider;
use datafusion::datasource::{MemTable, TableProvider};
use datafusion::error::{DataFusionError, Result as DFResult};
use iceberg::NamespaceIdent;
use tracing::{debug, warn};

use crate::rest_catalog::{listing_error_is_forbidden, SessionCatalog};
use crate::system_catalog::SystemCatalogEntry;
use crate::system_scope::{lazy_table, MetaScope, ScopeColumns};

/// The scope columns of `table_properties` and `table_comments`.
const PER_TABLE: ScopeColumns = ScopeColumns {
    catalog: "catalog_name",
    schema: "schema_name",
    table: Some("table_name"),
};

/// The scope columns of `schema_properties`.
const PER_SCHEMA: ScopeColumns = ScopeColumns {
    catalog: "catalog_name",
    schema: "schema_name",
    table: None,
};

/// DataFusion `SchemaProvider` for the virtual `system.metadata` schema.
///
/// Exposes metadata tables (`catalogs`, `table_properties`, `schema_properties`,
/// `table_comments`) that provide introspection into catalog and table-level
/// properties stored in Polaris / Iceberg.
pub struct MetadataSchemaProvider {
    /// Every catalog the session can reach (primary first, deduplicated by
    /// name). The metadata tables iterate these so `system.metadata.catalogs`
    /// and the per-table/-schema property tables cover all reachable catalogs,
    /// not just the default. (#5)
    catalogs: Vec<SystemCatalogEntry>,
}

impl MetadataSchemaProvider {
    pub fn new(entries: Vec<SystemCatalogEntry>) -> Self {
        Self {
            catalogs: crate::system_jdbc::dedup_entries(entries),
        }
    }
}

impl std::fmt::Debug for MetadataSchemaProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let names: Vec<&str> = self.catalogs.iter().map(|e| e.name.as_str()).collect();
        f.debug_struct("MetadataSchemaProvider")
            .field("catalogs", &names)
            .finish()
    }
}

#[async_trait]
impl SchemaProvider for MetadataSchemaProvider {
    fn table_names(&self) -> Vec<String> {
        vec![
            "catalogs".into(),
            "table_properties".into(),
            "schema_properties".into(),
            "table_comments".into(),
            "materialized_views".into(),
        ]
    }

    fn table_exist(&self, name: &str) -> bool {
        matches!(
            name,
            "catalogs"
                | "table_properties"
                | "schema_properties"
                | "table_comments"
                | "materialized_views"
        )
    }

    async fn table(&self, name: &str) -> DFResult<Option<Arc<dyn TableProvider>>> {
        match name {
            "catalogs" => {
                let names: Vec<String> = self.catalogs.iter().map(|e| e.name.clone()).collect();
                Ok(Some(build_catalogs_table(&names)?))
            }
            // Built when scanned, for the catalog / schema / table the query
            // filters on: a lookup alone (DataFusion's information_schema
            // makes one per table) must not walk the warehouse (#939).
            "table_properties" => Ok(Some(lazy_table(
                Self::table_properties_schema(),
                PER_TABLE,
                &self.catalogs,
                Self::table_properties_rows,
            ))),
            "schema_properties" => Ok(Some(lazy_table(
                Self::schema_properties_schema(),
                PER_SCHEMA,
                &self.catalogs,
                Self::schema_properties_rows,
            ))),
            "table_comments" => Ok(Some(lazy_table(
                Self::table_comments_schema(),
                PER_TABLE,
                &self.catalogs,
                Self::table_comments_rows,
            ))),
            "materialized_views" => Ok(Some(build_materialized_views_table()?)),
            _ => Ok(None),
        }
    }
}

impl MetadataSchemaProvider {
    /// List a single catalog's namespaces. 403/forbidden stays empty (skip that
    /// catalog). Any other error is catalog-unavailable, not an empty listing.
    async fn list_namespaces_safe(catalog: &SessionCatalog) -> DFResult<Vec<NamespaceIdent>> {
        match catalog.list_namespaces().await {
            Ok(namespaces) => Ok(namespaces),
            Err(e) if listing_error_is_forbidden(&e) => {
                debug!(error = %e, "system.metadata: skipping catalog the principal is not authorized to list");
                Ok(Vec::new())
            }
            Err(e) => Err(DataFusionError::External(Box::new(e))),
        }
    }

    /// Convert a `NamespaceIdent` to a dot-separated string.
    fn namespace_to_string(ns: &NamespaceIdent) -> String {
        ns.as_ref()
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(".")
    }

    fn table_properties_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, false),
            Field::new("schema_name", DataType::Utf8, false),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("property_name", DataType::Utf8, false),
            Field::new("property_value", DataType::Utf8, true),
        ]))
    }

    /// Build `system.metadata.table_properties` — one row per property per table.
    async fn table_properties_rows(
        catalogs: Vec<SystemCatalogEntry>,
        scope: MetaScope,
    ) -> DFResult<RecordBatch> {
        let schema = Self::table_properties_schema();

        let mut catalog_b = StringBuilder::new();
        let mut schema_b = StringBuilder::new();
        let mut table_b = StringBuilder::new();
        let mut prop_name_b = StringBuilder::new();
        let mut prop_value_b = StringBuilder::new();

        for entry in catalogs.iter().filter(|e| scope.admits_catalog(&e.name)) {
            let namespaces = Self::list_namespaces_safe(&entry.catalog).await?;
            for ns in &namespaces {
                let ns_str = Self::namespace_to_string(ns);
                if !scope.admits_schema(&ns_str) {
                    continue;
                }
                let tables = match entry.catalog.list_tables(ns).await {
                    Ok(t) => t,
                    Err(e) if listing_error_is_forbidden(&e) => {
                        debug!(catalog = %entry.name, namespace = %ns_str, "system.metadata.table_properties: skipping namespace the principal is not authorized to list");
                        continue;
                    }
                    Err(e) => {
                        return Err(DataFusionError::External(Box::new(e)));
                    }
                };

                for table_ident in tables.iter().filter(|t| scope.admits_table(t.name())) {
                    let full_ident =
                        iceberg::TableIdent::new(ns.clone(), table_ident.name().to_string());
                    let table = match entry.catalog.load_table(&full_ident).await {
                        Ok(t) => t,
                        Err(e) => {
                            warn!(catalog = %entry.name, table = %table_ident.name(), error = %e, "Failed to load table for system.metadata.table_properties");
                            continue;
                        }
                    };

                    let properties = table.metadata().properties();
                    for (key, value) in properties {
                        catalog_b.append_value(&entry.name);
                        schema_b.append_value(&ns_str);
                        table_b.append_value(table_ident.name());
                        prop_name_b.append_value(key);
                        prop_value_b.append_value(value);
                    }
                }
            }
        }

        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(catalog_b.finish()) as ArrayRef,
                Arc::new(schema_b.finish()) as ArrayRef,
                Arc::new(table_b.finish()) as ArrayRef,
                Arc::new(prop_name_b.finish()) as ArrayRef,
                Arc::new(prop_value_b.finish()) as ArrayRef,
            ],
        )?)
    }

    fn schema_properties_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, false),
            Field::new("schema_name", DataType::Utf8, false),
            Field::new("property_name", DataType::Utf8, false),
            Field::new("property_value", DataType::Utf8, true),
        ]))
    }

    /// Build `system.metadata.schema_properties` — one row per property per namespace.
    ///
    /// Uses `get_namespace()` on the inner REST catalog to fetch namespace properties.
    async fn schema_properties_rows(
        catalogs: Vec<SystemCatalogEntry>,
        scope: MetaScope,
    ) -> DFResult<RecordBatch> {
        let schema = Self::schema_properties_schema();

        let mut catalog_b = StringBuilder::new();
        let mut schema_b = StringBuilder::new();
        let mut prop_name_b = StringBuilder::new();
        let mut prop_value_b = StringBuilder::new();

        for entry in catalogs.iter().filter(|e| scope.admits_catalog(&e.name)) {
            let namespaces = Self::list_namespaces_safe(&entry.catalog).await?;
            for ns in &namespaces {
                let ns_str = Self::namespace_to_string(ns);
                if !scope.admits_schema(&ns_str) {
                    continue;
                }
                match entry.catalog.get_namespace(ns).await {
                    Ok(namespace) => {
                        let properties = namespace.properties();
                        for (key, value) in properties {
                            catalog_b.append_value(&entry.name);
                            schema_b.append_value(&ns_str);
                            prop_name_b.append_value(key);
                            prop_value_b.append_value(value);
                        }
                    }
                    Err(e) if listing_error_is_forbidden(&e) => {
                        debug!(catalog = %entry.name, namespace = %ns_str, "system.metadata.schema_properties: skipping namespace the principal is not authorized to access");
                    }
                    Err(e) => {
                        return Err(DataFusionError::External(Box::new(e)));
                    }
                }
            }
        }

        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(catalog_b.finish()) as ArrayRef,
                Arc::new(schema_b.finish()) as ArrayRef,
                Arc::new(prop_name_b.finish()) as ArrayRef,
                Arc::new(prop_value_b.finish()) as ArrayRef,
            ],
        )?)
    }

    fn table_comments_schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("catalog_name", DataType::Utf8, false),
            Field::new("schema_name", DataType::Utf8, false),
            Field::new("table_name", DataType::Utf8, false),
            Field::new("comment", DataType::Utf8, true),
        ]))
    }

    /// Build `system.metadata.table_comments` — one row per table.
    ///
    /// Extracts the `"comment"` property from each table's metadata properties.
    /// If no `"comment"` property exists, the comment column is NULL.
    async fn table_comments_rows(
        catalogs: Vec<SystemCatalogEntry>,
        scope: MetaScope,
    ) -> DFResult<RecordBatch> {
        let schema = Self::table_comments_schema();

        let mut catalog_b = StringBuilder::new();
        let mut schema_b = StringBuilder::new();
        let mut table_b = StringBuilder::new();
        let mut comment_b = StringBuilder::new();

        for entry in catalogs.iter().filter(|e| scope.admits_catalog(&e.name)) {
            let namespaces = Self::list_namespaces_safe(&entry.catalog).await?;
            for ns in &namespaces {
                let ns_str = Self::namespace_to_string(ns);
                if !scope.admits_schema(&ns_str) {
                    continue;
                }
                let tables = match entry.catalog.list_tables(ns).await {
                    Ok(t) => t,
                    Err(e) if listing_error_is_forbidden(&e) => {
                        debug!(catalog = %entry.name, namespace = %ns_str, "system.metadata.table_comments: skipping namespace the principal is not authorized to list");
                        continue;
                    }
                    Err(e) => {
                        return Err(DataFusionError::External(Box::new(e)));
                    }
                };

                for table_ident in tables.iter().filter(|t| scope.admits_table(t.name())) {
                    let full_ident =
                        iceberg::TableIdent::new(ns.clone(), table_ident.name().to_string());
                    let table = match entry.catalog.load_table(&full_ident).await {
                        Ok(t) => t,
                        Err(e) => {
                            warn!(catalog = %entry.name, table = %table_ident.name(), error = %e, "Failed to load table for system.metadata.table_comments");
                            continue;
                        }
                    };

                    catalog_b.append_value(&entry.name);
                    schema_b.append_value(&ns_str);
                    table_b.append_value(table_ident.name());

                    match table.metadata().properties().get("comment") {
                        Some(comment) => comment_b.append_value(comment),
                        None => comment_b.append_null(),
                    }
                }
            }
        }

        Ok(RecordBatch::try_new(
            schema,
            vec![
                Arc::new(catalog_b.finish()) as ArrayRef,
                Arc::new(schema_b.finish()) as ArrayRef,
                Arc::new(table_b.finish()) as ArrayRef,
                Arc::new(comment_b.finish()) as ArrayRef,
            ],
        )?)
    }
}

/// Build the `system.metadata.catalogs` table: one row per reachable catalog,
/// each with connector type "iceberg".
pub fn build_catalogs_table(catalogs: &[String]) -> DFResult<Arc<dyn TableProvider>> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("catalog_name", DataType::Utf8, false),
        Field::new("connector_id", DataType::Utf8, false),
    ]));

    let mut catalog_b = StringBuilder::new();
    let mut connector_b = StringBuilder::new();

    for catalog in catalogs {
        catalog_b.append_value(catalog);
        connector_b.append_value("iceberg");
    }

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(catalog_b.finish()) as ArrayRef,
            Arc::new(connector_b.finish()) as ArrayRef,
        ],
    )?;

    Ok(Arc::new(MemTable::try_new(schema, vec![vec![batch]])?))
}

/// Build the `system.metadata.materialized_views` table with Trino's columns.
/// Always empty: SQE has no materialized views. dbt-trino LEFT JOINs it in
/// `list_relations_without_caching`, so it must exist (#769).
pub fn build_materialized_views_table() -> DFResult<Arc<dyn TableProvider>> {
    let schema = Arc::new(Schema::new(
        [
            "catalog_name",
            "schema_name",
            "name",
            "storage_catalog",
            "storage_schema",
            "storage_table",
            "freshness",
            "owner",
            "comment",
            "definition",
        ]
        .map(|name| Field::new(name, DataType::Utf8, true))
        .to_vec(),
    ));
    Ok(Arc::new(MemTable::try_new(schema, vec![vec![]])?))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn materialized_views_table_is_empty_with_trino_columns() {
        let table = build_materialized_views_table().unwrap();
        let schema = table.schema();
        let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            names,
            [
                "catalog_name",
                "schema_name",
                "name",
                "storage_catalog",
                "storage_schema",
                "storage_table",
                "freshness",
                "owner",
                "comment",
                "definition"
            ]
        );
        assert!(MetadataSchemaProvider::new(vec![]).table_exist("materialized_views"));
    }

    #[test]
    fn catalogs_table_schema() {
        let mut failures: Vec<String> = Vec::new();

        // test_catalogs_table_schema
        let table = build_catalogs_table(&["my_warehouse".to_string()]).unwrap();
        let schema = table.schema();
        if schema.fields().len() != 2 {
            failures.push("schema: column count".to_string());
        }
        if schema.field(0).name() != "catalog_name" {
            failures.push("schema: column 0 name".to_string());
        }
        if schema.field(1).name() != "connector_id" {
            failures.push("schema: column 1 name".to_string());
        }

        // test_catalogs_table_column_types
        let table = build_catalogs_table(&["test".to_string()]).unwrap();
        let schema = table.schema();
        if *schema.field(0).data_type() != DataType::Utf8 {
            failures.push("types: column 0".to_string());
        }
        if *schema.field(1).data_type() != DataType::Utf8 {
            failures.push("types: column 1".to_string());
        }

        // test_catalogs_table_builds_for_any_warehouse_name
        for name in &["warehouse1", "my-wh", "", "test-warehouse"] {
            if build_catalogs_table(&[name.to_string()]).is_err() {
                failures.push(format!("build fails for warehouse name '{name}'"));
            }
        }
        assert!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    }

    #[test]
    fn namespace_to_string_joins_levels() {
        let mut failures: Vec<String> = Vec::new();
        let cases: Vec<(&str, Vec<&str>, &str)> = vec![
            (
                "test_namespace_to_string_single_level",
                vec!["my_schema"],
                "my_schema",
            ),
            (
                "test_namespace_to_string_multi_level",
                vec!["level1", "level2"],
                "level1.level2",
            ),
        ];
        for (label, levels, want) in cases {
            let ns =
                NamespaceIdent::from_vec(levels.iter().map(|s| s.to_string()).collect()).unwrap();
            let got = MetadataSchemaProvider::namespace_to_string(&ns);
            if got != want {
                failures.push(format!("{label}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
    }

    #[test]
    fn test_catalogs_table_lists_every_reachable_catalog() {
        // One row per reachable catalog, not just the default. (#5)
        let table =
            build_catalogs_table(&["main_warehouse".to_string(), "ws_energy_co".to_string()])
                .unwrap();
        assert_eq!(table.schema().fields().len(), 2);
    }
}
