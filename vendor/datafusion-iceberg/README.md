# datafusion-iceberg (SQE vendored copy)

apache/datafusion-iceberg @ `b12e9871` (2026-09-24), vendored unmodified apart from
the `iceberg` / `iceberg-catalog-rest` paths in `Cargo.toml`, which point at
`../iceberg-rust`, and eight SQE patches. Only `crates/datafusion` is vendored.

Bumped in place to DataFusion 56 and Parquet 60 before upstream moved (upstream
went to DataFusion 56 on 2026-11-24). The DataFusion source change is the
`TableProvider::scan` projection type (`Option<&Vec<usize>>` became
`Option<&[usize]>`). Re-vendor from upstream next; the lib test target does not
compile against the vendored iceberg-rust (`iceberg::test_utils` is crate-private
there), which the re-vendor fixes.

SQE patch: `IcebergSchemaProvider::try_new` (`src/schema.rs`) skips a table that
fails to load, with a `tracing` warning, where upstream fails the whole catalog. A
Unity Catalog namespace lists its Delta tables too, and each answers 400 "not an
Iceberg compatible table". Carry the patch over on a re-vendor.

SQE patch (catalog-429): the same `try_new` loads at most 16 tables at a time
(`LOAD_CONCURRENCY`) where upstream fans out over the whole namespace at once.
Snowflake Horizon answers that burst with 429 Too Many Requests.

SQE patch: `IcebergCatalogProvider::schema_provider` (`src/catalog.rs`) builds the
provider of one namespace. The embedded CLI creates tables through SQE's write
handler, outside DataFusion, and reloads only that namespace afterwards. Carry it
over on a re-vendor.

SQE patch: `project_with_partition` (`src/physical_plan/project.rs`) checks the
input schema with `Schema::contains` instead of `!=`, after making every
top-level field nullable on both sides. Upstream refused every
`INSERT ... SELECT 1, ...` into a partitioned table, and every query into a
NOT NULL column of one.

SQE patch: `IcebergWriteExec` (`src/physical_plan/write.rs`) refuses a batch with
a NULL in a required top-level column, with the coordinator's message. The
input of a NOT NULL column is nullable whenever it comes from a query or an
omitted column, and the parquet writer stored the NULL as 0.

SQE patch: `PartitionExpr` (`src/physical_plan/project.rs`) has one `Column`
child per top-level table column. Upstream declared none, so DataFusion's
projection merge evaluated it on the input of the projection below, a
zero-column batch, and the partition calculator panicked.

SQE patch: `IcebergTableScan::new` (`src/physical_plan/scan.rs`) keeps only the
pushed-down predicates that bind to the scanned schema
(`convert_filters_to_bindable_predicate` in `expr_to_predicate.rs`). iceberg-rust
builds no accessor for a list or map field, so `tags IS NOT NULL` failed the whole
scan with "Accessor for Field tags not found". The filters stay `Inexact`, and
DataFusion still applies a dropped one above the scan.

SQE patch (parquet-60): `TaskWriter::write_partitioned_batches` (`src/task_writer.rs`)
drops the projected `_partition` column before the file writer. Parquet 60 refuses a
batch with more columns than the file schema; older versions ignored the extra one.

SQE patch (reader-compat): `IcebergTableScan` (`src/physical_plan/scan.rs`) reads
through `TableScan::to_arrow_with_metrics`. Since the iceberg-rust refresh to apache
`90e454aa5`, `to_arrow` takes reader options that replace the scan's own; the
metrics call keeps the scan's settings, as the old `to_arrow()` did. Drop it when
this crate is re-vendored against the same iceberg-rust.

This is the DataFusion integration that apache moved out of iceberg-rust on
2026-09-17. It is not published to crates.io (the crates.io `datafusion-iceberg` is an
unrelated project).

SQE uses only `IcebergCatalogProvider`, for ATTACHed catalogs and the embedded CLI.
SQE's own scan (`sqe-catalog::iceberg_scan`) does not go through this crate, and SQE's
runtime-filter converter lives in `sqe-catalog::physical_to_predicate`.

The old vendor carried an SQE patch that pushed hash-join runtime filters into this
crate's `IcebergTableScan`. It was not carried over, so queries on ATTACHed catalogs
and in the embedded CLI no longer get runtime-filter row-group pruning. Results are
unaffected.
