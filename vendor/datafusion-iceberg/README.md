# datafusion-iceberg (SQE vendored copy)

apache/datafusion-iceberg @ `73fc3bb` (2026-11-26), merged onto the previous vendor
tree (`b12e9871` plus SQE patches). Upstream at `73fc3bb` pins iceberg-rust
`90e454aa5`, the base of SQE's vendored iceberg-rust, so the two trees match.
`crates/datafusion` and `crates/test-tools` (dev-dependency of the crate's own
tests) are vendored; `sqllogictest` and `playground` are not. `Cargo.toml` points
`iceberg` / `iceberg-catalog-rest` at `../iceberg-rust`.

Upstream renamed the package to `iceberg-datafusion` (lib `iceberg_datafusion`)
and `IcebergTableProvider` to `IcebergCatalogTableProvider`. SQE's workspace
`Cargo.toml` depends on it as `datafusion-iceberg = { package = "iceberg-datafusion", ... }`,
so SQE code keeps importing `datafusion_iceberg`.

This is the DataFusion integration that apache moved out of iceberg-rust on
2026-09-17. It is not published to crates.io (the crates.io `datafusion-iceberg` is an
unrelated project).

SQE uses only `IcebergCatalogProvider`, for ATTACHed catalogs and the embedded CLI,
and `IcebergStaticTableProvider` for embedded time travel. SQE's own scan
(`sqe-catalog::iceberg_scan`) does not go through this crate, and SQE's
runtime-filter converter lives in `sqe-catalog::physical_to_predicate`.

## SQE patches

Carry each over on a re-vendor; every one is marked `SQE patch` in the source.

- **Skip a failed table** (`src/catalog/schema.rs`, `IcebergSchemaProvider::try_new`):
  a table that fails to load is skipped with a `tracing` warning, where upstream
  fails the whole catalog. A Unity Catalog namespace lists its Delta tables too,
  and each answers 400 "not an Iceberg compatible table".
- **catalog-429** (same function): at most 16 table loads in flight
  (`LOAD_CONCURRENCY`) where upstream fans out over the whole namespace at once.
  Snowflake Horizon answers that burst with 429 Too Many Requests.
- **`schema_provider`** (`src/catalog/provider.rs`): builds the provider of one
  namespace. The embedded CLI creates tables through SQE's write handler, outside
  DataFusion, and reloads only that namespace afterwards.
- **Nullable `contains`** (`src/write/project.rs`, `project_with_partition`): checks
  the input schema with `Schema::contains` after making every top-level field
  nullable on both sides. Upstream refused every `INSERT ... SELECT 1, ...` into a
  partitioned table, and every query into a NOT NULL column of one.
- **`PartitionExpr` children** (`src/write/project.rs`): one `Column` child per
  top-level table column. Upstream declares none, so DataFusion's projection merge
  evaluated it on a zero-column batch and the partition calculator panicked.
- **NOT NULL check** (`src/write/exec.rs`): `IcebergWriteExec` refuses a batch with a
  NULL in a required top-level column, with the coordinator's message. The input of
  a NOT NULL column is nullable whenever it comes from a query or an omitted column,
  and the parquet writer stored the NULL as 0.
- **Bindable predicate** (`src/read/file_scan_task_provider/lazy.rs`,
  `FileScanTaskProviderBuilder::with_filters`): pushes down only the filters that
  bind to the scanned snapshot's schema (`convert_filters_to_bindable_predicate` in
  `src/read/predicate.rs`). iceberg-rust builds no accessor for a list or map field,
  so `tags IS NOT NULL` failed the whole scan with "Accessor for Field tags not
  found". The filters stay `Inexact`, and DataFusion still applies a dropped one
  above the scan. Callers set the snapshot before the filters, as both table
  providers do.

- **test-tools `list`** (`crates/test-tools/src/storage.rs`): `ReadCountingStorage`
  delegates `Storage::list`, which the vendored iceberg-rust's trait has and
  upstream's does not.

## Patches dropped at `73fc3bb`

- **DataFusion 56 / Parquet 60 bump**: upstream is on both.
- **parquet-60** (`TaskWriter`): upstream drops the projected partition column
  before the file writer itself.
- **reader-compat** (`to_arrow_with_metrics`): the old scan went through
  `TableScan`; upstream's `IcebergDataSource` builds its `ArrowReader` from
  `Table::reader_builder` instead. Row-group filtering (on), bloom filters (off) and
  the SQE reader fields (fetch-ahead, string view, bloom probing, static row filter)
  keep the same defaults. Two settings change: page-index row selection now follows
  the session's `parquet.enable_page_index` (was off), and each DataFusion partition
  reads one data file at a time where the old single stream read up to `num_cpus`.

## Test notes

The crate's own tests (`cargo test -p iceberg-datafusion` in a clone of this tree
next to the vendored iceberg-rust) compile and run against the vendored
iceberg-rust; the old lib test target did not, because `iceberg::test_utils` was
crate-private there.

The old vendor carried an SQE patch that pushed hash-join runtime filters into this
crate's scan. It was not carried over, so queries on ATTACHed catalogs and in the
embedded CLI get no runtime-filter row-group pruning. Results are unaffected.
