### Changed

- The vendored datafusion-iceberg (ATTACHed catalogs and the embedded CLI) is re-vendored from apache `main` at `73fc3bb`

    Upstream builds against the same iceberg-rust as SQE's vendored copy. ATTACHed catalogs and the embedded CLI now read through upstream's `DataSource` scan with statistics, limit and projection pushdown, and the crate's own test suite runs against the vendored iceberg-rust. SQE's patches are carried over (failed-table skip, bounded table loads, NOT NULL check on insert, partitioned-insert fixes, bindable filter pushdown); three are dropped because upstream now covers them.
