### Fixed

- DDL and write statements that fail because of the user's SQL now return a user-error code instead of `EXECUTION_FAILED`

    Clients (Spark, JDBC, dbt) saw these mistakes as internal engine errors. Examples: a PARTITIONED BY clause on an unknown column, a bad transform argument, an unsupported type change in ALTER, a DEFAULT that does not fit the column, a duplicate or unknown column in an INSERT list, a MERGE that matches one target row twice, and a branch or tag that does not exist. Each now returns `ColumnNotFound`, `DuplicateColumn`, `InvalidArguments`, `TypeMismatch`, `ParseError` or `NotSupported`, depending on the mistake. The same applies to the ALTER TABLE paths in `catalog_ops` and to writes the Iceberg writer refuses as unsupported. The message text is unchanged.
