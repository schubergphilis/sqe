**STATUS 2026-12-09: failure-path tests for the query entry points, tier 3 (`test/query-error-paths`).**

These tests cover the error arms of `query_handler` and `flight_sql` as a client sees them, over the in-process sqlite rig (no Docker):
- time travel;
- SHOW and DESCRIBE;
- DDL and DML on missing objects;
- bad INSERT values;
- policy denial;
- a transaction commit failure;
- the Flight SQL status codes and trailers.

Each statement test also checks that the failed statement left the rows, the snapshot and the schema as they were.

The tests found these defects, all fixed here:
- Time-travel mistakes, missing tables and schemas in DDL, an unknown catalog, bad INSERT shapes and values, an unknown column in ALTER or DELETE, and division by zero came back as `ExecutionFailed` / `CatalogError` (gRPC `Internal`). Each now has a client error code.
- `DESCRIBE` / `SHOW COLUMNS` of a missing table returned an empty result; they now fail with TableNotFound.
- `UPDATE t SET nocol = ...` reported one row and wrote nothing. UPDATE and MERGE now check the SET columns.
- Client messages carried `TableIdent { .. }` debug text and the internal `__pol_pos_<uuid>` column.
- DataFusion errors wrapped in `Context` / `Diagnostic` lost their code.

The sqlite rig now gives each rig its own bearer. The coordinator caches a session context process-wide by user and token, so tests sharing a token were served another test's catalog over a deleted warehouse, which made them depend on test order.

`make test-integration` result: 449 passed, 34 failed. Two failures were these changes: `ctas_write_modes_e2e::show_create_table_round_trips_its_column_types` matched the old "table not found" text, and `trino_metadata_test::describe_with_quote_in_name_is_escaped_not_injected` expected DESCRIBE of a missing table to succeed. Both now assert `TableNotFound` and pass. The drain test failed only because `sqe-server` was not built; it passes after `cargo dev-server`. The other 31 are Spark interop tests: the host Spark container cannot resolve `polaris`.

**NEXT:** rerun the Spark interop tests with a working Spark stack (`scripts/start-spark-interop.sh`).
