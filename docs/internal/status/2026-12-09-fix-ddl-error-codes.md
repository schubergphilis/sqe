**STATUS 2026-12-09: DDL and write user errors carry user-error codes (`fix/ddl-error-codes`).**

The Spark interop run showed DDL and write mistakes coming back as `EXECUTION_FAILED`. This change fixes three areas:

- `write_handler.rs`: INSERT column lists, MERGE cardinality, CREATE TABLE, DEFAULT, format-version, PARTITIONED BY, and the IN-subquery preflight, which now uses `of_planning`.
- `catalog_ops.rs`: ALTER TABLE type changes, nested fields, refs, partition fields, identifier fields and snapshot references.
- The compaction writer maps a `FeatureUnsupported` from iceberg-rust to `NotSupported`.

Tests now assert the code: the plan-refusal table, partition-transform errors, MERGE cardinality, the type-promotion loops, and a new unknown-partition-column test.

**NEXT:** none.
