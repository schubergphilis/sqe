**STATUS 2026-12-09: Hive error codes follow the cause (`fix/hive-validation-codes`).**

`HiveError::Validation` mixed user mistakes with corrupt manifests, so both returned `EXECUTION_FAILED`. Three new variants split it:

- `Invalid` (`InvalidArguments`): properties, partition specs, locations, existing or missing partitions.
- `Unsupported` (`NotSupported`): SerDe, input format, key type, partition DDL on projection tables.
- `TableExists` (`DuplicateTable`).

`Validation` stays for stored-state errors: malformed manifest or index, newer format versions, caps on a stored manifest, listing failures, projection date overflow.

Tests:
- Unit tests assert each variant's code.
- `hive_partition_ddl_test` asserts the codes for duplicate ADD, missing DROP, unknown projection key, and ADD/DROP on projection tables.

**NEXT:** none.
