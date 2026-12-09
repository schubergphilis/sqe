### Fixed

- Hive external-table statements return a specific error code instead of `EXECUTION_FAILED`

    A missing Hive table now reports `TABLE_NOT_FOUND`. A table the caller may not see at all reports the same code and the same message on `SHOW CREATE TABLE`, `SHOW PARTITIONS`, `SHOW COLUMNS` and `SHOW STATS`, so the code does not reveal that a denied table exists. Other cases get their own codes:
    - a denied DDL statement: `ACCESS_DENIED`;
    - a root that is not attached: `CATALOG_NOT_FOUND`;
    - `PURGE`, and DDL on a metastore SQE does not own: `NOT_SUPPORTED`;
    - a missing catalog qualifier, an unparsable location, an unknown `sqe.secret`, or an `ATTACH` named like the default catalog: `INVALID_ARGUMENTS`;
    - metastore timeouts: `CATALOG_UNAVAILABLE`;
    - expired AWS credentials: `STORAGE_CREDENTIALS_UNAVAILABLE`;
    - object-store failures: `STORAGE_ERROR`.

    Messages are unchanged.
