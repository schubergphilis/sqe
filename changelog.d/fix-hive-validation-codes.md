### Fixed

- Hive external-table mistakes now return user-error codes instead of `EXECUTION_FAILED`

    Several user mistakes used to come back as internal engine failures: an unknown or bad `projection.*` property, a partition that already exists or does not exist, a partition key that is not declared, ADD/DROP PARTITION on a projection table, an unsupported SerDe or partition-key type, and CREATE of a table that already exists. These now return `InvalidArguments`, `NotSupported` or `DuplicateTable`. A corrupt stored manifest still returns `EXECUTION_FAILED`. Message text is unchanged.
