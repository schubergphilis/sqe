### Changed

- Engine: DataFusion 56, Arrow and Parquet 60, object_store 0.14 and sqlparser 0.63

    The vendored iceberg-rust takes the upstream Arrow 60 bump, and datafusion-iceberg is moved to DataFusion 56 in place. `datafusion-functions-json` has no DataFusion 56 release yet, so a copy of 0.55.6 with the upstream DataFusion 56 change is vendored until it does. The vendored copies of `datafusion-physical-plan` and `object_store` are gone: their fixes ship upstream. A recursive CTE no longer needs SQE's planner workaround for a MIN or MAX in its recursive term.

- Playground: the browser build moves to DataFusion 56 and object_store 0.14

    object_store 0.14's `http` and `aws` features pull in a TLS stack that does not build for WebAssembly, so the browser build takes the `-base` features with `ring` and leaves TLS to the browser. The `getrandom` 0.2 and 0.3 entries a dependency update had moved to 0.4 are restored, so the lockfile resolves again.

- `element_at` on a map follows the client protocol

    Over Flight SQL (ADBC, JDBC, dbt) `element_at(map, key)` returns DataFusion's list of matches: `[]` for an absent key and NULL for a NULL map. Over the Trino HTTP protocol it keeps Trino's semantics and returns the value, or NULL when the key is absent. Array `element_at` is the Trino one on both protocols.

- A naive `TIMESTAMP` compared with a `TIMESTAMP WITH TIME ZONE` is read in the session time zone, as Trino does

    DataFusion 55 read the naive side as UTC.

- Hive: a table whose integer or date partition key has a `__HIVE_DEFAULT_PARTITION__` directory accepts writes

    The default partition reads as NULL on every scan path, and partition columns are nullable in the table schema.

- A cast `->>` column is titled with its cast

    `(j ->> 'a')::int` is titled `CAST(j ->> 'a' AS Int32)` where it was `j ->> 'a'`. Alias the column to keep a fixed name.

### Deprecated

- `query.statistics_registry` is ignored

    DataFusion 56 always consults its statistics registry, and SQE registers no providers there, so every operator reports its own statistics, as with the setting off. Setting it logs one warning; config files that carry it still load.
