# Changelog

All notable changes to SQE are documented in this file.

## [Unreleased]

## [0.61.0] — 2026-12-11

### Added

- `engine_write = true` on a catalog with engine credentials: writes use table-scoped write keys that SQE fetches as the engine after the policy engine allows the person to write

    The person still loads and commits the table with their own token, so the catalog authorizes every commit as the person. Before SQE fetches a write key, Ranger must grant the person `update` on the table, and no tag access policy may deny `update` on the table's tags; DELETE, UPDATE and MERGE also need `select`. A refused table loads without keys, is never cached, and is refused again on every commit retry and in the maintenance procedures that touch files. `CREATE TABLE` and CTAS need Ranger `create` on the new name (a schema policy with `table = *`), checked before the table is created. CTAS and registering a table also need `update`, checked before the create too, since the catalog authorizes the first snapshot commit as `update`; a person with `create` alone gets an empty `CREATE TABLE` and nothing left behind by a refused CTAS. Requires `credentials`, `[policy] engine = "ranger"` and `catalog-scoped = true`; the engine principal needs table-data-write in the catalog and the maintenance principal needs Ranger `update`. Off by default. On the discovery template it carries to a discovered warehouse only after the `discovery_engine_read = "template"` proof passes.

- `[auth.catalog_token_exchange]`: exchange a person's token for a catalog-audience token (RFC 8693) before it reaches the catalog

    A token minted for SQE (`aud=sqe`) is not accepted by a catalog that checks its own audience. With the block set, SQE exchanges the token of every identity from `bearer_token`, `bearer_passthrough` and `oidc_password` at the IdP, with the engine's client and the configured `audience`. User, groups and roles come from the validated original token; the IdP keeps the `act` chain in the exchanged one. Any refusal, transport error or exchanged token for another `sub` refuses the login, and the original token never reaches the catalog. Each exchanged token is cached per original token until either expires (minus 30 seconds), and the session ends with the exchanged token. The client secret can come from `client_secret`, `client_secret_file` (read per exchange) or `SQE_AUTH__CATALOG_TOKEN_EXCHANGE__CLIENT_SECRET`.

- `make coverage`: line coverage of `make test` via cargo-llvm-cov, written to `target/coverage/lcov.info`

    Failure-path tests for the Ranger and Polaris grant backends, the Ranger
    policy store, the tag projector, the access control client and the OIDC
    providers (IdP errors, malformed answers, timeouts, refused connections).

- Failure-path tests for the write commit paths: transaction publish (unknown commit state, 409 once and on every attempt, failed load, catalog without multi-table commit, failed branch creation), the commit retry helpers, CTAS rollback, MERGE cardinality refusal, `DROP SCHEMA` without and with `CASCADE`, and partition-transform parse errors. A fault-injecting catalog wrapper drives them under `test-sqlite`.

### Changed

- `rust-toolchain.toml` installs the minimal rustup profile plus clippy and rustfmt

    A toolchain that rustup installs for this repository no longer brings rust-docs (about 45,000 files), which made installs and removals slow and took disk on every developer machine and CI image. clippy and rustfmt are listed as components, so the pre-commit and pre-push hooks still find them. Toolchains already installed are unchanged; the profile applies on the next install.

- `operations/catalogs.md`: a configured warehouse name always reads with the person's token, never the engine identity

- A query that ends in "table not found" now logs the catalog's own answer at info (catalog, warehouse, namespace, table, error), and a `USE`d catalog that discovery does not register logs which configured default the session falls back to

- Size budgets no longer cap lines per source file

    `cargo xtask budgets --check` drops the 3,000-line default and the 21 recorded per-file ceilings from `.config/budgets.json`. The `cargo xtask budgets` report lists the twenty largest source files instead. The exact first-party dependency edges and the `Cargo.lock` ceilings stay enforced in CI, before every push and through `make check-budgets`.

- The file table functions `read_parquet`, `read_csv` and `read_json` move from `sqe-catalog` into a new `sqe-tvf` crate

    A pure move: same SQL surface, path policy and caller checks. `sqe-catalog` keeps the shared planning entry point and the file-function helpers. The catalog crate's own compile time drops by about a third (rustc 55 s to 38 s; the new crate takes 1 s), and an edit to a file reader no longer rebuilds `sqe-write` or `sqe-worker`.

- Trim superseded tests and run the tests no gate ran (openspec `test-suite-minimal-set`)

    About 108 test functions and 4 harness files are removed. Each was a read copy of a surviving test, asserted nothing about SQE code, or was run by no gate. New `make test-sqlite` target and CI job run the `test-sqlite` tests of sqe-coordinator and sqe-write (148 tests that were compiled out everywhere; the run also repeats the crates' ordinary tests). The `catalog-live-tests` job now also runs the sqe-catalog `hms`/`s3tables` mount tests. New `make test-dbt` target and CI job run the dbt-sqe adapter pytest suite.

- Fold same-shape tests into table tests and drop subsumed tests, round 2 (openspec `test-suite-minimal-set`)

    Test functions under `crates/` go from 7,862 to 5,987. 184 tests are dropped because a surviving test asserts the same or more, or because they test only DataFusion, arrow or iceberg-rust; each row with its survivor is in `round2-drops.tsv`. Families that differed only in input are now table tests: every input row survives, labelled with the original test name and keeping its issue number. Docker-backed integration tests are unchanged.

### Fixed

- DDL and write statements that fail because of the user's SQL now return a user-error code instead of `EXECUTION_FAILED`

    Clients (Spark, JDBC, dbt) saw these mistakes as internal engine errors. Examples: a PARTITIONED BY clause on an unknown column, a bad transform argument, an unsupported type change in ALTER, a DEFAULT that does not fit the column, a duplicate or unknown column in an INSERT list, a MERGE that matches one target row twice, and a branch or tag that does not exist. Each now returns `ColumnNotFound`, `DuplicateColumn`, `InvalidArguments`, `TypeMismatch`, `ParseError` or `NotSupported`, depending on the mistake. The same applies to the ALTER TABLE paths in `catalog_ops` and to writes the Iceberg writer refuses as unsupported. The message text is unchanged.

- Tests: the engine-credential catalog tests no longer fail now and then with "error sending request" to their mock catalog (#945)

    Each test dropped its mock server at the end, which freed the port. A later test's server could get the same port, and the process-wide catalog HTTP client then reused a pooled connection to the dead server. The mock servers now stay bound until the test process exits.

- The workspace-hack crate is back in sync after the rust minor/patch update

    The update moved `geo-types` to its `rstar_0_14` feature without regenerating the workspace-hack crate, so `cargo hakari generate --diff` failed on main. Regenerating it also drops the duplicate `rstar 0.12` and `heapless` from the lockfile.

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

- Hive external-table mistakes now return user-error codes instead of `EXECUTION_FAILED`

    Several user mistakes used to come back as internal engine failures: an unknown or bad `projection.*` property, a partition that already exists or does not exist, a partition key that is not declared, ADD/DROP PARTITION on a projection table, an unsupported SerDe or partition-key type, and CREATE of a table that already exists. These now return `InvalidArguments`, `NotSupported` or `DuplicateTable`. A corrupt stored manifest still returns `EXECUTION_FAILED`. Message text is unchanged.

- Lineage: column lineage now traces through UNNEST, and join, GROUP BY and filter keys stay INDIRECT when the column they shaped is summed or computed on

    A column computed from an aggregate (`round(sum(x), 2)`) or from a joined or filtered input used to record every join, GROUP BY and filter key below it as a DIRECT input; those keys now keep their INDIRECT `JOIN` / `GROUP_BY` / `FILTER` edge. UNNEST had no trace rule, so a model that explodes a list (`unnest(...)` in a CTE) emitted no column edges at all; an unnested column is now a DIRECT `TRANSFORMATION` of its list and the columns beside it pass through. A node with no trace rule keeps its width, so a join or union with such a node on one side no longer shifts the other side's columns onto the wrong outputs.

- EXPLAIN and Hive INSERT planning errors carry a client error code

    `EXPLAIN`, `EXPLAIN ANALYZE` and `EXPLAIN FULL` on a missing table or with an unknown function, and a Hive `INSERT` / CTAS that fails to plan, came back as `EXECUTION_FAILED` (an internal error to a BI client). They now get the same code as the statement they wrap: `TABLE_NOT_FOUND`, `FUNCTION_NOT_FOUND`, `TYPE_MISMATCH` and so on. Physical-planning and Hive write failures keep DataFusion's own code, including the memory-limit codes. Messages are unchanged.

- A failed scan statistics lookup no longer ranks as an empty scan (#644)

    When a plan held several Iceberg scans, the one chosen for distribution was the largest by estimated size. A statistics error, or a scan with neither row nor byte counts, was mapped to size 0, so an unknown scan tied with a known-empty one and the error vanished. Unknown sizes are now kept apart: a known size, even 0, beats an unknown one, and the error is logged at debug level. Otherwise the same scan is chosen as before.

- A user's mistake in a query or write is now reported as a client error, not as an engine failure

    Before, these mistakes were reported as `ExecutionFailed`, `CatalogError` or an empty success, which Flight SQL clients see as gRPC `Internal`. Each now returns a specific client error:
    - an unknown snapshot, ref or timestamp in time travel;
    - DROP, ALTER or INSERT on a missing table, and DROP SCHEMA of a missing schema;
    - an unknown catalog in a three-part name;
    - an INSERT with the wrong number of columns or a value that cannot be cast;
    - ALTER DROP COLUMN of a missing column;
    - an unknown column in a DELETE predicate;
    - division by zero.

    `DESCRIBE` and `SHOW COLUMNS` of a missing table now fail with TableNotFound instead of returning an empty result.

    `UPDATE` and `MERGE ... UPDATE SET` of a column that does not exist are refused. Before, an UPDATE reported one row changed and wrote nothing.

    Client messages no longer show:
    - the catalog's debug form of a name (`TableIdent { namespace: ... }`); they show `schema.table`;
    - the engine's internal `__pol_*` / `__sqe_*` columns in the "Valid fields are" list.

    DataFusion errors wrapped in `Context`, `Diagnostic` or `Shared` keep the code of the error they wrap. An error raised while results stream (Flight SQL DoGet) keeps its own code. Before, every streaming error became `ExecutionFailed`, so a division by zero reached the client as gRPC `Internal`.

- A COMMIT sent again after a catalog error whose outcome was unknown no longer reports the transaction as rolled back when the first attempt landed

    When the catalog answered the publish with a 5xx after applying it, the data was on `main` and the transaction branch was gone. The next COMMIT found the branch missing, reported `TransactionConflict` ("rolled back") and tried to drop the branches, so a client could re-run writes that had already been committed. COMMIT now remembers the head each attempt sent; when the branch is gone and `main` descends from that head, it reports the transaction committed.

### Security

- Reviewed the accepted `paste` advisory (RUSTSEC-2024-0436) and set its next review to 2027-03-06

    `paste` is unmaintained and has no known vulnerability. The only dependency path left is `datafusion-functions-json`, whose 0.56.0 release still uses it; the upstream change that removes it is open. The `deny.toml` note now names that path instead of the crates that no longer pull `paste`.

- Identity-provider error bodies no longer reach warn-level logs (#202)

    When an IdP, token-exchange or Polaris token endpoint rejected a request, the response body (which can echo the username, client id or internal hints) was logged at `warn`. The `warn` line now carries the HTTP status only; the body is logged on a separate `debug` line. Clients already received a generic message.

- Spill directory is owner-only, per-process and locked; orphaned spill data is swept (#757)

    The coordinator and the worker now create `spill_dir` with mode 0700 and point DataFusion at a private `sqe-<pid>-<nonce>` subdirectory (also 0700) of it. DataFusion's own `datafusion-*` directory is created with the umask, so other local users could list spill file names and sizes under the shared `/tmp` default. A `spill_dir` owned by another user now fails startup instead of being used. Each subdirectory is guarded by an exclusive lock held for the life of the process; at startup, subdirectories whose lock is free (left by a crashed or killed process) are removed, while those of live sibling processes sharing the `spill_dir` are left alone. Legacy `datafusion-*` directories directly in `spill_dir` (written by older versions) are removed after 24 hours.

- A Ranger policy bundle without a `policies` list is refused instead of read as empty

    A 200 response from Ranger whose JSON lacked the `policies` key (top level
    or under `tagPolicies`) parsed as a bundle with no masks and no row
    filters, so every column read unmasked. The field is now required; such a
    response fails the policy download like any other malformed answer.

- A 5xx from the identity provider stops the auth chain

    With `fallthrough_on_reject`, the OIDC password and client-credentials
    providers treated any non-2xx token response as "not my credentials" and
    let the next provider try. An IdP outage now returns an internal error and
    stops the chain, as connection failures already did. A 4xx still defers.

- Upstream error bodies stay out of client-facing errors

    Ranger policy writes, grant mutations, tag projection and the access
    control client returned the raw upstream response body in the error
    text. The body now goes to the debug log; the client sees the HTTP status
    and, when the body is JSON, its message field (capped at 200 characters,
    control characters dropped).

## [0.60.0] — 2026-11-29

### Added

- Tag writes write a `tag_change` audit record (#958)

    Column, table, schema and catalog tag statements, masking policies and
    `SET TBLPROPERTIES` on the tag properties now write one `tag_change`
    record per changed object, with the actor, the object and the tags
    before and after (OCSF class 3004, `unmapped.tag_change`). The record
    carries no statement text and joins its statement record by `trace_id`
    and `session_id`. Refused and no-op writes record nothing.

- `[auth] refresh_roles`: a role that may call only `POST /api/v1/catalogs/refresh`

    A control-plane service account that tells SQE a catalog changed no longer
    needs an `admin_roles` role. A role listed in `refresh_roles` passes the
    refresh endpoint's guard and nothing else: the dashboard,
    `/api/v1/status/detail` and every admin statement still answer 403 for it.
    An admin role still refreshes. The list is empty by default, so existing
    deployments behave as before. A refused request names the role it needed
    ("catalog refresh role required") in the 403 body and the audit line.

### Changed

- Docs: plan for the DataFusion 56 upgrade

    An OpenSpec change (`datafusion-56-upgrade`) lays out the move to DataFusion 56, arrow 60.1, object_store 0.14 and sqlparser 0.63, the vendor patches it lets us drop, a vendored datafusion-functions-json backport until upstream releases for DataFusion 56, and the semantics held per protocol: after the upgrade, `element_at` on a missing map key returns an empty list over Flight SQL and NULL over the Trino endpoint. No code changes yet.

- Docs: plan to rebase the vendored iceberg-rust on apache main

    An OpenSpec change (`iceberg-upstream-rebase`) moves `vendor/iceberg-rust` from apache main plus a merged RisingWave branch to apache main plus a patch ledger. Capabilities apache lacks are taken from open apache pull requests first, tested against SQE's suites, and from RisingWave only where nothing upstream exists. Function and benchmark parity with main is the merge bar. No code changes yet.

- The security model page describes the write access check that runs before
  the first file of a write, and how the outcome depends on where the write
  credentials come from.

- Iceberg manifests are read and written with apache-avro 0.23 and zstd 0.14

    The vendored iceberg-rust moves from apache-avro 0.22 to 0.23, which builds on zstd 0.14. No zstd 0.13 is left in the dependency graph, so the relabeled `vendor/zstd` copy, its `[patch.crates-io]` entry and its advisory ignores are removed.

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

- Vendored iceberg-rust rebased on apache main `b879b9626`

    `vendor/iceberg-rust` now merges apache main at `b879b9626` (the last commit on Arrow 59) into the previous tree. Two open apache pull requests are applied at a pinned tip: the merging snapshot producer and manifest filter (#3564), and the retry on 401 / 419 (#3769), which replaces SQE's own refresh-after-401 patch. The SQE patch families are re-ported on top. Every earlier apache backport is now part of the base. Iceberg `binary` reads as Arrow `Binary` instead of `LargeBinary` (apache #2710). A geometry column without a CRS (`srid:0`) now reads as SRID 0 instead of 4326, since the Arrow export leaves its CRS out and tags the `OGC:CRS84` default explicitly. SQE turns off the REST client's new table cache (`rest-table-cache.max-entries=0`), because its own per-user metadata cache already revalidates with ETag and is invalidated on every write. The vendor README lists every layer, patch and dropped item.

- Puffin NDV sidecars store the DataSketches compact theta image

    With `datasketches` 0.7 the theta blob body is the compact image (serial version 3, ordered) that the Puffin spec names for `apache-datasketches-theta-v1`, so other DataSketches readers can parse it and read its estimate. The body no longer needs the `sqe.theta` property. Sidecars written earlier (raw retained hashes, with or without `sqe.theta`) are still read; INSERT, compaction and DELETE carry-forward rewrite them as compact images. Value hashing is unchanged, so SQE sketches do not yet union with sketches from other engines. A binary from before this change reads a compact body as raw hashes, so during a rolling upgrade let only upgraded writers emit statistics.

- The vendored datafusion-iceberg (ATTACHed catalogs and the embedded CLI) is re-vendored from apache `main` at `73fc3bb`

    Upstream builds against the same iceberg-rust as SQE's vendored copy. ATTACHed catalogs and the embedded CLI now read through upstream's `DataSource` scan with statistics, limit and projection pushdown, and the crate's own test suite runs against the vendored iceberg-rust. SQE's patches are carried over (failed-table skip, bounded table loads, NOT NULL check on insert, partitioned-insert fixes, bindable filter pushdown); three are dropped because upstream now covers them.

- Tests: the integration stack and the hive-external-s3 quickstart run RustFS 1.0.7, pinned by version

    The test S3 secret key is now `s3adminpw` (9 bytes) instead of `s3admin` (7 bytes), the value the other quickstarts already use, because RustFS 1.0.7 refuses a secret key shorter than 8 bytes. The compose files, bootstrap and benchmark scripts, test configs and integration tests move together. The access key stays `s3admin`. A test stack already running keeps the old image and key until it is recreated: run `docker compose -f docker-compose.test.yml down -v` once.

- Size budgets no longer cap lines per crate

    `cargo xtask budgets --check` drops the per-crate line ceilings from `.config/budgets.json`. Crate line counts still appear in the `cargo xtask budgets` report. The per-file line ceilings, the exact first-party dependency edges and the `Cargo.lock` ceilings stay enforced in CI, before every push and through `make check-budgets`.

- Tests: a dbt-shaped MERGE, an UPDATE and a DELETE on a configured engine-credential catalog run through the write handler end to end (#934)

    Each loads its target with the person's keys, reaches the catalog's write check as the person and fetches no engine keys. The test guards the write-target fix of 0.59.1 against a return of the refusal "the table was loaded with the engine's read keys".

### Deprecated

- `query.statistics_registry` is ignored

    DataFusion 56 always consults its statistics registry, and SQE registers no providers there, so every operator reports its own statistics, as with the setting off. Setting it logs one warning; config files that carry it still load.

### Fixed

- A filter on a column whose type was widened (`int` to `long`, `float` to `double`, a wider decimal) keeps every matching row in files written before the change

    The vendored iceberg-rust is refreshed to apache `main` at `90e454aa5`, which converts the filtered columns to the table's types before evaluating the filter. Before, a literal out of range for the old type became NULL and dropped every row. The refresh also takes upstream's lazy delete-file sizes, per-spec manifest grouping on append, and V2 manifests that leave out V3-only fields. SQE's vendor patches are carried over; OpenDAL stays at 0.58 until the metrics layer is ported to 0.59.

- Tests: the catalog client-secret rotation tests no longer fail at random

    The rotation tracker is process-wide and keyed by token endpoint, client id and scope. wiremock recycles mock servers between tests, so two tests sharing a client id could see each other's secret and report a rotation on a first resolve. Each test now uses its own client id.

- Benchmarks: the Trino value comparison no longer reports differences between two correct answers

    Several ranked queries had more than one correct result, so SQE and Trino could both be right and still differ. TPC-C `customer_balance` and `payment` and TPC-E `trade_result` now order on every projected column the sort key leaves open. The ClickBench generator gives every ranked dimension twelve heavy hitters with distinct sizes, so rank 10 and rank 11 always differ; a unit test checks the cut-off for every ranked query at SF1. ClickBench q17 (LIMIT without ORDER BY) is compared on row count only, through a `-- compare: row-count` header. The Trino client sends `X-Trino-Client-Capabilities: PARAMETRIC_DATETIME`, so Trino returns `timestamp(6)` values with all six digits instead of rounding them to milliseconds. q27 and q28 are recorded as expected-empty at SF1, where no group can pass `HAVING COUNT(*) > 100000`. The ClickBench data changes, so ClickBench timings from before this change are not comparable with timings after it.

- Engine-credential unit tests no longer fail at random

    The `rest_catalog::engine_credentials` tests took their mock catalogs from wiremock's server pool, so a test could get the URL an earlier test had used. The REST client cache and the per-user circuit breakers are process-wide and keyed by that URL, so the test inherited a stale client or an open breaker and failed before its credential fetch. The tests now start unpooled servers. Test-only change.

- Tests: secret-store tests no longer share a directory under parallel runs

    Each test's store directory was named after the clock, which macOS reports in microseconds, so two test processes could start in the same directory and see each other's secrets. The name now carries the process id and a per-process counter. Test-only; no runtime change.

- Tests: the Spark interop stack runs Spark 4.1.3 again

    A container-image update moved `docker-compose.spark.yml` to Spark 4.3.0, which cannot load the Iceberg Spark 4.1 runtime, so every interop statement failed. The image is back on 4.1.3, and Renovate holds it below 4.2 until Iceberg ships a newer Spark runtime.

- Column tags: on a catalog with engine credentials, `ALTER TABLE ... SET/UNSET TAGS` by a person holding the tag privilege but no data grant is no longer refused by the catalog before the tag check runs (#946)

    The tag write loaded the table through the write client, which asks the catalog for vended data credentials. It now loads the table's metadata only, as the person and without read delegation, then commits the tag properties as before.

- Tests: the integration stack and the hive-external-s3 quickstart pin RustFS 1.0.4 instead of `latest`

    RustFS 1.0.7, `latest` since 26 Nov 2026, refuses a secret key shorter than 8 bytes and exits at startup. The suites and the quickstart use the 7-byte `s3admin`, so `make test-integration` timed out waiting for RustFS.

## [0.59.1] — 2026-11-25

### Fixed

- `sqe-geo` builds against `wkt` 0.15

    `wkt` 0.15 changed `Wkt::from_str` to return `wkt::ParseError` instead of
    `&str`, which broke `main` after the Renovate bump. The WKT parser now lets
    the error type be inferred, and the message still reads
    `<function>: invalid WKT: <reason>`.

## [0.59.0] — 2026-11-24

### Added

- `approx_distinct` accepts `double` and `real` columns, as Trino does

    It failed with "Support for 'approx_distinct' for data type Float64 is not implemented". Every NaN counts as one value, and `-0.0` and `0.0` count as one; NULL is not counted.

- Columns can inherit their catalog's tags (#924)

    With `[policy] inherit_catalog_tags = true` (env `SQE_POLICY__INHERIT_CATALOG_TAGS`) a tag mask or tag row filter on a catalog tag covers every column of every table in the catalog, including tables created later. A column's effective tags are its own, then its table's, its schema's and its catalog's; the nearest key wins. The flag is independent of `inherit_schema_tags`. SQE reads `sqe.catalog-tags` from the Polaris catalog with the caller's token on each table load, so a change applies from the next statement. A catalog whose tags cannot be read refuses reads of its tables: with the flag on, every principal that reads tables in the catalog needs `CATALOG_READ_PROPERTIES` on it in Polaris, and without it reads are refused, not unmasked. Off by default. Catalog tags are enforced by SQE only: they are not projected to Ranger, so Spark does not see them, and a catalog attached with `ATTACH` carries none.

- Engine reads for discovered warehouses (`[query] discovery_engine_read`, off by default)

    With `"template"`, a warehouse found by `catalog_discovery = "polaris-auto"`
    reads with the template catalog's engine `credentials` once SQE has proved
    it: the name is on `discovery_engine_warehouses` (exact names and `*`
    patterns), it is not a configured catalog, warehouse alias, Hive root,
    `system` or `datafusion`, and the person's and the engine's
    `GET /v1/config?warehouse=` calls at the template URL both succeed with the
    same `overrides.prefix`. Any refusal keeps the person's delegated keys.
    Each proof writes a `discovery_engine_proof` audit event, and key fetches
    on a proved warehouse are marked `discovered_engine_key_fetch`. Startup
    refuses the setting without polaris-auto, template `client_credentials`
    with `require_vended_credentials`, Ranger with `catalog_scoped`, and a
    non-empty allowlist. Ranger then denies `select` by default on every
    catalog except configured ones without engine credentials, Hive roots from
    the config file, `datafusion`, `information_schema` and the reserved
    `system` schemas. Writes, maintenance and DDL keep the person's delegated
    keys in both modes.

- `sqe-server` logs a startup warning when `[storage]` holds no static S3 key and `allow_all_object_stores` or `object_store_admin_roles` is set: those reads run on the pod role or instance profile, past the prefix allowlist

    The book's Kubernetes page has a recipe for keyless S3 reads on EKS (EKS Pod Identity or IRSA), with the IAM, vended-credential and instance-metadata settings that keep the pod role narrow. The server build now fails to compile if it loses the AWS SDK credential chain.

- OpenLineage event for ALTER TABLE ... RENAME TO

    A rename now emits a run whose output is the new table name, with `lifecycleStateChange` set to `RENAME` and the old name in the facet's `previousIdentifier` (`namespace`, `name`). A bare new name stays in the old table's schema. The event is recorded before the rename runs, so a failed rename's FAIL event names the table too. The facet field is optional and left out for every other change, so existing event shapes are unchanged.

- OpenLineage events for CREATE VIEW and DROP VIEW

    CREATE VIEW now names the view as its output, with `lifecycleStateChange` `CREATE` (or `OVERWRITE` for CREATE OR REPLACE VIEW), the tables the view body reads as inputs, and the body's schema and column lineage. DROP VIEW names the view with `lifecycleStateChange` `DROP` and no inputs. Both carry the standard OpenLineage dataset facet `datasetType: {"datasetType": "VIEW"}`. The audit record of a CREATE VIEW now also lists the tables its body reads.

- Catalog `client_credentials` blocks accept `client_secret_file`, read on every token request, so a rotated engine secret takes effect without a restart (#937)

    The token cache is keyed on a fingerprint of the secret, and the first token on a new engine secret is audited as `engine_secret_rotated`. Startup refuses a block with both sources set or with an unreadable or empty file.

### Changed

- CI: the Trino wire test job also runs on main when `.gitlab-ci.yml` changes

    The main-branch rule only matched Rust changes, so a CI-only merge never ran the job on main.

- Design proposal for CTAS with a staged create, so a failed CTAS leaves no catalog entry (OpenSpec `ctas-staged-create`)

    Design only; no behaviour change.

- Design proposal for engine-keyed reads of discovered catalogs (OpenSpec `discovered-catalog-engine-read`)

    Design only; no behaviour change.

- OpenLineage event for a CTAS IF NOT EXISTS on an existing table

    A `CREATE TABLE IF NOT EXISTS ... AS` that finds the table already there used to send a COMPLETE event with no datasets. It now names the table as the one output, carrying the custom dataset facet `sqe_skipped: {"reason": "table_exists"}`, with no `lifecycleStateChange`, no inputs and no column lineage. Events for every other statement are unchanged.

- A failed CTAS names the table when its rollback cannot remove the catalog entry

    The rollback drops the new entry as the caller. When the drop is refused, the statement's error now says that the entry for that table stays registered with no data. The client and the failed query's audit event (`message`) both carry it; before, only the coordinator log did. The error code is unchanged.

- DDL lineage hint builders live in `sqe-lineage`

    `lineage_scope`, `lineage_table`, `lineage_lifecycle_hint` and `lineage_rename_hint` moved from the coordinator's query handler to `sqe_lineage::ddl`, unchanged apart from their visibility and the rename hint taking the old and new names. Lineage events are unchanged.

- Test-stack checks of engine reads on discovered warehouses

    `catalog_discovery_test.rs` gains five live tests on Polaris. Each test creates its own principals and warehouses. A person with metadata access only reads a discovered warehouse through the engine, and fails with the opt-in off. A warehouse created during the run is readable with no restart. An INSERT stays on the person's delegation even when the engine may write. A signed catalog scope refuses a warehouse outside it before any proof call. The docs now say that the `/v1/config` proof shows both calls reach the same catalog, not that the engine holds a grant. The engine principal needs a catalog role on every allowlisted warehouse. Without one, reads fail with `ENGINE_CREDENTIALS_FAILED` and do not fall back to the person's keys. `bootstrap-test.sh` creates a `warehouse-engine` bucket. Tests and docs only; no engine change.

- Load-level tests for engine reads on discovered warehouses

    `tests/it/discovery_engine_load.rs` loads a table through a discovered warehouse against a mock catalog and checks the requests. A proved warehouse loads with the engine's keys: no `X-Iceberg-Access-Delegation` header, one `/credentials` call with the engine token, and the configured OAuth scope sent unchanged. An engine 403, a different engine prefix or a warehouse outside `discovery_engine_warehouses` loads with the person's delegated keys and makes no `/credentials` call. Two proved warehouses share one engine token, and a warehouse outside the session's catalog scope makes no call. Tests only; no engine change.

- The access-control live suite asserts each `policy.mask_precedence` mode

    `make test-access-control` can now run under `SQE_POLICY__MASK_PRECEDENCE=tag`, `resource` or `refuse`, so the `refuse` mode a deployment ships is tested end to end rather than only the default. `tag_mask_beats_resource_mask_live` checks the outcome of the mode it runs under: the tag mask wins under `tag`, the resource mask under `resource`, and the read is refused under `refuse`. `refuse_at_write_mask_conflict` uses an explicit `tag` handler for its `tag` step, so it no longer depends on the suite's mode. Tests only; no engine change.

- Tests pin the SHOW TAGS columns and the tag and policy refusal texts

    The SHOW TAGS schema (`column`, `tag`, `value`, `applied`, in that order) and the refusal phrases clients match (`mask conflict on ...: more than one distinct column mask`, `row filter conflict on ...: more than one distinct row filter`, `tag change refused: it would create a ... conflict`, `requires apply_tag`, `requires remove_tag`, `tag_removal = "admin"`) are now asserted in full, so changing one fails a test instead of breaking a client. Tests only; no output change.

- The main branch pipeline runs the Trino wire golden tests (`sqe-trino-compat-wire`)

    Main ran no test jobs, so a merge that broke the Trino HTTP protocol goldens (`crates/sqe-trino-compat/tests/wire.rs`) stayed green on main and surfaced only in later, unrelated MRs. The new job runs `cargo test -p sqe-trino-compat --test wire` on every main push that changes Rust sources, manifests, `Cargo.lock` or the toolchain, on the warm deps image. MR pipelines run it when `.gitlab-ci.yml` changes; otherwise the MR Rust test job already covers the test. Scheduled pipelines skip it.

### Removed

- Expired `reputation-unresolved` waiver for `ctutils` dropped from `.asset`

    The waiver covered ctutils 0.4.5 while deps.dev had not yet indexed it. It
    expired on 2026-11-06 and only produced a warning. `Cargo.lock` now pins
    ctutils 0.4.8, which deps.dev resolves, and the dependency reputation check
    reports no unresolved package without the waiver.

### Fixed

- Catalog scope claims are checked as the run gateway checks them (#908)

    A scope's `iss` must be one string equal to `[session.catalog_scope] issuer`; an array that contains the issuer, which the JWT library accepted, is refused. A trailing `/` in the configured `issuer` is ignored, and `token_type = "JWT"` refuses startup, since it names no scope format. Scopes without `iat`, `nbf`, `aud` or a `typ` header are read as before.

- UPDATE, DELETE and MERGE into a named catalog with engine credentials no longer fail as "engine-keyed" (#934)

    A `[catalogs.<name>]` entry with `credentials` reads with engine-fetched keys. The write path built that catalog the same way as SELECT, so UPDATE, DELETE and MERGE (dbt incremental models among them) loaded their target with the engine's read keys, and the write check refused every one of them, also for a person allowed to write. The write path now builds such a catalog on the person's delegated keys, as it already did for the legacy `[catalog]` block. INSERT and CTAS were not affected. Covered by a mock-catalog test.

- Lineage: column lineage through a view names the view body's base columns

    A view's body is optimized before it is inlined, so its scans read a subset of the table's columns. The column tracer named the table's full schema by position and reported the wrong columns, for example `total <- items.id, items.label` instead of `items.amount, orders.qty`.

- A statement over its own memory limit fails as `EXCEEDED_QUERY_MEMORY_LIMIT`, not `RESOURCE_EXHAUSTED` (#933)

    A statement that alone needs more than `query.max_query_memory` now carries its own error name (Trino `errorType` `INSUFFICIENT_RESOURCES`, code 65538) over the Trino HTTP endpoint and Flight SQL. Flight answers `FAILED_PRECONDITION` instead of `RESOURCE_EXHAUSTED`, which clients retry, and the Trino endpoint sends no `Retry-After`. Load refusals keep `RESOURCE_EXHAUSTED`: a shared pool full of other statements, the pressure-admission quota, the queue, S3 throttling and the `SQE_<REASON>` admission refusals. A result buffer over the cap, a sort-on-write gate refusal and a Hive insert over the cap use the new name too. The `max_result_rows` and spill-cap refusals are unchanged.

- Several tag masks on one column now join to the most restrictive one under `mask_precedence = "tag"` and `"resource"`, instead of the first tag in stored order winning (#942)

    A steward holding only `apply_tag` could add a second tag with a weaker mask that sorted first and loosen the column. The masks of all the column's tags are now joined, whatever the tag order: `MASK_NULL` beats every other mask, a redaction beats the rest, and partial masks join to one that shows the fewest characters at each end and hides the character class unless they all agree (Ranger `MASK` plus `MASK_SHOW_LAST_4` shows nothing). Masks that cannot be joined (a hash next to a partial mask, two different CUSTOM masks) are a mask conflict: the column is restricted and reads fail with `mask conflict on <table>.<column>`. Columns that already carry two such tag masks therefore refuse reads after upgrade under `tag` and `resource` precedence until one tag is removed. The tag write that would create the conflict is refused. Resource-versus-tag resolution under `tag` precedence is unchanged: the tags' winning mask replaces the resource mask.

- The write check before the first write into a table with no snapshot asks for the same rights as the write itself

    It used to send a removal of the absent `main` ref, which a catalog authorizes as removing a snapshot ref. A grant that confers appending and setting refs but not removing them was refused on its first CTAS or INSERT. The check now sends what a first append sends (`add-snapshot` and `set-snapshot-ref` of `main`) under the same requirement that can never match, so nothing is committed.

### Security

- A catalog's configured `static` token and `client_credentials` secret are redacted in `Debug` output

    They were plain strings, so formatting a catalog config with `{:?}` printed them in clear; nothing logged it today (#944).

- A tag write under `tag_authority = "ranger-delegate"` needs USE on the schema first (#941)

    Before the tag privilege is checked, a non-admin writing column, table or schema tags (`SET / UNSET TAGS`, `SET / UNSET MASKING POLICY`, a `sqe.column-tags` write through `SET TBLPROPERTIES` or `CREATE ... TBLPROPERTIES`, `ALTER TABLE | SCHEMA ... SET TAGS`) must hold a Ranger `select` (or `all`) allow on some table of that schema, with no `select` deny on the whole schema. `apply_tag`, `remove_tag` or `alter` alone no longer suffice, and a Ranger error refuses. A raw `sqe.column-tags` write asks again under the table's commit lock, so a `select` deny added after the check still refuses. With `[policy.ranger] catalog-scoped = true` the schema key carries the catalog, so the check covers it; otherwise Polaris decides the catalog when the write loads the table. Catalog tags and `admin-role` are unchanged, and admins pass. Upgrade note: a steward granted only `apply_tag` (or `alter`) with no `select` in the schema is now refused with `requires select (USE) on schema <ns>`; grant them `select` on a table there.

## [0.58.0] — 2026-11-23

### Added

- Signed catalog scopes are checked for their format (`typ`) (#908)

    New `[session.catalog_scope] token_type` (default `sqe-catalog-scope+jwt`) names the scope format SQE reads. A scope whose JOSE header `typ` is that value, the generic `JWT`, or absent is read as before. Any other `typ` is refused with a reason and an audit record, so a later version of an orchestrator's scope format is never read as the current one. The scope's `iss` was already required to equal `issuer`; `iat` is accepted. An orchestrator that sends its own `typ` sets `token_type` to it, as it sets `header_name`.

- `[session.catalog_scope] mode`: `binding` (default, narrows the session to the signed scope), `union` (requires and verifies the scope but does not narrow) or `off`. The mode is logged at startup (#295)

- dbt-sqe: extra Flight SQL call headers from the profile (ai-portal-data #772)

    New profile option `call_headers` (header name to value) sends each header on every Flight SQL call, next to the credentials, so an orchestrator can pass a run's signed catalog scope (`[session.catalog_scope] header_name`, #908). Names are lower-cased; `authorization`, `content-type`, `host`, `te`, `user-agent`, `grpc-*` and `*-bin` are refused, so a profile cannot replace the credentials. A value must be printable ASCII, and an empty value sends nothing. Values never appear in `dbt debug`, the credentials' repr or dbt-sqe's errors. dbt-sqe 1.2.0.

- Table tags are projected into Ranger's tag store, so Spark masks and filters with them as SQE does (#935)

    `ALTER TABLE ... SET TAGS`, `CALL system.reproject_column_tags` and the tag load observer put `sqe.table-tags` on two tag service resources: the table with every column (`column: *`, which Kyuubi needs to apply a tag mask) and the bare table (for tag row filters). Additions reach Ranger before the commit, removals after it. A malformed `sqe.table-tags` never removes or shrinks the projection: Spark does not mask a table with nothing projected, so SQE keeps the last projection and logs an error; own column tags still project. Schema tags are not projected yet.

- Schema tags are projected into Ranger for Spark (#935)

    With `[policy] inherit_schema_tags = true`, a schema's tags are written to Ranger's tag store on the schema-wide resources `{database, table: *, column: *}` and `{database, table: *}`, so a Spark tag mask or tag row filter on a schema tag covers every table in the schema, as it does in SQE. `ALTER SCHEMA ... SET|UNSET TAGS` adds before the commit and removes after it, `CALL system.reproject_column_tags` rewrites the schema-wide resource exactly (a row named `<schema>.*`), and loading a table only adds schema keys Ranger does not hold yet. A schema whose tags cannot be read keeps its projection and logs an error. A table-level change that leaves tags is now one replace in Ranger instead of a delete followed by an add, which left Spark unmasked in between. Turning the setting off or dropping a schema leaves the schema-wide projection in Ranger until it is deleted there.

- Black-box Iceberg matrix feature suite (`tests/matrix/`)

    Runs SQE beside a Polaris + RustFS stack (`tests/matrix/docker/start-sqe.sh`, any `SQE_IMAGE`) and measures each cell of the iceberg-matrix rubric over SQE's client protocols (Trino HTTP and Flight SQL), against the rubric's feature description read literally. Write cells are confirmed by an independent reader (PyIceberg plus raw manifest, Parquet and Puffin reads). The report compares measured with claimed levels, states how many of the 54 cells were measured, lists discrepancies as proposed state-file edits (it never changes the state file), and lists features that work on one protocol but not the other as protocol gaps. Covered so far: table creation, row-level operations, schema, partitioning, time travel, branching and tagging, and table maintenance.

### Changed

- A statement refused by the catalog scope is audited with `error_type` `catalog_not_in_workspace` or `catalog_read_only`; the read-only message names `catalog_read_only`. A hidden catalog still answers "Catalog 'x' not found" (#295)

- `information_schema` reads walk only the catalogs, schemas and tables the query names (#939)

    `information_schema.tables`, `columns`, `views` and `schemata` no longer list and load every table in every catalog before filtering. The walk is limited by the reference's catalog qualifier and by the query's `table_catalog` / `catalog_name`, `table_schema` and `table_name` filters: equality, exact `LIKE`, a literal `IN` list, or an `OR` of those on one column. dbt-sqe's `get_columns_in_relation` now loads one table, and `get_catalog` lists only the schemas it asks for.

    **Behaviour change:** a qualified read returns only its own catalog's rows, as in Trino. `"a".information_schema.tables` used to list every registered catalog. A bare `information_schema` read with a session catalog set is limited to that catalog. A qualifier that contradicts a `table_catalog` filter returns no rows.

### Fixed

- A table the user may not read no longer fails an `information_schema` listing (#939)

    While walking, a table whose load the catalog refuses (403, access denied) is left out of `information_schema`, as Trino does. Any other failure still fails the query (#890): an unreachable catalog (5xx) or a schema SQE cannot convert. A `SELECT` on a denied table still reports access denied.

- `CREATE TABLE IF NOT EXISTS ... AS SELECT` on an existing Iceberg table is a no-op (#897)

    It used to fail with "table already exists", so dbt-trino's `on_table_exists = 'skip'` failed on every run after the first. The existing table is now left as it is and the statement reports 0 rows without running the query, as in Trino. Stock dbt-trino 1.12 was run three times against the Trino endpoint with `on_table_exists` = `rename`, `drop`, `replace` and `skip`, and with `views_enabled = false` incrementals (merge and append); every table held the expected rows and no temporary or backup table was left.

- `system.jdbc` and `system.metadata` tables no longer load every table in the lake (#939)

    The schemas, tables, columns, table_properties, schema_properties and table_comments tables now build their rows at scan time and only for the catalog, schema and table named in the query's equality or exact LIKE filters. An `information_schema` query no longer lists or loads any table through them, and a schema-filtered `system.jdbc` listing no longer lists other schemas, so a listing error there no longer fails it. A table in scope that fails to load is logged and skipped as before; listing errors other than access denied still fail the query. `information_schema.columns` over the Iceberg catalogs can still fail on an unloadable table in another schema; that is fixed separately.

- Ranger tag projection reads back what Ranger holds and cleans up after DROP SCHEMA (#935)

    What Ranger holds for a schema is read back from Ranger before `ALTER SCHEMA ... SET|UNSET TAGS` and `CALL system.reproject_column_tags` write, and by a table load once its 120-second memory of the schema expires, so a second coordinator can no longer skip a write because it remembers a key another coordinator has removed; an unreadable Ranger writes nothing and refuses `ALTER SCHEMA`. Table-level memory older than five minutes is resent. `DROP SCHEMA` deletes the schema-wide projection, and the repair deletes it when `inherit_schema_tags` is off or the schema has no tags. A column whose tags change is now one replace in Ranger instead of a delete followed by an add. Failures are counted in `sqe_tag_projection_failures_total{op="write"|"read"|"source"}`.

- Trino HTTP accepts `FOR VERSION AS OF`, `FOR TIMESTAMP AS OF` and `FOR INCREMENTAL BETWEEN`, as Flight SQL does

    These clauses used to fail on the Trino path with "Expected: one of UPDATE or SHARE", because the front door parsed the statement before the clause was stripped. They are now stripped only to classify the statement, and the executor gets the SQL as the client wrote it.

- `SET WRITE_BRANCH` and `RESET WRITE_BRANCH` work over Trino HTTP

    They used to fail with "session not found in manager". The branch now travels as the session property `iceberg.write_branch`: SQE returns it in `X-Trino-Set-Session`, the client sends it back in `X-Trino-Session`, and the next requests write to that branch. `SET SESSION iceberg.write_branch` works too, and `SHOW SESSION` lists the property. A transaction branch name (`sqe-txn-`) is refused however it arrives.

- `USE [catalog.]schema` works over Trino HTTP

    It failed with "USE: session not found in manager" on a server that also serves Flight SQL. A Trino request runs on a session built from its headers, which the session manager never stores. The scope goes back to the client as `X-Trino-Set-Catalog` and `X-Trino-Set-Schema`, so the coordinator now leaves the stored scope alone for such a session instead of failing.

- Time travel on an unqualified table name reads the table in the session schema, on Flight SQL and Trino HTTP

    `SELECT ... FROM t FOR VERSION AS OF ...` looked `t` up in the namespace `default` whatever schema the session had selected with `USE` or `X-Trino-Schema`.

- The Trino wire test expects `iceberg.write_branch` in `SHOW SESSION`

    `use_and_session_statements_echo_headers` still expected `SHOW SESSION` to list one property, and failed on main since `iceberg.write_branch` joined the allow-list. It now asserts both names in order, the replayed `ZSTD` value and an unset write branch; the golden transcript carries the second row. Tests only.

### Security

- Under `[policy.ranger] catalog_scoped`, a tag policy written in SQL now governs one catalog (#919)

    `CREATE POLICY ... ON TAG pii` stores the policy on `<session catalog>.pii` instead of a bare `pii` that applied in every catalog; a dotted tag is kept as written. `SET MASKING POLICY` on such a policy tags the column with the bare `pii`. `CREATE OR REPLACE POLICY` refuses to move a policy to another tag, which would change the catalogs it governs. A bare tag policy created before keeps applying in every catalog: it can only add a mask. With `catalog_scoped` off nothing changes.

- A warehouse found by `catalog_discovery = "polaris-auto"` no longer inherits the template catalog's engine credential identity, and an engine-identity catalog addressed by its `warehouse` name now denies `select` by default like its config name. Both paths could read rows with the engine's keys without a `select` grant (#940).

## [0.57.0] — 2026-11-22

### Added

- `ALTER CATALOG c SET|UNSET TAGS ('k' = 'v', ...)` tags a catalog (#922)

    Catalog tags are stored in the Polaris catalog property
    `sqe.catalog-tags`, in the column-tag JSON format, and written through the
    Polaris management API with the caller's token. Polaris authorizes the
    update (`UPDATE_CATALOG`), so only catalog admins can write, as Unity
    Catalog asks for ownership or `MANAGE`. The write sends back every other
    catalog property and the entity version it read, and retries when another
    writer got there first. Under `tag_authority = "admin-role"` only SQE
    admins pass; `tag_names` applies to the keys a `SET` adds. A catalog that
    is not Polaris REST, and a Hive catalog, are refused. Like table and
    schema tags, catalog tags are metadata only; tags inheriting into policy
    is tracked in #930.

- Column tags keep their value: `SET TAGS ('pii' = 'ssn')` (Databricks) and
  `SET TAG PII = 'true'` (Snowflake) store the value next to the key

    `sqe.column-tags` list entries are now either a key (`"gdpr"`) or a
    one-entry object (`{"pii": "ssn"}`). A table without values is written
    byte for byte as before. Policies, the Ranger tag projection and Spark
    still see keys only. Setting a tag again replaces its value, setting it
    without a value clears the value, and an empty value (`'k' = ''`) stores
    the key alone. A rename carries the values. A change to a value alone
    counts as a tag change for tag authority.

- Databricks column tag syntax: `ALTER TABLE t ALTER COLUMN c SET TAGS ('k' = 'v')`,
  the key-only `SET TAGS ('k')` and `UNSET TAGS ('k')`

    These statements write the same `sqe.column-tags` property as the
    Snowflake and native forms, under the same tag-authority check. Tag
    keys keep their case, dots and quoted commas. The tag value is parsed
    but not stored yet: tags stay key-only until values are kept. `UNSET
    TAGS` with a value, an empty list or an `=` with no value are errors.
    `SET TAGS ('k' = 'v')` on the table itself (no `ALTER COLUMN`) is
    refused with a pointer to the column form, because table-level tags
    have no storage yet.

- Engine credential identity for catalogs (#934)

    A catalog with `credentials` (client_credentials) reads storage with keys
    the engine fetches from the catalog's `/credentials` endpoint after the
    policy engine allowed `select` for the person. Denied tables scan as empty
    with no keys fetched. Every fetch is audited with the person as actor.
    Writes keep the person's delegated credentials. Under Ranger, a catalog
    with the identity denies `select` by default until a policy grants it, so
    add `select` policies before turning it on. Startup requires
    `require_vended_credentials`, `policy.engine = "ranger"` and
    `[policy.ranger] catalog_scoped = true`. Off by default.

- Unity Catalog tag views: `cat.information_schema.column_tags` lists every
  column tag with its value (`catalog_name, schema_name, table_name,
  column_name, tag_name, tag_value`)

    Rows come only from tables the caller can load, and a table the policy
    denies entirely is left out. A key-only tag shows an empty `tag_value`.
    `catalog_tags`, `schema_tags` and `table_tags` answer with their columns
    and no rows until catalogs, schemas and tables can be tagged. Hive tables
    and Iceberg views are not listed. Results are never served from the
    result cache, and MCP tools can read the views.

- `information_schema.table_tags`, `schema_tags` and `catalog_tags` list object tags (#922)

    The three views used to return no rows. `table_tags` reads each table's
    `sqe.table-tags` and shows the same tables as `column_tags`: a table the
    caller cannot load, or that the policy denies entirely, is left out, and
    the policy is asked even when the table has no column tags.
    `schema_tags` reads the namespace property `sqe.schema-tags` of every
    schema Polaris lets the caller load, as `SHOW SCHEMAS` does.
    `catalog_tags` reads the Polaris catalog property `sqe.catalog-tags`
    through the management API on the caller's token; a caller Polaris does
    not let read the catalog entity, and a catalog that is not Polaris REST,
    get no rows. An unreadable property leaves its object out with a
    warning.

- `ALTER TABLE t SET|UNSET TAGS ('k' = 'v', ...)` and
  `ALTER SCHEMA s SET|UNSET TAGS (...)` tag a table or schema itself (#922)

    The Databricks object form. Table tags are stored in the `sqe.table-tags`
    table property, schema tags in the `sqe.schema-tags` namespace property,
    both as a JSON list in the column-tag format. They are metadata only: no
    policy matches them and nothing is projected into Ranger. The write takes
    the `tag_authority` gate (under `ranger-delegate`, the privilege on the
    table, or on the database with table `*` for a schema; a column grant does
    not count) and the `tag_names` check on the keys a `SET` adds. Writing
    `sqe.table-tags` through `SET TBLPROPERTIES` is admin-only in every mode.
    `ALTER CATALOG ... SET TAGS` and tags on Hive tables or roots are refused.

- `policy.mask-precedence = "refuse"`: conflicting masks or row filters fail the statement instead of one winning (#918)

    Under `refuse`, when more than one distinct column mask resolves for a column and user (a resource mask and a tag mask, or two tag masks), the statement fails with `ACCESS_DENIED` "mask conflict on <catalog>.<schema>.<table>.<column>" before any row is read. When a tag row filter and a different row filter resolve for a table and user, it fails with "row filter conflict on <catalog>.<schema>.<table>". The same mask or filter from two sources counts once. This is Unity Catalog's ABAC rule. `tag` (the default) and `resource` are unchanged.

- `policy.mask-precedence = "refuse"` also refuses the tag write that would create a mask or row filter conflict (#918)

    Under `refuse`, `ALTER TABLE ... SET TAGS`, `MODIFY COLUMN ... SET TAG`, `SET MASKING POLICY` and a raw `sqe.column-tags` property write fail with `ACCESS_DENIED` "tag change refused: it would create a mask conflict on <table>.<column>" (or "a row filter conflict on <table>") when, for some user, role or group a matching Ranger mask or row-filter policy names, the new tags resolve a conflict the old tags did not. Nothing is committed. The message does not name the principal. With `[policy.ranger] catalog_scoped`, tags resolve for the table's catalog as reads resolve them (#919). A write that adds no tag (UNSET) is never refused, and an error reading Ranger refuses the write. Limits: a conflict that needs two roles of one user is not caught at write time (that user's read still fails), and CREATE TABLE / CTAS carrying tags are not checked. `tag` and `resource` modes are unchanged.

- Columns can inherit their schema's tags (#924)

    With `[policy] inherit_schema_tags = true` (env `SQE_POLICY__INHERIT_SCHEMA_TAGS`) a tag mask or tag row filter on a schema tag covers every column of every table in the schema, including tables created later. A column's own tag value wins over its table's, and its table's over its schema's. A schema whose tags cannot be read refuses reads of its tables. Off by default; catalog tags are still metadata only.

- Columns inherit their table's tags, and tag policies match the inherited tags (#924)

    A column's effective tags are its own tags plus every `sqe.table-tags` key it does not carry itself; the column's own value wins. Tag masks and tag row filters match effective tags, so tagging a table `pii` under a mask on `pii` masks every column, and an inherited row filter applies to SELECT, UPDATE, DELETE, MERGE and the `SHOW STATS` row count. A malformed `sqe.table-tags` refuses every read of the table. Under `mask_precedence = "refuse"` an inherited mask and a different mask on the column's own tag refuse the read. Tag write authority still reads the tags at each level. Schema and catalog tags stay metadata. Inherited tags are enforced by SQE only; the Ranger tag projection (and so Spark) still sees own tags, so a table tag masks in SQE and not in Spark (#935).

- `[access_control] tag_names = "ranger-tagdefs"` refuses a tag name Ranger has
  no tag definition for (#926)

    A non-admin `SET TAGS` / `SET TAG`, and the tags a `CREATE TABLE` or a
    `sqe.column-tags` property write adds, fail with `tag 'x' is not defined
    in Ranger` when `GET /service/tags/tagdefs` does not list the name. The
    list is cached for `[policy.ranger] cache_ttl_secs` and re-read once
    before a name is refused. If it cannot be read the write is refused
    (fail closed). Under `catalog_scoped`, a definition `<catalog>.<tag>` also
    accepts `<tag>` on a table of that catalog. Admins are exempt, removing a
    tag is never refused, and the default `any` keeps the old behaviour.

### Changed

- Tag policies can be scoped to one catalog under `[policy.ranger] catalog_scoped` (#919)

    With the setting on, a column of catalog `c` tagged `pii` is governed by tag policies on `pii` and on `c.pii`. A policy on `c.pii` applies to catalog `c` only; a policy on bare `pii` keeps applying everywhere, and the catalog's mask wins when both mask a column. Column tags stay bare. The Ranger tag projector writes both names, so Spark applies the same policies. `table_files` and `table_partitions` now key their policy lookup on the catalog they read. Nothing changes with the setting off.

- Upgrade note: an SQE older than this release refuses queries on a table
  whose `sqe.column-tags` holds a tag value, because it reads the property
  as unknown tag state and fails closed. Upgrade every coordinator before
  writing a tag with a value, including Snowflake `SET TAG k = 'v'`, which
  used to drop the value.

- One row filter per table and user: a tag row filter that meets a different row filter is refused under every mask precedence (#931)

    When a tag row filter and a resource row filter, or two different tag row filters, apply to the same table for the same user, the statement now fails with `row filter conflict on <catalog>.<schema>.<table>` instead of ANDing them. This matches Unity Catalog ABAC. It used to happen only under `mask-precedence = "refuse"`. Reads and DELETE / UPDATE / MERGE targets are refused alike, and `SHOW EFFECTIVE POLICY`, `SHOW STATS` and the metadata functions show a contested table as denied. The same filter from two sources counts once. Several resource row filters with no tag filter still AND. Upgrade note: a user covered by both kinds of filter now gets an error where they used to get the intersection. Write the intersection as one filter to keep the old answer.

- A tag write that would create a row filter conflict is refused under every mask precedence (#931)

    `SET TAGS`, `MODIFY COLUMN ... SET TAG` and a raw `sqe.column-tags` property write now fail with `tag change refused: it would create a row filter conflict on <table>` when the new tag gives some user a second row filter on the table. The write guard used to run only under `mask-precedence = "refuse"`, so in the default `tag` mode such a write was accepted and every later read of the table failed. Mask conflicts are still refused at write time only under `refuse`; the other modes resolve them by precedence when the table is read.

- `SHOW TAGS ON <table>` lists each tag's value (#923)

    The result has a third column, `value`, next to `column` and `tag`. A tag
    without a value shows an empty `value`, as `information_schema.column_tags`
    does. Clients that read the first two columns are unaffected.

### Fixed

- Column tags follow the column's field id, not its name (#920)

    A column another engine renamed kept its name in `sqe.column-tags`, so it
    lost its tags and its tag masks; a column dropped and added again under
    the same name inherited the old column's tags. Every SQE tag write (SET /
    UNSET TAGS, RENAME and DROP COLUMN) now also records the tagged columns'
    field ids in `sqe.column-tag-ids`, bound to the exact tag map by a
    SHA-256 digest, and every reader (scans, time travel, SHOW TAGS,
    `information_schema.column_tags`, SHOW STATS, the Ranger tag projection)
    resolves the map against the schema it reads. `SHOW TAGS ON` gains an
    `applied` column: a tag whose column was dropped is listed with `applied`
    false. A map changed without SQE no longer matches its digest and applies
    by name, as a table written before this change does; raw tag writes are
    checked on what applies after the write. Only an admin may write
    `sqe.column-tag-ids` as a raw property. `CREATE OR REPLACE` removes it and
    keeps the tags under the columns' current names.

- Table functions plan on a sqlite (`jdbc:sqlite`) catalog

    The pure-Rust sqlite catalog, used by `sqe-cli` and `jdbc:sqlite`
    catalogs, reported a missing table as an unexpected error,
    not as "table not found". DataFusion looks up a table function's name
    as a table before calling the function, so every table function query
    on that backend (`table_snapshots`, `information_schema.column_tags`)
    failed to plan. Missing and duplicate tables and namespaces now carry
    the same error kinds as the upstream sql catalog.

- The configuration reference spelled `policy.mask_precedence` as `mask-precedence`, a key SQE ignores

- `ALTER TABLE t SET TAGS (col = ('k' = 'v'))` is refused instead of storing
  the tag name `k' = 'v`

    The native list form takes tag names only. A value there was unquoted into
    a junk key and stored without complaint. The error points to
    `ALTER TABLE t ALTER COLUMN col SET TAGS ('k' = 'v')`, which stores the
    value.

- dbt-sqe 1.1.1: dbt finds its own relations when the profile's catalog is not the server's default, so a second `dbt seed` keeps the CSV's rows

    The adapter's metadata reads (`list_relations`, `get_columns_in_relation`,
    `list_schemas`, `check_schema_exists`, `get_catalog`) used a bare
    `information_schema`. SQE qualifies that with the session catalog, which
    dbt-sqe never sets, and loads a namespace's tables before an
    information_schema read only in the catalogs the statement names. With the
    profile on another catalog (a workspace catalog, for example) every lookup
    came back empty: a second `dbt seed` created nothing and appended the rows
    again (3 became 6), and incremental and table models ran as on a first run.
    Every read now names the profile's catalog,
    `"<catalog>".information_schema.<view>`. A seed whose table is not found
    also drops it before creating it, instead of `CREATE TABLE IF NOT EXISTS`,
    so a missed lookup can no longer append.

- `FOR INCREMENTAL BETWEEN SNAPSHOT` no longer counts compacted rows twice

    The incremental planner walked every snapshot in the range, including
    `replace` snapshots from compaction (`rewrite_data_files`), and emitted
    their rewritten files as new inserts. A range covering an append and its
    compaction returned those rows twice. `replace` snapshots are now left
    out of the change set: their added files are not emitted and their
    removed files do not retract rows. The rows still come back once,
    through the files of the snapshot that first added them when that
    snapshot is in range. `snapshots_in_range` still lists the compaction.

- MERGE into a table with a row filter no longer fails, and MERGE accepts an unaliased target or source table

    The row filter was rendered with its table qualifier (`orders.id > 1`) and evaluated over MERGE's scratch relation, where that name does not resolve, so every MERGE into a row-filtered table failed to plan its cardinality check. The filter is now rendered with bare column names, as masks already were. Separately, MERGE without a target alias (`MERGE INTO ns.t ... ON t.id = s.id` or `ON ns.t.id = s.id`) failed even without a policy, because the target was renamed to a default alias; an unaliased target or source is now named by its table, and qualified references to it are shortened.

- A metadata table function that names a catalog is access-checked in that catalog under `[policy.ranger] catalog_scoped`

    `table_files('ns', 't', 'cat')` (and the other metadata functions, and `cat.ns."t$snapshots"`) reads its target from `cat`, but the policy check that refuses a denied target keyed it on the session's catalog. A caller denied `cat.ns.t` could read its file paths, partition values and row counts from a session in another catalog. The check now keys the catalog the call names, and the session's only when it names none.

- A metadata table function's access check keys the catalog under its registered name

    `table_files('ns', 't', 'CAT')` resolves the catalog case-insensitively and reads `cat`; the policy check now keys `cat` too, not the spelling the call used. Ranger already matched both spellings, so this changes no result under Ranger today.

- Cap Polaris at 3 GB of memory in the quickstarts

    The same cap the integration test stack got: the Polaris image sizes its
    heap at 80% of the Docker VM, and the per-request S3 FileIO garbage can
    grow until the VM's OOM killer stops the JVM. Applies to the five
    quickstarts that run Polaris.

- `CALL system.rewrite_data_files(..., distributed => 'require')` below the healthy-worker floor fails with the worker-floor error again, before the catalog is opened

    The write-access check added for #880 loaded the table first, so with the fleet below `min_workers` the caller got a catalog error (or a table-not-found) instead of the `needs >= N healthy workers` message, and two `rewrite_require_mode` tests failed on main. The worker-floor decision does not depend on the table, so it now runs before the catalog round trip; the write-access check still runs before any file is rewritten.
- Size budgets re-baselined so `aikido-rust-extra` passes on main again: sqe-core, sqe-sql, sqe-policy and sqe-coordinator had outgrown their ceilings, and `plan_rewriter.rs` / `ranger_store.rs` their file limits

- `SHOW CREATE TABLE cat.ns.t` finds a table in a catalog the session has not used yet (#921)

    With `catalog_discovery = "polaris-auto"`, a `SHOW CREATE TABLE` (or `SHOW CREATE VIEW`) as the first statement against a sibling warehouse reported "table not found". The parser does not treat the name in `SHOW CREATE` as a table reference, so the pre-flight saw no catalog to discover. The name is now read like any other table reference, for catalog discovery, the namespace refresh and the `system.*` catalog check.

- Table DDL keeps Ranger's tag projection in step with the table (#928)

    With `[policy.ranger] project-tags = true`, `SET TBLPROPERTIES ('sqe.column-tags' = ...)`, `CREATE [OR REPLACE] TABLE`, CTAS, `RENAME` and every table drop (`DROP TABLE`, `PURGE`, `CALL system.drop_table`, `DROP SCHEMA ... CASCADE`) now project their tag change into Ranger's tag store. Before, a renamed table's new name had no tags in Ranger, so Spark returned its tagged columns raw, and a dropped table's tags stayed behind for any table later created under that name. A failure part-way leaves Spark masking more than SQE, never less. Nothing changes with projection off.

- `main` builds again after the information_schema tag views (#925) crossed two policy changes

    The tag-view visibility check now passes the table's catalog to `resolve_effective_policy` (#919), and the tag-view function takes the catalog resolver's registered name (!1891), which the views report as `catalog_name` and policy keys on.

- A tag steward can untag a column again (#936)

    Since the column tags were bound to field ids (#920), removing a column's last tag, and the rollback after a failed Ranger projection, removed the `sqe.column-tag-ids` table property. Polaris checks that as `REMOVE_TABLE_PROPERTIES`, which a steward holding only `table-properties-set` lacks, so the untag failed with a 403. Tag writes now only set properties: emptied ids are written as an empty id set bound to the new tag map, and a rollback writes back the values it read, with an absent property restored as its empty form.

### Security

- `tag_removal` decides who may take a tag off a column, table or schema (#927)

    `access_control.tag_removal = "same"` (the default) keeps the old rule:
    the tag privilege covers adding and removing. `"remove_tag"` also asks
    for the Ranger `remove_tag` access type on each column or object that
    loses a tag key; `"admin"` reserves removal for admins. A removal is an
    `UNSET TAGS`, an `UNSET MASKING POLICY`, an object `UNSET TAGS`, or a raw
    `sqe.column-tags` write that drops a key; the commit re-checks the
    removed columns under the table lock. A catalog untag needs an admin
    under either stricter mode. Ranger's `all` does not grant `remove_tag`.
    Each authorised removal is logged with the user, table and columns. The
    quickstart bootstrap adds `remove_tag` to the `hive` service definition.

- `url` 2.5.9 (and `form_urlencoded` 1.2.3) for RUSTSEC-2026-0592; `cargo deny check advisories` passes again

- `CREATE OR REPLACE TABLE ... AS SELECT`, a new-table CTAS and `CALL system.rewrite_data_files` now check write access before writing any file (#880 follow-up)

    The write check that INSERT, DELETE, UPDATE and MERGE run up front (a commit Polaris cannot apply, plus a storage probe with the vended keys) did not run on these three paths. A reader's replace or compaction wrote data files before the commit refused them; with read-only vended keys it failed on the first `PutObject` with an unclear error. Now each is refused with `ACCESS_DENIED` ("no write access") before planning any write. A principal that may create a table but not write data into it is refused the CTAS, and the table it created is rolled back.

## [0.56.0] — 2026-11-21

### Added

- Column tags by Ranger grant: `[access_control] tag_authority` (#911)

    With `tag_authority = "ranger-delegate"`, a user without an admin role may `SET` / `UNSET TAGS` (and `SET` / `UNSET MASKING POLICY`) on a column when the Ranger `hive` access policies grant them `alter` on that column. Every column in the statement is checked before anything is written; deny items win. The default `admin-role` is unchanged. A broad `alter` grant becomes the right to remove a column's mask, so review the `alter` grants before switching.

- Tagging as a grant of its own: `[access_control] tag_privilege = "alter" | "apply_tag"` (#917)

    With `tag_authority = "ranger-delegate"` and `tag_privilege = "apply_tag"`, a user may change a column's tags when the Ranger `hive` access policies grant them `apply_tag` on that column. `apply_tag` is not implied by `alter`, write or an allow item's `all`; a deny item (including a deny on `all`) still wins. The `hive` service definition must carry an `apply_tag` access type (the quickstart bootstrap adds it). The default `alter` keeps the 0.55 behaviour, and `admin-role` is unchanged.

### Changed

- Polaris 1.9.0 in the integration-test stack and every quickstart, up from 1.7.0. The quickstarts had been held on 1.7.0 for the embedded Ranger authorizer.

- Under `tag_authority = "ranger-delegate"`, every statement that writes `sqe.column-tags` uses the same per-column check (#917)

    `ALTER TABLE ... SET TBLPROPERTIES` is checked against the columns whose tags differ between the live map and the new one (a removed column counts). `CREATE [OR REPLACE] TABLE ... TBLPROPERTIES` is checked on every column it tags (`OR REPLACE`: the columns that differ from the live table). These were admin-only (`SET TBLPROPERTIES`, `CREATE OR REPLACE`) or ungated (plain `CREATE`). A value that is not a JSON tag map, or a key spelled `sqe.column-tags` in another case, stays admin-only. `UNSET TBLPROPERTIES` does not parse, so it has no route to the tags. Refusals are `403 Forbidden` and logged.

### Fixed

- `ALTER TABLE <bare name> SET / UNSET TAGS` and `SHOW EFFECTIVE POLICY` now resolve a bare table name in the session's catalog (`USE CATALOG`, Trino `catalog=`), as DML does, instead of the configured default warehouse (#911)

- RENAME, CREATE/DROP VIEW and ALTER TABLE act on the session catalog for one- and two-part names (#916)

    `catalog_ops` resolves the catalog with `resolve_target_catalog`, as DROP TABLE, INSERT, CTAS, DELETE, UPDATE and MERGE already do. Before, after `USE other_catalog.schema`, these statements went to the default warehouse: they failed with table-not-found, or changed a same-named table there. Covered: RENAME, CREATE VIEW, DROP VIEW, ALTER TABLE (columns, nested columns, properties, branches and tags, partition and identifier fields). Column tags already resolved this way.

- Cap the test stack's Polaris container at 3 GB of memory

    The Polaris image sizes its heap at 80% of the memory it can see. With no
    limit that is 80% of the whole Docker VM, and on Polaris 1.9 the heap grew
    past 6 GB of uncollected garbage during `make test-integration` until the
    VM's OOM killer stopped the JVM mid-suite. Every later test then failed to
    fetch a token. With the cap the JVM collects garbage in time.

- SAST: the catalog-scope test's ES256 key no longer fails `aikido-sast`

    `crates/sqe-coordinator/tests/it/catalog_scope_e2e.rs` embeds a published
    test keypair that signs only test JWTs. It now carries a `nosemgrep` for
    `detected-private-key`, which turned the v0.55.2 tag pipeline red.

### Security

- `sqe.column-tags` written through Trino `extra_properties` is now gated like the plain key (#917)

    The gate matched only the raw property keys, so `ALTER TABLE ... SET PROPERTIES extra_properties = MAP(ARRAY['sqe.column-tags'], ...)` or a `CREATE OR REPLACE TABLE ... WITH (extra_properties = ...)` from a non-admin could rewrite a table's tags and so remove a column's mask. The gate now reads the properties the statement will actually write.

## [0.55.2] — 2026-11-20

### Added

- Audit records carry the session's resolved catalog and namespace (#910)

    The native event has an optional `session` object and the OCSF line has `unmapped.session_catalog` and `unmapped.session_namespace`. Statement records set them; authentication, maintenance and system records do not. Existing records hash unchanged.

- CI: the `ci::multiarch-release` MR label runs the multi-arch image dry run with the release profile, so the tag build can be proven before tagging.

### Fixed

- Crates inherit the workspace `homepage` and `authors` fields

    `[workspace.package]` declared `homepage` and `authors`, but no crate
    inherited them, so every cargo run warned `unused field`. The 26 SQE
    crates now take both, which also puts them in `cargo metadata` and SBOMs.

- `USE CATALOG <name>` now takes effect over Flight SQL (#910)

    The statement did not parse and the Flight handler ignored it, so later statements ran in the old catalog.

- Release pipeline: the amd64 and arm64 `sqe-release-binaries` jobs run one after the other, and each builds `sqe-cli` and `sqe-server` in separate cargo runs. In the v0.55.1 tag pipeline both arches landed on the same runner host twice, and the host died during the thin-LTO link both times. The job now logs its memory use every minute.

- Release pipeline: the `sqe-release-binaries` jobs get 180 minutes instead of 90. The thin-LTO link of `sqe-server` on a busy shared runner outlasted the old limit, so the v0.55.1 tag pipeline timed out before it built any binary.

- End-to-end test for catalog-scoped tag projection (#899)

    Under `[policy.ranger] catalog_scoped = true`, a column tag set through SQE lands on the `<catalog>.<namespace>` Ranger resource, and the unscoped `<namespace>` resource left from before is cleared. Until now this was unit-tested only; it is now asserted against a live Ranger.

- Acceptance tests for the signed catalog scope, the `system` catalog split and the shutdown drain (#908, #901, #902)

    These are tests only; behaviour is unchanged.
    - The signed catalog scope is now tested against a test issuer serving a JWKS over https.
    - A Ranger tag mask on the Polaris table `system.access.audit` is now tested end to end, together with the refusal for a user who has no grant.
    - A process test SIGTERMs a running `sqe-server`. It checks that the running query finishes, that a later statement is refused with `draining`, and that the process exits right after.

## [0.55.1] — 2026-11-20

### Fixed

- Release binaries link again: the zigbuild job raises its open-file limit

    zig's linker keeps every input object open, about 1650 for sqe-server,
    and the release runner's soft limit of 1024 failed the v0.55.0 tag
    pipeline with ProcessFdQuotaExceeded on both architectures.
    `scripts/ci-release-binaries.sh` now raises the soft limit to the hard one
    and stops early when that is still below 4096.

## [0.55.0] — 2026-11-20

### Added

- Benchmark reports from 2026-11-05 and 2026-11-10 committed under `benchmarks/results/`

    Eight run reports that had stayed uncommitted: TPC-DS SF0.1, SF1 and SF10 over Flight SQL (99/99 each) with the Trino comparisons at SF0.1 (90 matched, 9 expected empty) and SF1 (99/99), ClickBench SF100 (43/43), and two early TPC-H SF100 runs that have errors (q18 and q21 hit the 60 s timeout; the second run also lost q07 and q09 to "Too many open files"). The TPC-H SF100 runs from the same day that are already committed passed 22/22. No code change.

- Production guide: a minimal `sqe.toml` that starts with `production_mode = true` and Ranger enforcing row filters, masks and column restrictions (TLS-only Trino listener, rate limiting, group claims, vended credentials, `project-tags`, `catalog-scoped`). A unit test runs the documented block through startup validation, so it fails when a new rule makes it stale

- `sqe_idle_seconds`: how long the coordinator has run nothing (#902)

    0 while a statement runs, otherwise the seconds since the last one
    finished (or since start), for scale-to-zero. `sqe_active_queries` is
    now set every second from the query tracker; it used to change only
    when a streamed statement ended and could read stale.

- Admission queue: statements wait for a slot instead of being refused (#902)

    `[query] queue_max` (default 0, today's behaviour) lets a statement that
    finds all `max_concurrent_queries` slots taken wait up to
    `queue_timeout_secs` (default 30). Waiters are served round robin per
    user, FIFO within a user. A user at `max_concurrent_per_user` is still
    refused at once. New metrics `sqe_admission_queue_length` and
    `sqe_admission_queue_wait_seconds{outcome}`.

- Trino `cosine_similarity(array, array)` (#907)

    Returns `dot(a, b) / (|a| * |b|)` as a `DOUBLE`, taking the same argument types as `cosine_distance`. Like `cosine_distance`, it returns NULL for a NULL array, an array with a NULL element (where Trino raises an error) or an all-zero array, and arrays of different length are an error. Trino's `map(varchar, double)` form is not supported.

- `sqe-cli --embedded` runs six `CALL system.*` maintenance procedures (#875)

    `expire_snapshots`, `rewrite_manifests`, `set_current_snapshot`,
    `rollback_to_snapshot`, `register_table` and `table_health` run against
    an attached Iceberg catalog and return the cluster's result columns. A
    table they change is re-read by the next query. The other procedures say
    they are not available in embedded mode before they touch the catalog.
    Embedded mode has no role tiers: the catalog's commit authorization is
    the gate. The six procedures now share one implementation in `sqe-write`
    with the coordinator, whose behaviour, tiers and audit are unchanged.

- engine-bench: DuckDB, Polars and embedded SQE read the Polaris tables over the Iceberg REST catalog API

    `POLARIS_READERS=1 ./run.sh` adds `sqe-embedded-polaris` (`sqe-cli
    --embedded` with `ATTACH ... (TYPE iceberg_rest)`), `duckdb-polaris`
    (DuckDB's `iceberg` extension) and `polars-polaris` (pyiceberg plus
    `pl.scan_iceberg`, planned by `polars-iceberg`). All three read
    `polaris.bench_<size>`, the snapshot `sqe-polaris` reads, so every engine
    reads one catalog and one store. The new `run_engine_polaris.py` holds the
    DuckDB and Polars runners. `run.sh` also takes `BUDGET_FOR` (per-engine kill
    thresholds) and `OUTPUT`. A Polaris run writes `OUTPUT-polaris.md`, so the
    committed `OUTPUT.md` / `OUTPUT-s3.md` stay as they are. `stderr_tail`
    now masks the Polaris root secret as well.

- The Flight SQL handshake accepts a bearer token

    A client configured with a token, such as the Arrow Flight SQL JDBC
    driver's `token` property, handshakes with `Authorization: Bearer
    <token>`. The handshake used to accept only Basic and refused the
    bearer, so those clients could not connect. It now resolves the bearer
    as every other call does (an SQE session id, or an IdP token through
    the provider chain) and replies with the session id. An unknown token
    fails with `UNAUTHENTICATED`; other schemes stay refused.

- Flight SQL bulk ingest: documented limits and end-to-end proof for snapshot properties and refusals (#904)

    The connecting page now documents the `snapshot-property.<key>` ingest option and its key rules. It also covers the 4 MiB per gRPC message limit (tonic's default; one row larger than that fails the whole ingest with `OutOfRange` and leaves the table unchanged), admission like a write statement, and the write-access refusal. New integration tests check that the option lands in the snapshot summary in every ingest mode, in a transaction and outside one, and applies to one request only. A reserved key is refused before any snapshot. `SET SNAPSHOT_PROPERTIES` reaches the summary of CTAS, INSERT, UPDATE, DELETE, MERGE and INSERT OVERWRITE. A new Ranger access-control test checks that an ingest by a principal without write access is refused with one failure audit record. The ingest reply still carries only the row count; see the merge request for the snapshot-id options.

- Flight SQL bulk ingest returns the committed snapshot id as the `x-sqe-snapshot-id` gRPC trailer (#904)

    `CommandStatementIngest` over `DoPut` can only answer with a row count, so the id of the snapshot a create or append committed now travels in the trailing metadata, next to `grpc-status`. No trailer is sent inside a transaction, for a replace, or when the ingest fails. ADBC drivers do not expose trailers; those clients still read `table_snapshots`.

- Lateral column aliases in pipe `SELECT` and `EXTEND` steps (#878)

    A pipe step can now refer to an alias defined earlier in the same step, the same way a plain `SELECT` list can: `FROM t |> SELECT a + 1 AS b, b * 2 AS c` and `FROM t |> EXTEND a + 1 AS b, b * 2 AS c` both plan. A real column with the same name still wins over the alias.

- `make latest`: a multi-arch (linux/amd64 + linux/arm64) `:latest` image

    `scripts/push-latest.sh` cross-compiles `sqe-server` and `sqe-cli` for both architectures with cargo-zigbuild (glibc 2.28 floor, no QEMU), packages each with `Dockerfile.ci`, and pushes one manifest list as `:latest` and `:<short-sha>` to `chameleon/sqlengine/sqe` and `chameleon/sqe`. It builds HEAD of `main` only (`ALLOW_BRANCH=1` overrides), refuses a modified tree, and fails unless every tag lists both platforms. `DRY_RUN=1` builds without pushing. Host paths are remapped out of the binaries, the image is stamped with the commit date and carries no attestations, so the same commit gives the same digest.

- Signed catalog scope for one OAuth client's sessions (#908)

    `[session.catalog_scope]` names one client (matched on the bearer's `azp`) whose sessions must carry an ES256 JWS from a configured issuer, sent as the `x-sqe-catalog-scope` header on the Trino path or as Flight SQL metadata (name configurable). The scope's `sub` and `jti` must equal the bearer's, and `catalogs` maps each catalog to `read_write` or `read_only`. A scoped session sees only those catalogs (others answer "catalog not found"; `SHOW CATALOGS`, `USE`, `SET CATALOG` and `X-Trino-Catalog` are limited to them), may not run `ATTACH` / `DETACH`, secret statements or access-control DDL, and cannot write into a `read_only` catalog, with the catalog layer refusing such commits as a backstop. A missing or invalid scope refuses the session with a reason and an audit record, also on MCP and Quack, which cannot carry the header. The bearer still goes to Polaris and S3, so the user stays the identity and grants still decide access inside the scope. Off unless configured; other clients and unscoped cache keys are unchanged.

- A Polaris catalog named `system` is reachable next to SQE's virtual `system` schemas (#901)

    With `catalog_discovery = "polaris-auto"`, `system.runtime`, `system.metadata`, `system.jdbc` and `system.information_schema` stay SQE's own schemas. Any other `system.<schema>` resolves to a Polaris catalog named `system`. Tables there can be created, written (including Flight SQL ingest), listed, described, read and dropped like tables in any other catalog. `SHOW SCHEMAS FROM system` lists both parts. `CREATE SCHEMA system.<reserved name>` and `ATTACH ... AS system` are refused, and `CALL system.<procedure>` still runs the built-in procedures. In static catalog mode nothing changes.

- A column tag committed by another engine reaches Ranger's tag store (#903)

    With `[policy.ranger] project-tags = true`, every table SQE loads for a
    query is compared with the tags SQE last projected for it. When another
    client changed `sqe.column-tags` (Spark, a raw REST commit), SQE projects
    the difference in the background, so Spark masks what SQE masks. A data
    commit that leaves the tags alone sends nothing to Ranger. The first load
    of a tagged table after a restart projects its tags once; a tag removed
    while the coordinator was down stays in Ranger until
    `CALL system.reproject_column_tags` repairs it. The projection uses the
    coordinator's Ranger credentials on behalf of whoever committed the tag.

- `ALTER TABLE ... SET PROPERTIES` honours the Trino properties `partitioning` (partition evolution), `sorted_by` (replaces the default sort order) and `extra_properties` (#897)

    dbt-trino changes a table's layout with `SET PROPERTIES`, and SQE stored
    `partitioning` and `sorted_by` as plain table properties. They now evolve the
    partition spec and the sort order in one commit; a partition field the table
    had before keeps its field id, and going back to an earlier layout reuses its
    spec. `location` and `p = DEFAULT` are refused. Other keys are stored as
    Iceberg properties, as before, and `SET TBLPROPERTIES` (quoted keys) is
    unchanged.

- CREATE TABLE, CTAS and CREATE OR REPLACE honour the Trino table properties `partitioning`, `sorted_by`, `location`, `extra_properties`, `format`, `gc_enabled`, `parquet_bloom_filter_columns` and `parquet_writer_row_group_size` (#897)

    dbt-trino sends a model's `properties` as a Trino `WITH (...)` list, and SQE
    stored every item as a plain table property, so `partitioning` and
    `sorted_by` had no effect. An unquoted key in `WITH (...)` is now Trino
    vocabulary: supported keys map to the Iceberg partition spec, sort order,
    location or properties; Trino keys SQE cannot honour (`compression_codec`,
    `max_commit_retry`, `data_location` and others) are refused with the reason,
    and an unknown key is an error. Quoted keys and `TBLPROPERTIES` stay plain
    Iceberg properties. CREATE OR REPLACE keeps the live table: a different
    `location` is refused, and a changed `sorted_by` (an empty one unsorts)
    becomes the default sort order in the same commit as the data.

- dbt-sqe 1.1.0: a `table_properties` model config (alias `tblproperties`) sets Iceberg table properties, and snapshots run (#891)

    `{{ config(table_properties={'write.merge.mode': 'merge-on-read'}) }}` is
    emitted as `TBLPROPERTIES (...)` on the CTAS of `table` and `incremental`
    models (an incremental model takes new values on `--full-refresh`). The
    delete+insert staging table takes none. dbt's snapshot materialization now
    runs on SQE for the `timestamp` and `check` strategies: the adapter names
    each column's SQL type from the Arrow schema, which dbt's snapshot and
    contract macros need, and drops the `__dbt_tmp` staging table afterwards.

- Trino array, map and aggregate functions

    `array_last`, `zip`, `zip_with`, `array_histogram`, `contains_sequence`,
    `ngrams`, `shuffle`, `map_concat`, `map_filter`, `transform_keys`,
    `transform_values`, `split_to_map`, `split_to_multimap`,
    `map_from_entries`, `multimap_from_entries`, the map overload of
    `cosine_similarity`, `max(x, n)` / `min(x, n)` (planned as `max_n` /
    `min_n`), `max_by(x, y, n)` / `min_by(x, y, n)` and
    `approx_most_frequent` (exact counts).

- Trino varbinary hash and encoding functions

    `sha1`, `crc32`, `xxhash64`, `murmur3`, `hmac_md5`, `hmac_sha1`,
    `hmac_sha256`, `hmac_sha512`, `to_base64url` / `from_base64url`,
    `to_base32` / `from_base32`, `to_ieee754_32` / `_64`,
    `from_ieee754_32` / `_64`, `to_big_endian_32` / `_64` and
    `from_big_endian_32` / `_64`. Hashes return `varbinary`, `crc32` returns
    `bigint`. `spooky_hash_v2_32` / `_64` are not implemented yet.

- Trino date and time functions

    `dow`, `doy`, `day_of_month`, `week_of_year`, `yow` / `year_of_week`,
    `to_milliseconds`, `timezone`, `from_unixtime_nanos`,
    `from_iso8601_timestamp_nanos`, `from_iso8601_date`, `parse_duration`,
    interval forms of `day` / `hour` / `minute` / `second` / `millisecond` /
    `year` / `month`, and `sequence(date, date)` with an implicit one-day step.

- Trino math and statistics functions

    `is_nan`, `is_finite`, `is_infinite`, `width_bucket` (bounds and bins
    forms), `great_circle_distance`, `wilson_interval_lower` / `_upper`,
    `euclidean_distance`, `normal_cdf`, `inverse_normal_cdf`, `beta_cdf`,
    `inverse_beta_cdf`, `t_cdf`, `t_pdf`, `bit_count`,
    `bitwise_right_shift_arithmetic`, `random(n)` / `random(m, n)` and the
    `geometric_mean` aggregate.

- Trino string and URL functions

    `luhn_check`, `format_number`, `parse_data_size`, `hamming_distance`,
    `normalize`, `url_extract_fragment`, the 2-argument `replace`, the
    3-argument `strpos`, and `index` as an alias of `strpos`.

- Trino parity harness compares strictly and over Flight SQL, and measures Trino function coverage

    `tests/parity/` compares column types, values and order with Trino 484 over the Trino HTTP protocol and Flight SQL (`--protocol both`). `function_coverage.py` calls every function in Trino's `SHOW FUNCTIONS` whose types Iceberg can carry. `scripts/parity-test.sh --all` runs the query, Iceberg and function suites. Baseline: 137/129 of 153 queries (HTTP/Flight), 20 of 20 Iceberg scenarios, 121/115 of 296 functions. `testing/drivers/` adds the JDBC and ODBC driver probes.

- Vector distance functions documented and covered end to end (#907)

    The array reference has a new "Vector distance" section for `cosine_distance`, `inner_product` and `array_distance` over an Iceberg `list<float>` column. New integration tests check:

    - the three functions rank a real Iceberg table;
    - a query vector bound as a `List<Float64>` parameter over Flight SQL ranks correctly on either side of `cosine_distance`;
    - a row filter limits the ranking to allowed rows;
    - a masked or restricted vector column gives a NULL distance for every row.

    Trino's `cosine_similarity` is not registered; the page gives `1 - cosine_distance(a, b)` instead.

### Changed

- Benchmark pages updated with the 2026-11-04 runs: engine-bench at 150M rows on local disk and on S3, and SF10 against Trino 481

    The 150M post gets an update section (local and S3 tables, the q3 alone-check, Polars 2.1.0) and the "Half the bugs" post gets the SF10 rerun: TPC-H 1.3x, TPC-DS 1.8x (91/99 matched), TPCx-BB 4.3x, SSB 0.42x behind Trino. The performance page, landing table, roadmap counters and the book's benchmark page now show the November SF1 and SF10 numbers; the engine-bench `OUTPUT.md` / `OUTPUT-s3.md` and the SF10 result JSON are committed.

- A `production_mode` startup error now names each rule it breaks, for example `[policy-engine-configured] production_mode: policy.engine is passthrough ...`, so an operator can look the rule up in the production guide

- Docs: Trino compatibility is stated as measured parity, not matrix coverage

    The book's testing page documents the Trino parity harness (queries,
    Iceberg scenarios, Trino functions, both protocols) and the BI driver
    probes. The Trino compatibility pages and the README quote the strict
    2026-11-17 baseline against Trino 484 (HTTP: 137 of 153 queries, 20 of 20
    Iceberg scenarios, 121 of 296 functions) instead of "~96% coverage". New
    blog post "153 of 153 was a rounding error" on what the lenient check hid.

- Shutdown drains running statements instead of sleeping (#902)

    On SIGTERM the coordinator refuses new and queued statements with
    `RESOURCE_EXHAUSTED` reason `draining`, then waits until no statement
    runs or `coordinator.shutdown_drain_secs` passes, and exits as soon as
    the last one ends. It used to sleep the whole period whatever was
    running. A worker refuses new fragments with `Unavailable`, which the
    coordinator retries on another worker, and waits for its running scans
    within the same bound.

- Busy refusals are `RESOURCE_EXHAUSTED` with a reason (#902)

    A statement refused before it ran (concurrency, queue, per-user memory,
    memory pressure, rate limit) now reports `ResourceExhausted` instead of
    `ExecutionFailed`, so clients that retried on `INTERNAL` or matched the
    message must match the code. The reason is `queue_full`,
    `queue_timeout`, `user_limit`, `memory_budget`, `memory_pressure` or
    `rate_limited`: Flight SQL metadata `x-sqe-refusal-reason`, Trino
    `errorName` `SQE_<REASON>` with errorType `INSUFFICIENT_RESOURCES`, MCP
    `structuredContent.error`.

- A schema-changing `CREATE OR REPLACE TABLE ... AS SELECT` is one commit on the existing table (#892)

    A replace whose SELECT changes the columns, the partitioning or the
    format version used to build the new table under a staging name, drop
    the old one and rename the staged one into place. Readers could see no
    table in between, and the table lost its UUID, snapshot history, branches,
    tags and grants. The replace now commits the new schema, partition spec
    and data in one catalog update on the live table, as an Iceberg replace
    transaction does. Columns keep their field id when their name and type
    (or a type promotion) are kept; a column stays NOT NULL only when it keeps
    the id of a NOT NULL column. Time travel and rollback cross the replace.
    A replace that lowers the format version, or changes the shape while
    `WRITE_BRANCH` is set or inside a transaction, is refused before any data
    is written. A concurrent schema change fails the replace with a message
    naming it; a concurrent append is retried.

- Release tags no longer write `:latest`

    `sqe-publish-latest` copied the amd64-only release image over `:latest`, which would replace a multi-arch `:latest` on every release. It now mirrors `:vX.Y.Z` and `:stable` only.

- `make push` no longer tags `:latest`

    It pushed `chameleon/sqe:latest` from any branch and feature set. It now pushes only `:<short-sha>`; `:latest` has one writer, `make latest`.

- Release images are multi-arch: a `vX.Y.Z` tag now publishes one manifest list with linux/amd64 and linux/arm64 under `:vX.Y.Z` and `:stable`, in the GitLab registry and Harbor, so arm64 nodes and Apple silicon run the release image natively. The binaries are cross-compiled on the amd64 runners with cargo-zigbuild (glibc 2.28 floor), both platforms are scanned, and every published tag is read back and refused unless it lists both platforms under the release's index digest. The GitLab Release names that digest. Dev images from `main` (`:<short-sha>`) stay amd64 only

- `ALTER TABLE ... SET PROPERTIES` keeps an identifier key unquoted, so `partitioning`, `sorted_by`, `extra_properties`, `gc_enabled`, the Parquet keys and the refused Trino keys there now mean the Trino property instead of a plain table property; `SET PROPERTIES k = DEFAULT` is refused (#897)

- `WITH (...) TBLPROPERTIES (...)` joins the `TBLPROPERTIES` items into the `WITH` list with quoted keys, so they stay plain Iceberg properties (#897)

- CI: release image signing is off until it signs with a key

    Keyless `cosign sign` against public Sigstore cannot use this GitLab's ID token, so `aikido-sign-image` failed the v0.54.0 tag pipeline after the image and Release were published. No release image was ever signed. `release.md` records why and what turns it back on.

- `array_remove` removes every occurrence, `map_entries` and `zip` return
  anonymous row fields (`row(varchar, bigint)` over the Trino protocol), and
  `checksum` is an order-independent aggregate returning `varbinary` instead
  of a per-row hex string, as in Trino.

- `to_utf8`, `from_utf8`, `from_hex`, `to_base64` and `from_base64` work on
  `varbinary` like Trino

    They used to return hex text in place of bytes. `to_utf8` and `from_hex`
    now return `varbinary`; `from_utf8` takes `varbinary` and the replacement
    overloads. `to_hex` takes `varbinary` as well as integers. `md5`, `lpad`,
    `rpad` and `substr` / `substring` keep `varbinary` in and out; `md5` on
    `varchar` keeps DataFusion's hex text.

- Integer literals are `integer` when they fit, as in Trino

    `SELECT 1`, `abs(-5)`, `CASE WHEN .. THEN 1 ..`, `VALUES (1), (2)` and
    `SELECT 1 UNION ALL SELECT 2` return `integer`, not `bigint`, and
    `CREATE TABLE AS SELECT 1` writes an `int` column. A literal past
    2147483647 stays `bigint`. A literal inside `WITH RECURSIVE` stays
    `bigint`.

- `repeat(x, n)` returns an array, as in Trino

    It used to repeat a string. Use `rpad('', n, s)` or
    `array_join(repeat(s, n), '')` for a repeated string. `concat`, `reverse`
    and `concat_ws` also take arrays.

- Image build: `sqe-bench` links only for the `bench-runtime` target

    The `builder` stage of `Dockerfile` compiled and linked `sqe-bench` for every server image. A `bench-builder` stage now does that, on the same target cache, so `docker build .` and the quickstart Compose builds skip it. `.dockerignore` lists the directories no image build reads (`benchmarks/`, `quickstart/`, `deploy/`, `playground/`, `adapters/`, `dist/`, `sbom/`, `testing/`, `changelog.d/`).

- Image build: no sccache, no cmake

    `Dockerfile` no longer downloads and wraps rustc with sccache. Beside the `target/` cache mount it had nothing to add: a rebuild after a `sqe-core` edit recompiled 15 workspace crates with 0 cache hits, and the build step took 495 s with it and 481 s without. The builder stage no longer installs `cmake`, which no crate needs (a cold build of all 603 crates passes without it), nor `libssl-dev`, `pkg-config` and `curl`, which the Rust base image already ships.

### Removed

- `Dockerfile.bench`

    Nothing built it. The bench image is `docker build --target bench-runtime .`; the separate file had no dependency caching and an unpinned builder base.

### Fixed

- A commit that removes files written under an older partition spec whose source column was dropped no longer fails with "value is not compatible with type" (#892)

    iceberg-rust bound an old spec to the current schema, where an identity
    field on a dropped column types as `unknown`. The old spec now binds to
    the newest schema that still holds its source columns.

- `information_schema` and `system` catalog queries are no longer served from the result cache

    A write evicts the cached results of the table it wrote, but a result
    read from `information_schema.columns` is indexed under `columns`, so a
    query repeated after a CTAS, CREATE OR REPLACE or DROP returned the old
    column or table list until the cache entry expired. Results that read
    catalog metadata are now never cached.

- A Flight SQL ingest whose upload breaks in transport now fails with the transport's own gRPC status (#904)

    A `FlightData` message over the coordinator's 4 MiB decoding limit failed the ingest as `Internal` / `EXECUTION_FAILED` with a nested "Stream error: External error: Tonic error: ..." message. The ingest now keeps the first error the upload stream yields and answers with that status: `OutOfRange` with tonic's "decoded message length too large" message. The audit record carries `INVALID_ARGUMENTS`.

- A column tag committed by another engine masks the next query (#903)

    With a policy engine on, the first read of a table in each statement now
    sends a conditional GET to the catalog (304 when nothing changed) instead
    of trusting a cache entry for up to `metadata_cache_ttl_secs`. Before, a
    tag added by Spark or another SQE replica left the column readable until
    the soft TTL lapsed. Later reads of the table in the same statement still
    serve the cache. The cost is one catalog round trip per table per
    statement; `[catalog] revalidate_each_statement = false` restores the old
    behaviour. Tag lookups that fall back to the shared cache now take the
    most recently validated entry. Projecting the new tag into Ranger on load
    is not part of this change.

- `CREATE TABLE ... WITH (format_version = 3)` and CTAS create the table at that version; `ALTER TABLE ... SET PROPERTIES format_version = 3` upgrades it (#897)

    The Trino `format_version` option was stored as a table property, and
    the table was created at the server default (`catalog.default_table_format_version`).
    So dbt-trino marts with `+properties: {format_version: "3"}` came out V2 on a
    V2-default server. CREATE TABLE and CTAS now take the version from
    `format_version` (a number or a string), `'format-version'` or
    `TBLPROPERTIES ('format-version' = ...)`. A version below what a column
    needs (variant, geometry, nanosecond timestamps, DEFAULT) is an error.
    `ALTER TABLE ... SET TBLPROPERTIES` / `SET PROPERTIES` with a higher version
    upgrades the table in the same commit and refuses a lower one.

- dbt-trino's `create table t comment '...' WITH (...) as (...)` parses (#897)

    sqlparser keeps `COMMENT`, `WITH (...)` and `TBLPROPERTIES` in one options
    slot, so any model with `persist_docs: {relation: true}` and `properties`
    failed with "Expected: end of statement, found: WITH". The comment now joins
    the options as the `comment` property. A plain `CREATE TABLE t COMMENT '...'`
    used to drop its comment; it is now stored as the `comment` property too, where
    `COMMENT ON TABLE` writes it. `WITH (...) TBLPROPERTIES (...)` parsed, but
    sqlparser kept only the second list, so the `WITH` items were dropped without
    an error. They now join the `TBLPROPERTIES` list.

- `sqe-server` recompiled on every build in a git worktree

    `crates/sqe-server/build.rs` asked cargo to watch `<git dir>/<branch ref>`. In a linked worktree, and after `git pack-refs`, that file does not exist, and cargo treats a missing watched path as changed: the crate was rebuilt and relinked on every `cargo build`. The script now resolves paths with `git rev-parse --git-path`, watches only paths that exist, and watches the reflog so a new commit is still picked up.

- `CALL system.expire_snapshots` / `remove_orphan_files` accept
  `older_than => TIMESTAMP '...'` again

    The Trino rewrite turns the literal into `CAST('...' AS TIMESTAMP(0))`
    before the CALL is parsed, and the procedure parser refused the cast
    as `Unsupported SQL statement`. A timestamp cast of a literal is now
    read like the literal.

- `element_at(array, i)` accepts an `integer` index again

    Integer literals became `integer`, and `element_at(arr, 1)` failed with
    `array index must be bigint`. Any integer index is now widened to
    `bigint`, as Trino does.

- The CI dependency image builds again with Rust 1.100

    Cargo 1.100 puts every build unit in `target/debug/build/<pkg>/<hash>/` and no longer
    creates `target/debug/deps`, so the image build failed after a successful compile and
    test jobs fell back to rebuilding every dependency. The shared CI templates now prune
    both layouts; this pins the template commit with that fix.

- MR pipelines pass again: the dependency image pin, the advisory review
  dates and an unused `sqe-cli` dependency

    The pinned `ci-deps` digest no longer existed in the registry, so
    `aikido-test-rust`, `aikido-rust-extra` and `catalog-live-tests` failed
    to pull their image. The pin now names the image built from the current
    `Cargo.lock`, toolchain and `vendor/`. The three chrono, chrono-tz and
    humantime advisory ignores in `deny.toml` carry their review date in the
    form the advisory check reads. `sqe-cli` no longer depends on
    `sqe-policy`, which it stopped using, so `deps-check` passes on main.

- CI test jobs start again after the dependency image was rebuilt

    `aikido-test-rust` and `aikido-rust-extra` failed on every merge request with
    `manifest unknown`: the pinned `ci-deps` digest no longer existed in the registry
    after the dependency refresh rebuilt the image. The pin now points at
    `ci-deps:lock-a73c967e88a4`, built from the current `Cargo.lock`, toolchain and
    `vendor/` tree.

- CI test jobs reuse the dependency image built with Rust 1.100

    The Rust jobs still pinned the `ci-deps` image built with rustc 1.99.1, so after
    the toolchain bump every job rebuilt all dependencies. The pin now points at the
    image built on main from 87a6f695 with rustc 1.100.0.

- CI test jobs reuse the dependency image built for the current `vendor/` tree

    The #897 merge changed the vendored iceberg-rust, so the `ci-deps` image pinned the
    same day no longer matched it and every crate downstream of `vendor/` would rebuild
    in each merge request. The pin now points at the image built from de95a8ed.

- A schema-changing `CREATE OR REPLACE TABLE ... AS SELECT` keeps the table's properties and column tags (#896)

    A replace whose SELECT changes the columns or the partitioning is staged
    under a temporary name and renamed into place. The staged table was
    created with the statement's own options only, so every property of the
    live table was lost, `sqe.column-tags` among them, and tag-based masks
    and row filters stopped applying to the replaced table. The staged table
    now takes every live property the statement does not set, as the
    same-schema replace already did (#894). Column tags are kept for the
    columns the new schema still has; a dropped column's tags go. The
    reserved keys, the old table's storage paths and `sqe.json-columns`
    (recomputed from the SELECT) are not carried.

- `CREATE OR REPLACE TABLE ... TBLPROPERTIES (...) AS SELECT` sets the statement's properties when it replaces the table in place (#894)

    A replace with an unchanged schema swaps the contents of the live table and
    kept its old properties; only a schema-changing replace applied the new
    ones. The statement's properties now land in the same commit as the swap
    (also when an empty table is replaced by an empty SELECT). Properties the
    statement does not name stay, as in an Iceberg replace. A `CREATE OR
    REPLACE` that names `sqe.column-tags` needs an admin role, like `ALTER
    TABLE ... SET TBLPROPERTIES`: the replaced table keeps the snapshots those
    tags mask.

- CTAS and Flight SQL ingest create accept unsigned 64-bit columns (#888)

    `row_number()`, `rank()`, `dense_rank()` and `ntile()` return `UInt64`, which
    Iceberg has no type for, so `CREATE TABLE ... AS SELECT row_number() OVER (...)`
    failed with "UInt64 is not supported". The column is now created as `bigint`.
    The write casts with a checked cast, so a value above `9223372036854775807`
    fails the statement instead of wrapping or turning NULL, and a failed
    `CREATE OR REPLACE` leaves the previous table in place. `UInt8`, `UInt16` and
    `UInt32` were already mapped to `int`/`bigint`. Unsigned fields nested in a
    struct, list or map are not mapped yet.

- dbt-sqe: a second `dbt seed` replaces the rows instead of appending them (#891)

    The seed re-run truncates the table through a statement whose result is
    never read, so the TRUNCATE never ran. It is now read on execute, like the
    other DML. Also fixed: `dbt docs generate` (it selected `table_type` from
    `information_schema.columns`, which has none), `--full-refresh` of an
    incremental model (it appended), and an incremental model replacing a view
    of the same name. The requirements lock matches `setup.cfg` again
    (adbc-driver-flightsql 1.13.0).

- `DROP SCHEMA ... CASCADE` drops the schema's views and tables; `DROP SCHEMA a, b` drops both (#895)

    CASCADE was ignored, so a schema holding tables failed with the catalog's
    409 "Namespace is not empty". It now drops each view, then each table
    (a catalog drop, never a purge), with the caller's own token, so the
    catalog checks the drop privilege per object, then the schema. Everything
    is listed first: a schema with child schemas is refused before anything
    is dropped. The cascade is not atomic; a failure part-way names what was
    dropped and what is still there. Without CASCADE, a non-empty schema now
    says so and points at CASCADE. A multi-name `DROP SCHEMA` used to drop
    only the first name. The query result cache is cleared after a DROP
    SCHEMA.

- `DROP SCHEMA ... CASCADE` works on an Iceberg catalog attached to the embedded CLI

    The embedded CLI refused CASCADE with "not implemented". It now drops
    the schema's views (when the catalog has views) and tables, then the
    schema, as a coordinator does since #895. Everything is listed first,
    so a schema with child schemas is refused before anything is dropped.
    Table drops never purge data files. The cascade is not atomic: a failure
    part-way names what was dropped and what is still there.

- Flight SQL works with the stock Arrow Flight SQL JDBC and ODBC drivers

    The Arrow Java and C++ Flight clients (a `user-agent` containing `grpc-java` or `grpc-c++`) now get uncompressed results, because the JDBC driver and Arrow's ODBC installer have no LZ4/ZSTD codec. The header `x-sqe-flight-compression: none|lz4|zstd` picks the codec for one request; pyarrow, which has the codecs, can send `lz4` to get compression back.

    `GetCatalogs`, `GetDbSchemas` and `GetTables` report the catalog names SQL resolves, not the warehouse name. Views are typed `VIEW`, and `GetTableTypes` lists `TABLE` and `VIEW`.

    The `SetSessionOptions`, `GetSessionOptions` and `CloseSession` actions are answered. This makes the JDBC `catalog=` property and `setCatalog` work.

    SqlInfo values are corrected: the identifier case, the grammar, GROUP BY, UNION, outer joins, subqueries, and an int64 default isolation level.

    Result columns carry `ARROW:FLIGHT:SQL:TYPE_NAME`, `PRECISION` and `SCALE`.

- `information_schema.columns` no longer answers zero rows while other sessions run DDL (#890)

    Every commit deleted the namespace's table-name snapshot, so a reader that
    planned between its pre-plan refresh and a concurrent commit found no names
    and got zero rows for tables nobody touched (dbt then rendered a MERGE with
    an empty column list). A commit now marks the snapshot for a re-list and
    keeps serving its names; a refresh that raced a commit is stored marked.
    A listed name the catalog briefly does not find (a `CREATE OR REPLACE` that
    changes the schema swaps the table) is retried for up to 175 ms before it
    is left out. The table being swapped can still be missed when the swap
    takes longer than that; an atomic replace is tracked in #892. A table whose schema SQE cannot read is now an error with the
    reason instead of "table not found" and a silent gap in `information_schema`.
    dbt-sqe: `get_columns_in_relation` raises when it gets no columns for a
    relation `information_schema.tables` lists, and the merge strategy refuses
    an empty column list.

- `INSERT INTO t (WITH ... SELECT ...)` and other parenthesised source queries parse (#889)

    sqlparser only took `(SELECT` after the table name, so `(WITH`, `(VALUES` and
    `((SELECT` were read as a column list and failed with "Expected: ), found: x".
    A parse-gated rewrite drops the one pair of parentheses; a real column list is
    never touched. dbt-sqe's `append` incremental strategy no longer wraps the model
    in parentheses, so every model that starts with a CTE appends. `INSERT ...
    SELECT 4, 4` no longer fails with "Projections require unique expression
    names": unnamed INSERT source columns get `_colN` names as SELECT columns do.

- A JSON arrow on a bare column (`payload -> 'session' ->> 'type'`) plans again instead of failing with "Unsupported ast node in sqltorel: Lambda" (#913)

    Since lambdas were added, the parser read a bare column followed by `->` as a one-parameter lambda wherever it stood. The planner now parses `->` as an operator and makes it a lambda only in the second and later arguments of a higher-order function (`transform`, `filter`, `reduce`, `any_match`, ...), so both forms work in one statement. A qualified column (`e.payload -> 'k'`) and `->>` were never affected. Text that only parses with lambda syntax (`lambda x: ...`, a typed lambda parameter) is planned as before. Policy expressions (`ROWS WHERE`, masks) are parsed by DataFusion directly and still read `col -> ...` as a lambda.

- `json_extract_scalar`, `json_extract` and `json_size` read array indexes and bracketed members in a JSON path

    `$.items[1].name`, `$[0]` and `$["a.b"]` used to return NULL (#914), because the path was split on dots only. The path now follows Trino's subset: `$`, `.key`, `[n]`, `["key"]` and `['key']`. Paths that worked before, such as `$.items.0.name` or a path without `$`, give the same result. A malformed path is NULL rather than an error.

- `DROP TABLE` with a one- or two-part name drops from the session catalog and schema

    `DROP TABLE t` and `DROP TABLE s.t` went to the default warehouse instead of the catalog set by `USE` or the client. With `IF EXISTS` the table was not found there, so the statement succeeded and dropped nothing (#915). The name now resolves like INSERT and CTAS do. The same applies to `DROP TABLE ... PURGE` and to a Hive root that is the session catalog.

- MERGE: a bare column in a `WHEN NOT MATCHED` clause is a source column (#893)

    `WHEN NOT MATCHED THEN INSERT (id, name) VALUES (id, name)` failed with
    "Ambiguous reference to unqualified field id" when target and source share the
    column name. A NOT MATCHED clause has no target row, so its bare names now
    resolve to the source, in the INSERT VALUES and in the clause's `AND`
    predicate, on the copy-on-write and merge-on-read paths. dbt-core's snapshot
    MERGE uses this form, so every dbt snapshot failed on its second run.

- Every workspace crate now inherits the workspace lint table, so `await_holding_lock = "deny"` applies everywhere

    22 crates (and `xtask`) had no `[lints] workspace = true`, so the deny on holding a lock across an `.await` only reached the crates that opted in, and cargo warned `missing_lints_inheritance` on every build. Workspace clippy stays clean with the lint now active. The size budgets in `.config/budgets.json` are raised to cover the Trino parity functions merged this week (`sqe-trino-functions` 14250 -> 21600 lines), the matching catalog and coordinator growth, and `query_handler.rs` (10300 -> 10350), so the pre-push hooks pass again without `SKIP=budgets`.

- A long query is no longer cut by the result idle timeout while the client waits for it, and a client that stops reading is dropped (#884)

    `query.stream_idle_timeout_secs` aborted a query whose plan produced no batch for 300 s unless its operator metrics moved. A multi-level sort merge reports its intermediate passes to a detached metric set, so a single-row SF100 sort under concurrent load was cut at about 600 s while still executing. With a `query.timeout_secs` deadline (the default) the deadline alone now bounds a running plan; the idle guard on the plan applies only when `timeout_secs = 0`.

    The idle timeout also never saw a client that stopped reading: the check ran only when something polled the result, and an HTTP/2 client with a full window is not polled. A task now pulls each streaming result into a one-slot channel. When a batch is ready and the client has not taken the previous one within the idle timeout, the query fails with "the client did not read the next result batch" and its permits, memory reservation and spill files are released; the client reads that error after the buffered batch. A client that disconnects still cancels the query at once.

- The SAST job no longer flags the release-binaries script's architecture check as DNS exfiltration; the line carries a `nosemgrep` marker with its reason.

- DBeaver and other Trino JDBC clients can browse tables and views

    `system.jdbc` now serves every table the Trino JDBC driver reads:

    - `table_types` (`TABLE`, `VIEW`);
    - empty `procedures`, `procedure_columns`, `udts`, `super_types`, `super_tables`, `attributes` and `pseudo_columns` tables.

    Before, `getTableTypes()`, `getProcedures()` and similar metadata calls failed. `system.jdbc.tables` also lists views, as `VIEW`.

- Bare `current_user` works in SQL

    `SELECT current_user` failed with "No field named current_user", which also broke the Trino JDBC driver's `getUserName()`.

- `PreparedStatement.getMetaData()` works with the Trino JDBC driver before the statement runs

    `DESCRIBE OUTPUT` returns empty strings for Catalog, Schema and Table, as Trino does, instead of NULL. The driver threw a `NullPointerException` on NULL.

- Trino result types for `corr`, `covar_pop`, `covar_samp`, `regr_slope`, `regr_intercept`, and DECIMAL `round`

    `corr`, `covar_pop`, `covar_samp`, `regr_slope` and `regr_intercept` over two `REAL` arguments now return `real`, as in Trino; double and mixed inputs still return `double`. `round(decimal(p,s))` returns `decimal(p-s+min(1,s),0)`, `round(decimal(p,s), d)` returns `decimal(p+1,s)`. Rounding is half away from zero.

- Trino type syntax in CAST

    `CAST` and `TRY_CAST` accept Trino's `array(T)`, `row(name T, ...)`
    (nested, and inside arrays) and `map(K, V)` targets, as DDL already did.
    `time(p)` and `time(p) with time zone` cast to `TIME`; precision and zone
    are dropped, since DataFusion has no zoned time.

- `bigint` arithmetic and unary minus fail on overflow, as in Trino

    `9223372036854775807 + 1` fails with `bigint addition overflow` instead
    of wrapping to the smallest `bigint`; `-` and `*` do the same. `-x` on
    the smallest `integer` or `bigint` fails with `integer negation
    overflow` or `bigint negation overflow`. The literal `-2147483648` is
    `bigint`, as in Trino.

- Date and time functions return Trino's types and values

    `from_unixtime`, `from_iso8601_timestamp` and `parse_datetime` return
    `timestamp(3) with time zone`; `to_iso8601` writes UTC as `Z`;
    `date(varchar)` parses instead of returning NULL; `date_trunc` on a date
    returns a date; `timezone_hour` / `timezone_minute` return the zone's
    offset. `format_datetime` walks the full Joda pattern and `date_parse` /
    `date_format` the full MySQL specifier table; a value `date_parse` cannot
    parse is an error instead of the epoch. `now()` is still `timestamp(6)`
    without a zone.

- Trino function leftovers (trino-sql-parity wave 3)

    `sha256` now returns `varbinary` and accepts `varbinary` or `varchar` (the DataFusion built-in; use `to_hex` for text); HASH column masks are unaffected because they use the internal keyed function. `concat` with an array argument prepends, appends or concatenates like Trino. `json_array_contains` returns NULL for a non-array. `EXTRACT(... FROM ...)` and `POSITION(x IN y)` return `bigint`. `avg(real)` and `sum(real)` return `real`. New: `json_scalar`, `combinations`, `trim_array`, `title_case`, `char2hexint`. Breaking for callers that treated `sha256(x)` as hex text: wrap it in `to_hex`. In embedded mode (`sqe-cli`) `[policy] mask_key` no longer keys `sha256()`; the CLI warns when it is set, and `hmac_sha256(x, key)` gives a keyed hash.

- Main's `deps-check` passes again

    `sqe-trino-functions` still declared the `url` crate after the URL functions
    moved to their own parser, and cargo-machete failed the job on main.

- `integer`, `smallint` and `tinyint` arithmetic fails on overflow, as in Trino

    `2147483647 + 1` fails with `integer addition overflow` instead of
    wrapping to `-2147483648`. The same holds for `-` and `*` and for column
    values. `bigint` arithmetic still wraps.

- Math functions return Trino's types

    `DECIMAL '12.34'` is `decimal(4,2)`, typed from its digits, instead of
    `decimal(38,10)`. `ceil`, `floor`, `sign`, `truncate` and `mod` keep the
    integer or decimal type of their input instead of returning double; integer
    `mod` by zero is an error. The bit shifts return the first argument's
    integer type. `cosine_distance` of identical vectors is exactly 0. The
    real-typed results of `corr`, `covar_*` and `regr_*` are still double.

- Trino result boundary: unsigned integers, non-finite doubles and `CAST(json AS varchar)` now match Trino over HTTP and Flight SQL

    Flight SQL sends an unsigned column as the next wider signed type (`UInt64`/`UInt32` as `Int64`, `UInt16` as `Int32`, `UInt8` as `Int16`), as Trino has no unsigned types; a `UInt64` above `i64::MAX` is an error instead of a silent NULL. The Trino HTTP protocol labels unsigned columns the same way and encodes `NaN`, `Infinity` and `-Infinity` as the strings Trino clients expect, where they were `null` before. `CAST(<json> AS varchar)` returns Trino's text: a JSON string unquoted, a number or boolean as its text, JSON `null` as SQL NULL, and an error for an array or object (`TRY_CAST` gives NULL); it was the JSON text with its quotes. A cast the engine builds itself (named target field, such as a partial column mask) keeps the JSON text.

- String functions return Trino's types and values

    `strpos`, `length`, `levenshtein_distance` return bigint; `split_part`
    past the last field gives NULL; `human_readable_seconds` rounds to whole
    seconds; the `url_extract_*` functions return `''` for an absent component
    and `url_extract_port` returns bigint. SQL `position(x IN y)` still
    returns integer.

- Timestamp precision and zone follow Trino

    `TIMESTAMP '...'` is typed by its fraction digits (0, 3, 6 or 9, rounded up),
    `CAST(x AS TIMESTAMP)` is `timestamp(3)`, and `TIMESTAMP(p)` with p of 1, 2,
    4, 5, 7 or 8 works (it reports the next of 0/3/6/9). Result types report the
    precision of the Arrow unit on HTTP and Flight, with that many fraction
    digits; nanosecond values now say `timestamp(9)` instead of 6. A literal
    with a zone keeps it (`TIMESTAMP '2024-01-01 10:00:00 Europe/Amsterdam'`
    renders in that zone, UTC as ` UTC`). `now()` and `current_timestamp` return
    `timestamp(3) with time zone` in UTC, `localtimestamp` returns
    `timestamp(3)`, and `at_timezone` / `with_timezone` keep the input unit.
    Narrowing casts round half up. Coarse literals in DELETE, UPDATE and MERGE
    predicates are scaled to microseconds for Iceberg pushdown, a zoned to
    zoned cast no longer blocks pushdown, DDL `timestamp(0..3)` columns can be
    created, and CTAS writes any zoned timestamp as UTC `timestamptz`. Known
    differences: `timestamp(2)` reports `timestamp(3)`, and `with_timezone` on
    nanosecond input drops digits below the microsecond.

- `CREATE OR REPLACE VIEW` no longer drops another engine's SQL text without asking (#900)

    A replace writes a new view version with only the `sqe` representation. When
    the current version also holds a text in another dialect (for example
    `spark`, written by a migrator or by Spark itself), that engine could no
    longer read the view, and nobody was told. The replace is now refused with
    an error that names each dialect it would drop. Add
    `WITH (drop_dialects = 'spark')` (a comma-separated list, case-insensitive)
    to replace the view anyway. The option is a statement option and is not
    stored as a view property. Views whose current version has only `sqe` text
    are replaced as before.

    Polaris already refused such a replace, but only as an HTTP 500 that did
    not say how to proceed (`replace.drop-dialect.allowed=false`). With the
    option, SQE sets `replace.drop-dialect.allowed = true` in the replace commit
    and removes it again in a second commit, unless the view already had it.

- `docker build --build-arg CARGO_PROFILE=dev` failed after compiling

    The builder copied the binaries from `target/dev`, but cargo writes the `dev` profile to `target/debug`.

### Security

- File TVFs no longer read Hive external table data; Hive tables get their own location list (#886)

    Hive table locations were gated by the file TVF allow-list
    (`[storage.tvf] allowed_object_store_prefixes`), so every location a Hive
    table could live at was also a path any user could `read_parquet` /
    `read_csv` / `read_json` with the engine's credentials, bypassing the
    table's row filters and masks. Hive locations now use
    `[hive] allowed_data_prefixes` and a per-root `[[hive.roots]] data_prefixes`
    (same grammar, `{user}` and `{catalog}` placeholders). A file TVF read under
    a Hive data prefix, or under the location of any Hive table the coordinator
    has loaded, is refused for every caller, admins and
    `allow_all_object_stores` included; a call with complete inline credentials
    is not. Directories and globs above the data are refused too. Startup logs
    an error for each TVF prefix that overlaps a Hive prefix.

    Migration: with neither key set, Hive locations keep using the TVF list
    for one release and startup logs a deprecation warning; loaded tables are
    still refused to file TVFs. Existing file TVF reads of Hive table data
    stop working: query the Hive table instead. Loaded-table entries are per
    process, so after a restart a table is protected again from its first
    load; the configured prefixes have no such gap.

- Projected Ranger tags carry the catalog under `catalog_scoped` (#899)

    With `policy.ranger.catalog_scoped = true`, `SET TAG` / `UNSET TAG`,
    schema changes and tag reprojection now write the Ranger tag-store
    resource under the same key as the mask (`<catalog>.<namespace>`), so two
    same-named tables in different catalogs no longer share one resource and
    Spark no longer masks the wrong table. The unscoped resource left from
    before the setting is cleared on the next projection. Without
    `catalog_scoped`, a one-level namespace projects as before; a multi-level
    namespace now projects as the dotted path the mask key uses.

- `production_mode` refuses Ranger when tokens carry no groups (#899)

    New rule `ranger-groups-claim`: with `policy.engine = ranger`, every
    `oidc_password` / `bearer_token` provider must set `groups_claim`, and the
    legacy `[auth]` block (no `[[auth.providers]]`, never reads groups) is
    refused. The error names the provider. Opt out with
    `security.allow_tokens_without_groups = true`. The Helm chart renders
    `config.auth.providers` as `[[auth.providers]]`, `values-production.yaml`
    sets an `oidc_password` provider with `groups_claim: groups`, and the
    chart fails at template time on the same condition.

- Flight SQL bulk ingest and early statement refusals now write an audit record (#887, #882)

    A `DoPut` bulk ingest (`CommandStatementIngest`, what ADBC `adbc_ingest` and dbt seeds send) wrote rows to Iceberg with no audit record. It now writes one record per call, success or failure: actor, target table, ingest mode (`if_not_exist` / `if_exists`), rows written, outcome and the snapshot property keys (never their values). The table resource carries the same catalog an `INSERT` into it records. An ingest whose client disconnects before the reply still writes one record, marked cancelled, since its rows may already be committed. A prepared statement refused before it runs (bad or missing parameter binding, a transaction handle that does not resolve) now writes a failure record too. A statement refused by the size limit (`query.max_sql_bytes`) or by admission (per-user concurrency or memory budget) also wrote no record; each now writes one failure record. The oversized one is not parsed: it is recorded as `statement_type` `unknown` with its first KiB of text (never cut inside a string literal) and its full length in `text_len`. The same holds for oversized statements arriving through Flight SQL `GetFlightInfo` and prepared statements. Only the refusal for a closed audit log (`fail_mode = "closed"`) still writes none, since the log is unavailable.

- The advisory gates (`cargo deny`, `cargo audit`) accept the 2026-11-17 unmaintained notices for chrono, chrono-tz and humantime with a review date of 2027-01-17. No version is fixed, no vulnerability is known, and arrow, DataFusion and object_store depend on them.

## [0.54.0] — 2026-11-12

### Added

- `scripts/seed-target.sh` seeds a second checkout's `target/` from a built one

    A new git worktree or clone starts with an empty `target/` and pays the full cold
    build. The script clones `target/<profile>` from an existing checkout copy-on-write
    (APFS clonefile, reflink on Linux), which took 20 s for 45 GB and used no extra
    disk. A first `cargo check-server` in the seeded checkout then rebuilt 75 crates
    (the workspace and what sits downstream of `vendor/`) instead of about 720, in
    2m00. Each checkout keeps its own build lock, so two checkouts can build at once.

- Size and structure budgets, checked on every merge request (`cargo xtask budgets`)

    `.config/budgets.json` records a line ceiling per crate, a 3,000-line default per source
    file with a recorded ceiling for the 22 files already over it, the exact first-party
    dependencies of every crate, and ceilings on the `Cargo.lock` package count and on crate
    names locked at more than one version. `cargo xtask budgets --check` runs in the
    `aikido-rust-extra` job in both CI profiles and as a pre-push hook; it counts lines and
    reads `cargo metadata --no-deps`, so it compiles nothing. `--update` only lowers budgets;
    raising one, adding an edge or adding a crate is a hand edit of the file. Ceilings leave
    one to two steps of room (250 lines per file, 1,000 per crate) and the `Cargo.lock`
    ceilings are upper bounds only. Compile time itself is not budgeted here.

- OpenSpec `tvf-prefix-table-overlap`: guard file TVF prefixes against Iceberg table locations

    Refuses Iceberg tables created inside an allowed prefix, refuses TVF reads under a loaded table that overlaps one, and probes for Iceberg metadata above a TVF path. It documents `s3://<bucket>/{catalog}/{user}/` as the per-catalog staging area. Hive roots are out of scope (#886). Spec only, no code.

- Audit records carry what a query history needs (#812)

    A streaming SELECT's audit record now holds its scan stats (bytes and rows
    scanned, spill, peak memory) and its planning time on success, failure and
    cancel; before, it held only the row count and the total duration. Every
    statement record gains `query.query_fingerprint`, a hash of the text with
    its literals replaced, so one query shape groups across values and stays
    when `omit_query_text` drops the text. The OCSF record adds `duration`,
    `status_code`, and under `unmapped` the query id, trace id, fingerprint,
    phase timings and error type.

- `SET WRITE_BRANCH` in embedded mode (#875)

    `sqe-cli --embedded` now keeps a session write branch, as a cluster session does:
    INSERT, UPDATE, DELETE and MERGE on an Iceberg table read and commit at the branch,
    `main` does not move, a table without the branch is refused, and CTAS is refused while
    a branch is set.

- `RESET WRITE_BRANCH` (#875)

    Same as `SET WRITE_BRANCH = DEFAULT`. The refusals a write branch causes already told
    users to run it, but it did not parse.

- Bounding-box pruning for `ST_*` predicates on GEOMETRY columns (#863)

    `ST_Intersects`, `ST_Contains`, `ST_Within`, `ST_Equals`, `ST_Touches`,
    `ST_Crosses` and `ST_Overlaps` between a geometry column and a constant
    geometry, and `ST_DWithin(column, constant, d)`, skip the data files whose
    manifest bounding box misses the constant's (grown by `d`), and the row
    groups whose Parquet geospatial statistics miss it, on the coordinator and
    on a worker. The predicate still runs on every row read, so a missing or
    unreadable bound only costs reads. `ST_Disjoint`, a negated predicate and
    GEOGRAPHY columns (no planar bounds) are never pruned on. Scan tickets
    carrying the prunes are version 7.

- `ST_Area`, `ST_Length`, `ST_Distance` and `ST_DWithin` measure `GEOGRAPHY` values in meters (#863)

    The column's edge algorithm picks the earth model: `spherical` (the
    default) uses a sphere of the GRS80 mean radius, with haversine distance
    and length and the exact spherical excess for area; `vincenty`,
    `thomas`, `andoyer` and `karney` use Karney's geodesics on WGS84.
    Distance takes two points, as Trino's `SphericalGeography`. A computed
    geometry next to a `GEOGRAPHY` value is read as longitude / latitude; a
    `GEOMETRY` column next to one is refused. The predicates, `ST_Centroid`
    and `ST_Envelope` still refuse `GEOGRAPHY`.

- Lateral column aliases: `SELECT a + 1 AS b, b * 2 AS c FROM t` (#878)

    A select-list item can use an alias defined earlier in the same select list, with
    Databricks' rule that a column of the `FROM` relation wins over an alias of the same name.
    When planning fails on a bare name that an earlier item aliases, the planner inlines that
    item's expression in parentheses and plans again, so `b * 2` becomes `(a + 1) * 2`.
    Qualified names, subqueries and lambda parameters keep their own scope.

- Object-store request metrics on coordinators and workers (#815)

    `sqe_object_store_requests_total`, `sqe_object_store_errors_total`,
    `sqe_object_store_request_duration_seconds` and `sqe_object_store_ttfb_seconds`
    cover the object_store client (worker data-file reads, Hive external tables, file
    functions), labelled by `scheme`, `bucket` and `operation`; errors also carry an
    `error` class. OpenDAL's Prometheus layer now exports the `opendal_operation_*` and
    `opendal_http_*` families for Iceberg metadata and manifest I/O; the gap between
    them is the retry count. Spill to S3 is not counted.

- `system.runtime.query_history` and a web UI History tab: finished queries read back from the audit log, across the tracker TTL and coordinator restarts (#812)

    `system.runtime.query_history` has the same columns as
    `system.runtime.queries`. It adds the finished queries in the native
    audit log (rotated generations included) to the tracker's records,
    deduplicated by query id. A filter on `end` or `created` picks the part
    of the log that is read; without one, the last
    `[query_history] lookback_secs` (new, default 86400) is read. One scan
    returns at most the newest 100000 audited queries. Non-admin users see
    only their own queries. With `metrics.audit.format = "ocsf"` the table
    shows the tracker only and warns once. The dashboard's new History tab
    (`GET /api/v1/queries/history`, admin-gated) pages through the same
    rows, 50 at a time, with a window and state filter. The log is read
    newest first with a binary search to the window end: on a week of log
    (about a million queries) a one-hour window reads in about 25 ms and a
    50-row page in under 3 ms.

- Releases: merging a `release/vX.Y.Z` merge request tags its merge commit `vX.Y.Z`

    `scripts/release.sh X.Y.Z` on a `release/vX.Y.Z` branch prepares the version bump, Helm chart and changelog, and no longer tags locally. When the merge request merges, the `sqe-tag-release` job on `main` checks that the workspace version matches the branch name and creates the tag through the GitLab API; the tag pipeline then builds and publishes the release. Hotfix and pre-release tags are still pushed by hand.

- Writes stamp `SET SNAPSHOT_PROPERTIES` into the snapshot they commit

    INSERT, CTAS, INSERT OVERWRITE, DELETE, UPDATE, MERGE, TRUNCATE and Flight SQL bulk ingest carry the transaction's properties inside a transaction and the session's outside one, in the same commit as their data. A write that changes nothing commits an empty snapshot with the properties, so a loader that copies an empty table still finds its marker. Without properties nothing changes. Maintenance commits never carry them.

- Audit: a data write's record lists the snapshot property keys it carried (OCSF `unmapped.snapshot_property_keys`), never the values

    Records without properties serialize exactly as before, so existing audit hash chains still verify.

- `SnapshotProperties` validation type in `sqe-core` (groundwork for `SET SNAPSHOT_PROPERTIES`)

    It enforces the `write-snapshot-properties` rules: key charset and length, reserved Iceberg and engine keys and prefixes (case-insensitive), value length and control characters, 32 pairs and 8 KiB per set. Nothing calls it yet.

- Flight SQL bulk ingest takes per-request snapshot properties as `snapshot-property.<key>` options

    The prefix is Spark's. They are entries in the request's `CommandStatementIngest.options` and apply to that request's commit only, laid over the transaction's or session's properties, with the request winning for a repeated key. A refused key or value fails the request with `InvalidArgument` before any data file is written.

- `SET SNAPSHOT_PROPERTIES ('k' = 'v', ...)` and `RESET SNAPSHOT_PROPERTIES` (statement and state only)

    Inside a transaction the properties belong to that transaction and end with it. Outside one they stay on the session until reset. A session the server does not keep (Trino HTTP outside a transaction) refuses the statement instead of ignoring it. Writes do not stamp the properties into their commits yet.

- Spark `explode` and `posexplode` in the SELECT list (#877)

    `posexplode(a)` returns `pos` (BIGINT, starting at 0) and `col`; `explode(a)`
    returns `col`. Both are rewritten to DataFusion `unnest`, so an empty or NULL
    array gives no rows, as in Spark. `posexplode(a) AS (p, v)` and `explode(a) AS v`
    keep the user's names. Arrays only: `explode` of a MAP and the `_outer`
    variants are not supported.

- SQL pipe syntax: `FROM t |> WHERE ... |> AGGREGATE ... GROUP BY ... |> ORDER BY ...` (#851)

    The engine parses with `sqe_sql::ExecutionDialect`, DuckDB plus the `|>` operator, at every
    planner entry point and in the front door's tokenization check. DuckDB, the dialect the
    session names, read `|>` as `|` then `>`, so the front door refused every pipe query.
    DataFusion plans `WHERE`, `SELECT`, `EXTEND`, `AGGREGATE`, `ORDER BY`, `LIMIT`, `AS`,
    `JOIN` and `UNION` / `INTERSECT` / `EXCEPT` steps; `SET`, `DROP`, `RENAME`, `TABLESAMPLE`,
    `CALL`, `PIVOT` and `UNPIVOT` fail with "pipe operator is not supported yet".

- Table-health gauges and alert rules for delete-file and manifest build-up (#815)

    The maintenance scheduler now also sets `sqe_table_data_files` and
    `sqe_table_manifests` per opted-in table. `deploy/observability/alerts.yml` gains
    `SqeTableDeleteFileAmplification` (more than one delete file per two data files, at
    least 50 delete files) and `SqeTableManifestCountHigh` (more than 500 manifests), with
    promtool unit tests (`make alerts-test`). The Helm chart installs the same rules as a
    `PrometheusRule` when `prometheusRule.enabled` is true.

- Shredded double fields in a variant get manifest bounds and prune files (#870)

    SQE writes variant manifest bounds for shredded double paths, as Iceberg
    Java does: a path that holds a NaN gets no bound, the lower bound of a
    zero is -0.0 and the upper +0.0. A `variant_get(v, '$.d', 'double')`
    comparison with a number now skips the files whose bounds exclude it,
    for SQE-written and Spark-written tables alike. The
    reader widens a zero bound to cover both zeros, because Iceberg Java
    writes +0.0 over a -0.0 row. Row groups are not pruned on a double
    field: Parquet leaves NaN out of the statistics.

- Reading shredded variant fields skips the other shredded fields (#870)

    A query that reads a shredded variant column only through
    `variant_get` / `try_variant_get` object paths (`$.a`, `$.b.c`,
    `$['d']`) reads `metadata`, the residual `value` and just the
    `typed_value` fields those paths start with, instead of every shredded
    field. This holds on the coordinator's direct read, on the iceberg-rust
    reader and on a worker; the scan ticket goes to version 8 when it names
    fields, so an older worker refuses it rather than reading wrong. Any
    other use of the column (selecting it, `$`, an array path, a `UNION`,
    `DISTINCT` on it) reads it whole. `EXPLAIN` shows the fields as
    `variant_fields={<field id>:[names]}` on the scan.

- `scripts/bench-profile.py` prints the hot operators per benchmark query from coordinator logs

    It reads the `query_profile` records, labels them with bench query ids from the report
    JSON, and lists per query the operators with the most CPU time, scan bytes, pruning and
    spill, plus operator totals and the queries that left no profile.

- End-to-end tests for Flight SQL bulk ingest (`DoPut` with `CommandStatementIngest`)

    `tests/it/flight_ingest_e2e.rs` drives the ingest path (the one ADBC `adbc_ingest`
    uses) through a real gRPC socket against the Polaris + RustFS stack: append into an
    existing table with exact row contents, two appends, a four-batch stream, and an
    ingest inside `BeginTransaction` that stays invisible to another session until
    `EndTransaction(COMMIT)` and disappears on `ROLLBACK`. Two further tests pin what the
    protocol asks for and the server does not do yet: `TableNotExistOption::Create` on a
    missing table and `TableExistsOption::Fail` on an existing one. Both fail today
    because `do_put_statement_ingest` ignores `table_definition_options` (#881) and
    are ignored as `bug:#881` until the fix lands. Test-only change, no server code
    touched.

- Tests pin how many audit records one statement leaves, per outcome

    `statement_audit_records_test` counts the records in the native and the OCSF file for a refusal after classification, a result-cache hit, an execution failure, a timeout and a cancellation (one record each), and for a cancelled CTAS (the record still names the plan's target and source tables). It also pins the statements that write nothing today: the SQL size check, admission refusal and the `fail_mode = closed` refusal. A safety net for the `execute_inner` restructure; no server code changes.

### Changed

- Connecting: Flight SQL clients can send an existing token as `Authorization: Bearer` (ADBC `authorization_header`) without a handshake. The page explains what a `bearer_token` provider and a `bearer_passthrough` provider each do with that token, and that clients sharing a token share one session. The provider table in Configuration gains `bearer_passthrough`.

- OpenSpec change `ingest-by-column-name`: the plan for Flight SQL bulk ingest to match uploaded columns to the table by name, fill omitted columns with their `write-default` or NULL, keep positional mapping for uploads with generic names, and refuse partly matching uploads. No code change yet.

- SQL reference states the default NULL order and the Spark migration path (#876)

    A bare `ORDER BY x DESC` puts NULLs first, as in Trino; Spark and Databricks
    put them last. Migrated SQL keeps Spark's order with an explicit `NULLS LAST`.
    Unit tests pin the default, the explicit clauses and the window `ORDER BY`
    behind `ROW_NUMBER` top-N. The session-control table no longer claims that
    `SET <variable>` changes DataFusion settings; SQE refuses it.

- `write-snapshot-properties` spec: only Flight SQL `BeginTransaction` transactions keep parallel loaders on one bearer token apart

    A SQL `BEGIN` is stored on the session, and clients on one bearer token share that session, so they share its transaction and its snapshot properties. The design, the parallel-loader scenario and the docs task now say so.

- `write-snapshot-properties` spec: Trino HTTP takes snapshot properties inside a transaction only

    A Trino HTTP session is built per request and never held, so `SET SNAPSHOT_PROPERTIES` outside a transaction is refused there. Inside one the properties live on the transaction, which the client replays in `X-Trino-Transaction-Id`.

- OpenSpec change `statement-path-restructure`: the plan to split the coordinator's 2,082-line `execute_inner` into three stages, lift its six inline dispatch arms, ratchet function length, and check SQE's function registry and `vendor/` patches against upstream. No code change yet.
- `CLAUDE.md` gains a "Way of working" section (design in the main session, builds and tests in a lower-tier agent, one build agent per tree, move-only splits, profile before a compile-time claim). New `AGENTS.md` points other agents at it.

- OpenSpec change `write-snapshot-properties`: the plan for user keys in the snapshot summary of every write (`SET` / `RESET SNAPSHOT_PROPERTIES`, scoped to the transaction or the session, plus the `snapshot-property.` Flight SQL ingest option), so a copy job can write its completion marker in the same commit as the data. No code change yet.

- Embedded CTAS runs the cluster's CTAS handler (#875)

    `CREATE TABLE ... AS` into an Iceberg catalog in `sqe-cli --embedded` now runs the same
    streaming CTAS a coordinator runs, instead of an empty DataFusion CREATE followed by a
    separate INSERT. `PARTITIONED BY` and `TBLPROPERTIES` / `WITH (...)` are kept instead of
    refused, and `CREATE OR REPLACE TABLE ... AS` works: in place with one commit when the
    query's schema and partitioning match the table, otherwise a new table replaces it.
    The statement reports the written row count.

- Long strings in shredded variants get truncated manifest bounds (#870)

    A shredded variant path whose strings are longer than 16 characters
    used to get no manifest bound above 64 bytes. SQE now writes the bounds
    the way Iceberg Java does: the lower bound is the 16-character prefix and
    the upper bound is cut and rounded up. A filter such as
    `variant_get(v, '$.s', 'string') = '...'` on long text values now skips
    the files whose range excludes it.

- Playground and OAuth2 sign-in pages follow the web UI design

    The browser playground and the Trino OAuth2 callback pages use the
    dashboard's colours, navy header band, yellow marker, state pills and
    red error banner, light or dark from the system setting. Behaviour is
    unchanged.

- Web UI design refresh: summaries, action banners, sortable tables, dark theme

    Each tab opens with a one-sentence summary and shows a banner with an
    action when the memory pool is above 80 %, query slots are nearly full,
    queries failed in the last hour, or a worker is unhealthy. The six stat
    cards became one metric strip, tabs are grouped (Engine, Workload), table
    headers sort and keep their order across the refresh, elapsed and scanned
    columns carry inline bars, states show as pills, the query detail splits
    queued, planning and execution time, and the page follows the system's
    light or dark setting. Still one self-contained file with no external
    assets.

- CI: the main-branch pipeline no longer re-runs the test suite, clippy matrix, catalog live tests or config checks after a merge

    The merge request pipeline already ran them on the same tree. Main keeps the security and supply-chain scans and the dependency advisory check. The release build and the `:main` image are on demand: press play on `release-binaries`, or run a main pipeline with `SQE_BUILD_IMAGE=1`. Release tags still build their own image.

- `sqe-catalog` trait-proof compile time cut from about 16-27 s to about 7 s

    Four entry points made rustc prove `Send` over DataFusion's `SessionState` /
    `LogicalPlan` / `Expr` type graph in their own parameter environment:
    `HiveSchemaProvider::table`, `HiveTableProvider::scan` and `scan_with_args`,
    and `EngineQueryPlanner::create_physical_plan`, plus the `MemTable` held by
    `ReservedMemTable`. `HiveSchemaProvider::table` is written in `async_trait`'s
    expanded form and its body moved, unchanged, into an inherent `load_table`;
    the Hive scans and the query planner build their scoped `SessionState` before
    the boxed future and hold it as a `SendErased` value, with the planner's
    decision logic lifted into `EngineQueryPlanner::tuned_state`;
    `ReservedMemTable` keeps its inner table as `Arc<dyn TableProvider>`.
    Measured with `scripts/compile-profile.sh sqe-catalog`, before and after
    alternating over three pairs: `evaluate_obligation` self time 16.5-27.3 s to
    6.9-7.7 s, `typeck` control 1.1-2.0 s before and 1.0-1.7 s after (1.07 s and 0.98 s in the
    matched third pair, 16.5 s to 7.2 s). No behaviour change.

- `sqe-coordinator` trait-proof compile time cut from about 20.5 s to about 8.5 s

    Five Flight SQL and table-provider entry points each made rustc prove `Send`
    over DataFusion's `SessionContext` / `LogicalPlan` / `Expr` type graph in their
    own parameter environment. `create_session_context` and `plan_prepared_statement`
    now return a boxed future; the `CreatePreparedStatement` body and the
    `DoPut` ingest call moved, unchanged, into boxed inherent functions;
    `do_get_prepared_statement` goes through the existing boxed
    `run_resolved_into_flight_response`; `QueryHistoryTable::scan` is written in
    `async_trait`'s expanded form. Measured with `scripts/compile-profile.sh
    sqe-coordinator`, before and after alternating: `evaluate_obligation` self time
    20.2-20.8 s to 8.1-8.8 s, `typeck` control flat at 1.4-1.5 s, profiled crate
    compile 47-49 s to 35-38 s. No behaviour change.

- `[worker.spill]` is retired; the unused worker spill segment store is removed
  The worker built a spill segment store at start (local, S3 or tiered,
  configured under `[worker.spill]`), but no query path ever wrote to it:
  workers only scan, and every sort, join and aggregate spills through
  DataFusion's disk manager on the coordinator. About 2,900 lines go, with
  the S3 tier's credentials and bucket checks. Old configs still load: a
  `[worker.spill]` table is accepted, ignored, and logged as a warning at
  worker start. `worker.spill_to_disk` and `worker.spill_dir` are unchanged.

- `CREATE TABLE ... AS SELECT` dispatch moved out of `execute_inner` into `handle_ctas_statement` (no behaviour change)

    A move of the inline arm into its own method, the last of the six inline dispatch
    arms the statement-path restructure lifts. The Hive external and Iceberg paths move
    together; the lineage hint and policy summary are written through `&mut` parameters.
    `execute_inner` goes from 841 to 702 lines, down from 2,100 before the restructure.

- `DROP TABLE` dispatch moved out of `execute_inner` into `handle_drop_statement` (no behaviour change)

    A move of the 77-line inline arm into its own method, the first of the six inline
    dispatch arms the statement-path restructure lifts. It writes the lineage hint through
    `&mut captured_plan`, so a failed or cancelled DROP still names its table.
    `execute_inner` goes from 1,332 to 1,257 lines.

- `INSERT INTO` dispatch moved out of `execute_inner` into `handle_insert_statement` (no behaviour change)

    A move of the inline arm into its own method, the third of the six inline dispatch
    arms the statement-path restructure lifts. The Hive external and Iceberg paths move
    together; the lineage hint and policy summary are written through `&mut` parameters.
    `execute_inner` goes from 1,198 to 1,114 lines.

- `MERGE INTO` dispatch moved out of `execute_inner` into `handle_merge_statement` (no behaviour change)

    A move of the inline arm into its own method, the second of the six inline dispatch
    arms the statement-path restructure lifts. It writes the lineage hint and the policy
    summary through `&mut` parameters, so completion still sees both after a failure or
    cancellation. `execute_inner` goes from 1,257 to 1,198 lines.

- `CALL system.<procedure>` dispatch moved out of `execute_inner` into `handle_procedure_statement` (no behaviour change)

    A move of the inline arm into its own method, the fifth of the six inline dispatch
    arms the statement-path restructure lifts. The maintenance lineage hint is written
    through `&mut captured_plan`. `execute_inner` goes from 979 to 841 lines.

- Utility statement dispatch (EXPLAIN, SHOW COLUMNS, DESCRIBE, SET TIME ZONE, SHOW FUNCTIONS, SHOW ROLES) moved out of `execute_inner` into `handle_utility_statement` (no behaviour change)

    A move of the inline arm into its own method, the fourth of the six inline dispatch
    arms the statement-path restructure lifts. `execute_inner` goes from 1,114 to 979 lines.

- The GRANT, REVOKE, DENY, SHOW GRANTS, policy DDL and masking-policy handlers moved from `query_handler.rs` into `query_handler/access_control.rs` (no behaviour change)

    The last statement family moved into its own child module. `query_handler.rs` goes from
    11,121 to 9,927 lines and its size ceiling drops from 11,500 to 10,250.

- The SHOW STATS, ANALYZE, ATTACH / DETACH and secret handlers moved from `query_handler.rs` into `query_handler/catalog.rs` (no behaviour change)

    The fourth statement family moved into its own child module. `query_handler.rs` goes from
    11,672 to 11,286 lines and its size ceiling drops from 12,000 to 11,750.

- The DROP, CREATE VIEW and COMMENT ON handlers moved from `query_handler.rs` into `query_handler/ddl.rs` (no behaviour change)

    The fifth statement family moved into its own child module. `query_handler.rs` goes from
    11,287 to 11,088 lines and its size ceiling drops from 11,750 to 11,500.

- The SHOW / DESCRIBE statement handlers moved from `query_handler.rs` into `query_handler/show.rs` (no behaviour change)

    The second statement family moved into its own child module: SHOW CREATE TABLE/VIEW/SCHEMA,
    SHOW CATALOGS, SCHEMAS, COLUMNS, TABLES, VIEWS, FUNCTIONS and ROLES, with the hidden-table
    check they share. `query_handler.rs` goes from 13,062 to 12,236 lines and its size ceiling
    drops from 13,500 to 12,500.

- The time-travel and incremental-read handlers moved from `query_handler.rs` into `query_handler/time_travel.rs` (no behaviour change)

    The third statement family moved into its own child module: `FOR SYSTEM_TIME AS OF`,
    `FOR VERSION AS OF` and `FOR INCREMENTAL BETWEEN SNAPSHOT` handling, with the
    `TimeTravelCleanup` guard that deregisters the pinned providers. `query_handler.rs` goes
    from 12,236 to 11,675 lines and its size ceiling drops from 12,500 to 12,000.

- The MERGE, INSERT and CTAS statement handlers moved from `query_handler.rs` into `query_handler/write.rs` (no behaviour change)

    The first statement family moved into its own child module of `query_handler`,
    following `query_handler/admission.rs`. `query_handler.rs` goes from 13,423 to
    13,062 lines.

- `sqe-policy` compiles in about half the time

    Four `#[async_trait]` methods (`PolicyPlanRewriter::evaluate`,
    `PassthroughEnforcer::evaluate`, `RangerStore::resolve`,
    `InMemoryPolicyStore::resolve`) each made rustc prove `Send` over DataFusion's
    `Expr` / `LogicalPlan` type graph in the method's own parameter environment. Their
    bodies now live in non-generic inherent functions that return a boxed future, so
    the proof is made once for the crate. Measured with `scripts/compile-profile.sh
    sqe-policy`, before and after back to back: trait-proof time 20.5 s to 4.3-6.7 s,
    profiled crate compile 33-37 s to 12-19 s. No behaviour change.

- `QuackTableProvider::scan` builds its plan synchronously (compile time only)

    `scan` was an `#[async_trait]` method that held `&dyn Session` and `&[Expr]` across an
    await, so rustc proved `Expr: Sync` for the whole crate. It is now written in
    `async_trait`'s desugared form and returns a ready future built from
    `MemorySourceConfig` + `DataSourceExec`, the same plan `MemTable::scan` produced.
    `scripts/compile-profile.sh sqe-quack-client`, two alternating runs each: `evaluate_obligation`
    self time 3.27 s / 3.20 s before, 15 ms / 15 ms after; crate pass time 3.6 s / 3.5 s before,
    about 0.36 s after. No runtime behaviour change.

- The buffered statement path runs in three stages (no behaviour change)

    `QueryHandler::execute_inner` was one 2,100-line function. Its head, everything up to
    and including the result-cache lookup, is now `preflight`, which returns a
    `StatementRun` or a cache hit. Its tail after the timeout and cancellation race is now
    `complete`. The dispatch match and the race stay in `execute_inner`. The guards (the
    abandoned-query guard, cancel token, sorted-write permit and admission) and the query
    span move into `StatementRun`, declared so that they drop in the same order as before.
    Compile time is unchanged: the baseline profile bills `execute_inner` 4 ms of trait
    solving, and the split adds nothing measurable (evaluate_obligation 14.97 s median
    before, 14.71 s after).

### Fixed

- ADBC bulk ingest commits at once, also without autocommit

    The README and the book said an ADBC connection without autocommit keeps
    bulk ingest on the transaction branch until `commit()`. It does not: the
    ADBC Flight SQL driver never sends the transaction id with an ingest, so
    `adbc_ingest` commits to `main` at once. The server joins an ingest to a
    transaction only when the id is on the command. The docs now say so and
    show the staging-table workaround.

- The Iceberg matrix's V3 read cell no longer says geometry is unsupported or that shredded variants are read unshredded (#870)

    Both were true when the caveat was written. Geometry is full since #863, and a query reads only the shredded `typed_value` fields it names (#870).

- `queued_ms` no longer counts planning time, and a cancel during planning stays a cancel (#812)

    `system.runtime` reported a query's planning time twice, once as
    `planning_ms` and again as `queued_ms`. A query cancelled while it
    planned was set back to Running once planning returned.

- `t$snapshots`: the `summary` column is valid JSON for any key and value

    The column was built by hand and escaped only double quotes, so a backslash or control character in a summary value produced JSON that parsers rejected. It is now serialized with `serde_json`, with keys sorted.

- `CALL system.rewrite_manifests` merges manifests and reports the counts (#815)

    The procedure committed a new snapshot with the same manifests: without a
    cluster function the iceberg-rust action rewrote nothing. It now merges the data
    manifests of each partition spec, up to `commit.manifest.target-size-bytes`.
    `input_count` and `output_count` are the manifests before and after; `input_count`
    was always 0, and `output_count` counted the snapshot summary's properties.

- The TPCBB q01 pre-aggregation candidate matches the original again, and SF1/SF10 measurements of it are recorded (#785)

    Since `avg(decimal(p,s))` returns `decimal(p,s)` and `sum` returns
    `decimal(38,s)`, the candidate's casts to the old types made it differ
    from the original. It now returns the same types and computes the
    average in whole cents with one half-up rounding. Dividing at scale 6
    and then casting would round twice, which is a cent off once a group
    joins about 10^6 rows. The exactness fixture has such a group.
    `benchmarks/experiments/tpcbb-q01-scale.py` measures join cardinality,
    time and peak RSS at any scale. At SF10 the original joins 6.78 billion
    rows in 127 s; the candidate takes 0.54 s with the same top 20.

- Benchmark harness runs SF100 on a small Linux host, and Trino starts there (#784, #787)

    `benchmark-test.sh` wrote the Trino catalog file as mode 600, which the Trino container
    (uid 1000) cannot read on Linux; Trino exited at startup and the comparison was skipped.
    The file is now 640 and the container joins the caller's group. A container that exits
    during startup ends the wait at once, and `benchmark-make-run.sh` fails a compare run when
    Trino never came up. When unset, the script now raises the open-file limit, uses a 600s
    query timeout at SF100 and above, caps `SQE_MEMORY_LIMIT` at 75% of physical RAM, and
    spills under `$TMPDIR` when `/tmp` is tmpfs. TPC-H SF100 on an 8-core 31 GB box had hit
    EMFILE on q07/q09 and the 60s timeout on q18/q21.

- CI test jobs reuse the prebuilt dependency image again

    `aikido-test-rust` and `aikido-rust-extra` pinned a `ci-deps` image built with rustc
    1.98.1. The toolchain moved to 1.99.1 on 2026-10-18, so cargo rejected every baked
    artifact and both jobs compiled all 679 crates from `proc-macro2` on every merge
    request, 12 to 24 minutes depending on the runner. The pin now points at the image
    built from the current `Cargo.lock`, toolchain and `vendor/` tree.

- `make test-distributed` on a fresh stack no longer fails eleven catalog-discovery tests with "Unable to find warehouse discovery_test_wh"

    `scripts/bootstrap-distributed.sh` kept its own copy of the catalog setup and created only
    `test_warehouse`. It now runs `scripts/bootstrap-test.sh` for the buckets, warehouses and
    namespaces, so both suites start from the same catalog state, and then waits for the
    coordinator and the workers as before.

- A double meets a decimal as a double, as in Trino

    `double_col > 9.0` compared in `decimal(30,15)`: `9.0` is a decimal
    literal, and DataFusion cast the double to it. A NaN row failed the
    query (`Cannot cast to Decimal128(30, 15). Overflowing on NaN`), and so
    did a value above 1e15. Comparisons, `BETWEEN`, `IN`, `IN (SELECT ..)`,
    `CASE`, `COALESCE`, `nvl`, `ifnull`, `nullif`, `nvl2`, `greatest`,
    `least`, array literals, `UNION` and `VALUES` lists now cast the
    decimal side to the float type instead. The double column stays bare, so a `variant_get(v, '$.d', 'double') > 9.0` filter
    now prunes files like `> 9`.

- `EXPLAIN FULL` plans its query with the same rewrites the query gets on its own

    The inner statement of `EXPLAIN FULL` skipped the front door's AST
    rewrites, so a query that ran on its own could fail to explain: Trino's
    `FETCH FIRST n ROWS ONLY` did not plan, an exponent literal such as
    `25e-1` stayed a decimal (and a comparison with a NaN double failed),
    and identifier folding and `information_schema` qualification did not
    apply.

- GitHub release binaries build again: the workflow no longer asks for the removed `sqe-worker` binary

    `.github/workflows/release-binaries.yml` still built and packaged `--bin sqe-worker`, which was
    deleted on 2026-09-18 (a worker is `sqe-server --mode worker`). Cargo stopped with "no bin target
    named `sqe-worker`" on all three targets, so v0.50.0 through v0.53.1 got no GitHub Release. The
    archives now hold `sqe-server`, `sqe-cli` and `sqe-bench`.

- Concurrent spilling queries no longer push the server into the OOM killer on glibc (#788)
  `sqe-server` now caps glibc malloc arenas at two (`mallopt(M_ARENA_MAX)`)
  before any thread starts. With the glibc default (8 x cores), heap freed
  by spilling sorts, joins and aggregates stayed fragmented across dozens of
  arenas, invisible to the memory pool: an SF100 run of two sorts, two
  aggregates and two joins reached 25 GB RSS with 4.6-10 GB in the pool and
  was killed. With two arenas the same run completes. Setting
  `MALLOC_ARENA_MAX` in the environment still wins.

- Each statement runs under one memory quota, across every execution context it builds, and Flight `DoPut` ingest is admitted and capped like an INSERT (#788)

    Admission now creates one query pool per statement, and every context
    the statement builds reserves from it: the SELECT and the load of a
    CTAS, the source and the target rewrite of a MERGE, an EXPLAIN ANALYZE.
    A MERGE used to collect its source under one quota and rewrite the
    target under a second, full one. An ADBC bulk ingest went straight to
    the writer: no concurrency permit, no per-user reservation, no refusal
    on a red coordinator pool, and its fan-out buffers charged no pool. It
    now passes the same gates as an INSERT and its buffers reserve from the
    statement's pool.

- Flight SQL bulk ingest honours `table_definition_options` (#881)

    ADBC `adbc_ingest` modes now work: `create` and `create_append` create a
    missing table from the stream's Arrow schema, `create` refuses an existing
    table with `ALREADY_EXISTS` before any file is written, and `replace` swaps
    the rows in one overwrite snapshot that keeps the table's schema and
    history. Before, the options were ignored: a missing table answered
    `TABLE_NOT_FOUND` and every ingest into an existing table appended. Absent
    or `UNSPECIFIED` options behave as before (fail if missing, append if
    present). A create refuses inside a SQL `BEGIN` transaction and on a
    session with `WRITE_BRANCH`; inside a client-held Flight transaction the
    table is created at once and the rows follow the transaction. A replace
    is refused under row-level policy, as `INSERT OVERWRITE` is. A create
    needs the stream to announce its schema; one that does not fails with
    `INVALID_ARGUMENT`.

- `CAST(CASE .. END AS JSON)` and `CAST(coalesce(..) AS JSON)` of JSON values no longer quote them (#848)

    DataFusion types a `CASE`, `coalesce`, `nvl`, `ifnull`, `nullif` and
    `nvl2` result without field metadata, so the JSON marker of
    `json_parse` and `json_extract` was lost and the cast encoded the JSON
    text as a string: `"{\"a\":1}"` where Trino returns `{"a":1}`. When
    every result is JSON (NULL aside), the result now stays JSON, and
    `typeof` says `json`. A mix of JSON and plain strings is still a
    string. A stored V2 `JSON` column still has no marker.

- A catalog-qualified Iceberg metadata table reads the catalog it names (#317)

    `cat.ns."t$refs"` (and `$snapshots`, `$manifests`, `$history`, `$files`,
    `$partitions`) rewrites to `table_refs('ns', 't', 'cat')`, but the
    coordinator ignored the catalog argument and loaded `ns.t` from the
    session's default catalog. Over Flight SQL, where no `X-Trino-Catalog`
    sets that default, a table in a second catalog failed with TableNotFound
    (or read a same-named table elsewhere). The coordinator now picks the
    named catalog from the ones the session built with the caller's
    credentials; an unknown name is a planning error.

- `peak_memory_bytes` is the query's own peak (#812)

    `system.runtime.queries`, the web UI and the audit record reported the
    coordinator pool's total use when the query ended, so every query
    running at the same time showed the sum of all of them. The query
    memory pool now keeps a high watermark of the query's own reservations,
    a join or memory retry included.

- `sqe-server` raises its open-file soft limit at startup (#788)

    A full-table `ORDER BY` at SF100 kept more than 800 spill files open and
    failed with "Too many open files" under the common 1024 soft limit, while
    the hard limit allowed far more. The server now raises the soft limit to
    the hard limit (10240 on macOS when the hard limit is unlimited), logs the
    change, and warns when the result stays below 8192 so operators know to
    raise `LimitNOFILE` or `ulimit -Hn`. Containers that already run at the
    hard limit see no change.

- A bare `cargo test` no longer aborts on a stack overflow

    `.cargo/config.toml` sets `RUST_MIN_STACK` to 32 MiB for the processes
    cargo starts, as `make test` and CI already did. Debug builds of the
    coordinator Flight SQL tests overflowed Rust's 2 MiB test-thread default
    and took the whole test binary down. Deployed binaries are unaffected:
    the server runtime sizes its own threads.

- `CAST(.. AS JSON)` of a JSON value is the identity through aliases and arrays (#848)

    `json_parse`, `json_extract`, `json_array_get` and `CAST(.. AS JSON)`
    mark their result as JSON, so a cast of such a value returns it
    unchanged also through a CTE, a subquery or a view, where it used to
    be quoted as a JSON string. `CAST(ARRAY[json_parse(..), ..] AS JSON)`
    embeds the elements (`[{"a":1},null]`), and `typeof` of a JSON value
    is `json`, as in Trino. The Trino protocol reports such a column as
    `json` instead of `varchar`. A stored V2 `JSON` column has no marker and is
    still cast to a JSON string.

- COMMIT and ROLLBACK over the Trino HTTP endpoint no longer fail after they took effect (#820)

    With a session manager wired (hybrid mode: Flight SQL and Trino HTTP on one
    coordinator), COMMIT published the transaction's branch, or ROLLBACK
    dropped it, and then returned "transaction control: session not found in
    manager": the HTTP session is built per request and the manager never
    held it. A client saw a failed COMMIT that had published. Ending a
    transaction now succeeds when the manager holds no session to clear;
    BEGIN on a session the manager does not hold still fails.

- `arbitrary()` is now a real aggregate
  `arbitrary(x)` was a scalar function that returned the first non-NULL
  value of the whole batch, so `SELECT k, arbitrary(v) FROM t GROUP BY k`
  failed to plan and other uses gave one value for every group. It is now
  an alias of DataFusion's `any_value` aggregate, which matches Trino: one
  non-NULL value per group, NULL when the group has none.

- A `JSON` column on a V2 table casts to JSON unchanged (#848)

    Before format v3 a `JSON` column is stored as an Iceberg string, so
    `CAST(payload AS JSON)` quoted the text, `"{\"a\":1}"`, where Trino returns
    `{"a":1}`. SQE now lists a V2 table's JSON columns in the `sqe.json-columns`
    table property, and a scan marks those fields as JSON text: the cast returns
    the value canonical, and the Trino protocol types the column `json`.
    CREATE, CTAS, CREATE LIKE and ALTER ADD / RENAME / DROP COLUMN keep the
    property current in the same commit as the schema. A table written before
    the property opts in with `ALTER COLUMN .. SET DATA TYPE JSON`. DESCRIBE and
    `information_schema` still show `varchar`.

- An INSERT-only grantee can write the first rows into a table that has no snapshot yet

    The pre-write check sends the catalog a commit whose requirement cannot match. For
    a table without a `main` ref it sent an empty update list, which Polaris authorizes
    as `UPDATE_TABLE` and so demands `table-properties-write`, a privilege an INSERT
    grant does not carry. The first INSERT into a fresh table was refused with "no write
    access". The check now drops the absent `main` ref instead, a no-op that the
    data-write privilege covers. Regression since the write check covered every write.

- CTAS, INSERT, DELETE, UPDATE, MERGE and TRUNCATE run under `query.max_query_memory`, like a SELECT (#788)

    The write statements built their execution context on the shared
    coordinator pool. Their write buffers and the SELECT feeding a CTAS or
    INSERT reserve from that context, so one large write could take the
    whole pool while a read was held to its quota. They now get the same
    per-query quota, unspillable headroom and sort share as a read. A Hive
    write refused by the quota returns `RESOURCE_EXHAUSTED` naming the
    setting, as the Iceberg write path already did, not `EXECUTION_FAILED`.

- CLI smoke test expects embedded CTAS to keep `PARTITIONED BY` (#875)

    `embedded_warehouse_ctas_refuses_partitioning_it_would_drop` still asserted the refusal
    that embedded CTAS on the cluster's CTAS handler removed, which failed `aikido-test-rust`
    on main and on every MR pipeline. It is now `embedded_warehouse_ctas_keeps_partitioning`
    and checks `SHOW CREATE TABLE` prints `PARTITIONED BY (id)`.

### Security

- Production guide no longer recommends the warehouse bucket as a file TVF prefix

    File TVFs read with the engine's storage credentials, so `allowed_object_store_prefixes = ["s3://your-warehouse/"]` let any caller read every table's files raw, without row filters or masks. The examples now use a per-user landing prefix, and the guide says a TVF prefix never covers a warehouse. Deployments that copied the old example should replace that entry.

- The GitHub mirror no longer carries the internal GitLab host or group path in commit messages

    `make mirror-github` (dry run) and `make mirror-github PUSH=1` replace the
    manual `git push github main`. `scripts/mirror-github.sh` fetches main and
    the tags from origin into a scratch repository and rewrites only the
    commit and tag messages with git filter-repo: merge-from-URL lines, "See
    merge request <group path>!N" trailers, other internal URLs, the group path
    and the company abbreviation. Files and authors are unchanged, and the
    script checks that the rewritten tip tree equals origin's. The rewrite is
    deterministic, so later pushes are fast-forwards. Signatures are dropped on
    the mirror. The host and group path come from the origin URL, so the script
    does not name them.

- Runtime base with ca-certificates-bundle 20260909-r3 (CVE-2026-91403)

    The v0.53.0 release image was held back by the image scan: its Chainguard
    glibc-dynamic base carried ca-certificates-bundle 20260909-r2 (Critical
    CVE-2026-91403). The base moves to the 2026-11-06 digest. CVE-2026-84243
    (glibc 2.44, High, no fix yet) is accepted in `.grype.yaml` until 2026-11-20.

- Runtime base with glibc 2.44-r16 (CVE-2026-84243)

    The Chainguard glibc-dynamic base moves to the 2026-11-12 digest, which
    ships glibc 2.44-r16 and ca-certificates-bundle 20261020. That fixes the
    High CVE-2026-84243 the 2026-11-06 base still carried, and the `.grype.yaml`
    exception for it is gone: the image scan passes with no accepted findings.

- RUSTSEC-2026-0459 (C SQLite in libsqlite3-sys) recorded as an ignored advisory

    libsqlite3-sys 0.37.0 is only reachable through sqlx 0.9.0, which caps it
    below the fixed 0.39 and has no newer release. No shipped binary links it:
    released builds use the pure-Rust SQLite engine, and the sqlx SQLite
    driver stays behind the opt-in `sqlite-c` / `sql-sqlite` features. The
    ignore has a review date and goes once sqlx accepts libsqlite3-sys 0.39.

- Removed internal infrastructure references from the tree; `make leaks` scans for them

    The repository is mirrored to a public GitHub repository, `docs/internal`
    included. CI includes and images now use GitLab predefined variables
    (`$CI_REGISTRY_IMAGE`, `$CI_PROJECT_ROOT_NAMESPACE`) instead of the
    internal registry host and group path; `Cargo.toml` and `QUICKSTART.md`
    point at the public repository. Local home paths, personal AWS profile
    names, a real AWS account id and internal dataset names are gone from
    docs, tests, benchmark output and the playground Iceberg metadata (the
    avro manifests are re-encoded, not byte-patched). `make leaks` runs
    `make leak-scan` and then `scripts/leak-scan-repo.sh` over every tracked
    and untracked non-ignored file: internal hosts and group paths, the
    company abbreviation, company mail hosts, home paths in text and binary
    files, AWS profile names and account ids, private patterns from a
    gitignored `.leak-scan-extra` file or `$LEAK_SCAN_EXTRA`, and gitleaks.
    Git history still holds the old values.

## [0.53.1] — 2026-11-06

### Security

- Runtime image base bumped to the current Chainguard `glibc-dynamic` digest, which ships the fixed `ca-certificates-bundle` (CVE-2026-91403, Critical)

    The v0.53.0 release scan failed on the old base (`ca-certificates-bundle` 20260909-r2), so v0.53.0
    was tagged but its image was never published. `Dockerfile`, `Dockerfile.ci` and `Dockerfile.bench`
    move together. `.grype.yaml` gains one scoped exception, CVE-2026-84243 on `glibc-2.44`, which has
    no fixed glibc in any distribution yet; it only matches while grype reports no fix, so it stops
    applying once Chainguard ships one.

## [0.53.0] — 2026-11-05

### Added

- Blog post "Half the bugs were in the benchmark" (#785, #787, #788)

    What the Polaris readers and the SF1 Trino comparison found: the embedded memory pool, the orphaned TopK dynamic filter, `EXPLAIN ANALYZE` outside the query's memory cap and the unapplied spill compression in SQE, and in the benchmark generator the TPCx-BB item domain, floats for money, linear dimension growth, the empty q64, the comparator that matched 100 with 1 and the row-count-only Trino check.

- Databricks Unity Catalog interop harness (`scripts/interop/databricks-uc/`)

    Databricks and SQE each write Iceberg tables into one Unity Catalog
    schema, run DELETE, UPDATE and MERGE on the other's tables, and compare
    25 reads value by value. The run is manual and needs a workspace token.
    On 2026-10-27 all 25 reads matched in embedded, coordinator and
    distributed mode. The Iceberg matrix now rates Unity Catalog full on V2
    and V3 (156/162).

- Per-catalog `identifier_case = "upper"` and `ATTACH ... (IDENTIFIER_CASE 'upper')` fold unquoted names the Snowflake way

    A Snowflake Horizon table is stored as `SALES.ORDERS` with column `ID`,
    while SQE folds unquoted names to lower case, so it had to be written
    `sf."SALES"."ORDERS"` and `"ID"`. With the option set, the front door
    folds unquoted names for that catalog to upper case before planning and
    before policy rewriting: schema and table parts always, columns, aliases
    and CTE names when every table in the statement is in an upper-case
    catalog, and `USE sf.sales` folds its schema. Quoted names, function and type names, `information_schema` and
    metadata-table columns are left alone. Masks bind case-insensitively as
    before; a row-filter expression on a Snowflake column quotes it, and an
    unquoted one fails the query rather than dropping the filter.

- `SHOW CREATE VIEW` on the coordinator renders the view's SQL

    `SHOW CREATE VIEW cat.ns.v` returns `CREATE VIEW cat.ns.v AS` and the
    stored body of the Iceberg view, in a column named `Create View`. It
    printed the view's columns as a `CREATE TABLE` before.

- `ALTER TABLE` in embedded mode

    On the `--warehouse` catalog and on attached Iceberg catalogs,
    `sqe-cli --embedded` now runs `ALTER TABLE` on the coordinator's DDL
    handler: `ADD`, `DROP`, `RENAME` and `ALTER COLUMN ... SET DATA TYPE`
    (nested `STRUCT` fields included), `SET TBLPROPERTIES`, partition
    evolution, `SET IDENTIFIER FIELDS`, `CREATE BRANCH` / `CREATE TAG` and
    `RENAME TO`. On a non-REST catalog such as the embedded SQLite one, the
    schema commit goes through the catalog's own `update_table` instead of
    failing with "requires the REST catalog backend". `SET TAGS` and masking
    policies still need a cluster.

- Embedded `CREATE TABLE` keeps partitioning, table properties and nested columns

    `sqe-cli --embedded` handed `CREATE TABLE` to DataFusion, which could not
    parse `PARTITIONED BY (day(ts))` or `STRUCT<...>` columns and refused
    `TBLPROPERTIES` and `WITH (...)`. On the `--warehouse` catalog and on
    attached Iceberg catalogs such as Unity it now runs through the
    coordinator's `sqe-write` DDL handler. New embedded tables are format
    version 3, as on a coordinator, where they used to be version 2;
    `WITH ('format-version' = '2')` keeps version 2. `CREATE TABLE ... LIKE`
    still runs on a coordinator only, and a CTAS with `PARTITIONED BY` or
    options is refused instead of dropping them.

- Iceberg views in `sqe-cli --embedded`

    `CREATE [OR REPLACE] VIEW` and `DROP VIEW [IF EXISTS]` on a catalog
    attached with `TYPE iceberg_rest` store an Iceberg view through the
    coordinator's view code: the body's analyzed schema, an `sqe` SQL
    representation, `default-catalog` = the warehouse, and `OR REPLACE` as
    one `replaceView` commit. `SELECT` and `DESCRIBE` read through the view;
    its body resolves the catalog under the attach name or the warehouse
    name. Views need a bearer token on
    the attach; an OAuth2 attach refuses them. `SHOW TABLES` does not list
    views yet.

- Embedded `UPDATE`, `DELETE` and `MERGE INTO` on Iceberg catalogs

    `sqe-cli --embedded` used to hand these statements to DataFusion, which
    refused them ("not supported for Base table"). They now run through the
    coordinator's `sqe-write` handlers, on the `--warehouse` catalog and on
    attached catalogs such as Unity. A table's `write.delete.mode` picks
    copy-on-write or merge-on-read, as on a coordinator. Embedded mode has no
    access policy. `sqe-cli` now depends on `sqe-write`, which adds 11
    crates to its build.

- Iceberg metadata tables in embedded mode

    `sqe-cli --embedded` now answers `$snapshots`, `$history`,
    `$manifests`, `$files`, `$partitions` and `$refs` on the `--warehouse`
    catalog and on attached Iceberg catalogs, for example
    `SELECT * FROM iceberg.s."t$snapshots"`. They failed with "table
    function 'table_snapshots' not found". The catalog in front of the
    table name picks the catalog that is read; an unqualified name works
    only when one Iceberg catalog is mounted. Cluster behaviour is
    unchanged.

- Embedded Iceberg views on an OAuth2 attach

    `sqe-cli --embedded` refused `CREATE VIEW`, view reads and `SHOW CREATE
    VIEW` on a catalog attached with an oauth2 `SECRET`, because the view
    endpoints are called directly and only the catalog client held the
    exchanged token. They now carry that token, and after a 401 the expired
    token is dropped, a new one exchanged and the request sent once more.

- Embedded `SHOW CREATE TABLE` for Iceberg tables

    `sqe-cli --embedded` answered `SHOW CREATE TABLE` for Hive tables only.
    On the `--warehouse` catalog and on attached Iceberg catalogs it now
    prints the same DDL as a coordinator: the columns, `PARTITIONED BY`, the
    sort order as a comment and `TBLPROPERTIES`. The rendering moved from the
    coordinator to `sqe_catalog::show_create`, so both print the same text,
    and the printed DDL creates the table again.

- Time travel in `sqe-cli --embedded`

    `SELECT ... FROM iceberg.s.t FOR VERSION AS OF <snapshot id>`, `FOR
    VERSION AS OF 'branch-or-tag'`, `FOR TIMESTAMP AS OF` and `FOR
    SYSTEM_TIME AS OF` now read the table at that snapshot, on the warehouse
    and on attached Iceberg catalogs. Before, the clause failed to parse
    ("Expected: one of UPDATE or SHARE"). The snapshot is resolved by the
    same code as the coordinator, so both answer the same snapshot and fail
    with the same message. A table outside an Iceberg catalog errors with
    `time travel reads Iceberg tables only`.

- Embedded `SHOW TABLES`, `information_schema` and `SHOW CREATE VIEW` see Iceberg views

    On a catalog attached with `TYPE iceberg_rest`, `sqe-cli --embedded`
    lists the catalog's views with type `VIEW`. The list is read at attach
    and after each `CREATE VIEW` / `DROP VIEW` in the session.
    `SHOW CREATE VIEW` renders `CREATE VIEW <name> AS <body>`. `SHOW CREATE
    TABLE` on a view, and `SHOW CREATE VIEW` on a table, fail with a message
    that says which one it is.

- `CREATE TABLE` and `ALTER TABLE ADD COLUMN` take GEOMETRY and GEOGRAPHY columns (#863)

    `GEOMETRY[(crs)]` and `GEOGRAPHY[(crs[, algorithm])]` create Iceberg V3
    geospatial columns, where they used to fail with "SQL type not
    supported". The CRS is an SRID or a quoted CRS string; SRIDs map as Spark
    maps them (4326 is Iceberg's default `OGC:CRS84`, 0 is `SRID:0`, any
    other n is `EPSG:n`). The geography algorithm defaults to `spherical`.
    A table with such a column becomes format v3, and asking for v2 is an
    error, also on `ADD COLUMN`. CTAS from a geospatial table keeps the
    types. Spark 4.1 with Iceberg 1.12 describes and reads an SQE-created
    table. A geospatial type inside STRUCT, ARRAY or MAP is refused.

- `ST_*` functions over GEOMETRY values (#863)

    Thirty planar functions from the new `sqe-geo` crate: constructors
    (`ST_GeomFromText`, `ST_GeomFromBinary`, `ST_Point`, `ST_MakeEnvelope`),
    output (`ST_AsText`, `ST_AsBinary`), accessors (`ST_X`, `ST_Y`, the
    bounding box, `ST_GeometryType`, `ST_NumPoints`, `ST_IsEmpty`,
    `ST_IsValid`), measures (`ST_Area`, `ST_Length`, `ST_Distance`,
    `ST_Centroid`, `ST_Envelope`) and the DE-9IM predicates plus
    `ST_DWithin`. They take and return WKB, so a result writes into a
    GEOMETRY column. All math is planar: on a GEOGRAPHY column the measures
    and predicates fail at planning time unless the value is wrapped in
    `ST_GeomFromBinary(ST_AsBinary(...))`. Registered in the coordinator,
    the embedded CLI and the workers. No bounding-box pruning yet.

- SQE writes GEOMETRY and GEOGRAPHY columns (#863)

    INSERT, UPDATE and `rewrite_data_files` now write into an Iceberg V3
    table with a geospatial column, where they used to fail with
    `NOT_SUPPORTED`. A value must be valid WKB; anything else fails the write
    with the column and row. Parquet tags the column as GEOMETRY / GEOGRAPHY,
    and each data file carries a geometry column's bounding box as its
    manifest bounds, as the Iceberg spec defines them. A geography column
    gets no bounds. Spark 4.1 with Iceberg 1.12 reads the rows SQE writes and
    the files compaction writes. `CREATE TABLE` with a geospatial column is
    still not supported, and there are no `ST_*` functions.

- Iceberg tables with multi-argument or unknown transforms are readable (#864)

    A partition or sort field that lists several `source-ids`, or names a
    transform SQE does not know, no longer stops the table from loading. As
    the V3 spec asks of readers, SQE reads such a table and ignores the
    field when it prunes files: a predicate on a source column scans every
    file. The field keeps its original transform name and source ids when
    SQE writes the metadata back, and manifests decode with the partition
    type their writer recorded. Writes into such a table are refused, as
    the spec requires of writers: no data or delete file commits under a
    spec with an unknown transform, and `ALTER TABLE ... PARTITION FIELD`
    asks to drop that field first. `$partitions` and `$files` hide a
    multi-argument field's value when any of its source columns is masked
    or restricted.

- `CREATE SECRET (TYPE oauth2, ...)` for Iceberg REST catalogs whose tokens expire

    A bearer secret holds one token, and an `ATTACH`ed REST catalog stops
    answering once that token expires (a Databricks Unity Catalog token
    lasts an hour). An oauth2 secret holds a client credential instead:
    `CLIENT_SECRET` (required), plus `CLIENT_ID`, `TOKEN_URL` and `SCOPE`.
    The REST client runs the OAuth2 client-credentials grant at
    `TOKEN_URL` (default `<location>/v1/oauth/tokens`), sends the returned
    token as a bearer, and fetches a new one when the catalog answers 401.
    `SHOW SECRETS` lists the kind as `oauth2`; the client secret is
    redacted in debug output and zeroized on drop.

- `quickstart/engine-bench`: the engine-bench workload against SQE embedded and on Polaris, next to DuckDB and Polars

    Runs the public engine-bench workload (a seeded 10M-row star schema and four
    queries: filtered rollup, fact-to-dimension join, latest row per customer,
    one row per customer) unchanged against three ways of running SQE:
    `sqe-cli --embedded` over `read_parquet()`, `sqe-cli --embedded` on a local
    Iceberg warehouse, and a native `sqe-server` coordinator on Polaris 1.7.0 +
    RustFS with an ADBC Flight SQL client. DuckDB and Polars (and Spark with
    `WITH_SPARK=1`) run through upstream's own runners. Every run is a fresh
    process with the upstream 4.5 GiB process-tree watchdog, and every answer
    is checked against DuckDB's. `./run.sh --check` asserts that every run
    finished and every answer matches.

- `make bench` / `make bench-smoke`, and `STORAGE=s3` for engine-bench: every engine reads the same Parquet from S3

    `make bench` runs engine-bench at 150M rows with Spark, the setup of the
    upstream write-up; `make bench-smoke` runs 10M rows with `--check`.
    `STORAGE=s3` (`BENCH_STORAGE=s3`) copies the data into RustFS and points
    `sqe-parquet`, DuckDB, Polars and Spark at it, so they read over the same
    path as `sqe-polaris`, and records the bytes each run read from the store.
    Results go to `OUTPUT-s3.md`. `bench.py run --budget-for polars=8` raises
    the kill threshold for one engine, and failed runs now keep their first
    exception lines rather than only the stack frames.

- Variant manifest bounds prune data files (#870)

    Iceberg 1.12 writers (Spark 4.1) store, per shredded variant path, the
    minimum and maximum over the data file in the manifest's lower and upper
    bounds. The vendored iceberg-rust used to drop those bounds on read; it
    now keeps them on `DataFile::variant_lower_bounds` /
    `variant_upper_bounds` and writes them back when a manifest is
    rewritten. A `variant_get` / `try_variant_get` comparison with a literal
    (int, bigint, string, date, boolean) now skips the data files whose
    bounds exclude it, on the local scan and in distributed scan planning.
    A file without a bound for the path, or with a bound of another type, is
    read. The skipped files are counted as `pruned_variant` in
    `sqe_scan_files_total` and as `sqe.scan.files_pruned_variant` on the
    query span, not as min/max pruned. SQE does not write variant bounds
    yet, so only files from another writer are skipped.

- Variants nested in a struct, a list or a map are shredded on write (#870)

    With `write.parquet.shred-variants = 'true'`, a `JSON` / `VARIANT` field
    inside a `STRUCT`, an `ARRAY` element or a `MAP` value now gets its own
    `typed_value`, inferred per data file like a top-level variant. Spark 4.1 +
    Iceberg 1.12 reads the result. JSON text in such a nested field (for
    example `named_struct('v', '{"a": 1}')`) is parsed on INSERT; invalid JSON
    fails the write.

- Shredded variant fields prune row groups (#870)

    A comparison of `variant_get(v, '$.path', '<type>')` or
    `try_variant_get` with a literal (`=`, `<`, `<=`, `>`, `>=`, literal on
    either side) now skips the row groups whose shredded `typed_value`
    statistics exclude it, on the coordinator's direct read and on the
    iceberg-rust reader (new vendor hook `RowGroupPruner`). Supported types:
    int, bigint, string, date, boolean, on a top-level field or a nested
    object path. A row group is kept whenever a row could hold the value
    outside `typed_value`: a residual `value`, a mismatched type, or a field
    that is not shredded. The new `row_groups_pruned_variant` scan metric
    shows up in `EXPLAIN ANALYZE`. Limits: data files are not pruned (variant
    manifest bounds are still skipped), and a worker scan reads every row
    group.

- Distributed workers prune row groups on shredded variant fields (#870)

    A `variant_get(v, '$.path', '<type>') <op> literal` filter now skips row
    groups on the worker as well as on the coordinator. The coordinator sends
    the prune as plain data in the scan ticket (new field `variant_prunes`,
    ticket version 5; the field id is resolved first, so a renamed column
    still prunes). Tickets without it keep their older version and bytes.
    The coordinator still refuses workers that report an older ticket version
    at hello, so upgrade workers before the coordinator.

- SQE writes variant manifest bounds for shredded files (#870)

    With `write.parquet.shred-variants`, each shredded data file SQE writes,
    compaction included, now carries, per shredded path of a top-level
    variant column, the minimum and maximum value in the manifest's lower
    and upper bounds, as Spark 4.1 / Iceberg 1.12 write them. The bounds are
    taken from the values themselves, so a row written unshredded still
    counts, and a path that holds a value of another type gets no bound.
    SQE's own files are now skipped by a `variant_get` / `try_variant_get`
    comparison the bounds exclude, before and after `rewrite_data_files`.
    Integer, string (up to 64 bytes), boolean and date paths get bounds;
    double paths do not.

- `SQE_BENCH_DUMP_DIFFS=<dir>` writes the SQL and both engines' result sets for every query that differs in the Trino compare

- `ST_SRID(g)` returns the SRID of a geometry column's CRS

    4326 for `OGC:CRS84`, n for `EPSG:n`, 0 for any other CRS and for a
    computed geometry, which carries no CRS. NULL for a NULL value.

- `MERGE ... UPDATE SET *` and `INSERT *`

    The Spark and Databricks shorthand now parses and runs in both write
    modes: `WHEN MATCHED THEN UPDATE SET *` sets every target column from
    the source column of the same name, and `WHEN NOT MATCHED THEN INSERT *`
    inserts every target column the same way. Column order may differ and
    extra source columns are ignored; a source missing a target column fails
    the statement, as in Spark. `UPDATE SET *` is refused in a
    `WHEN NOT MATCHED BY SOURCE` clause.

- `coordinator.spill_max_bytes` caps the disk used by spill files

    Default `100GB`, the DataFusion default that applied before. A query
    that would spill past it fails with a resources-exhausted error that
    names `coordinator.spill_max_bytes`; before, the error named
    `datafusion.runtime.max_temp_directory_size`, which no SQE config sets.

- Snowflake Horizon interop harness (`scripts/interop/snowflake-horizon/`)

    Snowflake and SQE each write Iceberg tables into one Horizon schema, run
    DELETE, UPDATE and MERGE on the other's tables, and compare 40 reads
    value by value. They include a merge-on-read table whose SQE deletion
    vector Snowflake must apply, and two 1M-row merge-on-read Snowflake
    tables whose position deletes and deletion vectors SQE must apply. The
    run is manual and needs a Snowflake user with a key pair. On 2026-11-05
    all 40 reads matched in embedded, coordinator and distributed mode, and
    the Databricks harness still matched 27 of 27 on the same build. The
    Iceberg matrix now rates Snowflake Horizon full on V2 and V3 (158/162).

### Changed

- The pre-push clippy hook lints only the crates a branch changed

    The hook linted the whole workspace on every push, about three minutes
    even for a one-crate change. It now lints the crates changed since the
    branch left `origin/main` (18 s warm for a four-crate change). A change
    to `Cargo.toml`, `Cargo.lock`, `.cargo/`, `clippy.toml` or
    `rust-toolchain.toml` still lints the whole workspace, and so does a
    branch with no merge base. `make lint` lints the whole workspace;
    `make pre-commit-all` now calls it.

- Renovate groups the whole DataFusion/Arrow stack into one MR

    The `parquet-*` crates (variant, geospatial) and the sqlparser 0.x
    minor arrived as MRs of their own, apart from the Arrow major. None of
    them can build without the DataFusion release that moves to the same
    versions, so they stayed open and red. The stack rule now matches
    `parquet-*` and keeps major and minor updates of the group together.

- Toolchain refresh: Docker build images on Rust 1.99.1, Cargo.lock refreshed within semver bounds

    The `Dockerfile` and `Dockerfile.bench` builder images move from `rust:1.99.0` to `rust:1.99.1`,
    matching `rust-toolchain.toml`, and the `cargo-chef` image digest is refreshed. `make
    lock-maintenance` moved 65 dependencies to their newest semver-compatible release (aws-sdk-*,
    aws-lc-rs, tonic 0.14.9, icu 2.4, arrow-flight 59.3.2 and others); the workspace-hack needed no
    change. The vendored `datafusion-physical-plan` TopK dynamic filter calls `try_update` instead of
    the `fetch_update` that Rust 1.99 deprecated, which removes the one warning in a release build,
    and its `rust-version` is raised to 1.99 to match. Major upgrades (arrow/parquet 60, sqlparser
    0.63) wait for a DataFusion release that uses them.

- `SHOW CREATE TABLE` on a view fails, as in Trino

    `SHOW CREATE TABLE` on a view fails with `is a view, not a table`, and
    `SHOW CREATE VIEW` on a table with `is a table, not a view`. The MCP
    tool `get_table_ddl` returns the `SHOW CREATE VIEW` output for a view.

- Iceberg scans read string columns as `Utf8View`

    The Iceberg reader decoded every string column into `Utf8` (one offset
    buffer, every value copied), then DataFusion's string kernels worked on
    that copy. Scans now decode top-level strings as `Utf8View`, the layout
    DataFusion already uses for plain Parquet, and the reader, its predicate
    pushdown and the missing-column defaults all produce views. On a 150M-row
    group-by over `status IN (...)` (3 GiB memory limit) wall time drops from
    1.08 s to 0.95 s, CPU from 9.3 s to 7.5 s, peak memory from 1.22 GiB to
    1.15 GiB. Flight SQL still reports `Utf8`/`Binary` in its schemas.
    `[catalog] string_view = false` restores the old layout.

- A table writer can run a deleting `system.remove_orphan_files` without an SQE admin role

    The deleting call moved from the admin tier to the table-write tier, next to `rewrite_data_files` and `expire_snapshots`. Before it deletes anything it commits the table property `sqe.maintenance.remove-orphan-files.last-run-ms` as the caller, so the catalog decides: a reader gets the catalog's 403 and nothing is deleted. Every deleting run, an admin's included, now adds one metadata version (no snapshot). The dry run stays read-only. `purge_orphan_locations` stays admin-only.

- "First row per partition" (`ROW_NUMBER() OVER (PARTITION BY p ORDER BY o) = 1`) runs as a hash aggregate instead of a window over a full sort

    The window sorted the whole input by `p, o` to keep one row per
    partition. SQE now plans it as a group-by on `p` that keeps the row
    sorting first by `o`, with partial and final stages, memory accounting
    and spilling. "Latest row per customer" over 150M rows and 15M customers
    goes from ~8.9 s to ~5.6 s at a 3 GiB memory limit, with the same rows.
    `rn = 1`, `rn <= 1` and `rn < 2` are rewritten; any other bound, OR,
    RANK, a missing `PARTITION BY`, or a string or list column keeps the
    window plan. Among rows that tie on every `ORDER BY` key, one is kept,
    as arbitrary as the window's choice.

- `avg(decimal(p,s))` returns `decimal(p,s)`, as in Trino (#785)

    DataFusion widened it to `decimal(p+4,s+4)`: `avg` of 0.01, 0.01, 0.00 over a `decimal(7,2)` column gave 0.006667 as `decimal(11,6)`. It is now 0.01 as `decimal(7,2)`, rounded half away from zero. `avg` keeps DataFusion's count and sum state and computes only the final division. `avg` over integers still returns a double.

- Decimal arithmetic and `sum` return Trino's result types (#785)

    DataFusion takes decimal result types from arrow: `a / b` has scale `s1 + 4`, `a * b` precision `p1 + p2 + 1`, an integer operand is `decimal(20,0)` and `sum(decimal(p,s))` is `decimal(p+10,s)`. SQE now follows Trino (and Spark): a division has at least six decimals, a result that needs more than 38 digits gives up scale (down to six) before integer digits, an integer is `decimal(10,0)` and a bigint `decimal(19,0)`, and `sum` returns `decimal(38,s)`. Every result rounds half away from zero, and a result past 38 digits raises an error instead of returning an invalid value. `2.00 / 3.00` stays `0.666667`; `CAST(2 AS DECIMAL(7,2)) / CAST(3 AS DECIMAL(7,2))` is `0.6666666667` as `decimal(17,10)` instead of `0.666667` as `decimal(13,6)`. `%` keeps arrow's type, which is Trino's.

- Decimal division, `avg` over decimals and decimal-to-integer casts round half away from zero (#785)

    DataFusion truncated all three: `2.00 / 3.00` gave 0.666666, `avg` of 0.01, 0.01, 0.00 gave 0.006666 and `CAST(7.5 AS INT)` gave 7. They now give 0.666667, 0.006667 and 8, as Trino and PostgreSQL do. Result types do not change, only the last digit. A division gets one guard digit on its dividend and rounds back to its planned type (through `Decimal256` when the `Decimal128` guard could overflow). `avg` keeps DataFusion's count and sum state and rounds only the final division. Float-to-integer casts still truncate.

- `table_files` / `$files` lists delete files and deletion vectors, with Iceberg's `content` column

    It listed data files only, so a merge-on-read table's position deletes,
    deletion vectors and equality deletes showed only as counts in the
    `$snapshots` summary. It now lists every live file of the current
    snapshot, as Spark's `files` and Trino's `$files` do, with new columns
    `content` (0 data, 1 position deletes, 2 equality deletes),
    `referenced_data_file`, `content_offset`, `content_size_in_bytes`,
    `equality_ids` and `spec_id`. A V3 deletion vector is `content = 1` in
    Puffin. The new columns are appended after the old ten. A query that
    counts or sums data files adds `WHERE content = 0`.

- Iceberg scans on the coordinator and in embedded mode no longer evaluate their own `WHERE` predicate as a per-row parquet `RowFilter`

    The predicate still prunes files, row groups and pages, and the filter
    above the scan drops the remaining rows, as DataFusion does with
    `pushdown_filters = false`. With the `RowFilter`, peak memory rose by
    55-110% on a 150M-row Polaris table, whether the predicate kept 92% or
    8% of the rows (engine-bench q2 2.0 -> 1.26 GiB, q1 1.4 -> 0.66 GiB), and
    no query got faster. Equality deletes and join runtime filters stay in
    the `RowFilter`, since deletes depend on it. Every pushed filter is
    `Inexact`, so a `FilterExec` always re-applies the predicate. Set
    `scan_static_row_filter = true` in a catalog's section
    (`[catalogs.<name>]`) to bring back the old behaviour. Distributed
    worker scans read parquet through their own path and are unchanged.

- `ROW_NUMBER() OVER (PARTITION BY ...)` over sorted input runs in one vectorised pass

    A window whose every expression is `row_number()` over the same partition keys, with input already sorted on those keys, now counts rows per key run instead of keeping per-partition state. On 150M rows with 15M keys the window's CPU drops from about 39 s to under 0.5 s, the query's total CPU from 80 s to 50 s, and its wall time from 11.4-11.8 s to 7.6-8.9 s. Set `SQE_SORTED_ROW_NUMBER=off` to use DataFusion's window exec.

- Workers scan merge-on-read tables with position deletes and deletion vectors

    The scan ticket (version 6) carries the Iceberg delete tasks of each data
    file it lists. Before a data file opens, the worker loads its
    position-delete files and deletion vector and skips those rows with a
    Parquet row selection, computed after the morsel and row-group pruning.
    A data file with deletes is never split into byte-range morsels, so its
    deletes load once. Such snapshots used to be scanned on the coordinator
    until they were compacted. A snapshot with equality deletes still is,
    and a worker refuses a ticket that carries one. A version 5 worker
    refuses a version 6 ticket rather than read without the deletes.

- Catalog DDL (`CatalogOps`) moved from `sqe-coordinator` to `sqe-write`

    `catalog_ops` and `tag_source_impl` now live in `sqe-write`, next to the
    write handler, so the embedded CLI can run `ALTER TABLE` through the same
    code as a coordinator. The coordinator re-exports both modules under their
    old paths and passes its Polaris catalog discovery in through the
    existing `CatalogDiscovery` hook. No behaviour change.

- The Nessie, Hive Metastore and JDBC (PostgreSQL) catalog live tests run in CI (#866)

    A new `catalog-live-tests` job runs the five live round-trip tests against Postgres, Nessie and Hive Metastore service containers, pinned by digest, whenever `sqe-catalog`, the vendored iceberg-rust or the CI file changes. They used to run only by hand, so a regression waited for the next manual run. The Hadoop catalog stays read-only by design, and the site's catalog table now says so.

- The join fallback is tested for every build estimate and for a chain of joins (#784)

    New unit tests drive the fallback with an exact, an inexact (behind a filter) and an absent (a scan without statistics) build-side estimate. Each one keeps the hash join on the first attempt, overflows the query quota, and completes on the sort-merge retry with the right answer and all memory released. A two-join chain retries as two sort-merge joins. The tests also check the retry plan: every sort-merge join input stays hash-partitioned and never passes through a single-partition `CoalescePartitionsExec` or `SortPreservingMergeExec`.

- The TPCBB q01 pre-aggregation prototype matches the original query exactly, including its output types (#785)

    The candidate in `benchmarks/experiments/` now casts its measures to the original's types (`DECIMAL(17,2)` sum, `DECIMAL(11,6)` average). Its fixture has the edge cases the rewrite must keep: `DECIMAL(7,2)` amounts with NULLs and refunds, an item whose amounts are all NULL, NULL and dangling item keys, items with clicks but no sales, and item revisions that share an `i_item_id`. The harness compares every group exactly, with explicit NULL flags and the output types, instead of within a float tolerance.

### Fixed

- The `ci-deps-image` job builds again

    The aikido deps-image script pruned the workspace with a Python helper,
    and the deps image has no Python, so the job failed (job 5660962). The
    shared CI pin moves to the aikido revision that prunes with a shell
    script.

- Embedded mode docs list what runs in-process

    The embedded mode page claimed the full cluster write path (UPDATE,
    DELETE, MERGE, ALTER, branches, tags, time travel) and described
    `--warehouse` as a catalog-free path scan. It now describes the SQLite
    warehouse that `--warehouse` really creates, adds a statement support
    table for embedded versus cluster mode, and points REST catalogs
    (Polaris, Nessie, Unity) at `ATTACH`.

- The Unity Catalog interop docs no longer claim the embedded CLI runs DML on an attached catalog

    It only reads one: UPDATE, DELETE, MERGE and ALTER are refused, and
    CREATE TABLE takes plain columns only. Writes go through the coordinator.

- engine-bench's summary names the error of a failed run instead of its last stack frame

    A failed Spark run printed `... 1 more` in OUTPUT.md. The summary now
    picks the line that names the error and skips the Py4J wrapper, for
    instance `SparkOutOfMemoryError: [UNABLE_TO_ACQUIRE_MEMORY]`.

- `make leak-scan` no longer fails on gitignored `.work/` directories under `quickstart/`

    After a local `make bench`, test files in the bench's Python venv tripped
    the account-id check, although they are never committed.

- Embedded `INSERT` into a partitioned Iceberg table

    The vendored DataFusion Iceberg writer refused a non-nullable input
    column (`INSERT ... SELECT 1, ...`) for a nullable table column, and its
    partition-value expression declared no inputs, so DataFusion's projection
    merge evaluated it on an empty batch and the CLI panicked. Both are SQE
    patches in `vendor/datafusion-iceberg`.

- Embedded `CREATE VIEW` on an Iceberg catalog no longer creates an empty table

    On the SQLite warehouse, `CREATE VIEW iceberg.s.v`
    registered an empty Iceberg table named `v`. The SQLite catalog stores no
    views, so the statement now fails with `stores no Iceberg views`; `DROP
    VIEW IF EXISTS` there is a no-op.

- `MERGE INTO ... USING read_parquet('f.parquet')` keeps the function's arguments

    The MERGE source was rebuilt as `SELECT * FROM read_parquet` without its
    arguments, on the coordinator and in embedded mode, and failed with
    "table not found".

- REST catalogs attached with different OAuth2 credentials no longer share
  cached state

    With no session bearer, every OAuth2 catalog on the same URL and
    warehouse had the same fingerprint, so a second attach with another
    credential could reuse the first one's cached catalog, table entries and
    circuit breaker. The fingerprint now covers the credential, its token
    endpoint, scope, audience and resource.

- Embedded view bodies are stored under the warehouse name

    `CREATE VIEW pol.ns.v AS SELECT * FROM pol.ns.t` stored `pol.ns.t`
    verbatim, so a coordinator or another attach that names the catalog
    differently could not read the view. The body now names the warehouse
    (`<warehouse>.ns.t`), which every reader resolves, and `SHOW CREATE VIEW`
    maps it back to the attach name.

- A view that references itself fails instead of recursing

    `CREATE OR REPLACE VIEW v AS SELECT * FROM v`, or a longer cycle through
    other views, recursed on read on both the coordinator and the embedded
    engine. Planning a view now tracks the views already being planned and
    fails with `view w.ns.v references itself through w.ns.v -> w.ns.v`, and
    a chain deeper than 32 views fails too.

- A predicate pushed to a worker is no longer dropped whole when one conjunct calls a function (#863)

    The worker decoded the pushed predicate against an empty function
    registry, so any function call failed the decode and the worker shipped
    every row, including for the plain conjuncts next to it. The worker now
    decodes against its own session, and the coordinator leaves out only the
    conjuncts the worker cannot decode. Results were never wrong: the
    coordinator filters again.

- Paths that only handled `Utf8` strings now accept `Utf8View`, found while
  switching the scan default:
    - a partial mask (`MASK_SHOW_LAST_4` and friends) on a `Utf8View` column
      returned NULL instead of the masked value
    - manifest min/max file pruning skipped every `Utf8View` and `LargeUtf8`
      string column
    - z-order compaction refused a `Utf8View` or `BinaryView` sort column
    - `date_parse`, `json_format`, `codepoint` and string `contains` failed on
      a `Utf8View` column; array `contains` never matched a string literal
      against `Utf8View` items

- `SHOW CREATE TABLE` printed no `TBLPROPERTIES` for a table outside the config default catalog

    The properties were read from the config default's catalog, so `SHOW CREATE TABLE sales_wh.ns.t` (or `ns.t` under `USE sales_wh.ns`) found no table, or a same-named table in the default catalog, and printed its properties. `SHOW SCHEMAS` / `SHOW TABLES` with no `FROM` under a session default other than the config default read the config default the same way, as did time travel and `SHOW STATS` / `ANALYZE` on a 2-part name. All now resolve the session's catalog by name. A session default that config and Polaris cannot build (a Hive root, an ATTACHed catalog) keeps the old answer.

- `expire_snapshots` now evicts the table from the coordinator's table cache after its commit, so the next query does not plan against expired snapshots

- CTAS from Parquet with `timestamp[ms]` or `timestamp[s]` columns failed with "Unsupported Arrow data type: Timestamp(ms)"

    Iceberg stores timestamps in microseconds (nanoseconds only in format
    version 3), so the table schema now widens second and millisecond
    timestamps to microseconds, on the coordinator write path and in embedded
    `CREATE TABLE ... AS SELECT`. Nanosecond timestamps are narrowed to
    microseconds below format version 3, as before.

- Nested shredded variants read back every value (#870)

    A shredded variant inside a struct, list or map lost its `typed_value` on
    read, so the shredded fields came back missing. The coordinator and the
    workers now fold the nested `typed_value` back into the variant, as they
    already did for a top-level column.

- Data-file writes honour `write.parquet.row-group-size-bytes` (#870)

    SQE's write path built its Parquet properties without the table's row
    group size, so every file got the parquet-rs row-count cap whatever the
    table said. A positive value now caps each row group at that many bytes;
    tables without the property write as before.

- `sqe-bench --compare-trino` no longer rounds a decimal result twice when the two engines return it at different scales (#785)

    The value comparator rounded the wider side half-up to the narrower scale. A value that both engines had already rounded correctly then differed: TPC-DS q12's `revenueratio` is 1.20649747..., SQE returns 1.2064975 at scale 7, Trino 1.206497 at scale 6, and 1.2064975 re-rounds to 1.206498. Two exact numbers now match when one true value could round to both (`|a - b| < ½·10^-sa + ½·10^-sb`). At equal scales that is still exact equality, so a wrong cent is still a value diff, and so is the q58/q78 `ss_dev` mismatch.

- TPC-DS q35, q73 and q75 in the Trino compare sort deterministically

    Their ORDER BY left rows tied on every key, and the LIMIT cut through the ties, so SQE and Trino each kept different but equally valid rows. q35 and q75 now sort on the keys the TPC-DS spec lists; q73 adds `ss_ticket_number` after the spec's keys, because one customer can hold two tickets with the same count.

- The benchmark's Trino comparison checks values, not only row counts (#785)

    A query that returned the right number of rows with a wrong value was reported as a match. Both engines' rows are now sorted and compared cell by cell. Integers and decimals compare exactly after rounding both sides half-up to the smaller scale, so DataFusion's `avg(decimal(7,2))` at scale 6 matches Trino's at scale 2. A float on either side compares within a relative tolerance of 1e-6. A mismatch gets the new status `ValueDiff` with the first differing cell and the count of differing rows, in the compare JSON (`value_diff`) and in the summary. It does not fail the run. On TPC-DS SF1 it flags 12 of the 99 queries and on TPCx-BB SF1 one of 10; most differ in the last digit because DataFusion truncates decimal division and casts where Trino rounds.

- `sqe-catalog` compiles without the `rest` feature again

    The writable embedded catalog needs the REST session catalog and table
    provider, so it is now built only with `rest`, like them.

- `sqe-cli -f json` prints SQL NULL as `null` instead of `""`, and the table shows `NULL` on every backend

    The Flight and embedded backends rendered a NULL cell as an empty string, so `-f json` could not tell NULL from `''` and the table showed a blank. The HTTP backend printed the text `NULL`, which a `'NULL'` string matched. The result now carries which cells are NULL: `-f json` prints `null`, the table prints `NULL`, and CSV/TSV print an empty field on all three backends (HTTP printed `NULL` there before). The embedded backend no longer swallows an Arrow formatting error into an empty result; it reports it.

- `COMMENT ON` writes to the catalog the name qualifies

    `COMMENT ON COLUMN cat.ns.t.c` and `COMMENT ON TABLE cat.ns.t` committed
    to the session's default catalog whatever `cat` named, so on any other
    catalog they failed with "Table does not exist" on a table a `SELECT` of
    the same name reads. The comment now lands in the named catalog (an
    unqualified name still resolves in the session catalog), and `DESCRIBE`
    shows it on the next statement.

- Distributed compaction plans the table once per job per worker, not once per file group

    A worker rewriting a file group loaded the table metadata, planned a
    delete-aware read of the whole table and listed every live delete file,
    then used the part of that plan covering its two or three files. Every
    group repeated it, so a job cost groups x manifests: on a 200-file table,
    planning was 393 ms of a 420 ms group. Workers now keep the pinned table,
    read plan and live delete files per (job, metadata location, snapshot,
    credentials) and share them across the job's groups, with one in-flight
    build per job. A failed build, such as a snapshot mismatch, is not cached.
    The 100-group distributed benchmark drops from 22.8 s to 2.9 s; 98 of 100
    groups reuse the plan. The cache holds four jobs and drops a job's plan
    after five idle minutes, never while a group is using it.

- A prepared statement advertises the result types its stream carries, so ADBC accepts a decimal expression's result

- `CAST(x AS DECIMAL(p,s))` to a smaller scale inside a comparison compared the unrounded value (#785)

    DataFusion's `unwrap_cast_in_comparison` dropped the cast, so `WHERE CAST(x AS DECIMAL(10,2)) = 1.23` ran as `x = 1.230` and missed 1.225, 1.226 and 1.234. A scale-reducing decimal cast now rounds through an internal `__sqe_rescale` function the optimizer leaves in place. Workers decode it in a pushed-down predicate.

- DESCRIBE and SHOW CREATE TABLE print geospatial types with their CRS

    A GEOMETRY or GEOGRAPHY column printed as its `varbinary` storage, so
    the DDL SHOW CREATE TABLE produced re-created the column as binary. Both
    now print the Spark spelling the DDL accepts back: `geometry(4326)`,
    `geometry(3857)`, `geography(4326, karney)`, and a quoted CRS such as
    `geometry('ESRI:102100')` when it has no SRID.

- SHOW CREATE TABLE output re-creates the same table on any catalog

    It always names the `format-version`, since the server default is
    configurable, and prints a table's sort order as a comment line. Keys
    the catalog owns stay out of `TBLPROPERTIES`: `write.data.path`,
    `write.metadata.path`, `write.object-storage.*`, `gc.*`,
    `history.expire.*`, `databricks.*` and `io.unitycatalog.*`. Copied
    into a new table, the paths pointed it at the old table's files.
    Retention keys set by hand are hidden too; set them on the copy again.

- A distributed scan no longer returns rows that delete files removed

    A worker reads the data files in its scan ticket with a plain Parquet
    reader, and the ticket carries no delete files, so position deletes,
    deletion vectors and equality deletes were not applied. A merge-on-read
    table read through workers returned its deleted rows. The coordinator now
    scans a snapshot that has delete manifests itself, where iceberg-rust
    applies them (`has_delete_files` in the distribution decision). Snapshots
    without delete files still go to the workers. Found by the Databricks
    Unity Catalog interop run: a deletion vector Databricks wrote into an
    SQE table was ignored.

- DELETE, UPDATE, MERGE and TRUNCATE by a caller who may read a table but not write it are refused with `ACCESS_DENIED` before any file is written (#880)

    With vended credentials Polaris answers a reader's delegated `loadTable` with read-only keys instead of a refusal, so the statement planned, wrote data or delete files and only failed at the first `PutObject`, leaving orphan files behind. On a REST catalog that vends credentials the engine now sends a commit that changes nothing first (`assert-table-uuid` + `assert-ref-snapshot-id main` with `set-snapshot-ref main` to the same snapshot; requirements only when there is no `main` or the ref moved). Polaris authorizes the update and refuses a reader with 403; for a writer nothing changes. Only a 403 refuses; any other answer logs a warning and leaves the decision to the real commit. Limits: a principal with `TABLE_WRITE_PROPERTIES` but not `TABLE_WRITE_DATA` passes the check and still fails at the object store; INSERT and CTAS are not checked.

- Embedded `ATTACH ... (TYPE iceberg_rest)` reads its data files from the store the CLI is configured for

    An ATTACH with no `S3_*` option now takes the endpoint, region, keys,
    session token and path style from `--s3-*`, `SQE_STORAGE__S3_*` or
    `AWS_*`. Before, its FileIO fell back to the ambient AWS chain and failed
    with "region is missing" against RustFS or MinIO unless the ATTACH spelled
    every setting out. An ATTACH that names any `S3_*` option still uses only
    its own options, and vended credentials still replace the keys. The
    server is unchanged: a user's ATTACH never borrows the coordinator's
    keys. New ATTACH option `S3_SESSION_TOKEN` for temporary keys. The book
    now documents the `S3_*` options.

- `sqe-cli --embedded --catalog-backend glue|s3tables` no longer writes to the shared catalog

    These catalogs were documented as read-only, but the datafusion-iceberg
    provider they were mounted through is writable: `CREATE TABLE` and
    `CREATE VIEW` created a table in Glue or S3 Tables, `DROP TABLE` dropped
    the real table, and `INSERT` committed to it. The catalog, its schemas and
    its tables are now wrapped so every write (`CREATE` / `DROP` of a table,
    view or schema, `INSERT`, `DELETE`, `UPDATE`, `TRUNCATE`) fails with
    "catalog `glue` is attached read-only; use the server for writes".
    `SELECT`, `DESCRIBE` and `SHOW TABLES` are unchanged.

- Embedded mode: `CREATE TABLE ... AS` into an Iceberg catalog, and `SHOW TABLES IN`

    In `sqe-cli --embedded`, CTAS into a `--warehouse` or attached Iceberg
    catalog failed with "register_table does not support tables with
    data". The table is now created empty from the query's schema and then
    filled by an `INSERT`. A failing `INSERT` drops the empty table again.
    `IF NOT EXISTS` skips an existing table. `CREATE OR REPLACE TABLE ... AS`
    is refused with a clear error. `SHOW TABLES {IN|FROM} [catalog.]schema
    [LIKE '...']` failed with "SHOW TABLES IN not supported" and now lists
    the tables of that schema.

- Embedded Iceberg scans use every core

    `sqe-cli --embedded` read Iceberg tables through the vendored
    `IcebergTableProvider`. That provider scans in one partition and reloads
    the table from the catalog on every scan. Base tables now read through
    `SqeTableProvider`, the coordinator's provider. The parallel-scan
    physical rules now live in `sqe-catalog` and run in embedded mode too.
    On the 10M-row engine-bench, the Iceberg geomean drops from 0.56 s to
    0.36 s, and a filtered aggregate from 0.51 s to 0.16 s. Metadata tables
    (`t$snapshots` and others) still read through the vendored provider.

- A filter on a list, struct or map column of an Iceberg table no longer fails

    `WHERE tags IS NOT NULL` on an `ARRAY` column was pushed into the Iceberg
    scan, and Iceberg cannot bind a predicate on a nested field, so the query
    failed with `DataInvalid: Accessor for Field tags not found`. Such
    filters now stay in DataFusion. The rest of the conjunction still pushes
    down.

- Embedded `INSERT` stored NULL as 0 in a `NOT NULL` column

    On the `--warehouse` catalog and on attached Iceberg catalogs,
    `INSERT ... SELECT` with a NULL, or an `INSERT` that left a `NOT NULL`
    column out of its column list, committed the row with 0 in that column.
    The vendored DataFusion Iceberg writer now refuses the batch with the
    coordinator's message, `NULL value not allowed for NOT NULL column`. A
    query into a `NOT NULL` column of a partitioned table is accepted when
    it has no NULLs, where it used to be refused at plan time.

- Embedded mode (`sqe-cli --embedded`) shares its memory pool the way the coordinator does

    The embedded engine built a `FairSpillPool`, which splits the pool, minus
    every byte held by consumers that cannot spill, evenly across all
    registered spillable consumers. An Iceberg scan's decode reservations
    cannot spill, so each aggregate partition got a small slice: the engine
    bench's q3 (150M rows, 3 GB) spilled its final aggregate 96 times, where
    the coordinator, on the same data and limit, did not spill. The embedded
    pool is now the coordinator's default: first come, first served, with the
    top 20% kept for consumers that cannot spill. Each sort partition is
    capped at its share of the spillable bytes, as in the coordinator's
    per-query pool, so the last partition of a sort to start still finds
    room. Writes in embedded mode admit a sort-on-write against
    `--memory-limit` instead of the server's 256 MB `max_query_memory`
    default. Embedded mode still has no join-fallback retry like the
    coordinator's; the bench's join query (q2) runs without spills at 3 GB.

- `EXPLAIN ANALYZE` and `EXPLAIN FULL` run under the query's memory cap and join fallback (#788)

    Both statements run the query to collect operator metrics, but they ran
    it on the session's shared pool, outside the per-query pool every SELECT
    gets. Any user could exceed `query.max_query_memory` that way, sorts had
    no per-partition share, and a join that the query completes through the
    sort-merge retry (#784) was not retried. The metrics therefore described
    a different execution from the query's: on the engine bench, a full
    `ORDER BY` of 150M rows at 3 GB completes as a query but failed as
    `EXPLAIN ANALYZE` once its merges took the whole pool. Both statements
    now run with the query's pool, sort share and join fallback, report the
    retry's plan when the fallback replans, and a memory refusal returns the
    `ResourceExhausted` error code.

- Flight SQL prepared INSERT, UPDATE and DELETE advertise their parameter types

    A prepared DML statement has no stored plan, so its `parameter_schema`
    advertised every parameter as `Utf8` and a driver bound a BIGINT column
    as a string. The statement is now planned once at prepare time to read
    the types: an INSERT's `VALUES` placeholders take the target columns'
    types, and a `WHERE col = ?` takes the column's. A statement that does
    not plan there (a MERGE) stays `Utf8`, as before. The bind of a
    prepared DML statement is still not checked against these types, so a
    client that sends `"10"` for a BIGINT column keeps working: the value is
    coerced when the statement runs.

    String and binary parameters are advertised as `Utf8` / `Binary`, never
    as the `Utf8View` / `BinaryView` the planner uses, for every prepared
    statement.

- A bare `FROM t` returns every column instead of "0 rows"

    sqlparser reads DuckDB's `FROM t` as a SELECT with an empty projection,
    and DataFusion planned zero output columns, so every client printed
    "0 rows". The SQL front door now rewrites it to `SELECT * FROM t`, in
    CTEs, subqueries, set-operation branches and `INSERT ... FROM t` too,
    on every protocol. `FROM t SELECT a` already worked. A `WHERE` after a
    bare `FROM t` still does not parse.

- A worker scan of a table another engine wrote no longer fails on its BINARY or geospatial columns (#863)

    A Parquet file without an Arrow schema (Spark, Trino) decodes BINARY and
    GEOMETRY / GEOGRAPHY WKB as `Binary`, where SQE plans the column as
    `LargeBinary`. The coordinator's own scan widened the column; a batch
    streamed back from a worker kept the narrow type, and the first function
    over the column failed with `Function 'encode' returned value of type
    'Utf8' while ... 'LargeUtf8'` was promised. The coordinator now rebuilds
    every worker batch in the planned schema: a width change or an Iceberg
    type promotion is cast, and the GeoArrow tag is restored. A column of any
    other type is still an error.

- `SHOW TABLES` and `information_schema.tables` list base tables only for
  ATTACHed and embedded Iceberg catalogs

    Every table `t` was listed four times: `t`, `t$snapshots`,
    `t$manifests` and `t$history`, all as `BASE TABLE`. The metadata tables
    are no longer listed.

- Filters on a column promoted from `INT` to `BIGINT` (or `REAL` to `DOUBLE`) no longer drop rows from files written before the promotion, and DELETE on such a table no longer crashes

    Pruning compared the old files' narrow partition values and column bounds against the widened predicate and skipped them: after `ALTER COLUMN p SET DATA TYPE BIGINT`, `WHERE p = 2` returned nothing for rows written before the change. A DELETE that removed one of those files panicked, and once that was fixed its commit failed with "value is not compatible with type". Backports apache/iceberg-rust #3483 and two SQE vendor patches.

- Iceberg backport round 2: NaN row-group bounds no longer prune `<`/`>` filters (#3502); float values in JSON metadata read like iceberg-java (#3476); a scan with an empty projection no longer reads data columns (#3473); partition specs produced by spec evolution load (#3431) and reuse the highest matching field id (#3413); `rewrite_files` keeps the parent snapshot's properties, added files go into a manifest per partition spec, and snapshot summary totals never wrap below zero (RisingWave #261, #262, #246)

- Vendored iceberg-rust: third round of upstream correctness fixes

    Seven fixes from apache/iceberg-rust and RisingWave's fork:
    - The Parquet writer skips NaN when it tracks column min/max.
    - Nested struct fields of files written without field ids read as NULL.
    - A DELETE or rewrite of files whose partition source column was later
      dropped no longer panics while it writes the snapshot summary.
    - Partition specs whose source column was dropped pass the name check.
    - `IN` lists prune files and row groups when every value falls outside
      the bounds, on either side.
    - Manifest bounds on nested fields are ignored instead of failing the
      manifest read.
    - Writers stamp the unpartitioned spec id on the files they write.

    The IO-runtime and scan/delete perf patches follow in a separate change.
    `vendor/iceberg-rust/README.md` lists every pick.

- `information_schema.columns`, `DESCRIBE`, `SHOW COLUMNS` and `SHOW CREATE TABLE` work on Databricks Unity Catalog

    Unity Catalog lists its Delta tables in the Iceberg REST namespace and
    answers 400 ("not an Iceberg compatible table") to loading them.
    `information_schema.columns` loads every listed table and stopped at the
    first error, so one Delta table failed every column read of the catalog.
    A 400 on loading a listed name now resolves to no table, as an absent
    name does; 401, 403 and 5xx still fail. `DESCRIBE`, `SHOW COLUMNS` and
    `SHOW CREATE TABLE` read the columns of the named table alone instead
    of the whole `information_schema`, so another table that does not load
    no longer fails them, and a bare name resolves as a `SELECT` resolves
    it: in the session's default catalog and schema.

- Embedded `INSERT ... VALUES` into an `ARRAY` column, and filters on `ARRAY` columns

    On the `--warehouse` catalog and on attached Iceberg catalogs,
    `INSERT ... VALUES (1, ARRAY['a'])` failed with "column types must match
    schema types": DataFusion typed the rows against the table's list type,
    which carries the element's Iceberg field id. Embedded `INSERT` and the
    insert step of CTAS now run on the coordinator's insert handler, which
    plans the source as a plain query. A query with a predicate on a list or
    map column, such as `WHERE tags IS NOT NULL`, failed with "Accessor for
    Field tags not found"; the Iceberg scan now skips a predicate it cannot
    bind and DataFusion applies it above the scan.

- A bound parameter in `INSERT ... VALUES` or `INSERT ... SELECT ?` is typed from its target column

    The INSERT source is planned on its own, so DataFusion left a placeholder
    written straight into a column untyped: a string bound to a BIGINT
    column then failed in the write's cast, and that error quoted the value
    in the answer and in the log. The placeholder now takes the column's
    type, with or without an explicit column list, so a numeric string is
    parsed and anything else is refused before the write as
    `parameter $n: cannot convert Utf8 to Int64`, as `UPDATE ... SET c = ?`
    already was. The check is the same as for UPDATE: a value of another
    type family (an integer for a STRING column, a DATE for a TIMESTAMP)
    is refused rather than cast.

- A query on a Delta table in Databricks Unity Catalog says the table is not an Iceberg table

    Unity Catalog lists its Delta tables in the Iceberg REST namespace and
    refuses to load them as Iceberg. Since column metadata learned to skip
    those tables, a `SELECT` from one failed with "table not found" while
    `SHOW TABLES` still listed it. The error now names the table and says
    the catalog lists it but does not serve it as Iceberg. A name the
    catalog does not know still fails with "not found".

- `ORDER BY` a column the query does not select returned unordered rows

    `SELECT id + 0 AS r FROM t ORDER BY id` came back as interleaved sorted
    runs when the scan read the table as more than one partition (a table
    with several data files). The projection hides the sort column, so the
    partitions were concatenated instead of merged in order. They are now
    merged in order beneath the projection; `ORDER BY ... LIMIT` keeps its
    global cap.

- `remove_orphan_files` and the file cleanup of `expire_snapshots` work on a credential-vending catalog

    Both commit first (a table property, or the expiry) and then read or
    delete files. They did that through the table the commit returned, but a
    REST commit's response carries no storage config, so that table had only
    the catalog's own storage properties: with vended credentials and no
    static warehouse key, a deleting `remove_orphan_files` failed with
    "failed to load signing credential" and an expiry's cleanup could not
    delete. The file step now runs on a reload of the table, which vends the
    caller's credential. If another writer committed in between, the file
    step is refused with `COMMIT_CONFLICT` and nothing is deleted.

- Reads of Iceberg tables written by Snowflake (and Databricks Photon) no longer fail with "cannot skip miniblock of size 512" when a delete applies

    parquet 59.3.1 could not skip rows inside a `DELTA_BINARY_PACKED`
    miniblock wider than its skip buffer (32 values for INT32, 64 for
    INT64; apache/arrow-rs#9793). Snowflake writes 512-value miniblocks and
    Photon 256-value ones, and skipping is what a row selection does: applying
    a position delete or deletion vector, or a page-index predicate. A
    merge-on-read table from either engine therefore failed on any read that
    crossed a deleted row. arrow and parquet move to 59.3.2, which carries the
    upstream fix (apache/arrow-rs#11021, backported in #11754). A hand-encoded
    512-value page in `sqe-catalog` guards the dependency against a downgrade.

- Iceberg V3 tables whose partition spec names a field's source as `source-ids` load (#864)

    The V3 spec lets a partition field list its sources as `source-ids` instead of `source-id`. SQE only read `source-id`, so such a table failed to load. A one-element `source-ids` now reads like `source-id`.

- `PARTITIONED BY (col, ...)` with bare column names was ignored in embedded mode and on the Trino HTTP path

    `CREATE TABLE ... PARTITIONED BY (region, id)` created an unpartitioned
    table with no error. The clause parsed as a Hive partition column list,
    which the DDL handler does not read, so only transforms such as
    `bucket(4, id)` or `day(ts)` took effect. The front door now rewrites
    the clause to `PARTITION BY` for every `CREATE TABLE`, as the Flight
    path already did. `CREATE EXTERNAL TABLE` keeps the Hive form.

- `CREATE TABLE ... PARTITIONED BY (...) TBLPROPERTIES (...)` parses

    SQE rewrites `PARTITIONED BY` to `PARTITION BY` for the transform list,
    and sqlparser only takes `LOCATION`, `WITH (...)` and `TBLPROPERTIES`
    before `PARTITION BY`. The Spark and Databricks order failed with
    "found: TBLPROPERTIES". The table clauses of a `CREATE TABLE` are now put
    in the order the parser takes, and `USING iceberg` is dropped (every
    table SQE creates is an Iceberg table). Another provider, such as
    `USING delta`, still fails.
- `SHOW CREATE TABLE` shows the partition spec of an Iceberg table

    The DDL had no `PARTITIONED BY` clause, so replaying it created an
    unpartitioned table. It now renders the default partition spec with the
    transforms `CREATE TABLE` takes: identity, `year`, `month`, `day`,
    `hour`, `bucket(N, col)`, `truncate(W, col)` and `void`.

- Compaction and `rewrite_manifests` keep Puffin NDV statistics on a credential-vending catalog

    After a rewrite, the previous snapshot's statistics are carried onto the
    new snapshot. The sidecar was read and written through the table the
    commit returned, but a REST commit's response carries no storage config,
    so on a vending catalog without a static warehouse key the carry failed
    and, being best effort, dropped the statistics without an error. The
    carry now uses the `FileIO` of a fresh table load, which holds the
    caller's vended credential.

- Quack: a write the object store refused is reported as an access denial

    Over the Quack protocol the error routing read the raw error code, so a
    refused `PutObject` (built as an execution failure and only refined to
    `ACCESS_DENIED` by the error's code) reached the client as `SQE-EXEC`
    with the store's reply in full. It now routes on the refined code and
    is answered `SQE-POLICY: access denied`, like every other denial; the
    detail stays in the server log.

- The SQLite write-rig tests pass again now that Iceberg scans return Utf8View

    `feat/iceberg-string-view` made Iceberg scans read strings as Utf8View.
    The rig's `id_v_pairs` helper still required Utf8 and panicked, failing
    eleven `write_handler::tests::committing` tests on main since that merge.
    The helper now accepts both string types. Test-only; no runtime change.

- `ROLLUP`, `CUBE` and `GROUPING SETS` no longer return duplicate groups or subtotals out of order when the `WHERE` clause pins a grouped column

    `WHERE s_state = 'TN' GROUP BY ROLLUP (i_item_id, s_state)` let DataFusion treat `s_state` as constant above the rollup, though the rollup emits it as NULL in its subtotal rows. The final aggregate then assumed sorted input and emitted some groups more than once, and `ORDER BY i_item_id, s_state` sorted on `i_item_id` alone. At SF10 the q27 aggregate gave 92,435 to 94,122 rows for 87,989 groups, varying from run to run. SQE now carries apache/datafusion#24422 in `vendor/datafusion-physical-plan` until DataFusion 56 ships it.

- Iceberg scans reserve less memory, leaving more for sorts and joins

    The streaming reader now reserves 2x a read task's projected bytes instead of 4x, and data fetched ahead of decoding is capped at 10% of the memory limit (at least 64 MiB) per scan. A fetch over the cap waits instead of failing. On a 150M-row "latest row per key" query with a 3 GB limit, the sort spills 99 times instead of 165, and a plain scan peaks at 0.74 GiB instead of 1.22 GiB.

- Worker scans of files with small row groups no longer over-allocate decode buffers

    The 8192-row scan batch is now capped at the file's largest row group.
    A batch never spans row groups, so a file of 1024-row groups was decoded
    into buffers eight times larger than each batch and charged to the scan
    memory budget at that size.

- Iceberg and worker scans emit full-size batches

    The Iceberg scan and the worker's parquet reader decoded 1024-row batches, the parquet crate's default, instead of DataFusion's 8192. Every operator above the scan paid its per-batch cost eight times over. On a 150M-row `GROUP BY` the scan now produces 18 K batches instead of 146 K and the query uses 25% less CPU.

- A join against a `LIMIT`ed Hive scan can broadcast the limited side

    A Hive scan under `LIMIT` with more than one partition reads lazily
    (`LazyPartitionScanExec`) and lists nothing at plan time, so it reported
    no row count and DataFusion never broadcast it in a join. It never returns
    more than `limit` rows, and now reports that as an inexact row count. An
    integration test also pins that a join against a small `read_parquet()`
    file broadcasts the file through the coordinator's planning rules, on
    whichever side of the join the query names it.

- A small file or Hive table in a join is broadcast again instead of hash-partitioned

    The scan wrappers around `read_parquet()` and the other file readers
    (`ScopedFileScan`) and around Hive scans (`HiveScanExec`,
    `HiveLocalScanExec`) reported no statistics under DataFusion 55, which
    reads them through `statistics_from_inputs` and no longer calls
    `partition_statistics`. With no row count, DataFusion never picks a
    `CollectLeft` join, so every row of the large side was hashed across
    partitions. They now pass their input's statistics through. On the
    engine-bench `q2_join_agg` (150M sales rows joined to a 50,000-row
    products file, embedded) the query went from 4.9 s and 4.0 GiB peak to
    1.5 s and 0.14 GiB, same answer. A Hive scan under a `LIMIT` still reads
    lazily and reports no row count.

- Snowflake Horizon catalogs attach and read in embedded mode

    `ATTACH ... (TYPE iceberg_rest, ACCESS_DELEGATION 'vended-credentials')`
    sends `X-Iceberg-Access-Delegation`. Horizon and Polaris vend storage
    credentials only when asked, so without it every data read failed with
    "failed to load signing credential". The option is off by default, as in
    Trino and Spark. The coordinator already had `[catalog] access_delegation`.

    The REST catalog client now replays a request the catalog answers with 429
    Too Many Requests, up to six times, honouring `Retry-After` (capped at
    10 s). ATTACH loads at most 16 tables of a namespace at a time. Horizon
    throttled the old unbounded fan-out, and every throttled table dropped out
    of the attached catalog with only a log warning.

- Snowflake-written tables with a VARIANT or nested column read again

    Snowflake writes parquet files with no offset index on VARIANT and nested
    columns. SQE loaded the page index as required, so every read of such a
    table failed with "missing offset index", even `SELECT id`. The page index
    is now optional in the vendored Iceberg reader, the small-file scan path
    and the worker: an incomplete index is dropped and the file reads without
    page pruning.

- Writes to a `[catalogs.<name>]` catalog go to that catalog

    `INSERT`, `CREATE TABLE` and the other writes resolved a catalog-qualified
    target through the legacy `[catalog]` entry and its warehouse, so a write
    to `sf.schema.t` reached the wrong endpoint. They now use the named
    catalog's own endpoint, warehouse and auth, as reads already did.

- Creating a table in a catalog that places tables itself

    Snowflake Horizon refuses a `CREATE TABLE` that names a location (HTTP
    400). SQE sent one on every create. On that refusal it now sends the
    create again without the location and lets the catalog choose it.

- Commits to Snowflake Horizon no longer fail when they come close together

    Horizon refuses a commit that follows the previous one within about half
    a second: a 409 "concurrently modified" with no failed requirement, or a
    500 "Indeterminate result during conflict resolution check" that it never
    applied. Schema commits (ALTER TABLE) now send the same request again,
    up to four times, 500 ms apart. Data commits back off at least 500 ms on
    such a 409.

    A commit whose outcome is unknown is retried only when the table provably
    did not move: SQE waits a second, reloads the table and compares its
    metadata location with the one the commit was based on. A moved table,
    or one without a metadata location, returns the original error. Every
    write and maintenance path now keeps its written files when the outcome
    is unknown, because a commit that landed references them.

- Distributed scans of files whose column order differs from the table schema

    A worker emits a file's columns in the order the file stores them.
    Snowflake writes `ts, id, region` into a table declared `id, region, ts`,
    and a worker without a projection fill bound those columns by position:
    a distributed `SELECT id, region, ts` read `id` as NULL and `region` as
    the id. The coordinator now sends the column list and the fill on every
    scan that reads columns, `SELECT *` included, so the worker matches
    columns by field id. Only `COUNT(*)` scans go without. The coordinator
    already refuses to register a worker with an older scan-ticket version,
    so a mixed cluster fails at startup, not at query time.

- `coordinator.spill_compression` now applies to spill files

    The setting was logged at startup but never passed to DataFusion, so
    the coordinator wrote every spill file uncompressed. Each coordinator
    session now sets `datafusion.execution.spill_compression` from it:
    `lz4` (the default) writes `lz4_frame`, `zstd` writes `zstd`, `none`
    writes uncompressed.

- A write the object store refuses reports `ACCESS_DENIED`, not `EXECUTION_FAILED` (#880)

    With credential vending, a reader's `DELETE`, `UPDATE` or `MERGE` gets a
    read-only credential and fails on its first upload. The write path wrapped
    the store's reply (`PermissionDenied (persistent) ... S3Error AccessDenied`)
    in a typed `ExecutionFailed`, which no text classifier ever read, so the
    client saw an execution failure. A typed `ExecutionFailed` whose text
    carries the store's refusal (OpenDAL `PermissionDenied`, S3 `AccessDenied`)
    now reports `AccessDenied` (gRPC `PERMISSION_DENIED`, Trino
    `PERMISSION_DENIED`); an expired or invalid engine key still reports
    `StorageCredentialsUnavailable`. Other typed codes are unchanged. The
    statement is still refused only once the store says no; refusing it
    before the first file is written is part 1 of #880.

- `table_files` returns valid JSON in `partition`, `lower_bounds` and `upper_bounds`

    Bounds on date, time, timestamp, UUID and binary columns came out
    unquoted, string bounds with a `"` or `\` were not escaped, and NaN or
    infinite float bounds were bare words, so the column did not parse as
    JSON. Those bounds are now JSON strings. The `partition` column of
    `table_files` and `table_partitions` printed Rust's internal Debug form;
    it is now a JSON array in Iceberg's single-value JSON form.

- `make test-distributed` starts the native workers its distributed tests dial

    Six tests (`test_distributed_select`, the three
    `rewrite_data_files_distributed_parity` cases,
    `distributed_rewrite_wall_clock_ratio`,
    `json_variant_column_scans_on_a_worker`) failed with "worker unreachable at
    http://localhost:50052" because nothing started a worker there.
    `scripts/integration-test.sh` now starts two `sqe-server --mode worker`
    processes on `:50052` and `:50053` when `DISTRIBUTED=1`, waits until they
    accept, and stops them on exit. `make test` sets `RUST_MIN_STACK` to
    32 MiB, as CI does.

- A distributed time-travel query reads the columns of the snapshot it asks for

    The coordinator resolved a worker's columns against the table's current
    schema. After a column was renamed, or dropped and re-added under the same
    name, `FOR VERSION AS OF` an older snapshot returned NULL for those
    columns, or read the newer column, whenever the scan ran on a worker. The
    coordinator's own scan was correct. Both now use the snapshot's schema.

- A worker no longer drops rows when a filter names a renamed column's old name

    The worker bound the pushed filter to file columns by name. After
    `RENAME COLUMN name TO label` and `ADD COLUMN name`, a filter on the new
    `name` ran against the old column in older files, and `WHERE name IS NULL`
    returned no rows. The worker now matches filter columns by field id and
    skips the filter on a file that lacks the column. Files with physical
    column names, such as Databricks' `col-1`, now get row-group pruning and
    late materialization on a worker too.

- A worker filters the right column in a file with a struct column before it

    The worker's row filter found a filter column by its position among the
    file's leaf columns and read it as a top-level column. With a struct
    column earlier in the file it evaluated another column and could keep
    or drop the wrong rows.

- `ORDER BY ... LIMIT` and join dynamic filters reach the Iceberg scan again (#787)

    The parallel-scan and parallel-probe rules re-run `EnsureRequirements`,
    which rebuilds the TopK sort with a new dynamic filter. The scan kept the
    old one: nothing updated it, so it never pruned, and every scan partition
    waited 100 ms for it to seal before reading. `StarSchemaReorderRule` and
    the self-join strip orphaned join filters the same way.

    A new physical rule, `SettleDynamicFiltersRule`, runs after the
    parallel rules (coordinator and embedded). It drops scan filters that no
    plan node produces any more and re-runs DataFusion's post-optimization
    filter pushdown, so the rebuilt sort or join hands the scan a live
    filter. TopK and aggregate filters are marked progressive: the scan does
    not wait for them, and the Parquet row filter reads the current bound on
    every batch, so rows past it skip decoding the payload columns. File
    pruning at stream open does not use them yet (no bound exists then). A
    scan also no longer keeps two copies of a filter pushed twice.

    The Iceberg predicate built from a dynamic filter now converts
    `col IS [NOT] NULL`. The default descending TopK bound is
    `col IS NULL OR col > t`, and without the null arm none of it reached
    row-group pruning. Range comparisons on `FLOAT` / `DOUBLE` no longer
    convert at all: Parquet min/max statistics leave NaN out, so a row
    group holding NaN could be pruned for `x > t` while NaN sorts above
    every number. This also covers join bounds on float keys, which had
    the same hole before.

    On a 150M-row Polaris table, an integer-key `ORDER BY customer_id
    DESC|ASC LIMIT 10` decodes about 60 M rows instead of 150 M and runs in
    2.5-2.7 s instead of 3.8 s (embedded, same binary, pushdown off vs on).
    A `DOUBLE` key (`ORDER BY price LIMIT 10`) still decodes every row; it
    gets the removed 840 ms filter wait and a TopK fed about 90 K rows
    instead of 150 M.

    Joins that `StarSchemaReorderRule` reorders now get dynamic filters,
    which they lost before. `DistributedScanExec` (worker scans) is not
    covered yet.

- TPCBB click and review item keys stay inside the TPC-DS item table above SF1 (#785)

    `web_clickstreams` and `product_reviews` drew item keys from `1..=scale * 18,000`, but the TPC-DS `item` table grows sublinearly above SF1 (102,000 rows at SF10, 204,000 at SF100). Above SF1 most keys had no item row: about 43% at SF10 and 89% at SF100. The item joins in q01, q03 and q04 silently lost those rows. Both generators now use the item table's row count. Data at SF1 and below is unchanged. SF10 and larger TPCBB datasets must be regenerated, and their q01, q03 and q04 now match about 1.8 times as many click and review rows at SF10 and 9 times as many at SF100, so those queries get slower than in earlier results.

- TPC-DS `q64` returns rows on generated data at every scale (#785)

    `q64` needs one item, priced 65 to 74 in one of six colours, that a store sold and had returned in both 1999 and 2000, that also sits in the catalog sales whose list price beats twice their refunds, and that was sold under a demographic whose marital status differs from the buyer's current one. About five such pairs exist at SF1 on random data, and our seed had none, so the query came back empty on both SQE and Trino (official SF1: 2 rows). The generator now plants that coincidence like the `q17`, `q24`, `q25` and `q29` ones: item 6, store tickets 7 and 8 at store 1, customer 7, and catalog order 7 with a small return. TPC-DS data must be regenerated.

- The TPC-DS generator writes money and rate columns as the spec's `DECIMAL`, not `DOUBLE`, and TPCBB click keys join their dimension tables (#785)

    All 80 decimal columns of the TPC-DS schema were `Float64`. They now have the spec types from `benchmarks/schemas/tpcds.sql`: money as `DECIMAL(7,2)`, GMT offsets and tax rates as `DECIMAL(5,2)`, `p_cost` as `DECIMAL(15,2)`. Sums no longer depend on summation order, and queries get the same result types as on Trino or Spark. Prices are rounded to cents before the extended amounts are derived, so `ext_sales_price = sales_price * quantity` and `net_paid_inc_tax = net_paid + ext_tax` hold exactly. `ext_tax` is now the tax on the whole line instead of on one unit. The store tax column is renamed `s_tax_precentage`, the spelling in the spec. TPCBB drew `wcs_web_page_sk` from `SF x 2,040` keys, where `web_page` has 60 rows at SF1, and `wcs_click_date_sk` from `SF x 73,049` keys, beyond `date_dim` from SF2 up. Both now come from the TPC-DS tables, with click dates in the 1998-2003 sales window. Data generated before this change must be regenerated, and TPC-DS and TPCBB results from older data are not comparable with newer ones. The `sqe-bench` result comparator no longer treats `100` and `1` as equal: it trims trailing zeros only after a decimal point.

- TPC-DS dimension tables have the official row counts above SF1, and generated keys cover their whole dimension table (#785)

    `customer`, `customer_address`, `store`, `web_site`, `web_page`, `promotion`, `reason`, `call_center` and `catalog_page` grew linearly with the scale factor, where dsdgen grows them much more slowly: at SF10 the generator wrote 1M customers instead of 500,000 and 600 web pages instead of 200, and at SF100 10M customers instead of 2M. They now follow the official counts at every published scale from SF10 to SF100,000, interpolated between them as dsdgen does. `item` and `warehouse` gained the points above SF1,000, where they used to stay flat. Promotions drew their item from the first 18,000 items at every scale, and catalog sales and returns drew their catalog page from a fixed 11,718. Both now use the dimension's row count. Exclusive ranges never drew the last ship mode, household demographic, date, item class, manufacturer, store market or birth month, so `q18`'s `c_birth_month IN (..., 12, ...)` never matched a December birthday. TPCBB click and review users are now TPC-DS customer keys at every scale. Data at SF0.01 to SF1 keeps its row counts but has new values, so it must be regenerated too.

- SQE reads a `timestamptz` column that Databricks or Spark wrote

    A Parquet file without an Arrow schema decodes a UTC-adjusted timestamp
    as `Timestamp(us, "UTC")`, where SQE plans the column as `"+00:00"`. The
    scan refused the batch with `column types must match schema types`. Both
    labels hold UTC instants, so the scan now relabels the column.

- A copy-on-write DELETE, UPDATE, MERGE, INSERT OVERWRITE or truncate commits an `overwrite` snapshot, not a `replace`

    `replace` means the data did not change (compaction). Incremental readers,
    such as Spark streaming and Databricks, skip those snapshots, so they
    missed the rows SQE deleted or changed. Compaction still commits
    `replace`.

- ATTACH of an Iceberg REST catalog no longer fails on one table that does not load

    A Unity Catalog namespace also lists its Delta tables, and loading one
    answers 400 `not an Iceberg compatible table`. The attached catalog now
    skips such a table with a warning; the other tables stay readable. The
    vendored `datafusion-iceberg` carries this as an SQE patch.

- A view body plans like the statement that reads it (ai-portal-data#357, #359)

    An Iceberg view resolved unqualified names in schema `default`, whatever
    its version's `default-namespace` said, and SQE recorded the view's own
    namespace there rather than the schema the body was written in. A view
    created under `USE cat.staging` over `orders` therefore failed or read
    `default.orders`. SQE now records the creating session's schema as
    `default-namespace` and plans the body in it; the policy rewriter
    qualifies the body's scans with the same schema, so it governs the table
    the view actually reads.

    The body also planned in a bare DataFusion context: `year()`, `if()`
    and the other Trino functions, the JSON, variant and geo functions were
    unknown, lambdas did not parse, and `0.06` was a `DOUBLE` where a query
    has a `DECIMAL`. A view body now plans with the statement's parser
    dialect, session options and function set, shared through
    `session_tuning::register_engine_functions`.

    A view SQE created before this change recorded its own namespace, so its
    unqualified names now resolve there rather than in `default`. Recreate
    or qualify such a view if its body meant a table in `default`.

- Distributed scans no longer fail on files written with older column types

    Since workers bind pushed predicates by field id, a predicate typed by
    the table schema met the file's own types: an `int` column since
    promoted to `bigint`, or a timestamptz the file labels `UTC` where the
    plan says `+00:00`. The comparison failed at evaluation and the whole
    scan errored. Workers now coerce the predicate against the file's
    types before binding it.

- No "Invalid scan task signature" errors right after a coordinator restart

    A restarted coordinator signs scan tickets with a new key, and the
    worker learns that key from its next heartbeat. The health check
    marked the worker ready before then. Workers now name the ticket key
    they hold in the health check reply, and the coordinator waits until
    it is its own key before it sends scans there. A worker that stays on
    another coordinator's key for more than a minute is logged as a warning.

- `make test-distributed` without a filter no longer aborts before the distributed tests

    The debug-only stack-overflow repros are now skipped in the distributed
    run as well.

- A distributed scan reads a `timestamptz` column that Databricks, Spark or pyarrow wrote

    A worker decodes such a column as `Timestamp(us, "UTC")`, where the plan
    says `"+00:00"`. The coordinator refused the worker's batch with `not a
    width change or type promotion`, so the query failed whenever the scan
    was distributed. Both labels hold UTC instants; the coordinator now
    relabels the column, as the local scan does since the Unity Catalog
    interop fix. Another time unit is still refused.

- The write-access check from #880 now covers INSERT, streaming ingest and every DELETE / UPDATE / MERGE path, runs on every REST catalog, and refuses a caller whose vended keys are read-only even when the catalog lets the commit through

    The first version ran only in the DELETE / UPDATE / MERGE dispatchers (not on their fallback paths, not on INSERT or ingest) and only with vended credentials, and a principal with `TABLE_WRITE_PROPERTIES` but not `TABLE_WRITE_DATA` passed it and still failed at the first `PutObject`. Every write handler now asks twice, as the caller, right after it loads the target. First the catalog, on every REST catalog: a commit setting `main` to the snapshot it already holds, guarded by an `assert-table-uuid` that can never match, so a compliant catalog authorizes the update, answers a reader 403 and a writer 409, and commits nothing. Then, when the catalog vends credentials, the object store: an empty object is written and deleted under the table's data path with the vended keys. Only a refusal refuses; any other answer logs a warning and the real commit decides. A pass is remembered for 60 seconds per token and table; a grant revoked inside that window is still refused by the real commit.

- `clipboard-win` 5.4.1, which was yanked, is now 5.4.3

    `cargo deny` warned about the yanked crate. It comes in only through
    `rustyline` in `sqe-cli` (Windows clipboard support). Lockfile change only.

- The Hive Metastore compose stack turns healthy (#866)

    Its healthcheck read from the Thrift port, and a Thrift server never speaks first, so every probe hung until it timed out and `docker compose up --wait` never returned. The probe now only opens the port.

- The join-fallback rerun test no longer races a slow CI runner

    `a_query_refused_by_a_full_pool_reruns_once_there_is_room` released the
    other query's memory 300 ms after the start. When the first attempt
    reached its reservation later than that, nothing was refused and the
    test failed with "the query ran again". The memory is now released
    after the query was refused and holds the rerun gate.

### Security

- Prepared statements bind their values into the plan on every path; no value becomes SQL text (finding 406)

    Trino `EXECUTE name USING ...`, Flight SQL prepared DML and DDL, and the
    re-plan of a prepared query whose vended credentials expired used to
    splice each value into the statement as a literal. They now plan the
    statement with `$1..$N` markers and bind typed values with DataFusion's
    `with_param_values`, as Flight SQL prepared queries already did. Every
    plan a write derives (a MERGE source, an UPDATE or DELETE filter, the
    partition pruning of a DELETE) binds the same values, before policy
    enforcement, so Ranger masks and row filters apply as they do to
    literal SQL. The query log, audit and lineage record the statement with
    its markers. A value whose type does not fit its placeholder is refused
    before execution, naming the position and types but not the value; a
    placeholder assigned in `UPDATE ... SET` or a MERGE clause takes the
    target column's type. `substitute_placeholders` and `render_bound_sql`
    are removed. Results of bound statements are not cached. Limits: a
    DataFusion execution error can still quote a value (a placeholder in a
    position DataFusion does not type, then a failing cast), and Trino
    `EXECUTE` of a template with markers in DDL (`DEFAULT`, table
    properties) now fails where text substitution ran it.

- zstd runs the 0.14.3 code on zstd-safe 8.2.0, which fixes RUSTSEC-2026-0391 and RUSTSEC-2026-0395 to 0406

    arrow/parquet 59, DataFusion 55 and apache-avro require zstd ^0.13. That
    line pulled in zstd-safe 7.3.0, which carries the unsoundness advisories
    (use-after-free, double free, uninitialized memory), and zstd 0.13.3
    carried the reused-context leak. `vendor/zstd` is zstd 0.14.3 as
    published, labeled 0.13.4 and patched in with `[patch.crates-io]`. 0.14
    only adds API over 0.13, so the callers build unchanged. cargo-audit
    still matches the 0.13.4 label against RUSTSEC-2026-0391; that one ignore
    is recorded with a review date. Drop the patch when DataFusion 56 moves
    to arrow 60.

## [0.52.0] — 2026-10-23

### Added

- `[metrics.audit] omit_query_text` and `omit_actor_identity` keep the SQL text, the actor email and the roles out of the audit log

    With `omit_query_text = true` no native or OCSF record holds statement text: `query_hash`, `statement_type` and the text's byte length (`query.text_len`, OCSF `unmapped.query_text_len`) stay. The legacy path for secret-bearing statements honours it too. `omit_actor_identity = true` drops the actor's `email` and `roles` and keeps the username and subject. Both apply before the record is chained, so the chain verifies and OCSF `metadata.uid` still equals the native `integrity.hash`. Both default to false.

- `delete_ratio_threshold`: compaction rewrites a data file once its deleted rows reach a share of its rows

    `CALL system.rewrite_data_files(..., delete_ratio_threshold => 0.3)`,
    `[maintenance.compaction] delete_ratio_threshold` and the table property
    `sqe.maintenance.compaction.delete-ratio-threshold` mark a data file as
    delete-heavy when its deleted rows are at least that share of its rows.
    On a format-version 3 table each data file has at most one deletion
    vector, so `delete_file_threshold` (a count of delete files) never passes
    1 there; the share counts the deletion vector's cardinality, and V2
    position delete files written for one data file. Equality deletes are not
    counted. A file meeting either threshold is rewritten, and `table_health`
    reports both in `delete_heavy_files`. Off by default; the value must be
    greater than 0 and at most 1.

- `DROP POLICY [IF EXISTS] ON TABLE <t> FROM USER | ROLE | GROUP <name>` removes one grantee's column masks and row filter on a table

    Masks and row filters written by `GRANT SELECT ... MASKED WITH / ROWS WHERE` belong to the grantee and the table. `REVOKE` leaves them, because the grantee may still read the table another way. A later plain `GRANT SELECT` therefore reads through them again. This statement is the explicit way to remove them. It is admin-only and leaves the privilege and other grantees' items alone. It edits only the `sqe-grant-*` policies SQE created, deleting one that ends up with no items. A mask or filter policy written by hand in Ranger is never edited, even if it names the grantee.

- `CALL system.drop_table(table => 'ns.t', purge => true)` deletes the table's files (#836)

    It used to return "not yet implemented". After the catalog drop, SQE
    deletes everything under the table's location with the caller's own
    storage credentials, synchronously, and writes an `AdminDdl` audit
    event. It does not use the REST catalog's purge flag, which in Polaris
    needs `DROP_WITH_PURGE_ENABLED` and deletes later with the catalog's
    credentials. Before dropping anything it refuses when `gc.enabled` is
    false, the location is a bucket root, a write path or the metadata file
    sits outside the location, or another table in the catalog shares the
    location (for example a second identifier from `register_table`). The
    result gains a `purge` column; `status` is `dropped` or `purged`. SQL
    `DROP TABLE ... PURGE` is unchanged.

- `GRANT SELECT ... MASKED WITH (col = expr, ...)` and `... ROWS WHERE expr` attach column masks and a row filter to a grant

    The syntax was documented but never parsed. It now writes Ranger policies on the resource service (`[policy] engine = "ranger"`). Ranger allows one mask policy per column and one row-filter policy per table, so each grantee gets its own item in that one policy. A repeated GRANT replaces that grantee's item and puts it first. `REVOKE` leaves the masks and row filter in place: the grantee may still read the table through a wider grant, and lifting the mask would show it the real values. Admin-only, `SELECT` without a column list, one schema-qualified table, one grantee. Ranger policies written by hand with wildcards or value lists are never edited.

- Read Iceberg V3 GEOMETRY / GEOGRAPHY columns (#863)

    The vendored iceberg-rust gains the upstream geospatial types (apache
    `697abcee`) and the read support from apache/iceberg-rust #3341. A
    geospatial column reads as WKB bytes (Arrow `LargeBinary` tagged
    `geoarrow.wkb`); `information_schema` reports it as `varbinary` with
    `udt_name` `geometry` / `geography`. Verified against a table written by
    Spark 4.1 + Iceberg 1.12. A predicate on a geospatial column is never
    pushed into the scan (no bounding-box pruning). Writes into a table with a
    geospatial column fail with `NOT_SUPPORTED`, and `CREATE TABLE` with a
    `GEOMETRY` column is still refused. Matrix 150/162 -> 152/162 (93.8%).

- `ALTER TABLE ... SET | DROP IDENTIFIER FIELDS`: SQE can declare an Iceberg table's row key itself

    Merge-on-read UPDATE and MERGE write equality deletes only on a table with identifier fields; without them they fall back to copy-on-write. SQE had no way to declare them, so a table needed Spark first, and the `write.identifier-field-ids` / `identifier_field_ids` table properties some tests used were never read: those tests ran copy-on-write. The new statement takes Spark's syntax (parentheses optional, `s.x` for a struct member), commits a new schema with the same fields, and reuses an existing schema when the set returns to an earlier one. A nullable, floating-point or unknown column is refused, and so is a DROP of a column that is not an identifier field. The four tests that set the dead property now use the DDL and assert `added-equality-delete-files`.

- `ALTER COLUMN ... SET DATA TYPE` promotes a list element or a map value (#869)

    A nested field is named with a dotted path: `l.element` for a list
    element, `m.value` for a map value, and the path can continue into a
    struct inside them (`m.value.f`). Field ids are kept, files written
    before the change read as the new type in SQE and in Spark, and a map
    key is refused because Iceberg never lets it change type.

- `ALTER COLUMN s.a SET DATA TYPE` promotes a struct member (#859)

    A dotted column path now changes the type of a field inside a struct,
    with the same promotions as a top-level column (`INT` to `BIGINT`,
    `REAL` to `DOUBLE`, a wider `DECIMAL` precision, `UNKNOWN` to any
    primitive type). The member keeps its Iceberg field id, so rows written
    before the change read as the new type in SQE and in Spark. A list
    element or map value cannot be changed yet.

- Shredded variant writes with `write.parquet.shred-variants` (#858)

    A table that sets `write.parquet.shred-variants = true` now gets
    shredded variant columns, as Spark and Iceberg Java write them. Each
    data file infers its shredding from its first batch: object fields with
    one integer, double, string, boolean or date type in every row (also in
    nested objects, at most 64), or the whole value when every row is one
    such type, go to `typed_value`. A row that is not an object, or whose
    field has another type, is written to the residual `value`, so no value
    changes type. Spark 4.1 + Iceberg
    1.12 reads the files, and `rewrite_data_files` keeps the shredding.
    Only top-level variant columns are shredded, and reads still unshred.

- `VARIANT` columns (Iceberg V3) (#849)

    `CREATE TABLE t (id BIGINT, v VARIANT)` creates a format-version 3
    table with an Iceberg variant column, as do CTAS from a variant column
    and `CREATE TABLE ... LIKE`. A string written to the column is parsed
    as JSON (`'{"a": 1}'` is an object, `'"text"'` a JSON string); invalid
    JSON fails the write rather than storing NULL. Values read back as JSON
    text: the Trino protocol types the column `json`, Flight SQL returns a
    string, and `DESCRIBE` / `information_schema` report `variant`.
    `ALTER TABLE ... ADD COLUMN v VARIANT` is refused on a V2 table.
    Existing JSON-as-string columns are not converted; Iceberg does not
    allow evolving `string` to `variant`, so copy them with
    `INSERT INTO <variant table> SELECT ...`.

- `JSON` columns are Iceberg variants on format-version 3 tables (#849)

    On a V3 table a `JSON` column, also inside `STRUCT` / `ROW`, is stored
    as `VARIANT`; on a V1 / V2 table it stays a string. `CREATE TABLE` is
    V3 when it has a V3-only column, when it asks for it with
    `WITH ('format-version' = '3')`, Trino's `WITH (format_version = 3)` or
    `TBLPROPERTIES`, or when `default_table_format_version = 3`.
    `ALTER TABLE ... ADD COLUMN c JSON` on a V3 table adds a variant. The
    `json*` functions (`json_extract`,
    `json_extract_scalar`, `json_get_*`, ...) take a variant as its JSON
    text, so queries read a V3 variant column like a V2 string column.

- Table maintenance as the table's writer, a dry run and age floor for `remove_orphan_files`, session-catalog and nested-namespace table names in `CALL`

    `expire_snapshots` no longer needs an admin role. It is a table write: SQE lets it through unless the session is explicitly read-only, and the real gate is the catalog commit made with the caller's own token, so a reader's call fails and leaves every snapshot in place. A role name that looks read-only is only a heuristic. `remove_orphan_files(..., dry_run => true)` lists the files it would delete (`action = 'would_delete'`) and deletes nothing; it needs read access only. A deleting `remove_orphan_files` stays admin, because it deletes from storage with no commit for the catalog to refuse, and it now refuses an `older_than` newer than `now - [maintenance].orphan_min_age_secs` (default 86400, one day). A table name without a catalog in a `CALL` resolves in the session's catalog (`X-Trino-Catalog`, the Flight SQL catalog), as a `SELECT` does, instead of the configured default warehouse. A name with four or more parts is a catalog, a nested namespace and a table: `cat.a.b.t` is table `t` in namespace `a.b`. The maintenance scheduler also keeps nested namespaces, where it used to read `a.b.t` as catalog `a`.

- Trino `/v1/statement` reports `physicalInputBytes` and `processedBytes`

    The last page of a statement now carries the bytes it read: `physicalInputBytes` is what the scans fetched from storage (Parquet footers, pages and delete files), and `processedBytes` is the decoded size of the rows the scans produced. Earlier pages and statements without a table scan report 0. A scan that runs on workers reports the file bytes its fragments were assigned as `physicalInputBytes`, not the bytes the workers fetched, so a projection or row-group pruning on a worker is not reflected.

- `variant_get(v, '$.path', 'type')` and `try_variant_get` read a typed field of a VARIANT column (#857)

    The field is read straight from the variant encoding with arrow's `variant_get` kernel, not through the value's JSON text as the `json*` functions do. The path is `$` followed by `.field`, `['field']` or `[index]` steps. The type is a Spark/SQL name (`int`, `bigint`, `double`, `decimal(p,s)`, `string`, `date`, `timestamp`, ...); without one the result is a variant. A missing path is NULL. A value that does not convert is an error for `variant_get` and NULL for `try_variant_get`, as in Spark. `rewrite_data_files` on a variant table is now covered by a test and keeps every value. Iceberg matrix `variant-type:v3` moves to full (148/162).

- SQE Playground: DataFusion compiled to WebAssembly, running SQL in a browser tab with no server

    `playground/` reads parquet and CSV over HTTP or S3 and copy-on-write Iceberg tables from a `metadata.json` URL, with a hand-written Iceberg read path because iceberg-rust cannot build for wasm32. Results stop at 2,000 rows and the scan is cancelled there, so `SELECT *` without a `LIMIT` on a large remote file returns at once. The crate is outside the cargo workspace and no CI job builds it, though its lockfile is in the SBOM and the license gate (its license comes from `playground/Cargo.toml` via `AIKIDO_SBOM_LICENSE_MANIFESTS`); `playground/README.md` has the build, the tests and the CORS requirements a data host must meet.

- `query.max_cartesian_rows` refuses a read whose cross join or nested-loop join would compare more row pairs than the cap (#755)

    Every join runs on the coordinator, which all tenants share. Memory
    admission bounds a join's build side, but a cross join or a join with
    no equal-key condition can hold a core until the query timeout. The new
    `CartesianAdmissionRule` multiplies the two inputs' row-count statistics
    at plan time and refuses the query with a resource error that names the
    cap, never the estimates. Default 10,000,000,000; an input without
    statistics is admitted; `0` turns the gate off. Equi-joins, aggregations
    and the write path are not gated.

- Integration tests for file table functions under a staging-only prefix

    `read_csv` and `read_json` read a workspace's staging path with the `[storage]` key under `allow_inline_credentials = false`, and the same file outside `allowed_object_store_prefixes` is an error that names the setting, never 0 rows (`read_parquet` was already covered). A Ranger test pins how row filters reach file table functions: by the scan name (`read_csv()`), not the path, so a filter on `read_csv()` applies to every CSV file the user reads and not to the same rows read with `read_json`.

- Iceberg V3 `unknown` columns

    `CREATE TABLE t (id INT, u UNKNOWN)` (or Spark's spelling, `VOID`)
    declares an all-NULL column of the V3 `unknown` type, and
    `ALTER TABLE ... ALTER COLUMN u SET DATA TYPE <type>` promotes it.
    SQE reads a Spark-written `VOID` column as NULLs, and files written
    before a promotion read typed NULLs. As the spec requires, an unknown
    column is never written to a data file, so Spark reads SQE's files.
    An unknown field nested in a struct, list or map is not supported yet:
    SQE refuses to write one.

- Reading shredded Iceberg V3 variants

    Spark with `write.parquet.shred-variants=true` stores a variant with a
    `typed_value` group beside `value`. SQE now folds it back into the
    variant on every read path (coordinator direct read, the iceberg-rust
    reader and workers), so a shredded table reads the same JSON text as an
    unshredded one. Variant manifest bounds no longer fail manifest loading.
    SQE still writes unshredded variants.

- The embedded `sqe-cli` passes a variant to the `json*` functions as its
  JSON text, as the coordinator does, so `json_get_int(doc, ...)` works on a
  V3 `JSON` column there too (#849)

- Audit log rotation that keeps the hash chain (#838)

    `[metrics.audit] max_file_bytes` rotates the audit file, and the OCSF
    file with it, to `<audit_log_path>.<generation>` once either reaches the
    size. The first record of the new file chains to the last record of the
    rotated one, and a restart on a still-empty file resumes from the newest
    rotated file instead of starting over at genesis. A torn active file
    still opens a `BROKEN:` segment. `max_files` deletes the oldest rotated
    generations. `sqe-server --verify-audit <audit_log_path>` now verifies
    every generation in order and fails if one does not chain to the one
    before it. Rotation is on by default: `max_file_bytes` is 256 MiB and
    `max_files` is `0` (keep every rotated file), so existing deployments
    start seeing `audit.jsonl.00000001`, ... next to the active file. A
    shipper tailing `audit.jsonl` by name keeps working; one that holds the
    file open must follow renames. `max_file_bytes = 0` restores the old
    single growing file. Rotated files are deleted only when the audit
    volume drops below `min_free_bytes` (default 1 GiB): oldest first, never
    the newest, each deletion logged as an error and recorded in the chain
    as a `maintenance` / `PRUNED` record.

### Changed

- Debug builds are ~2x faster: incremental compilation is off and there is one canonical dev command

    `incremental = false` in `[profile.dev]` and `[profile.test]`. An edit in `sqe-core` recompiles ~15 crates from scratch, so the incremental cache never amortises its own bookkeeping: measured on an M3 Pro (2026-10-19, DataFusion 55.2), `sqe-core` -> `sqe-server` is 1m21 instead of 2m50, and a leaf edit in `sqe-server` is 23s instead of 32s. It also removes the 21 GB `target/debug/incremental` tree. `CARGO_INCREMENTAL=1` still turns it back on per invocation.

    Adds `cargo dev` (identical to `make dev`), `cargo dev-server`, `cargo check-server` and `make check-server`. Cargo keys artifacts on the exact feature set, so alternating between `cargo build`, `make dev` and `cargo clippy --all-features` kept a separate copy of the whole dependency graph each (86 fingerprints for `sqe-core` alone, 128 GB of `target/` on one machine). `CLAUDE.md` now documents the single dev loop.

- `make dev-fast`: opt-in rebuild loop that is ~2x faster than `make dev`

    `scripts/dev-fast.sh` (also `make dev-fast`) builds `sqe-server` on the
    nightly parallel frontend (`-Zthreads=8`) and, for the workspace crates,
    the cranelift codegen backend. Measured on an M3 Pro / 36 GB (2026-10-19,
    DataFusion 55.2), warm cache, `CARGO_INCREMENTAL=0`: a `sqe-core` edit
    takes 31-36s instead of 1m18s, a `sqe-coordinator` edit 20s, and a cold build
    2m41s instead of 4m11s. `sqe-core`, `opendal` and `ctor` stay on LLVM
    because they use `#[ctor]`, which cranelift cannot compile (`asm!` sym
    operands, plus the `section$start$`/`section$end$` Mach-O symbols it does
    not emit, which break the final link). Artifacts go to `target/fast`, so
    the stable cache in `target/debug` is untouched, and the profile overrides
    live in `.cargo/fast.toml`, which only this script loads: stable builds,
    CI and the Docker build never see the unstable `codegen-backend` key. The
    binaries are a compile-time optimisation for the inner loop only - never
    ship, release or benchmark them; `make dev` stays the reference build.

- Dependency refresh: DataFusion 55.2, arrow 59.3.1, AWS SDK and other patch releases

    DataFusion 55.1 enabled serde_json's `preserve_order` feature for the whole build and 55.2 no longer does. The workspace now enables it itself, so JSON objects keep their insertion order as before.

- CHANGELOG entries are written as `changelog.d/` fragments and folded in at release

    Merge requests no longer edit `CHANGELOG.md`; each adds
    `changelog.d/<branch-slug>.md`, and `scripts/release.sh` folds the
    fragments into `[Unreleased]` with `scripts/changelog-collect.py`. Open
    merge requests no longer conflict on the top of the `[Unreleased]` lists.

- The Iceberg matrix pages score every engine on the same rubric cells (#855)

    `scripts/render-iceberg-matrix-compare.py` reads upstream's per-platform layout, scores all 36 upstream entries on the 54 cells SQE is scored on (max 162), and pins the rubric and peer scores in `docs/evidence/iceberg-matrix-rubric.json`. `scripts/render-iceberg-matrix.py` renders from that snapshot offline: the peer table no longer mixes /162 with /189, rows follow the rubric (Deletion Vectors, Unknown Type and Google Lakehouse were missing; dropped features are gone), and every open cell is listed with its caveats. The book's score reads 150/162 (92.6%).

- The Iceberg matrix state is rescored against the current upstream rubric:
  144/162 (88.9%). Only cells that apply to a format version count, removed
  features are dropped, and deletion vectors, row lineage and unshredded
  VARIANT on V3 are new gains. The old 167/189 used a rubric that is no
  longer comparable.

- Blog: "JSON columns are variants now", on V3 variant storage, Spark interop and shredded reads

    The book no longer says shredded variant files are unsupported
    (`sql-reference/ddl.md`, `features/iceberg.md`). The dlt blog post's
    ADBC example passes `autocommit=True`, which its DML needs.

- New tables are Iceberg format-version 3 by default (#849)

    `catalog.default_table_format_version` now defaults to 3, so a plain
    `CREATE TABLE t (doc JSON)` stores a variant. Trino < 481, Spark < 4.0
    and Iceberg < 1.10 cannot read a V3 table: set
    `default_table_format_version = 2`, or create the table
    `WITH ('format-version' = '2')`, where those readers share the tables.
    Existing tables keep their version. The quickstarts and test configs
    use 3; the Spark interop stack moves to Spark 4.1 with Iceberg 1.12 and
    the Ranger quickstart's Spark 3.5 to Iceberg 1.12, both V3 readers.

- `CREATE TABLE` refuses a `format-version` other than 1, 2 or 3, and
  refuses format-version 1 or 2 on a table with a V3-only column (variant,
  nanosecond timestamp, DEFAULT) instead of creating a table whose
  properties contradict its metadata.

- Unknown lists, maps and all-unknown structs measured against Iceberg Java (#859)

    `ARRAY<UNKNOWN>`, a map with an unknown value and a struct whose members
    are all unknown can be declared and read, and SQE refuses to write a row
    to them. Iceberg Java (Spark 4.1 + Iceberg 1.12) refuses the same writes,
    because Parquet has no column for them; a test now asserts both. The
    Iceberg matrix `unknown-type` cell moves to full.

- Pre-commit hooks check Rust formatting, the supply chain, shell scripts, and clippy

    Besides gitleaks and the file checks, a commit now runs a rustfmt
    ratchet on staged `.rs` files: it fails on formatting drift that HEAD
    does not already have, so the existing drift does not block commits.
    Staging `Cargo.toml`, `Cargo.lock`, `deny.toml` or `.cargo/audit.toml`
    runs the lockfile, `cargo hakari`, `cargo deny` and `cargo audit` checks;
    a changed crate manifest also runs `cargo machete`. shellcheck runs at
    warning severity, and clippy (warnings denied) runs at pre-push.
    The whole tree passes every hook, so `make pre-commit-all`
    (`pre-commit run --all-files`, both stages) is a usable gate: the
    whitespace fixers skip generated output (benchmark reports, captured
    plans, rendered diagrams, test data, the vendored mermaid bundle).
    Re-run `pre-commit install` to add the pre-push hook.

- `DROP TABLE ... PURGE` on an Iceberg table now deletes the table's data files (#841)

    **Behaviour change.** Before, the statement removed the table from the
    catalog, left every data file in storage and reported success. It now
    runs the same purge as `CALL system.drop_table(table => ..., purge =>
    true)`: the catalog drop, then every file under the table's location.
    Like the CALL, it needs an admin role (`auth.admin_roles`, default
    `service_admin` and `catalog_admin`); a caller without one is refused
    with `AccessDenied` and nothing is dropped, so a job that ran
    `DROP TABLE ... PURGE` under a non-admin role now fails instead of
    keeping the files. It is also refused, with nothing dropped, when
    another table shares the location. `DROP TABLE` without `PURGE` is
    unchanged, the dbt-sqe adapter never sends `PURGE`, and Hive tables
    still refuse it.

- `to_iso8601` on a timestamp without a zone no longer ends in `Z`

    `to_iso8601(TIMESTAMP '2024-01-02 03:04:05')` returned
    `2024-01-02T03:04:05.000Z` and now returns `2024-01-02T03:04:05`, as
    Trino does: the `Z` claimed UTC for a value that has no zone. The
    fraction appears only when it is non-zero (`.123`, `.123456`), where
    Trino pads to the column's declared precision, so a stored
    `timestamp(6)` column still differs from Trino by its trailing zeros.
    Queries, dbt models or views that compare these strings, or expect the
    `Z`, see different text. Zoned timestamps are unchanged.

- `to_json(NULL)` returns SQL NULL instead of the text `null`

    Trino's `CAST(NULL AS JSON)` is NULL, and `CAST(x AS JSON)` is
    rewritten to `to_json(x)`, so a NULL input now stays NULL. Queries
    that compared the result with `'null'` see NULL instead. A NULL
    nested in an array, map or row is still written as `null`.

- `json_parse` and `JSON '...'` literals return Trino's canonical text

    Output is compact with object keys sorted at every level:
    `json_parse('{"b": 1, "a": 2}')` returns `{"a":2,"b":1}`, where it
    kept the input's key order. A `JSON '<text>'` literal is now read as
    `json_parse('<text>')`, so it comes back canonical too instead of
    verbatim; a malformed literal gives the text `null` (Trino raises an
    error).

- Integration tests cover Iceberg tags (create, read with FOR VERSION AS OF,
  drop) and branch writes on a format-version 3 table (#865)

- Spark 4.1 with Iceberg 1.12 now reads back what SQE's merge-on-read writes
  leave behind: V2 position deletes, V3 deletion vectors, equality deletes
  from keyed DELETE, UPDATE and MERGE on V2 and V3, and V3 row lineage. Each
  test checks the snapshot summary first, so a copy-on-write fallback cannot
  pass. The Iceberg matrix cites these tests in place of the empty stub
  tests it used to cite, and its cross-engine caveats are gone (#853, #855).

- `delete_file_threshold` above 1 no longer fires on SQE's own deletes on
  format-version 3 tables (#849)

    On V3 position deletes are deletion vectors: each data file has at most
    one, replaced on every `DELETE`. `rewrite_data_files(delete_file_threshold
    => N)` and the scheduler's `delete_file_threshold` count delete files, so
    for N > 1 they only see equality deletes. Use `rewrite_all => true` or a
    threshold of 1 on a delete-heavy V3 table.

- Light reads run while coordinator memory is red (#788)

    At red (>95% of the pool used) every statement was refused with
    "server memory is red", so `SELECT count(*) FROM nation` failed while
    heavy queries held the pool. Now `SHOW`, `DESCRIBE` and `EXPLAIN`
    (without `ANALYZE`) pass, and a read runs under the new
    `[query] pressure_admission_memory` cap (default 64MB, never above
    `max_query_memory`). A read that outgrows it fails with
    `ResourcesExhausted` naming `query.pressure_admission_memory`, and gets
    no sort-merge join retry. The per-user memory reservation is the
    reduced cap too. Every other statement (writes, DDL, procedures,
    session and transaction control) is still refused at red.
    `pressure_admission_memory = "0"` restores the old refusal.

### Removed

- The unused multi-endpoint result builder in the Flight SQL service

    `build_flight_info_distributed` and `QueryResultLocation` described
    results fetched straight from workers, but nothing called them, and
    they could never apply: workers only scan, and every join, aggregate
    and sort runs on the coordinator, so a final result lives only there.
    Results stay one stream from the coordinator (#810).

### Fixed

- `sqe-core` no longer dev-depends on `sqe-trino-functions`

    The `variant_json_args` test moved to
    `crates/sqe-trino-functions/tests/it/variant_json_args_test.rs`. The
    dependency pointed from the base crate back up at a crate that depends on
    it, so every test build of `sqe-core` also compiled `sqe-trino-functions`
    and `datafusion-functions-json`. Only the dev edge existed, so this does
    not change build times; it removes a cycle from the graph that made
    `cargo tree` and dependency tooling lie about layering.

- The license gate passes again on `ctutils` 0.4.5

    ctutils 0.4.5 (the RUSTSEC-2026-0385 fix) was published before deps.dev
    indexed it, so the license check failed with "license evidence missing"
    on main and every merge request. The shared CI pin moves to the aikido
    revision that records its reviewed license for 0.4.x (Apache-2.0 OR MIT).

- The direct Parquet read widens a `Binary` column to the table's
  `LargeBinary` (and back), for files written without an Arrow schema such as
  Spark's (#863)

- Iceberg scans reported 0 output bytes

    `IcebergScanExec` recorded only its output rows, so the audit record's `bytes_scanned`, `system.runtime.queries` and `EXPLAIN ANALYZE` showed 0 bytes for every Iceberg read. The scan now records output batches and bytes as DataFusion's own scans do.

- The license gate passes again on `allocator-api2` 0.2.21

    deps.dev has no record of the crate (it comes in through hashbrown),
    so the license check could never find its license and failed with
    "license evidence missing". The shared CI pin moves to the aikido
    revision that records its reviewed license (MIT OR Apache-2.0).

- The license gate passes again on base64, flatbuffers and lz4_flex

    deps.dev has no record of base64 0.22.1 and 0.23.1, flatbuffers
    25.12.19 or lz4_flex 0.14.0, so the license check reported "license
    evidence missing" for each. The shared CI pin moves to the aikido
    revision that records their reviewed licenses (base64: MIT OR
    Apache-2.0, flatbuffers: Apache-2.0, lz4_flex: MIT).

- Audit `flush()` returns only after the writer has rotated the file

    The audit writer acknowledged a flush before its size check ran, and kept draining queued records into the file it was about to rotate. A record logged right after `flush()` could therefore land in the old generation, so a rotated file held more than its limit. The writer now stops draining at a flush and acknowledges it after rotation. `both_format_rotates_the_ocsf_file_at_the_same_generation` failed intermittently in CI because of this.

- `make benchmark_sf<N>_trino` works under GNU make 3.81 (macOS)

    make 3.81 takes the first matching pattern rule, so the plain
    `benchmark_sf%` rule ran with scale `1_trino` and every suite failed to
    load. The `_trino` rule now comes first. `scripts/benchmark-test.sh`
    installs its cleanup as soon as the coordinator starts, so a failed
    Trino start no longer leaves a coordinator on :60051, and it stops with
    a `TRINO_PORT` hint when the Trino port is already taken.

- The Ranger quickstart's `data-seed` finishes again, and every wait in the
  access-control harnesses is bounded

    Since results moved to `nextUri` pages (#767), a Trino `POST` never
    reports `FINISHED`, so the seed's readiness probe (one `POST`, grep for
    `FINISHED`) could never pass and looped forever. Each attempt also left
    a statement holding 256 MB of the user's 1 GB budget until its 5-minute
    idle eviction, so the loop kept the seed user at the limit. The probe
    now follows `nextUri` to the end, every request has `--max-time`, and
    readiness gives up after 60 attempts with the last response.
    `make test-access-control-spark` started `spark` with its `data-seed`
    dependency despite saying it does not, and `--wait` had no timeout, so
    it hung for hours; it now starts `spark` with `--no-deps`, and every
    `docker compose up --wait` in the access-control scripts has
    `--wait-timeout`. The integration tests' `docker`, `spark-sql` and
    `trino-cli` calls run through `output_with_timeout` and fail on expiry
    instead of hanging the suite.

- `Cargo.lock` on main parses again

    The renovate merge `d7d1dea5` (2026-10-23) produced a lockfile with `borsh` 1.8.1 and `borsh-derive` 1.8.1 listed twice, the second `borsh-derive` pointing at a `syn 3.0.6` entry that does not exist. Every cargo command on main failed with "package `borsh` is specified twice in the lockfile". The stale pair is removed; `cargo metadata --locked` passes.

- A quoted DEFAULT on a non-string column no longer crashes CREATE TABLE (#865)

    `CREATE TABLE t (d DATE DEFAULT '2024-01-02')`, and the same on
    TIMESTAMP, DECIMAL, BINARY or BIGINT columns or through
    `ALTER TABLE ... ADD COLUMN`, stored the default as a string literal and
    panicked in the metadata writer. The text is now parsed as the column's
    type: timestamps take a space or `T`, timestamptz takes `Z` or no offset
    as UTC, and a decimal must fit the column's precision and scale exactly.
    A value that does not parse is an error. `DECIMAL DEFAULT 2` and
    `BINARY DEFAULT X'01ab'` are accepted.
- Binary, fixed and UUID column defaults are written on INSERT and MERGE
  INSERT instead of being refused; a MERGE on such a table no longer fails
  (#865)

- dbt-sqe reads result columns with their Arrow types and takes a list `unique_key` (portal #42)

    `run_query` and every other result dbt reads went through agate's type inference, which read a 0/1 integer column as Boolean (a model rendering it got `True`/`False`) and a string column of digits such as `"001"` as Number (`1`). The adapter now maps each column's agate type from the Arrow schema, and a repeated column name no longer drops a column. The `merge` and `delete+insert` incremental strategies took only a single-column `unique_key`: a list rendered as `['id', 'k']` into the SQL and failed to parse. Both now match on every key; a multi-key `delete+insert` deletes with `MERGE ... WHEN MATCHED THEN DELETE` inside the same transaction.

- DELETE and UPDATE accept a correlated `EXISTS` subquery in the WHERE

    `DELETE FROM t WHERE EXISTS (SELECT 1 FROM k WHERE k.id = t.id)`, its `NOT EXISTS` form and the same WHERE on UPDATE failed with "Physical plan does not support logical expression Exists". The WHERE was evaluated as an expression in a SELECT list, where DataFusion cannot decorrelate a subquery. It now runs as a WHERE clause that returns the positions of the matching rows, and UPDATE reads that verdict instead of evaluating the WHERE a second time. Row filters and column masks apply as before.

- DELETE and UPDATE with `IN (subquery)` changed the wrong rows

    Since v0.30.0 a `WHERE ... IN (SELECT ...)` or `NOT IN (SELECT ...)` in DELETE or UPDATE was evaluated through a join that returns the matched rows first, and the verdict was applied to the data file by position. `DELETE FROM t WHERE id IN (SELECT id FROM k)` with `k` holding id 2 deleted id 1, and a copy-on-write UPDATE overwrote the first row with the matched row's new values. Merge-on-read DELETE and UPDATE were affected the same way; literal `IN (...)` lists, scalar subqueries and MERGE were not. The evaluation now carries each row's position and orders by it, and fails the statement if the row count does not line up. Tables changed by such a statement on an affected release should be checked against their previous snapshot.

- `EXECUTE ... USING` binds literals only, and a negative bound value no longer opens a `--` comment

    `EXECUTE name USING ...` over the Trino HTTP API rendered any expression
    back to SQL and spliced it into the template, so a function call or a
    subquery ran as part of the statement. It now accepts numbers, strings,
    booleans, `NULL`, typed literals (`DATE '...'`, `DECIMAL '...'`,
    `TIMESTAMP '...'`), intervals and signed numbers, and refuses anything
    else naming the parameter position. Both text binders (Trino `EXECUTE`
    and Flight SQL prepared DML) put a negative value in parentheses: `1-?`
    bound to `-5` used to read `1--5`, a line comment that dropped the rest
    of the line, including any predicate after the placeholder. Flight SQL
    binds NaN and infinity as `CAST('NaN' AS DOUBLE)` instead of a bare word
    that parsed as a column name.

- ADBC Flight SQL clients no longer refuse results with lists, structs
  or constant columns with "inconsistent schema"

    The schema a Flight SQL result announces and the one it streams
    disagreed on nullability: for list items, for struct fields, and for
    constants the planner had folded. Every column of a result is now
    described as nullable on both sides, nested fields included. Map
    entries and keys stay non-null, as the Arrow spec requires. The ADBC
    driver compares the two schemas and refused the result when they
    differed.

- Arrow Flight SQL JDBC can now run `SHOW`, `DESCRIBE` and `EXPLAIN`
  through a plain `Statement`

    These statements used to announce no columns, and the driver read
    that as an update with no result set ("Statement did not return a
    result set"). They now announce their real columns. To learn the
    columns, SQE runs the statement when the client asks for its
    description, then runs it again when the client fetches the rows.
    Only read-only statements are run this way, and the audit log
    records both runs.

- ADBC Flight SQL clients no longer refuse `SELECT 1 + 1`, `SHOW`,
  `DESCRIBE` and `EXPLAIN` with "inconsistent schema"

    The schema a Flight SQL result announces now matches the one it
    streams. An unaliased expression column was announced as, for
    example, `count(*)` but streamed as `_col0`, and `SHOW`, `DESCRIBE`
    and `EXPLAIN` announced no columns while sending some. The ADBC
    driver checks the two and refused the result. Aliased queries were
    not affected. A statement whose columns are only known when it runs
    now announces no schema, and the client takes the stream's.

- Iceberg spec bloom keys are honoured on write (#856)

    `write.parquet.bloom-filter-enabled.column.<col>` and
    `write.parquet.bloom-filter-fpp.column.<col>`, the names Spark and other
    Iceberg writers set, now drive SQE's Parquet bloom filters next to SQE's
    own `write.parquet.bloom-filter-columns` / `-fpp` / `-auto`. `true` adds a
    column, `false` removes it even when auto-detection picked it, and a
    per-column fpp outside (0, 1) falls back to the table default instead of
    panicking the writer. Struct members (`s.x`) get a bloom on their nested
    Parquet path; list and map members are skipped, and
    `write.parquet.bloom-filter-max-bytes` is ignored. Before, a table
    configured by Spark silently got no blooms from SQE writes.

- Iceberg V3 `unknown` struct members are read and written (#859)

    A `STRUCT<a INT, u VOID>` column, also as a list element, used to be
    refused on write, and SQE could not read a Spark table with one. The
    parquet writer now leaves every `unknown` field out of the data file at
    any depth, as the spec requires, and the coordinator scan and the worker
    put the missing members back as NULLs. Spark 4.1 + Iceberg 1.12 reads
    SQE's rows and SQE reads Spark's. An `unknown` list element, an
    `unknown` map key or value, and a struct whose members are all
    `unknown` are still refused on write.

- Iceberg read correctness fixes from upstream iceberg-rust

    The vendored iceberg-rust picks up 18 apache fixes and 2 RisingWave
    fixes. Page-index pruning no longer drops rows for INT32/INT64
    decimals, and it now prunes FIXED_LEN_BYTE_ARRAY decimals.
    Nested struct columns added by schema evolution read as NULL, and
    evolved nested structs are matched by field id, not position.
    `<`, `<=`, `NOT IN` and `NOT STARTS_WITH` no longer match rows in files
    written before the column existed. A `NOT` predicate on a scan task
    built outside the table scan no longer prunes row groups that hold
    matching rows or aborts page-index pruning. Day transforms of pre-epoch timestamps and
    decimal and binary `truncate` literals are now correct. Float partition
    values are formatted like iceberg-java. UUID columns round-trip and
    carry the Arrow `arrow.uuid` extension, so Flight SQL clients such as
    pyarrow return UUID values instead of 16 raw bytes.
    Snapshot summaries count delete files the delete filter dropped.

- `ALTER COLUMN ... SET DATA TYPE` refuses type changes Iceberg does not allow (#859)

    Before, any type change was committed: `VARCHAR` to `INT`, `BIGINT` to
    `INT` or a narrower `DECIMAL` went through, and every later scan of the
    table failed because the data files keep the old type. Only the spec's
    promotions are accepted now: `INT` to `BIGINT`, `REAL` to `DOUBLE`, a
    `DECIMAL` to a wider precision with the same scale, and `UNKNOWN` to any
    primitive type. A struct, list or map column, or a nested target type, is
    refused with a message instead of "Field id not found".

- A table read fails after `ALTER COLUMN ... SET DATA TYPE DOUBLE` or a wider `DECIMAL` (#859)

    Data files written before the change keep the old type, and the scan
    widened only `INT` to `BIGINT`. A `REAL` column promoted to `DOUBLE`, or
    a `DECIMAL` promoted to a wider precision, failed every later query with
    "failed to conform scan batch". Older files now read as the new type.

- A cold or disabled metadata cache no longer refuses CDC incremental reads with "tag state unknown" (#844)

    #842 read column tags off the Iceberg table planning loaded, but an
    incremental read plans through its own provider, so it still fell back
    to the metadata cache and was refused on a miss or with
    `catalog.metadata_cache_ttl_secs = 0`. The incremental provider now
    carries the table's properties. One built without them still falls back
    to the cache, never to "untagged".

- `FOR INCREMENTAL BETWEEN SNAPSHOT` resolves table names like a plain read (#845)

    A catalog-qualified name (`catalog.namespace.table`) now reads that
    catalog's table, a one-part name uses the session's default schema, and
    a name that is not an Iceberg table is refused.

- `FOR INCREMENTAL BETWEEN SNAPSHOT` refused valid ranges about half the time

    The start and end snapshots were ordered by comparing their ids, but Iceberg snapshot ids are random. When the older snapshot drew the larger id, the read failed with "start must be older than end". The order is now decided only by walking the end snapshot's parent chain: a start that is not an ancestor of the end is still refused, with "is not an ancestor".

- `information_schema.columns` reports an Iceberg `unknown` column as `unknown` (#859)

    Over Flight SQL and the embedded CLI the `data_type` column showed
    Arrow's `Null`, while `DESCRIBE`, `SHOW COLUMNS` and the Trino endpoint
    already said `unknown`. A filter such as `WHERE data_type = 'unknown'`
    matches too. Other types keep their names.

- Concurrent sessions no longer fail on a fresh JDBC (Postgres) catalog (#872)

    Each session builds its own JDBC catalog, and each build runs
    `CREATE TABLE IF NOT EXISTS` for the catalog tables. Postgres can fail
    one of two such statements racing for the same table, so the first
    concurrent queries against an empty database could error. A failed
    create is now ignored when the table exists afterwards.

- `CAST(x AS JSON)` and `to_json` embed a V3 `JSON` or `VARIANT` value as JSON (#848)

    They encoded the variant's binary storage,
    `{"metadata":"1103...","value":"0202..."}`. A variant is now written as
    its JSON value at any depth, so `CAST(ARRAY[j, j] AS JSON)` gives
    `[{"a":1},{"a":1}]` as in Trino. A JSON column on a V2 table is still a
    plain string and is still quoted.

- `typeof` returns the Trino type name (#867)

    It returned the Arrow name (`Int32`, `Utf8`); it now returns the name a
    client sees in the result metadata (`integer`, `varchar`, `decimal(5,2)`,
    `array(bigint)`). `arrow_typeof` still returns the Arrow name.

- Copy-on-write MERGE reported the size of the rewritten table as `rows_affected`

    A copy-on-write MERGE returned the number of rows it wrote, which is every row that survives the rewrite. A `WHEN MATCHED THEN DELETE` of 1 row in a 3-row table reported 2, and an update plus an insert into a 3-row table reported 4. MERGE now counts the rows its clauses claim (updated, deleted or inserted), as merge-on-read MERGE and the documentation already did. The count costs one extra COUNT pass over the merge join.

- Iceberg metadata table functions (`table_snapshots`, `table_files`, ...) answer under a tag-aware policy store again (#846)

    The policy rewriter looked up column tags for the scan under the function
    name (`table_snapshots()`), which the metadata cache never holds, so every
    call was refused with "tag state unknown", even for an admin. A metadata
    table function's output columns carry no column tags. The target table's
    tags are still applied inside the function: `table_files` and
    `table_partitions` withhold the statistics of masked or restricted
    columns, and withhold all of them when the tags are unreadable.

- Clippy passes on the 1.99 toolchain

    Ten lints new with the toolchain bump (`manual_is_multiple_of`,
    `chunks_exact` with a constant size, one argument count) are fixed.

- Shell scripts pass shellcheck at warning severity

    Unchecked `cd`s exit on failure, dead variables are removed, and
    `local x=$(...)` captures are split. The trino-compat captures keep
    their old continue-on-failure behaviour with `|| true`; the AWS
    quickstarts now stop when `aws sts get-caller-identity` fails
    instead of deploying with an empty account.

- Writes and views work on REST catalogs whose path prefix is not the warehouse name (#873)

    SQE's own REST calls (the table access check before a write, ETag
    revalidation, view DDL, schema updates) put the warehouse name in the
    URL, where the Iceberg REST spec puts the `prefix` the server returns
    from `GET /v1/config`. Polaris advertises the warehouse name, so only
    other servers broke: on Nessie every `INSERT` failed with
    "Authorization check failed for table". SQE now uses the advertised
    prefix, the same one the Iceberg client uses for reads.

- `SHOW CREATE TABLE` right after a CTAS, INSERT or ALTER lists the table's columns (#850)

    Every table commit drops the namespace's cached table list, and `SHOW CREATE TABLE` read `information_schema.columns` without refreshing that list first. The first `SHOW CREATE TABLE` after a write came back with an empty column list until some other query re-listed the namespace. It now refreshes the list before the lookup, as `SHOW COLUMNS` and `DESCRIBE` already did.

- A partitioned sort under a tight query quota no longer fails at random in its final merge (#874)

    Each query's sorts split the spillable bytes evenly between their
    buffers and merge reservations. A merge growing while it built output
    batches was refused like a buffer, but it cannot spill, so the query
    failed whenever sibling partitions had not finished yet. Merges still
    count towards the split, which leaves them room, but are no longer
    refused by it; the query quota still bounds them.

- File TVF reads reported 0 bytes, and coordinator-local scans counted their bytes twice

    `read_parquet`, `read_csv` and the other file table functions scan through DataFusion's `DataSourceExec`, which the bytes walk behind the audit record, `system.runtime.queries` and Trino's `processedBytes` did not treat as a scan. File-backed `DataSourceExec` nodes now count; in-memory sources (`VALUES`) still do not. `CoordinatorLocalScanExec` also passed its child's metrics through as its own, so a scan the coordinator ran itself was counted twice in the same walk and in `EXPLAIN ANALYZE`.

- Distributed scans reported 0 `physicalInputBytes`

    A scan that ran on workers had no `bytes_scanned` counter, so the audit record, `system.runtime.queries` and Trino's `physicalInputBytes` showed 0 fetched bytes for it. `DistributedScanExec` now counts the file bytes of each fragment it was served (the morsel's byte range, or its whole files) once the worker returns the first batch or ends an empty stream. A failed fragment counts nothing. `processedBytes` was already counted.

- A struct field reached by dot after a subscript, `items[1].sku`, is read

    DataFusion plans a dot only in the leading `t.s.a` run of a field
    access, so `items[1].sku` and `(s).a` failed with "Dot access not
    supported for non-string expr", although Trino and Spark accept both.
    The SQL front door now rewrites each such `.field` to `['field']` on
    every wire (Flight SQL, Trino HTTP, embedded, MCP). An unquoted name
    folds to lowercase; a quoted one keeps its case.

- `generate_series()` and `range()` answer under a tag-aware policy store (#847)

    Under Ranger every query over DataFusion's built-in generator table
    functions was refused with "tag state unknown": the tag gate did not
    recognise their provider. They have no table and no column tags, so the
    gate now answers them as untagged, matched by provider type. Any other
    unrecognised provider is still refused.

- A cold or disabled metadata cache no longer refuses governed Iceberg queries with "tag state unknown" (#842)

    Since #840 an unknown tag state refuses the statement. The tags were read
    from the table metadata cache, so `catalog.metadata_cache_ttl_secs = 0`
    refused every governed query, and an eviction or a commit racing the
    planning load refused single queries at random. The policy rewriter now
    reads `sqe.column-tags` from the Iceberg table that was loaded, with the
    caller's token, to plan the query. That needs no extra catalog call and
    does not depend on the cache. Hive tables, views and anything else the
    rewriter does not recognise still read their tags through the cache. An
    unparseable `sqe.column-tags` is still unknown and still refuses the
    statement.

- `CAST(x AS TIMESTAMP WITH TIME ZONE)` keeps the zone (#848)

    Sessions now run in UTC (`datafusion.execution.time_zone = '+00:00'`).
    Before, the cast returned a timestamp without a zone. `to_timestamp*` now
    returns zoned values as well, typed like an Iceberg `timestamptz` column.
    View bodies and worker sessions use the same zone. An offset in the cast
    text is applied, and the value is stored in UTC. `now()` and
    `current_timestamp` still return a timestamp without a zone.

- Trino clients receive zoned timestamps as `<local> <zone>` (#848)

    `2024-01-02 01:04:05.000000 UTC` instead of Arrow's
    `2024-01-02 01:04:05.000000Z`. The Python client splits the zone off at
    the space.

- Filters on nanosecond timestamp columns no longer fail (#848)

    A filter on a V3 `timestamp_ns` / `timestamptz_ns` column failed while
    planning ("Interval data types must be compatible ... Int64"), because
    the manifest bounds came through as Int64 column statistics. After that,
    the Iceberg pushdown failed with "Can't convert datum from timestamp type
    to timestamptz_ns type". Statistics now take the column's own type, and a
    pushed-down timestamp literal is converted to its column's unit and zone.
    A literal with a sub-microsecond part on a microsecond column is no
    longer truncated: that conjunct is left to DataFusion instead of
    pruning with a rounded value.

- A filter on a lossy `CAST(col AS ...)` no longer fails (#848)

    File pruning treated `CAST(col AS t) = x` as `col = x`, so
    `CAST(f AS INT) = 3` on a REAL column, `CAST(s AS INT) = 3` on a string
    and `CAST(ts AS DATE) = DATE '...'` failed with "Can't convert datum
    from int type to float type" and similar. Only casts that keep every
    value (integer widening, string to string, the same timestamp unit and
    zone) are pruned through now; any other cast is left to DataFusion.

- `from_iso8601_timestamp` returned NULL for any input with a zone designator

    `'2024-01-02T03:04:05Z'`, `'...+02:00'`, `'...+0200'` and `'...+02'`
    are now parsed and returned as that instant in UTC wall clock, as are
    `hh:mm` without seconds and a bare date (midnight). Input without a
    designator is read as UTC, as before.

- Clock functions in one statement read one instant

    `now()`, `current_timestamp`, `localtimestamp` and `localtime` are
    folded to the query start time, as Trino and DataFusion's own `now()`
    do. Each call used to read the clock separately, so `SELECT now(),
    current_timestamp` differed by microseconds.

- `CAST(x AS JSON)` of an array, map or row returned a quoted display string

    `CAST(ARRAY[1, 2] AS JSON)` returned `"[1, 2]"`. It now returns
    `[1,2]`, and maps, rows, decimals, doubles, dates and timestamps are
    written as Trino 476 writes them: maps as objects with sorted string
    keys, named rows as objects, decimals at their scale (`1.50`),
    doubles in Java notation (`1.0E300`, `"NaN"`), dates and timestamps
    as strings. A cast of a value that is already JSON (`json_parse`,
    `json_extract`, `json_array_get`, a nested cast) is the identity
    rather than re-encoded as a JSON string.

- Type names agree across information_schema, typeof and SHOW CREATE TABLE (#848, #867)

    `information_schema.columns.data_type` now parses the Arrow type and names it with the same mapper as the Trino wire protocol, so nested and parameterized types read `timestamp(6)`, `array(bigint)`, `row(x bigint,y varchar)` and `map(varchar,bigint)` instead of a partial string translation. `typeof` names a variant `variant` at any depth (`array(variant)`, was `array(json)`), as DESCRIBE does. SHOW CREATE TABLE prints Trino types that CREATE TABLE accepts (`integer`, `timestamp(9)` for a nanosecond column, lowercase `variant`) instead of Arrow names, and fails with "table not found" for a missing table instead of printing an empty statement. An exponent literal such as `1e0` is now `double`, as in Trino, rather than a decimal.

- CREATE TABLE and ALTER TABLE ADD COLUMN take nested types; SHOW CREATE TABLE output runs back as is (#848)

    `array(integer)`, `ARRAY<INT>`, `INT[]`, `map(varchar, bigint)`, `MAP<VARCHAR, BIGINT>` and `row(x decimal(10,2), y varchar)` work in a column definition, at any depth, and ADD COLUMN gives the nested fields fresh Iceberg field ids. Before, arrays and maps were refused and a ROW with a parameterized field type failed to parse. SHOW CREATE TABLE double-quotes a column or table name that is reserved or not a plain lowercase identifier (`"select"`, `"My Col"`) and escapes quotes in property values. DESCRIBE and SHOW COLUMNS return Trino type names on every protocol, for Iceberg and Hive tables, and the Trino DESCRIBE result carries the column comment (it was always empty). Hive SHOW CREATE TABLE backtick-quotes names, keeps column comments, and renders the table comment as the `comment` table property, which CREATE EXTERNAL TABLE reads back as the table comment.

- `typeof` on a variant column returns `variant` (#849)

    It returned the Arrow storage type,
    `Struct([Field { name: "metadata", ... }, Field { name: "value", ... }])`,
    because a variant is tagged on the field, not in the data type.

- `now()`, `date_format` and `element_at` no longer switch at random
  between SQE's Trino version and DataFusion's own

    DataFusion ships functions that claim these names too: `now` itself,
    `to_char` (which takes `date_format` as an alias) and `map_extract`
    (which takes `element_at`). A query with a memory quota rebuilds its
    session, and the rebuild could hand the name back to DataFusion's
    function. `now()` then returned nanoseconds instead of microseconds,
    `date_format` read its pattern as `to_char` syntax, and `element_at`
    on a map returned a list. Which one a query got depended on chance.
    SQE now takes the names away from those built-ins, so every query
    runs the same function.

- `current_timestamp` now returns the same type as `now()`, as in Trino

    It is the same function now. It returns `timestamp(6)` (microseconds,
    as Iceberg stores them) instead of DataFusion's nanosecond timestamp
    with a `+00:00` zone.

- Unknown tag state refuses the statement instead of returning no rows (#840)

    When a table's column tags could not be read (metadata cache miss,
    disabled cache, malformed `sqe.column-tags`), the policy rewriter
    injected a deny-all row filter. The query succeeded with the right
    schema and 0 rows, and a CTAS over it created an empty table, with only
    a WARN in the coordinator log. The statement now fails with
    `AccessDenied`: `tag state unknown for table <name>: its column tags
    could not be read, ...`. It still fails closed. File table functions and
    reserved virtual relations (`information_schema`, `system`) are
    unaffected, since they carry no tags. A client that relied on the empty
    result now sees an error.

- The coordinator-to-worker link uses the configured keepalive and frame size (#810)

    The pooled worker channel set HTTP/2 keepalive to a hard-coded 30 s
    ping with a 30 s timeout. It ignored `[coordinator.transport]`, had no
    TCP keepalive and kept h2's 16 KB frames. It now takes
    `http2_keepalive_interval_secs`, `http2_keepalive_timeout_secs`,
    `tcp_keepalive_secs` and `max_frame_size` from the same section the
    Flight SQL server uses. With the defaults, an unanswered ping drops the
    link after 10 s instead of 30 s.

- `test_distributed_select` passes against a running worker

    It planned a one-file table under the default distribution thresholds
    (4 files, 128 MiB), so the scan stayed on the coordinator, and it looked
    for "worker" in `system.runtime.tasks.node_id`, which holds the worker's
    URL. It now builds its handler with `distributed_failure_e2e::rig`,
    which zeroes both thresholds, and matches `node_id` against the worker
    URL.

- `CREATE TABLE ... TBLPROPERTIES ('format-version' = '3')` works on Glue, S3 Tables, HMS and JDBC catalogs (#854)

    The native catalogs reject the reserved `format-version` property, and a
    user's own option was passed through to them. CREATE TABLE and CTAS now
    drop reserved properties for non-REST backends; the version still reaches
    the table. A live test creates, writes and reads a V3 table through AWS
    Glue.

- `SET WRITE_BRANCH` to a tag is refused; a write used to move the tag and
  turn it into a branch (#865)
- `DROP BRANCH` / `DROP TAG` accept Iceberg's `IF EXISTS <name>` order as
  well as `<name> IF EXISTS` (#865)

- A scan memory wait test no longer fails on a loaded CI runner

    `a_later_denial_keeps_the_budget_an_earlier_wait_left` measured its
    300 ms wait budget in real time, so oversleep on a busy runner spent
    the margin and the second admission failed. It now runs on tokio's
    paused clock, where the waits are exact.

- The Spark interop stack (`docker-compose.spark.yml`) starts and stays
  healthy: Ivy could not write its cache under the image's
  `HOME=/nonexistent`, Spark could not reach the storage endpoint the catalog
  returns (`localhost:19000`, which overrides the client's `s3.endpoint`), and
  concurrent `spark-sql` runs corrupted the shared local Derby metastore

- rustls 0.23.46 for RUSTSEC-2026-0346, -0347, -0348 and -0349

    Four rustls advisories published on 2026-10-14 failed `deps-check` on
    every branch: TLS secrets in the session-value `Debug` impls, buffered
    data sent after an ECH rejection, and unbounded Brotli certificate
    decompression, among others. Lockfile-only bump; the workspace-hack
    already allows any 0.23.

- `CALL system.register_table` no longer logs the full metadata location (#837)

    The INFO line `register_table: requesting catalog registration` logged
    the caller's `metadata_location` verbatim, including any query string
    of a presigned URL. It now logs the scheme and bucket plus a short
    SHA-256 of the path (`s3://lake/<path sha256:...>`). The result row still
    returns the full location to the caller who supplied it.

- A read query refused by a full node pool waits and runs again instead of failing (#788)

    Under concurrent load, a sort, aggregate or join whose own
    `query.max_query_memory` still had room was refused when other queries
    held the coordinator pool, and failed. A sort that spilled could not take
    its merge reservation back, and a refused hash join was retried with
    sort-merge joins, which does not help when the memory is held by others.
    Such a query now drops its attempt, waits until the pool has room for a
    full `max_query_memory` (at most half the pool) and runs the same plan
    again on the coordinator. One rerun waits or starts at a time per
    coordinator, so queries refused together do not collide again. The wait
    ends at the query's `timeout_secs`; a rerun refused again falls back to
    sort-merge joins. A refusal by the query's own cap goes straight to the
    sort-merge retry as before. In the SF10 probe (4 GB pool, 2 GB quota, two
    sorts, two aggregates and two joins at once) all six now complete,
    against four before; reruns spend the abandoned attempt's time again.
    `query.memory_rerun = false` turns it off. Counted in
    `sqe_join_fallback_total{outcome="rerun"}` and `{outcome="rerun_timeout"}`.

- A scan refused memory by a full node pool waits for other queries instead of failing (#788)

    Under concurrent load, a query's Iceberg scan was refused when other
    queries held the node pool, even with room left under its own
    `query.max_query_memory`, and the query failed at once. Those bytes
    are transient (decodes, hash builds, merges), so the scan now retries
    with backoff for up to `[catalog] scan_memory_wait_ms` (default 30 s,
    a budget per scan partition) before failing the same way. A refusal by
    the query's own cap is still immediate, so the join fallback retries
    it. A cancelled query stops waiting.

- No audit export spool without a shipper to drain it (#838)

    With `[metrics.audit_export] enabled = true` but no OTLP endpoint (or an
    exporter that failed to build), the spool was still written. Only the
    shipper enforces `max_spool_bytes`, so it grew without bound. The
    endpoint is now resolved first, and no spool is opened when there is
    nothing to ship it.

- A join query refused memory at Iceberg scan decode retries with sort-merge joins (#788)

    The join fallback retried only refusals it could see as
    `ResourcesExhausted`. The scan's decode gate passed its refusal through
    the Iceberg reader as text, so a query whose scan was refused first
    failed instead of retrying: TPC-H q09 at SF10 under a 1 GB quota every
    time, TPC-DS q14 in about half its runs. The refusal now travels as the typed source of the Iceberg
    error, and the fallback and the client's `RESOURCE_EXHAUSTED` code both
    follow the error's source chain.

- Partitioned sorts complete by spilling under a tight query quota (#788)

    A sort runs one external sorter per partition, and each reserves
    `sort_spill_reservation_bytes` (10 MB) for its merge before it buffers
    a row. At 16 partitions that is 160 MB of a quota no sorter can spill,
    and under the greedy quota the first sorters to fill took the rest, so
    a sorter that still held nothing was refused with nothing to spill and
    the query failed with "Not enough memory to continue external sort".
    Each query's sorts now share a quarter of the quota for their merge
    reservations (1 MB floor, the configured value as ceiling), and each
    sort operator may grow to an equal share of the spillable bytes before
    it spills. Other operators keep the whole spillable budget. A 100 MB
    `ORDER BY` at 8 partitions under a 64 MB quota, which failed, completes.
    The cost: a sort's buffers now hold at most half of the spillable bytes
    before spilling (400 MB of a 1 GB `max_query_memory`, where it could
    take 800 MB before), so large sorts spill sooner. Writes (CTAS, INSERT
    with a sort) run without a per-query quota and are unchanged.

### Security

- Bump `ctutils` 0.4.3 -> 0.4.5 for RUSTSEC-2026-0385

    `ctutils` (via `digest` -> `hmac`, used by SigV4 signing and SQE's own HMACs) generated branches in its constant-time mask functions before 0.4.4. `cargo deny` and `cargo audit` fail on it.

- Distrusted emSign intermediates are no longer accepted in TLS certificate checks

    `rustls-webpki` 0.103.16 (RUSTSEC-2026-0382), `webpki-roots` 1.0.10
    (RUSTSEC-2026-0381) and `webpki-root-certs` 1.0.10 (RUSTSEC-2026-0383)
    reject certificate paths through the emSign
    intermediates whose private keys are now public. The dbt-sqe adapter's
    lock takes `certifi` 2026.10.19 (GHSA-6q48-6c7w-9gw2).

## [0.51.0] — 2026-10-13

### Added

- Transactions: DML inside `START TRANSACTION` / `BEGIN` commits atomically on `COMMIT` (#820, #821, #822, #823, #824)

    `BEGIN`, `COMMIT` and `ROLLBACK` were no-op stubs: a client that turned
    autocommit off believed it had a transaction while every write committed
    alone. Now `INSERT`, `UPDATE`, `DELETE`, `MERGE` and `TRUNCATE` write to
    a private branch `sqe-txn-<id>` of each table they touch, later
    statements of the transaction read those writes, and `COMMIT` publishes
    every branch to `main` in one catalog commit. If another writer moved a
    table first, `COMMIT` fails with `TRANSACTION_CONFLICT` and nothing is
    published. Several tables commit together when the catalog serves
    `/v1/transactions/commit` (Polaris) or is the embedded SQLite catalog.
    DDL, CTAS, writes to a second catalog and Hive writes are refused with
    `AUTOCOMMIT_WRITE_CONFLICT`. Over Flight SQL, `BeginTransaction` /
    `EndTransaction` are served, so ADBC with autocommit off opens a real
    transaction. A transaction lives on the coordinator that started it;
    idle (30 minutes), session end, shutdown and the 24-hour cap roll it
    back, and `CALL system.expire_snapshots` sweeps branches a crash left
    behind. Start and end are audited (OCSF 6005) and lineage is held until
    `COMMIT`. See the Transactions section of the DML reference.

- dbt-sqe: `delete+insert` incremental models commit their DELETE and INSERT in one transaction

    Models otherwise keep autocommit; dbt-sqe sends no `BEGIN` / `COMMIT` of
    its own.

- Caches: Ranger policy bundle refresh-ahead and jittered table metadata TTL (#816)

    Concurrent misses on an expired Ranger bundle wait on one download, and
    from 80% of `cache_ttl_secs` one reader refreshes it in the background
    while the rest are served the cached copy. A failed refresh serves the
    cached bundle until its TTL ends, then fails closed as before. Table
    metadata entries cached at the same moment no longer all expire together.

- File TVFs: a `{catalog}` placeholder in `[storage.tvf] allowed_object_store_prefixes`

    `"s3://staging/ingest/ws/{catalog}/"` expands to the session's catalog,
    and only when that catalog answered the caller's own bearer while the
    session was built. Discovered (`polaris-auto`) warehouses count. A
    member of `ws1` reads `.../ws/ws1/` in a `ws1` session; the same caller
    in `ws2`, or a caller who names `ws1` without grants on it, is refused.
    Without a proven catalog the entry is dropped, never matched as an empty
    segment. Names match exactly and must be `[A-Za-z0-9._@+-]` without
    `..`. It combines with `{user}`, and works in `[catalogs.<name>]
    tvf_prefixes` too. Inline credentials and `allow_all_object_stores`
    still bypass the prefixes; set `allow_inline_credentials = false` when
    they separate workspaces.

### Changed

- Audit export: `max_spool_bytes` is a hard cap on the OTLP export spool (#816)

    It only warned, so a long collector outage grew the spool until the disk
    filled. Past the cap the shipper now cuts records it has already shipped,
    then the oldest unshipped ones down to half the cap, and counts them in
    `sqe_audit_export_spool_dropped_records_total`. The local audit log keeps
    every record; queries are never blocked.

- Lineage: the OpenLineage spool drops its oldest events at the cap instead of only warning (#816)

### Fixed

- `SET WRITE_BRANCH` was ignored: writes outside a transaction committed to `main` (#829)

    Data writes now commit to the session's write branch, and DELETE,
    UPDATE and MERGE read the branch's files. A plain SELECT still reads
    `main`.

- A column's `DEFAULT` was stored but never applied (#828, #830)

    An INSERT or MERGE INSERT that omits the column now writes its
    `write-default`, and rows written before `ALTER TABLE ... ADD COLUMN ...
    DEFAULT` read its `initial-default` instead of NULL. An explicit NULL
    stays NULL.

- An INSERT of a value that does not fit the column stored a wrong value (#834)

    `INSERT INTO t VALUES ('abc')` into a BIGINT column read back as 0, and
    NULL into a NOT NULL column was stored too. Both now fail: the cast is
    checked, and required columns are checked after it.

- Distributed scans failed on workers when a table mixed files from before and after `ADD COLUMN` or a rename (#831)

    "number of columns(2) must match number of fields(4)". Workers now align
    each file to the table schema by field id and fill missing columns.

- `CREATE OR REPLACE VIEW` with an unchanged schema failed, and a view body naming the session's catalog was "table not found" (#832, #833)

- dbt-sqe: incremental models rebuilt the table on every run, and failed DML reported success

    Relation discovery never found an existing relation, so every run was a
    `CREATE OR REPLACE`; DML errors are now raised and `rows_affected`
    reaches dbt. The hashed `requirements-lock.txt` is regenerated and no
    longer edited by Renovate.

- `read_csv`, `read_parquet` and `read_json` returned 0 rows under a policy engine with a tag source (Ranger)

    The rewriter treated a file function's scan as a governed table, found
    no tag state for it in the table metadata cache, and denied every row,
    so the query returned the file's schema and nothing else, and a CTAS
    over it created an empty table. A file carries no column tags, and the
    `[storage.tvf]` path policy governs it, so its scan now counts as having
    none. It is recognised by its provider, not its name: a table named
    `read_csv()` is still governed. A table whose tag state is unknown
    still returns no rows.

- Security: with `[policy.ranger] catalog-scoped = true`, a mask or row filter missed a table read through a view (#835)

    A view body's table was keyed by the warehouse name, a direct read by
    the session's name for the catalog. When the config names a catalog
    differently from its warehouse (`[catalogs.iceberg]` over
    `test_warehouse`), a policy for `iceberg.ns` did not match the view's
    `test_warehouse.ns` scan, and the view returned raw values. Views are now
    keyed by the session's catalog name, also when the body names the
    warehouse. **Migration:** a Ranger policy whose `database` is
    `<warehouse>.<namespace>` stops matching; rewrite it as
    `<catalog>.<namespace>` before upgrading, or the views it covered lose
    their masks. Deployments where every catalog is named after its
    warehouse, or with `catalog-scoped` off, are unaffected.

- A query over a view returned the view's old result after `CREATE OR REPLACE VIEW` or `DROP VIEW` (#839)

    The result cache evicts entries by the tables a query read, and views are
    inlined before that list is taken, so a view's name was never in it. A
    view narrowed to hide rows kept serving the wider answer until `ttl_secs`
    expired. CREATE and DROP VIEW now evict every cached result. A view
    changed from another engine is still only seen after `ttl_secs`.

- CTAS over a `UNION` of decimals with different precisions failed with "cast Decimal128(8,1) to Decimal128(7,1)" (#839)

    The table was created from the planned schema, where such a UNION still
    has its first branch's type; execution widens it. Iceberg and Hive CTAS
    now take the schema after type coercion, so
    `SELECT 500000.0 UNION ALL SELECT 1000000.0` creates a Decimal(8,1) column.

- `read_parquet` on an `http://` S3 endpoint failed with "builder error" unless `s3_allow_http = true`

    Its S3 builder did not derive plain HTTP from the endpoint scheme, unlike
    `read_csv`, `read_json` and table scans. It does now.

## [0.50.1] — 2026-10-10

## [0.50.0] — 2026-10-09

### Fixed

- Trino HTTP: cancelling a query while a client poll was fetching its results did not stop it

    A page fetch pulls the result stream, which is where the query runs,
    and holds the cursor lock while it does; the cancel only dropped the
    cursor when it could take that lock, so a `DELETE` during an active poll
    let the query run to completion, keep its memory and return its rows.
    The fetch now races the cancel and drops the stream. TPC-H q09 at SF10
    cancelled at 3 s: before, the client received all rows at 6.1 s with
    1.2 GB still reserved; now it gets `Query was canceled` at 3.0 s and
    the reservation is back to zero within five seconds.

- Ranger masks and row filters follow Ranger's policy and item order

    Behaviour change. Within a mask policy the first matching item already
    won; now the first mask policy to decide a column is final as well,
    MASK_NONE included, so a later policy can no longer re-mask a column an
    earlier one exempted. Policies with `policyPriority` override (1) are
    evaluated first, then bundle order, on resource and tag policies. Within
    a row-filter policy only the first matching item applies (SQE ANDed
    every matching item), and an item with an empty expression filters
    nothing instead of denying every row. An item with Ranger conditions
    SQE cannot evaluate still fails closed: a conditional mask item
    restricts its columns, and a conditional row-filter item does not stop
    later items from applying. Row filters of separate policies are still
    ANDed, which is stricter than Ranger.

- Config: `[policy.ranger]` keys take the snake spelling, and env overrides land

    The section only accepted kebab keys (`admin-password`) and ignored
    unknown ones, while `SQE_POLICY__RANGER__ADMIN_PASSWORD` (the documented
    way to set the password) overlays the snake key `admin_password`. The
    override was dropped without an error and the store sent an empty
    password; `hive_access_policies = false`, as the docs spell it, left the
    gate on. `[access_control.ranger]` had the same hole
    (`SQE_ACCESS_CONTROL__RANGER__ADMIN_PASSWORD`). Every key of both
    sections now takes both spellings, and an env override replaces the
    kebab key from the file instead of colliding with it.

- DML policy probe: the target is governed with its catalog

    DELETE, UPDATE, MERGE and the INSERT WITH CHECK guard probed the
    target's row filters and masks as `ns.table` with no catalog, while a
    `SELECT` on the same table is governed as `catalog.ns.table` (the
    session's catalog filled in for an unqualified name). The probe now
    carries the statement's catalog, else the session's, so the tag lookup
    finds a cache keyed by catalog and a catalog-scoped Ranger key matches.

- `SHOW EFFECTIVE POLICY` keys a multi-level namespace the way enforcement does

    It looked policies up under the last namespace component while the
    rewriter has used the full dotted namespace since #205, so for
    `cat.a.b.t` it could report a different policy than the one applied.

- Functions: `from_unixtime` returned NULL for a decimal argument

    SQE parses a literal such as `1700000000.5` as DECIMAL, and the Trino
    `from_unixtime` UDF had no case for it, so `from_unixtime(1700000000.5)`
    and any call on a DECIMAL column silently returned NULL. An INT column
    failed to plan. The function now takes a DOUBLE like Trino's, and every
    numeric argument is cast to it before the call.

- SQL: ROLLUP / CUBE / GROUPING SETS reach DataFusion as written

    SQE wrapped every grouping-set query in `(SELECT 1) LEFT JOIN q ON TRUE`
    so that an empty input still returned the grand-total row, a workaround
    for apache/datafusion#21570. DataFusion 55 emits that row itself, so the
    wrap is gone. ROLLUP and CUBE results do not change. `GROUPING SETS`
    without an empty set, such as `((a), (b))`, on empty input used to get an
    invented all-NULL row from the wrap; it now returns no rows, as Trino
    does. On TPC-DS q67 the wrap's nested-loop join copied all 6.5M aggregate
    rows, 2 to 3 s of CPU summed over cores; wall time on the local rig did
    not improve.

- Writes: a one-off catalog 401 at commit no longer discards the write

    The table reload inside an Iceberg commit was not retried, so a single
    401 from a token that was valid before and after ended a long CTAS or
    INSERT and rolled it back. A failed commit attempt now runs again when
    the catalog never applied it: a 401 (rejected before it was read) or a
    transient failure of that reload. A commit whose outcome is unknown (a
    5xx on the commit itself) is still never retried, so data is not
    appended twice.

- Errors: planning failures report their real error code

    A missing table, an unknown function or an argument type mismatch came
    back as `EXECUTION_FAILED` on every door (Trino HTTP, Flight SQL, MCP),
    because each planner call site wrapped the DataFusion error with a fixed
    code. They now report `TABLE_NOT_FOUND`, `FUNCTION_NOT_FOUND` and
    `TYPE_MISMATCH`, the user-error codes clients and dbt key on. Other
    planning errors report `SEMANTIC_ERROR`. The message text is unchanged.

- Catalog: schemas and tables created by a concurrent writer are visible to the next statement

    dbt-trino runs models in parallel on connections that share a JWT; a
    model that named a schema another model had just created could fail with
    "schema not found", and operators serialized dbt. A namespace missing from
    a session's cached list is re-listed at most every 5 s; a miss inside that
    window now probes Polaris for that one namespace (the same visibility rule
    as the listing: 404 or 403 still misses), so a schema created by another
    replica, Spark or Airflow is found immediately. Commits and table DDL
    (CTAS, INSERT, DROP, RENAME) now also drop every principal's cached table
    list for the namespace, not only the writer's metadata cache, so
    `information_schema.tables` and `table_exist` no longer serve the pre-DDL
    list for up to 5 s.

- Catalog: the per-token circuit breaker counts upstream faults only

    A client that legitimately probed for missing or hidden objects (dbt's
    `information_schema` checks, `read_parquet` name lookups) collected 404s
    from Polaris, the per-(token, catalog) breaker counted them, and after
    five it opened: every query with that JWT was refused for 30 s. All
    breaker sites now classify the outcome once. 5xx, timeouts, connection
    failures and 429 count; 401/403, 404 and other 4xx are normal answers
    and record success. `[catalog] circuit_breaker_failure_classes` sets the
    counted classes (`server_error`, `timeout`, `connection`,
    `rate_limited`, `client_error`, `not_found`, `auth`). The `Circuit
    breaker opened` log line now carries the token `subject` and the
    `reason` class.
- SQL: `SHOW SCHEMAS` / `SHOW TABLES` honour `LIKE`; Trino's unknown-catalog error

    The classifier passed only the `FROM`/`IN` scope to the handlers and
    dropped the `LIKE` pattern, so `SHOW SCHEMAS FROM <catalog> LIKE 'x'`
    listed every schema. dbt-trino and BI tools check schema existence this
    way and made wrong create/skip decisions. The pattern now filters the
    result (`%`, `_`, case-sensitive; `ILIKE` folds case), for
    Iceberg catalogs and Hive roots alike. An unknown or invisible catalog
    fails with `Catalog 'x' does not exist` (`CATALOG_NOT_FOUND`), as in
    Trino, with the operator detail logged instead.

### Changed

- OpenLineage: datasets are named `sqe://<catalog>` / `<schema>.<table>`; events carry the written columns, the snapshot and the query id

    A scan was named `sqe://default` and a write by the bare catalog URL,
    so one table had two identities. Every input and output is now
    namespace `sqe://<catalog>` with an OL `symlinks` TABLE identifier,
    and a write is labelled with the catalog it actually targets. INSERT
    and DML output fields are named after the target table's columns.
    DDL and overwriting writes carry `lifecycleStateChange`; an INSERT
    append or CTAS carries the committed snapshot as the `version` facet;
    every event has the run facet `sqe_query.queryId`. Consumers keyed on
    the old namespaces see new dataset identities. A Trino statement now
    runs under the protocol query id, so `runId`, query history and audit
    records use the id the client polls.

- Benchmarks: SSB and TPC-DS fact tables are generated in date order; their values change

    `load` sorts SSB `lineorder` and the TPC-DS sales/returns tables by
    their date key on write; at SF100 and beyond that sort is the expensive,
    memory-bound step. The generators now emit those rows already in that
    order, so the direct Iceberg sink accepts them without sorting. Each
    order, ticket or return row is a pure function of its number (a hashed
    head for its date and line count, its own generator for the rest), and
    a two-pass counting sort over the dates, 4 bytes per order or return
    row, fixes the emission order. TPC-DS inventory was already generated
    week by week and is declared as such.

    Generated values change for `ssb.lineorder` and the six TPC-DS sales
    and returns tables (row counts, distributions, the returns-to-sales
    join and every planted query row are kept); all other tables, every
    other suite, and `inventory` are unchanged. Results from these suites
    are not comparable with earlier baselines; SF1 and SF10 need a fresh
    baseline. Cost: SSB SF10 generation 32 s / 110 MB to 42 s / 176 MB,
    TPC-DS SF1 6.6 s to 7.3 s.

- Benchmarks: `benchmark-test.sh` generates every suite straight into Iceberg

    No staged Parquet lands on disk: the script runs `sqe-bench generate
    --sink iceberg` (as it already did for bank), then restarts the
    coordinator so it sees the externally committed tables. TPC-BB writes
    its two tables into the TPC-DS namespace, loading TPC-DS directly first
    when the run has not. SF1 on the local stack: load 1-9 s per suite,
    every query passes (TPC-E 18/18, TPC-C 17/17 including its writes on
    the partitioned tables, ClickBench 43/43, TPC-H 22/22, SSB 13/13,
    TPC-DS 99/99, TPC-BB 10/10); the SSB, TPC-DS and TPC-BB reports are the
    new SF1 baseline for the date-ordered data. A suite falls back to
    generate + `load` under pre-published or attached data, Hive tables,
    `BENCH_BLOOM_FILTER` or `BENCH_PUFFIN_STATS`; `BENCH_LOAD_MODE=load`
    forces it for every suite.

- Benchmarks: TPC-C and ClickBench generation streams instead of building each table in memory

    Peak RSS at SF10 drops from 538 MB to 167 MB (TPC-C) and from 912 MB
    to 199 MB (ClickBench); generated values are byte-identical (the
    generation golden test now covers both suites, and
    `SQE_BENCH_RECORD_GOLDEN=1` prints fresh hashes for a deliberate
    change). Staged Parquet for both suites now honours `--compression`
    and `--row-group-size`; it was fixed at zstd(3) and the default row
    group, which are still the defaults.

- Benchmarks: one table-layout definition for `load` and the direct Iceberg sink

    Partitioning, sort-on-write keys and bloom columns per benchmark table
    now live in `sqe-bench`'s `layout` module, read by both paths.
    `generate --sink iceberg` creates TPC-H `lineitem`/`orders` and the
    TPC-C tables with `load`'s partition spec (same field names, e.g.
    `l_shipdate_month`) and writes them through one shared per-table buffer:
    rows are split by partition, and once the buffer passes
    `--partition-buffer` (default `2g`) the largest partition is written out
    as a file. TPC-H SF10 lineitem lands as 269 files / 2.5 GB (`load`: 415
    files / 2.6 GB) at 3.5 GB peak RSS, in 39 s for the whole suite.

    It refuses, before writing anything, a suite with a table `load` sorts
    on write (SSB, TPC-DS, TPCBB fact tables), naming each table; such a
    table prunes differently and its timings would not compare with a
    loaded baseline. `--ignore-layout` writes anyway with a warning per
    table. Direct writes now carry the bloom filters the engine's writer
    adds on its own (`_sk` integer columns, 1% FPP).

    Fixed on the way: `load --bloom-filter` keyed the SSB date table as
    `ddate`, but the table is `dim_date`, so its `d_datekey` bloom was never
    written. A test now checks every column a layout names against the
    generator's schema.

- Memory: spillable operators leave 20% of the pool and of each query's cap to consumers that cannot spill

    New `coordinator.unspillable_headroom_percent` (default 20, 0..=50,
    `0` = off, greedy pool only). Hash aggregates, sorts, repartition
    buffers and nested-loop joins are refused at `100 - n` percent of the
    node pool and of `query.max_query_memory`, and spill there; scan decode
    admission, sort merges and hash-join builds may use the rest. Before, a
    large aggregate filled the cap and the scan feeding it was refused
    first, so the query failed where it could have spilled (#788). TPC-H
    SF10 under a 4 GB pool and 2 GB per-query cap: the 60M-group aggregate
    alone went from a scan-decode refusal to completing in 8.1 s; six
    concurrent heavy queries went from 1 to 2 completing. Large sorts still
    fail at that cap (their merge reservation; a separate change).

- SQL: two Trino-compat rewrites retired; DataFusion 55 handles them natively

    `WITH RECURSIVE t(n) AS (...)` column lists (#348) and the bare
    `ROW(...)` constructor now reach DataFusion as written. Results are
    unchanged. Over Flight SQL an unaliased `ROW(...)` column is now named
    `row(...)` instead of `struct(...)`; Trino clients see `_col0` as before.

- Security: `[security] trusted_proxies` accepts CIDR ranges

    Entries may be exact IPv4/IPv6 addresses or CIDR ranges
    (`"10.42.0.0/16"`, `"fd00::/8"`), so an ingress with changing pod IPs can
    be trusted by range. One matcher serves every surface that honours
    forwarded headers: Flight SQL, the web/health router, the Quack server
    and the Trino HTTP listener. IPv4-mapped IPv6 peers match IPv4 entries.
    An entry that is neither an address nor a range now fails config
    validation; previously it silently never matched.

### Added

- Ranger: `[policy.ranger] catalog_scoped` keys policies on the catalog

    A Ranger `hive` policy's `database` was the table's namespace alone, so
    in a deployment with one Iceberg catalog per workspace and the same
    `namespace.table` in each, a mask written for one workspace applied to
    all of them. With `catalog-scoped = true`
    (`SQE_POLICY__RANGER__CATALOG_SCOPED`) the `database` an Iceberg table
    matches is `<catalog>.<namespace>`, the last-component migration
    fallback is off so nothing matches across catalogs, a reference without
    a catalog is denied, and `CREATE POLICY ON TABLE cat.ns.t` writes
    `cat.ns`. `SHOW STATS`, `SHOW EFFECTIVE POLICY` and the metadata-TVF
    gate key the same way. Default false: existing policies keep matching.

- File TVFs: per-catalog object-store prefixes, `[catalogs.<name>] tvf_prefixes`

    `read_parquet`, `read_csv` and `read_json` could only be allowed paths
    through the global `[storage.tvf] allowed_object_store_prefixes`, so a
    coordinator serving several workspaces let every workspace read every
    other workspace's landing bucket with the engine's credentials. A
    catalog's `tvf_prefixes` now apply on top of the global list, only in
    sessions scoped to that catalog (the session's resolved default
    catalog). A prefix allowed for catalog A is refused in a session on
    catalog B, with an error naming the session catalog. Naming catalog A
    is not enough: its prefixes open only when A's namespace listing
    succeeded with the caller's own bearer during the session build, so a
    caller without grants on A who sets `X-Trino-Catalog: A` gets none.
    Catalogs with engine-held auth prove nothing and never open their
    prefixes. Discovered Polaris
    warehouses add none, and Hive external tables keep using the global list.
    Entries that are not object-store URLs with a bucket fail config
    validation.

- Trino HTTP: optional TLS listener, `[coordinator] trino_https_port`

    In-cluster Trino clients that refuse credentials over plain HTTP
    (trino-python-client, dbt-trino) can now call the service directly over
    TLS. `trino_https_port` serves the same endpoints as `trino_http_port`
    with the PEM certificate in `[coordinator.trino_tls]` (optional `ca_file`
    requires client certificates). The certificate is reloaded within 60
    seconds of a change, so a cert-manager renewal from an internal CA needs
    no restart. Requests on the TLS port get https `nextUri`/`infoUri` on
    that port. The plain listener keeps running; `trino_http_port = 0` with
    `trino_https_port = 8080` makes the Trino port TLS-only. Health and
    metrics stay plain on their own ports. A missing certificate or a port
    collision fails config validation.

- Trino HTTP: `[coordinator] public_base_url`; https `nextUri` behind a TLS ingress

    Behind a TLS-terminating ingress that was not listed in
    `trusted_proxies`, `nextUri` came back as `http://`, so Trino clients
    (dbt-trino, trino-python-client) followed it to port 80 with their
    bearer token in cleartext, and failed outright where egress allowed only
    443. `public_base_url` (e.g. `"https://sql.example.org"`) is used for
    `nextUri`/`infoUri` on requests addressed to its host; in-cluster
    clients calling the service directly keep service URIs. From a trusted
    proxy, `X-Forwarded-Proto: https` always yields https, only `http` and
    `https` are accepted, the first value of a forwarded list is used, and
    `X-Forwarded-Port` is honoured when it is not the scheme's default.

### Fixed

- File TVFs: `read_parquet` / `read_csv` / `read_json` are prepared per statement

    With dbt-trino on four threads and one JWT, `CREATE TABLE ... AS SELECT
    ... FROM read_parquet(...)` failed intermittently with "the table
    function was not prepared before planning". The providers were stored on
    the function instances of the user's cached session context, and the
    CTAS SELECT was planned on a second fetch of that context: when another
    thread's commit invalidated the cache in between, the write handler got a
    fresh context with nothing prepared. Prepared providers now live in a
    per-statement scope keyed by function name and arguments, so every plan
    of a statement finds them whatever context it plans on, and nothing is
    shared across statements, sessions or tokens. Every planner entry point
    (queries, CTAS/INSERT/MERGE, EXPLAIN, views, the embedded CLI) goes
    through `file_tvf_prepare::plan_sql`; a lint test fails the build on a
    direct `ctx.sql` or `create_logical_plan`. A statement prepares each call
    once, so a CTAS no longer lists the same prefix twice.

- Catalog: the per-token circuit breaker counts upstream faults only

    A client that legitimately probed for missing or hidden objects (dbt's
    `information_schema` checks, `read_parquet` name lookups) collected 404s
    from Polaris, the per-(token, catalog) breaker counted them, and after
    five it opened: every query with that JWT was refused for 30 s. All
    breaker sites now classify the outcome once. 5xx, timeouts, connection
    failures and 429 count; 401/403, 404 and other 4xx are normal answers
    and record success. `[catalog] circuit_breaker_failure_classes` sets the
    counted classes (`server_error`, `timeout`, `connection`,
    `rate_limited`, `client_error`, `not_found`, `auth`). The `Circuit
    breaker opened` log line now carries the token `subject` and the
    `reason` class.

## [0.49.0] — 2026-09-26

This section covers every change since 0.28.0. Versions 0.29.0 to 0.48.1 were tagged without changelog sections of their own; from 0.49.0 on, `scripts/release.sh` turns this section into the release notes.

### Added

- Server: S3 reads use the AWS credential chain (SSO, profile); `--mcp-only`

    S3 data reads went through `object_store`, whose credential resolver
    covers only environment keys and EC2/ECS instance roles, so `aws sso
    login; export AWS_PROFILE=...` authenticated the Glue catalog (the AWS
    SDK path) but not the S3 reads, which fell through to IMDS and failed on
    a laptop with `Error performing PUT .../169.254.169.254/...`. The S3
    object-store builders now attach the AWS SDK credential chain on the
    no-static-key path (`sqe_catalog::aws_config::sdk_object_store_credentials`),
    so a profile, an SSO session, `credential_process`, IRSA and IMDS all
    resolve for data reads exactly as they do for the catalog, and the SDK
    refreshes a rotating session mid-run. Verified live: with only
    `AWS_PROFILE` and `AWS_REGION` set, a `SELECT count(*)` on a Glue table
    read S3 and returned rows. The S3 region resolves the same chain: after
    `SQE_STORAGE__S3_REGION`, `AWS_REGION` and `AWS_DEFAULT_REGION`, it falls
    back to the active profile's `region` in `~/.aws/config`, so
    `export AWS_PROFILE=...` alone supplies both credentials and region.
    `--mcp-only` serves just `/mcp`: it closes the
    Flight SQL, Trino HTTP and Quack query ports (sets them to 0), leaving MCP
    and the ops health/metrics port, for an assistant-only deployment that
    should not expose the SQL front doors.

- Server: run flag-only, and reach a Glue catalog over MCP with no config file

    `sqe-server` starts from a built-in default when there is no config
    file and none is named, so a read-only MCP endpoint over an AWS Glue
    catalog is one command: `sqe-server --glue-catalog glue
    --allow-s3-prefix s3://lake/ --mcp-anonymous --mcp-port 8098`. The
    default carries the no-IdP `[auth]` placeholder `validate()` requires
    and declares no Iceberg REST catalog; an explicitly named file that
    does not exist is still an error. New `--allow-s3-prefix` (repeatable)
    appends to the `[storage.tvf]` read allowlist so a flag-only Glue run
    has its access boundary without a file (a prefix of `s3://` allows every
    S3 bucket); `--allow-all-buckets` (config `[storage.tvf]
    allow_all_object_stores`) removes the boundary for a single-tenant or
    trusted-network deployment, logged loud at startup. A `--glue-database`
    flag (repeatable, comma-separated) scopes `--glue-catalog` to named
    databases: only they are listed, and a table in any other database is not
    found, so a shared Glue catalog can be narrowed to what one deployment
    should see. Three MCP catalog tools now
    answer for a Hive root (a Glue catalog is one), where they returned
    "Unknown catalog" or hung before: `list_catalogs` lists the Hive
    roots, `list_schemas` lists a root's databases from its metadata
    source, and `describe_table` reads the table's own manifest instead
    of the `information_schema.columns` route, which walked every database
    of a live Glue catalog for one `DESCRIBE`. Also fixed: the live Glue
    Hive root built its AWS SDK client without an HTTP client, so the
    first catalog call panicked with "a http_client is required"; the
    ring HTTPS client the rest of the engine uses is now shared through
    `sqe_catalog::aws_config::sdk_config_loader`. Verified end to end
    against a live Glue catalog of 134 databases through an anonymous MCP
    endpoint: list, describe, sample and aggregate all read; writes
    refused. New guide: "Run SQE as an MCP server".

- Catalog: client-side SigV4 for REST catalogs that do not advertise it,
  which connects SQE to RustFS S3 Tables

    RustFS 1.0.0-rc.6 serves an Iceberg REST catalog at `/iceberg` on
    the S3 port and authenticates it like S3: SigV4 under the service
    name `s3`, with the `x-amz-content-sha256` payload hash on every
    request. Its `/v1/config` carries no `rest.sigv4-enabled`, so the
    vendored client, which only signs when the server or the user
    props say so, sent unsigned requests and got 403 "Signature is
    required". `[catalogs.<name>.auth]` `type = "aws"` gained
    `signing_name` and `signing_region` (the region defaults to
    `[storage] s3_region`); setting the name turns the SigV4 props on
    for that catalog. Three things had to change underneath. The
    vendored signer adds the payload hash header when the service is
    `s3` (RustFS answered 400 "missing header: x-amz-content-sha256"
    without it). The signer takes static keys from the `s3.*`
    properties, so the `[storage]` keys sign the catalog and the AWS
    SDK chain is the fallback, not the only path. And SQE's own raw
    REST calls (the HEAD authorization check, ETag revalidation, view
    and commit endpoints), which attached the session bearer directly
    and so sent `Authorization: Bearer ` to a bearerless catalog (400
    "invalid header: authorization"), now sign with the same signer.
    Catalogs that advertise SigV4 through `/v1/config` (Glue, Amazon
    S3 Tables) are unchanged. New quickstart
    `quickstart/rustfs-s3tables/`: RustFS, bucket creation, the
    S3 Tables enable call, SQE; `CREATE SCHEMA`, `CREATE TABLE`,
    `INSERT`, aggregate, CTAS and `SHOW TABLES` against it. Tests:
    the auth block to props mapping; a wiremock rig asserting the raw
    HEAD carries `AWS4-HMAC-SHA256` plus the payload hash, the raw
    POST hashes the exact body it sends, and a catalog without the
    props still sends the bearer.

### Changed

- Coordinator: the `system.runtime` schema lives in the coordinator and
  reads the query tracker's types directly (#576)

    `sqe_catalog::system_runtime` rendered `system.runtime.queries`,
    `nodes` and `tasks` from `RuntimeQueryRecord`, `RuntimeQueryState`
    and `RuntimeFragmentInfo`, copies of the coordinator's `QueryRecord`,
    `QueryState` and `FragmentInfo` kept "to avoid a circular crate
    dependency", and `session_context.rs` converted every record field
    by field on every read. The module only ever rendered coordinator
    state, so it is `sqe_coordinator::system_runtime` now and takes
    `Vec<Arc<QueryRecord>>` straight from the tracker; the three mirrored
    types are gone and the conversion closure is `tracker.records()`.
    `SystemCatalogProvider::with_runtime` takes a `dyn SchemaProvider`,
    so the catalog crate keeps the slot and no longer knows what fills
    it. The tasks-table tests now scan the built table and check the
    rows (one per fragment with the worker URL as node id; one synthetic
    task with the coordinator id), where before they only counted the
    schema's columns.

- Worker: the deferred slow-consumer gate is a real test (#407)

    `slow_consumer_caps_bytes_when_client_pauses` was an `#[ignore]`d
    placeholder that panicked with its own to-do. It now runs: eight
    incompressible 2 MiB files under a 4 MiB scan budget (fetch lane 1 MiB,
    one file capped at half of it), a client that takes two batches and
    pauses for two seconds. While paused, the object store's GET counter
    must not move, live scan ownership must stay inside the budget, and
    after the pause every row arrives and more GETs happen, which proves
    the freeze was the fetch lane refusing to open a third file rather than
    the scan having nothing left to fetch. Both lanes release to zero.
    The harness's `generate_wide_parquet` repeats one string and lands at
    80 KiB per 2 MiB decoded even uncompressed, so the test writes its own
    distinct-payload files with dictionary encoding off.

- Catalog: the dead restricted-column filter in `information_schema.columns` is gone (#665)

    `sqe_catalog::info_schema::InformationSchemaProvider` filtered restricted
    columns out of `columns` through a `PolicyStore`, and the catalog
    provider and the session-context builder threaded that store and the
    session user through for it. None of it ran: every session is built
    with `with_information_schema(true)`, so DataFusion's built-in provider
    answers `information_schema.*` and this provider is only ever listed.
    The code and its plumbing are removed, along with the catalog crate's
    dev-dependency on `sqe-policy`. The documented contract is the plan
    rewriter's: a restricted column is nullified in place, its name stays
    in the schema and in `information_schema`, `SHOW COLUMNS` and
    `DESCRIBE`. `SHOW STATS` still drops restricted columns; that
    asymmetry is now stated at both sites instead of denied by a comment.
    `create_session_context` keeps its `policy_store` parameter, unused,
    until its 29 call sites are cleaned up in the next slice.

- Coordinator: one admission sequence for `execute` and `execute_stream` (#589)

    Both entry points carried their own copy of the admission gates
    (memory pressure, per-user permit, global permit, per-user memory
    reservation), and the copies had drifted: the buffered path reserved
    memory before taking the global permit, the streaming path after, so
    which error a client saw when two gates failed at once depended on the
    protocol it used. `QueryHandler::admit` (in the new child module
    `query_handler/admission.rs`, the first phase split out of the
    handler) is the one sequence, in the streaming order; it returns an
    `Admission` whose permits and reservation the buffered path drops on
    return and the streaming path moves into the result-stream wrapper.
    `try_acquire_owned` has one call site left in `query_handler.rs` (the
    sorted-write cap, a different gate).

- Coordinator: one audit emitter for every statement outcome (#589, #636)

    `QueryHandler::execute_inner` built the statement's `AuditEvent` four
    times over (SELECT, GRANT/REVOKE/DENY, secret-bearing statements on the
    redacting legacy path, everything else) and the streaming finalizer
    three more times (success, error, cancel), each copy assembling the
    actor, outcome, timing and query block by hand. `audit_emitter.rs`
    now holds the builders (`actor_for`, `outcome_of`, `policy_audit`,
    `query_info`, `timing`) and `emit_statement_audit`, which routes by
    statement kind exactly as before; the streaming finalizer has one
    `emit_audit` that the three endings call with their outcome. Same
    events, same fields, same redaction contract (raw SQL in `query.text`,
    redacted by the audit worker; secret-bearing kinds stay on `log`).
    `execute_inner` is 245 lines shorter.

- Config: production mode is one rule table, mirrored in the production guide (#637)

    What `coordinator.production_mode = true` refuses was fifteen
    `if production_mode && ...` branches spread through `validate()` and
    `validate_production()`, and the production guide and the Helm
    `values-production.yaml` each repeated the list by hand. The rules are
    now `sqe_core::config::production::PRODUCTION_RULES`, a table of
    `(name, summary, check)`; `validate_production` iterates it and the
    three MCP https/anonymous checks that lived in `validate()` moved into
    it (same messages, same conditions). The production guide gained a
    "What production mode enforces" table keyed by rule name, and a unit
    test fails when the guide and the table name different rules.

- Coordinator: 17 modules are `pub(crate)`; the dead code that hid behind `pub` is gone (#636)

    Every module in the coordinator crate was `pub`, so the compiler could
    not tell an unused function from an exported one. The 17 modules that
    nothing outside the crate reaches (`adaptive_sort`, `audit_resources`,
    `catalog_ops`, `compaction_dispatch`, `ticket_credentials`,
    `dim_build_swap`, `distributed_scan`, `explain`, `flight_sql_helpers`,
    `parallel_probe_scan`, `parallel_scan`, `post_planning`,
    `prepared_statements`, `quack_executor`, `scan_pushdown`, `scheduler`,
    `suggest_bloom`) are now `pub(crate)`; the 34 that the `sqe-server`
    binary or the integration tests use stay `pub`. The lint then found:
    `FragmentFault::sqe_error_code` and `DistributedScanExec::worker_urls`
    had no caller (deleted); `with_max_retries` and
    `CoordinatorLocalScanExec::reason` were test-only (now `#[cfg(test)]`);
    `physical_filter_to_logical_lenient` was a wrapper only a test called
    (deleted, the test uses `physical_filter_to_logical_reporting`); and
    the per-sort `reason` string in `SortDecision` was computed and never
    shown, so the stripped-sort warning and log line now carry it.

- Crates: `sqe-metrics-core` holds the registry types; the policy, catalog, compaction and write crates depend on it, not on the telemetry stack (#635)

    Four library crates linked `sqe-metrics` for one type, `MetricsRegistry`
    (the catalog also for `propagation::trace_context_http_headers`), and so
    declared a dependency on the OTLP exporters, the OpenTelemetry SDK, the
    tracing subscriber and the axum `/metrics` server. The registry types
    and the propagation helpers now live in `sqe-metrics-core` (propagation
    behind a feature); `sqe-metrics` depends on it and re-exports both, so
    the coordinator, worker, server and lineage crates see the same API.
    The four crates (plus `sqe-trino-compat` and `sqe-quack-server`, which
    used propagation only) name the core crate under the dependency name
    `sqe-metrics`, so their sources are unchanged. One caveat, measured:
    the third-party closure of those crates barely moves, because
    `workspace-hack` (cargo-hakari) unifies every workspace dependency into
    every member on purpose; what changes is the crate graph and what the
    library crates may reach for.

- Crates: the `sqe-server` binary has its own crate; the coordinator library no longer depends on the worker (#635, #636, #589)

    `crates/sqe-coordinator/src/bin/sqe_server.rs` is now
    `crates/sqe-server/src/main.rs`, a binary crate that depends on both
    `sqe-coordinator` and `sqe-worker`. The coordinator library carried the
    worker dependency for the embedded-worker mode of that one binary, so a
    worker-only change rebuilt the coordinator library and everything above
    it. `cargo tree -p sqe-coordinator -e normal` no longer lists
    `sqe-worker` (it stays a dev-dependency for the chaos-worker and Hive
    differential rigs). Build with `cargo build -p sqe-server` or, as before,
    `cargo build --bin sqe-server` from the workspace root; the Dockerfile,
    benchmark scripts and docs that named `-p sqe-coordinator` for the
    binary are updated. The coordinator crate also drops `clap`, which only
    the binary used.

- Crates: the MCP endpoint no longer links the Trino server crate (#635)

    `sqe-mcp` depended on `sqe-trino-compat` for one function, the Arrow
    cell to Trino JSON value encoder, and so compiled the whole Trino HTTP
    server into the MCP crate. The encoder and its timestamp and interval
    formatting helpers now live in `sqe_trino_protocol::encode` behind the
    wire crate's `arrow` feature, next to the decoder they mirror;
    `sqe_trino_compat::types::arrow_value_to_json` is a re-export. MCP's
    first-party edges are `sqe-auth`, `sqe-core`, `sqe-sql` and
    `sqe-trino-protocol`. The `sqe-bench` edge named in the same finding was
    already gone (review 705).

- Catalog: `information_schema.tables` no longer loads every table (#664 follow-up)

    DataFusion's built-in `information_schema.tables` asks the schema provider
    for each listed name's type, and the trait default answers by loading the
    table: one `loadTable` round trip per table per metadata query, for a
    statement dbt and every BI tool issue constantly. The namespace snapshot
    now records which names came from the view listing, and
    `SqeSchemaProvider::table_type` answers from it: `BASE TABLE` or `VIEW`
    without touching the catalog. A name the snapshot does not know, or no
    snapshot at all, still takes the loading path. The wiremock catalog test
    asserts the type of a table and of a view with zero `loadTable` requests.

- Catalog: the nine scan tuning knobs travel as one `ScanTuning` struct (#575)

    `small_file_threshold_bytes`, `manifest_concurrency`,
    `prefetch_concurrency`, the two clustering-gate values, the runtime
    filter wait, the two bloom-probe values and `scan_fetch_ahead` were
    nine fields with nine setters on four types, forwarded field by field at
    each hop, with the literal defaults repeated in five places. A hop that
    forgot one silently kept a default, and `SqeCatalogProvider::with_namespaces`
    had done exactly that. Now `sqe_catalog::iceberg_scan::ScanTuning` holds
    them with `Default` as the one source of defaults and `from_config` as
    the one copy out of `[catalog]` / `[storage]`; the catalog, schema and
    table providers carry one `tuning` and hand it down with `with_tuning`,
    and `IcebergScanExec::with_tuning` applies it. The coordinator's copy
    is one line. `with_prefetch_concurrency` stays on the providers for the
    two coordinator call sites that adjust it alone; the other per-knob
    provider setters are gone. A unit test threads a non-default tuning
    from the table provider into the scan node and reads it back.

- Build: one dependency build for every cargo selection (cargo-hakari)

    `crates/workspace-hack` is a cargo-hakari managed crate that every member
    depends on. It pins the union of third-party features the workspace
    build resolves, so `cargo test -p sqe-coordinator`, `cargo build -p
    sqe-bench -p sqe-coordinator` (the bench scripts), `make test` and CI now
    share one compiled copy of the DataFusion and iceberg stack instead of
    one per selection (38 copies were found in `target/debug/deps`). The
    optional catalog backends stay out of it through `final-excludes`;
    `sqe-catalog` gains `hadoop` and `sql-sqlite` in its default set because
    sqe-cli always required them and every workspace build already carried
    them. Measured on a one-line coordinator change: `cargo test -p
    sqe-coordinator --no-run` 5m50s to 35 s, `cargo build -p sqe-bench -p
    sqe-coordinator` from a full dependency rebuild to 30 s; cold workspace
    build unchanged (8m25s vs 8m14s). Regenerate with `cargo hakari generate`
    after dependency changes; `ci/aikido-rust-extra.sh` fails when the crate
    is stale.

- CI: the image job only packages binaries compiled by cargo in the test stage

    `release-binaries` (test stage, `needs: []`) runs `cargo build` for the
    four binaries in parallel with the test gate and publishes them as an
    artifact; `Dockerfile.ci` is a COPY-only twin of the runtime stages, and
    the kaniko job consumes the artifact through `dependencies:` so the
    default-branch push still waits for the whole test stage. Compiling
    inside kaniko took 38 to 67 minutes after the tests and ignored every
    cache mount. Merge requests build with `dev-release` (no LTO) since that
    image is never published; main keeps `release`.

- CI: image build runs in parallel with the test gate on merge requests

    `aikido-build-validate` (MR only, `--no-push`, `needs: []`) starts at
    pipeline creation instead of after `aikido-test-rust`; the two jobs were
    95 percent of a 72-minute MR pipeline and ran back to back. It runs only
    when an image input changes (Dockerfile, manifests, lockfile, toolchain,
    vendor tree). The pushing `aikido-build` stays default-branch-only and
    behind the test stage, which is the platform's invariant. The two gate
    jobs (`aikido-test-rust`, `aikido-cargo-lock`) get `needs: []` so a
    compile no longer waits for the `.pre` scans (SAST alone has taken 11 to
    15 minutes on a saturated runner). `target/` is no longer added to the
    GitLab cache: the archive exceeded the 5 GiB object limit on every run, so
    each job spent ten minutes zipping a tree that never uploaded. The
    sqe-catalog feature matrix and `cargo xtask matrix-report` moved from the
    test job's tail into a parallel, blocking `rust-feature-matrix` job. The
    never-run `scenario-test-aws` skeleton and the duplicate GitLab
    Secret-Detection include are removed. The aikido include moves to v0.12.0,
    which carries the same gate changes upstream (aikido !155), so the local
    `rust-feature-matrix` job and the `needs: []` overrides are gone again.
    Baseline and the rest of the plan:
    `docs/internal/plans/2026-09-04-build-test-time-program.md`.

### Added

- MCP: audit attribution of the calling agent, and a per-credential auth rate limit

    Every MCP tool call now stamps the session's client label with
    `mcp:<tool>:<client name>/<client version>`, the field Trino HTTP fills
    from `X-Trino-Source`. The client name and version come from the
    `clientInfo` sent on `initialize`; SQE answers with an `Mcp-Session-Id`
    header and applies the label to every later call that echoes it under
    the same identity. The id is advisory: an unknown one, one from before a
    restart, or one issued to another identity falls back to the sanitized
    `User-Agent`, then to `mcp:<tool>`. The audit `Actor` gains an optional
    `app_name` carrying this label for every protocol (OCSF `actor.app_name`),
    so an OCSF event for an AI agent's query is no longer indistinguishable
    from a Flight SQL client's, and `whoami` reports the resolved `client`.
    The MCP authentication rate limit is keyed on `(peer IP, bearer
    fingerprint)` instead of `(peer IP, "mcp-bearer")`, the same tuple the
    Trino path spends; agents behind one proxy address get separate budgets
    and a token-rotating attacker does not.

- MCP: catalog scoping for agents (`write_catalogs`, default catalog and schema)

    `[mcp] write_catalogs` is an allowlist for the change tool: the
    statement's parser-visible target (the table of INSERT, UPDATE, DELETE,
    MERGE, CREATE TABLE [AS], ALTER TABLE, DROP, TRUNCATE, COMMENT; the view of
    CREATE VIEW; the schema of CREATE/DROP SCHEMA) must resolve to a listed
    catalog. Sources are reads and stay with policy enforcement. While the
    gate is active an unresolvable target, or a kind with no target (CALL,
    grants, policy DDL), is refused rather than guessed. `[[hive.roots]]`
    catalogs need the explicit entry even with an empty list: Hive has no
    per-user storage credentials, so an agent writing there acts as the
    engine, and the config logs that choice at startup. `[mcp]
    default_catalog` / `default_schema`, overridable per static principal,
    are set on every MCP session so agents can use two-part names and one
    agent can be pinned to one warehouse. MCP now classifies SQL through the
    engine's `SqlFrontDoor` (`WireDialect::Mcp`), so an agent's statement is
    parsed exactly as a Flight or Trino client's. Hive over MCP is documented:
    only configured roots are reachable (ATTACH is per-session), and
    `get_table_stats` is Iceberg-only.

- MCP: `search_tables` and `sample_rows` tools; access-control end-to-end suite over `/mcp`

    `search_tables(pattern, [catalog])` walks `SHOW SCHEMAS` and `SHOW TABLES`
    for one catalog and matches a LIKE pattern in the server (a bare word is
    a case-insensitive substring match; the catalog defaults to the
    session's; a schema the caller may not list is skipped). Not
    `information_schema.tables`: a catalog-qualified
    `<catalog>.information_schema.tables` is answered by DataFusion's
    built-in listing, which knows the system schemas and already-loaded
    tables only (measured against the Ranger stack: 40 system rows, no
    fixture table). `sample_rows(catalog, schema, table, [limit])` is
    `SELECT * LIMIT n` as the caller, default 10, capped at 100, so row
    filters and masks apply. `tests/it/mcp_access_control_e2e.rs` drives the
    MCP router in-process over a Ranger-wired `QueryHandler` with the
    personas' real Keycloak sessions: denied-but-valid reads, `list_tables`
    parity with `SHOW TABLES`, MASK_NULL / MASK_SHOW_LAST_4 and a row filter
    through `execute_sql_readonly` and `sample_rows`, the change tool's role,
    catalog and source gates against a live Polaris INSERT grant. Runs under
    `scripts/access-control-test.sh` (the `access_control_e2e` filter matches
    the module name). Before this, masking through MCP was reasoned from
    "same QueryHandler", not measured.

- Experimental Puffin NDV statistics consumer (`query.puffin_statistics`)

    Tables that opted in to `write.puffin.stats = 'true'` already carried a
    theta-sketch sidecar per column with an `ndv` estimate duplicated into the
    Iceberg `StatisticsFile` blob metadata. Nothing read it. With
    `query.puffin_statistics = true` (env `SQE_QUERY__PUFFIN_STATISTICS`,
    default false) the coordinator registers an optimizer rule that attaches
    DataFusion 55 `StatisticsRequest::DistinctCount` requests to every
    projected scan column, the Iceberg table provider answers them from the
    current snapshot's statistics metadata as `Precision::Inexact` without
    fetching the Puffin body. A second, independent flag
    `query.statistics_registry` switches on
    `datafusion.optimizer.use_statistics_registry`; the two are separate
    because the first SF1 A/B showed the registry, not the NDV values, moving
    TPC-H hash-join build sides onto the fact table (q17 +40%). Both default
    off. `BENCH_PUFFIN_STATS=1` / `BENCH_STATS_REGISTRY=1` on the benchmark
    scripts drive the arms against an identical baseline load.

    The sidecar writer itself never ran on the default path before this
    change: CTAS and INSERT are routed through the streaming handlers, which
    did not call it. A `ThetaSketchAccumulator` now taps the batch stream, and
    Decimal, Date, Time and `Utf8View` columns (the type DataFusion 55 reads
    Parquet strings as) get estimates instead of `ndv = 0` or no blob.

- MCP auth modes for deployments with no identity provider

    `[mcp.auth] mode` selects how callers authenticate to `/mcp`: `oauth`
    (default, unchanged), `static`, or `anonymous`. A catalog reached with
    engine credentials (AWS Glue, S3 Tables, an attached warehouse, an
    auth-less Nessie) has no user tokens to validate, and MCP previously had
    no way to serve it: the scope check reads OAuth claims from a JWT, and the
    validator demanded an authorization server. `static` matches the caller's
    bearer against `[[mcp.auth.principals]]` in constant time and adopts that
    principal's user and roles; the token comes from `token_env` (preferred)
    or `token_b64`, resolved once at startup. `anonymous` accepts every caller
    as one configured identity. The static comparison lives in `sqe-mcp`
    rather than the auth chain on purpose: a no-IdP chain typically ends in
    the `anonymous` provider, which accepts any credential, so delegating
    would let a WRONG token authenticate. Neither mode forwards the MCP bearer
    upstream; the session carries an empty catalog token, as the anonymous SQL
    path already does. In both modes the OAuth surface stands down: no
    `/.well-known/oauth-protected-resource` routes, a bare
    `WWW-Authenticate: Bearer` challenge, and `authorization_servers` required
    only in `oauth` mode. Anonymous mode is refused at startup when any
    identity-provider entry is present in `auth.providers`, under
    `production_mode`, or with `allow_writes = true`; static mode is refused
    with no principals, a token under 16 characters, an unset `token_env`,
    malformed `token_b64`, two principals sharing a token, or writes enabled
    with no principal holding a `write_roles` role. Static mode carries no
    OAuth scopes, so the write gate is roles plus source authorization, and
    the docs say plainly that these modes have no last line of defense at the
    source. The same audit closed a hole in the mode left alone:
    `mcp.auth.mode = "oauth"` combined with the `anonymous` auth provider is
    now a startup error, because OAuth mode reads scopes from the bearer's
    payload and delegates signature verification to the chain, so a provider
    that verifies nothing would have accepted an unsigned token carrying the
    read scope.

- Model Context Protocol endpoint (OAuth resource server)

    The coordinator can expose an MCP Streamable HTTP endpoint (protocol
    revision 2025-11-25) from the main `sqe-server` binary, off by default
    behind a new `[mcp]` config block. The endpoint is a protected OAuth
    resource, not an authorization server and not a credential proxy: the
    caller's `Authorization: Bearer` goes through SQE's existing auth chain,
    the validated identity becomes the same per-user `Session` Flight SQL and
    Trino HTTP use, and that same bearer is forwarded to the source catalog
    and storage. There is no MCP service account and no shared root
    credential, so the invariant is `user bearer -> MCP -> Session ->
    catalog/storage`. SQE publishes RFC 9728 protected-resource metadata at
    `/.well-known/oauth-protected-resource` and
    `/.well-known/oauth-protected-resource/mcp`, and answers unauthorized
    calls with a `WWW-Authenticate: Bearer` challenge carrying
    `resource_metadata` and the missing scope; clients run Authorization Code
    with PKCE and the RFC 8707 `resource` parameter against their own
    authorization server. Nine read tools (`execute_sql_readonly`,
    `list_catalogs`, `list_schemas`, `list_tables`, `describe_table`,
    `get_table_ddl`, `get_table_stats`, `explain_query`, `whoami`) unlock on
    the `read_scope`. `execute_sql_readonly` accepts exactly one statement and
    is gated by SQE's SQL parser and statement classifier rather than a
    keyword regular expression. `execute_sql_change` is absent from
    `tools/list` unless `allow_writes = true`, and a call then needs three
    independent authorizations: the OAuth write scope, an SQE role in
    `write_roles` (default `data_writer`), and source authorization for that
    user and statement. OAuth scopes bound the MCP surface only; they grant no
    catalog, table, row, column or storage access. Responses are bounded by
    `max_result_rows` (1000) and `max_response_bytes` (2 MiB) with an explicit
    `truncated` flag, and requests carrying an `Origin` header are rejected
    unless the exact origin is allow-listed (DNS-rebinding defense; native
    clients send no `Origin`). New `sqe-mcp` crate; reference page in
    `docs/site/book/src/deployment/mcp.md`; runnable end-to-end stack with
    Codex and Claude Code client templates in `quickstart/mcp/` (14/14 checks
    against live Keycloak + Polaris + RustFS on 2026-08-28).

- Per-caller namespace visibility in metadata listings

    `SHOW SCHEMAS`, `information_schema.schemata`, and Flight SQL
    `GetDbSchemas` no longer leak the NAMES of namespaces the caller holds
    no grants in. On the REST/Polaris backend, each namespace returned by
    `listNamespaces` is probed once per session-catalog build with the
    caller's bearer (Polaris `LOAD_NAMESPACE_METADATA`, answered per caller
    by the OPA bridge); a 403 drops the name from every metadata surface.
    Any other probe failure fails open and keeps the name — namespace
    contents remain protected by the per-operation checks regardless.
    `information_schema` now derives its schema list from the same filtered
    cache as `SHOW SCHEMAS`, removing the second unfiltered listing path.
    Single-identity backends (Glue/HMS/JDBC/Hadoop) skip the filter; the
    `[catalog] namespace_visibility_filter = false` flag restores the old
    behavior. Probes run 8-at-a-time, once per session, never per query.

### Removed

- sqe-planner: the stage and shuffle planner that no binary called (#551)

    `stage_planner.rs`, `shuffle_exec.rs`, `distributed_join.rs`,
    `distributed_sort.rs`, `distributed_aggregate.rs`, `split_files` and
    `SortConsumer`: about 5,000 lines of `ExecutionPlan` and
    `PhysicalOptimizerRule` implementations, 148 unit tests, and the
    `shuffle-planning` cargo feature. The executed topology is a distributed
    scan with every join, aggregate and sort on the coordinator; these
    modules were Ballista-era scaffolding for a stage-based MPP that the
    roadmap still describes but nothing plans, and each DataFusion upgrade
    was paying to migrate operators that never ran. `external_aggregate`,
    `grace_hash_join` and `predicate_transfer` stay: dated plans wire them
    in. The crate-level doc now describes the live surface.

- Wind down the Apache Ballista distributed-execution integration

    Ballista 53 was evaluated as an opt-in distributed engine behind a
    `[query] engine = "ballista"` flag, with the bespoke layer staying the
    default. It reached correctness parity on the common path (TPC-H 22/22)
    but was ~2.2x slower where it completed, could not finish the TPC-DS
    analytical core (an upstream datafusion-proto aggregate-serialization
    assertion plus Ballista evicting an executor on a task-level error), and
    its scheduler is less capable than SQE's `WeightedScheduler` (Ballista 53
    dropped consistent-hash affinity, has no scan locality, no straggler
    handling). The `sqe-ballista` crate, the `QueryEngine` enum, the
    `[query] engine` config field, and all coordinator/worker integration
    wiring are removed. Bespoke distributed execution is the only engine.

    The ADBC unpadded-base64 Flight SQL Basic-auth handshake fix found during
    this work is kept (it fixes dbt-sqe / Go ADBC driver connectivity
    independent of the engine). Decision and borrowable findings:
    `docs/ballista-evaluation-learnings.md`. Historical detail:
    `docs/archive/ballista-evaluation/`.

### Bug Fixes

- Config: an S3 spill bucket that is also a table-data bucket is refused at load (#382)

    Spill objects are reaped only by a bucket lifecycle rule on their tag,
    and the spill prefix check in `sqe-spill` is a four-string denylist, so
    a spill bucket that also holds a warehouse puts table files one
    misconfigured rule from expiry. `validate()` now compares
    `worker.spill.s3.bucket` (when the backend is `s3` or `tiered`) with the
    bucket of every `[[hive.roots]]` location and every `s3://` warehouse in
    `[catalog]` / `[catalogs.*]`, and refuses a match by name. Found on
    the way: `validate()` still refused `worker.spill.backend = "s3"` as
    "not implemented yet" while accepting `"tiered"`, which reaches the
    same S3 segment store; the stale refusal is gone and both backends
    now require `worker.spill.s3.bucket` instead. The configuration
    reference gains the `[worker.spill.s3]` block with the
    dedicated-bucket and lifecycle-rule requirements it never documented.
    Of the other #382 items, the quota is already reserved by
    compare-and-swap and refunded on abort, and `finish()` already PUTs
    once (both covered by tests); the low items (materialized reads,
    counters reset on restart) stay open.

- Planner: the sort admission gate budgets one merge buffer per input partition (#412)

    `SortMemoryRule` gated every unbounded sort against a fixed fan-in of
    eight merge buffers. With the 8 MiB grant floor (a quarter of it is
    merge headroom) that is 32 buffers of room, so the gate could not fire
    on any configuration and the read path has run without sort admission
    in practice. The fan-in now defaults to the session's
    `datafusion.execution.target_partitions`, which is how many sorted runs
    a partitioned `SortExec` merges; `with_max_fan_in` still pins it. On
    the default 256 MiB grant this admits up to 1,024 partitions, so
    ordinary deployments see no change; a small `query.max_query_memory`
    with a wide `target_partitions` is now refused at plan time instead of
    merging past the pool.

- Write path: sort-on-write sources run the sort admission gate; a merge that cannot fit fails at plan time, not as an OOM (#412)

    A sorted SELECT is refused at plan time by `SortMemoryRule` when the
    sort grant cannot reserve merge headroom for the plan's fan-in, because
    DataFusion's `ExternalSorterMerge` cannot spill. The write path never
    ran that rule: `WriteHandler` planned CTAS, INSERT ... SELECT and the
    MERGE source and rewrite through `DataFrame::execute_stream`, so a
    sort-on-write whose merge did not fit ran anyway and took the
    coordinator down mid-write. Every write source now goes through
    `execute_source_stream`, which plans, runs the same rule with the
    session's `target_partitions` as the merge fan-in, and refuses with
    `RESOURCE_EXHAUSTED` naming the knobs before a file is written. The
    grant formula is one function in `sqe-planner`, shared with the read
    path. Still open on #412: budgeting N partition merges for a
    partitioned target; the per-partition writers themselves are bounded
    by default since 905.

- Config: `[query]` byte sizes and the OpenLineage rules are checked at load (#637)

    Six `[query]` sizes (`per_user_memory_budget`, `max_query_memory`,
    `distribution_threshold`, `target_task_size`,
    `runtime_filter_inlist_max_size`, `fanout_buffer_budget`) were parsed
    where they were used: the planner read `distribution_threshold` and
    `target_task_size` with `unwrap_or(0)`, so a typo silently turned
    distribution off, and the handler constructor read the memory budgets,
    so a typo failed the first query rather than the boot. They now go
    through the same byte-size validator as every other size, and the
    error names the field and the value. The `[metrics.openlineage]`
    rules ran only when the coordinator built its observer; `validate()`
    runs them for every binary when the block is enabled.

- Auth: one pre-authentication rate limiter in front of the provider chain (#562)

    Every listener re-implemented the same check before calling the auth
    chain: Flight SQL in its handshake, the dashboard guard, MCP and Trino
    each with their own key derivation, and Quack with its own governor.
    They disagreed on what counted (Flight keyed on the username, MCP on a
    bearer fingerprint, the dashboard on nothing until recently) and the
    audit review (#652) found bearer paths that reached the IdP uncapped.
    `sqe_coordinator::rate_limiter::RateLimitedAuthProvider` now wraps the
    chain that `sqe-server` builds: it keys on the peer address plus the
    username, bearer fingerprint or client certificate CN, refuses with the
    new `AuthError::RateLimited` before the inner provider runs, and every
    entry point maps that one error to its wire form (Flight
    `RESOURCE_EXHAUSTED`, dashboard and MCP `429` with `Retry-After`). The
    peer address travels in `FlightCredentials.peer_ip`; a credential without
    one passes the wrapper untouched. All five listeners are on it: Flight
    SQL, the dashboard, MCP, Trino (`TrinoAuthenticator` now receives the
    peer host, `TrinoAuthRateLimiter` is gone, the denial is still a 429 on
    every route) and Quack (its private 10 per second per-IP governor is
    gone; the connection request is on the same per-minute budget as every
    other bearer, with the same `SQE-RATELIMIT` error on the wire).

- Write path: one field-id stamping implementation (#600)

    Two implementations stamped Iceberg field ids onto Arrow batches and
    disagreed: `stamp_field_ids` behind the buffered `write_data_files`
    scanned every batch for nulls to decide nullability and cast per batch,
    while `build_stamped_schema` / `apply_stamped_schema` behind the
    streaming writer marked every column nullable and took types from the
    Iceberg schema. Both ran in production (streaming CTAS and INSERT on one,
    the CoW per-file rewrite, lease and ledger rows and the delete key files
    on the other), so any type-mapping fix had to land twice or writes
    diverged. The buffered writer is now a one-shot stream into
    `write_data_files_streaming`, the equality-delete key writers use the
    shared `stamp_batches`, and `stamp_field_ids` is gone. Same file naming,
    same partitioned fan-out (the vendored `TaskWriter`), one stamping rule.

- Coordinator: query and write planning run on a dedicated 64 MiB stack (#640)

    A stack overflow in Rust is a process abort. The planning phases (SQL to
    logical plan, the policy rewrite, the optimizer, physical planning, the
    post-planning rules) are recursive tree walks whose depth follows the
    query, and they ran on whichever 8 MiB request thread picked up the
    task; one deep `IN (...)` list or one MERGE with a wide policy rewrite
    took the coordinator down with every in-flight query. Both query paths
    (`execute_query`, `open_stream`) and both write paths (CTAS and INSERT
    source planning) now run those phases through
    `sqe_core::runtime::on_planning_stack`: on the multi-thread runtime the
    worker hands its core back to the scheduler and a scoped thread with
    64 MiB of stack drives the phase on the same runtime; on a
    current-thread runtime (test bodies) the phase runs inline. Execution
    stays on the runtime threads. The requirement is bounded to planning, so
    `coordinator.runtime_stack_mib` no longer has to be sized for the
    deepest plan anyone might send. Still open on #640: the integration
    suites keep `RUST_MIN_STACK` because `#[tokio::test]` bodies are the
    current-thread case, and the release-profile deep-shape guards stay
    release-only.

- MemoryGovernor: grants release by unique id; the reclaim counter counts real reclaims (#380)

    `release` matched the first active grant with the same `(query_id, name)`,
    so two concurrent same-named grants (shuffle partitions of one query)
    returned the wrong one's bytes while both were live. Every admission now
    gets a monotonic id, the guard from `try_admit_guarded` releases exactly
    that grant, and `reclaims` increments only when a pressure pass shrank
    something; it used to count every pass, including ones with nothing to
    shrink. The `LiveConsumerRegistry` had the same shape (#383): keyed by
    `(query_id, name)`, so the first same-named guard to drop evicted the
    other, still-live consumer from reclaim. It is keyed by a per-registration
    handle now, and `reclaim_all` snapshots the consumers and runs the
    callbacks with the registry unlocked, so a spilling consumer that
    re-enters the registry cannot deadlock. Still open on #380: real
    `try_reclaim` wiring, pool sizing to what the governor gates, and
    advisory rather than hard rejects; on #383: manifests built from real
    segments.

- S3 spill store: quota reserved atomically per writer, one PUT per segment (#382)

    `reserve_quota` read the counters and the `fetch_add` happened in
    `finish`, so N concurrent writers all passed a stale check and could
    overshoot `max_bytes` / `max_objects` by N segments. The reservation is
    now a compare-and-swap in `create_writer`, held by the writer, refunded
    when the writer aborts or is dropped, and reconciled to the bytes
    actually written in `finish`. `finish` also PUT the whole body twice
    (a `.partial` staging copy, then the final key) and issued a DELETE, for
    no atomicity gain: S3 PUT is atomic. It now PUTs the final key once with
    the segment's lifecycle tags. `S3SegmentStore::from_config` warns at
    startup that orphan reaping depends on a bucket lifecycle rule for
    `sqe-spill=true` that SQE does not create, and that the bucket must be
    dedicated to spill. Still open on #382: cross-checking the spill bucket
    against the warehouse, a streaming read path, and counters that survive
    a restart.

- Dashboard: bearer tokens pass the pre-auth rate limiter before validation (#562)

    The operator dashboard's `require_admin_bearer` guard was the one bearer
    entry point that never consulted `AuthRateLimiter`; Flight, Trino (since
    #622) and MCP (since !991) all do. Validating a garbage bearer is not
    free (a JWKS refetch, an IdP or STS round trip per attempt), so anyone
    reaching the health/web port could drive that cost without limit. The
    guard now keys `(client ip, token fingerprint)` against the same
    limiter instance the other paths share and answers 429 with
    `Retry-After: 1`; a request without a bearer still gets the anonymous
    401 and spends no budget. Remaining on #562: a single
    `RateLimitedAuthProvider` wrapper in the auth chain, which needs the peer
    address to travel with `FlightCredentials` first.

- `information_schema.tables` lists every namespace, not only the ones the session already named (#664)

    With `with_information_schema(true)` DataFusion's built-in provider
    answers every `information_schema` reference, catalog-qualified or not,
    and enumerates each catalog through the synchronous `schema_names()` and
    `table_names()` hooks, which serve snapshots only. The pre-plan refresh
    filled the snapshots of the namespaces a statement named, and an
    `information_schema` read names none, so a session that had not touched
    a namespace saw no tables in it: the MCP `search_tables` probe got 40
    rows of `information_schema` and `runtime` entries and no `ac.orders`.
    Hive catalogs already refreshed every database for such a read.

    Iceberg catalogs now do the same: an `information_schema` read re-lists
    the visible namespaces (cooldown-gated, so an externally created
    namespace appears) and refreshes every namespace's table snapshot that is
    older than its TTL, eight at a time. A `WHERE table_schema = '<ns>'`
    conjunct (dbt's `get_columns_in_relation`, `SHOW COLUMNS`, `DESCRIBE`)
    refreshes that one namespace only, in the catalogs the statement
    qualifies. Pinned live against the Ranger stack with a fresh session,
    whose snapshots are cold by construction.

- Worker: the scan byte budget is one budget per worker, not one per scan (#407)

    `[worker.memory] scan_budget` was parsed, resolved and counted in the
    startup headroom check while reaching no code. Every `DoGet` derived a
    private budget of half the pool, so N concurrent scans held N budgets
    and the only thing that stopped them was the pool refusing a
    reservation, which fails the query instead of slowing the scan. That is
    the term behind the SF10 TPC-DS inventory OOMs on a 4 GB worker.

    Bootstrap now builds one `ScanBudget` from `scan_budget` (default a
    fifth of `worker.memory_limit`) and every `DoGet` admits against it; a
    service built without the setting shares one pool-derived default.
    The budget has two lanes. Decoded batches are admitted on the decode
    lane and released as the coordinator drains them. An open file's
    compressed bytes are charged on a fetch lane (a quarter of the budget,
    one file capped at half of it) and released when the file is drained.
    One shared lane for both deadlocks: eight scans each holding a fetch
    charge fill it and then all wait for a batch admission that can never
    be granted. Each scan also reserves its previous batch's size before
    decoding the next, so a full lane stops the parquet reader instead of
    decoding into RAM first and waiting afterwards. The heartbeat's
    `scan_budget_free_bytes` now reports the decode lane.

- Flight SQL accepts JWT bearer tokens via the configured provider chain

    Before this fix the coordinator built `SessionManager::new(authenticator)`
    in `main.rs` / `sqe_server.rs`, which gave Flight SQL only the legacy
    OIDC password-grant `Authenticator`. Bearer-only credentials (the
    common case for backend-bridged JWTs from a frontend BFF) returned
    `NotMyCredentials`, which surfaced to clients as
    `Authentication failed: credentials not handled by this provider`
    even when `[[auth.providers]]` declared a `bearer_token` provider
    that the Trino-compat HTTP path accepted on the same JWT.

    The fix builds the auth chain via `build_auth_chain` once and routes
    it into both endpoints. Flight SQL now goes through the same chain as
    Trino HTTP. Adds `SessionManager::with_provider_and_legacy(provider,
    authenticator)` so the chain handles new requests while the legacy
    `Authenticator`'s background refresh task keeps existing
    username/password sessions current.

    Workaround for older builds: put `bearer_token` first in the chain.
    Once this fix is rolled out, ordering no longer matters.

- Remove rsa crate. Static test keypair eliminates RUSTSEC-2023-0071

Replace runtime RSA key generation in bearer_token tests with a
    pre-generated static PEM keypair. The rsa and pkcs1 dev-dependencies
    are removed entirely, eliminating the Marvin Attack advisory.
- Remove unused base64::Engine import in bearer_token tests

Caught by cargo clippy during functional audit. The import was
    left over after removing the rsa crate (Task 4).

### Documentation

- Add OSS release + security audit implementation plan

17-task plan covering Spec A (OSS Release Readiness) and Spec B
    (Security & Functional Audit) from the design spec.
- Add CONTRIBUTING.md

Covers commit format, testing requirements, code review process,
    and license agreement for contributors.
- Add AUDIT.md — security and functional audit report

Structured review of auth passthrough, error sanitization, token
    validation, TLS, config secrets, query cancellation, and dependency
    security. 1,218 tests passing, all advisory checks clean.

    Notable findings:
    - rsa crate removed (RUSTSEC-2023-0071 eliminated)
    - JWT audience validation silently disabled when unconfigured
    - Session file persistence writes raw tokens (opt-in, not default)
    - Example config has MinIO defaults and ssl_verification=false
    No critical vulnerabilities found.

### Miscellaneous

- Add Apache 2.0 LICENSE file

Standard Apache License 2.0 at repo root. No per-file headers —
    repo-level LICENSE is sufficient for new projects.
- Add deny.toml for cargo-deny advisory checking

Ignores RUSTSEC-2024-0436 (paste crate, unmaintained but
    feature-complete proc macro, transitive from arrow/datafusion).
- Add retro-tagging script for 44 historical MRs

Maps each merged MR to a semver tag via glab API. Idempotent,
    supports --dry-run and --push flags. Creates annotated tags on
    the merge commit SHAs.
- Add cliff.toml for git-cliff changelog generation

Conventional commit grouping (feat/fix/docs/chore/perf/refactor).
    CHANGELOG.md generated after retro-tagging historical MRs.
- Bump all crate versions from 0.1.0 to 0.15.0

Aligns Cargo.toml versions with the actual release state after
    44 merged MRs and 493 commits.

### Security

- Add clippy, cargo-audit, cargo-deny to MR pipeline

New 'check' stage runs before tests with:
    - cargo clippy (strict, -D warnings)
    - cargo audit (security advisories)
    - cargo deny check advisories (with deny.toml policy)

### Ci

- Add release pipeline triggered on tag push

On v* tag push: generates release notes via git-cliff, creates
    GitLab release with the notes. Reuses existing test + build stages.

## [0.28.0] — 2026-04-08

### Documentation

- Cherry-pick scheduling evolution design spec before branch cleanup

Preserves the cost-aware, bin-packing, and adaptive scheduling design
    spec from the docs/scheduling-design branch — the only unmerged content
    not already on main.
- Add implementation plan for dbt-sqe adapter and ALTER TABLE schema evolution
- Mark dbt-sqe adapter and ALTER TABLE schema evolution as done

Update nextsteps.md and README.md roadmap. Fix minor unused import
    warnings in dbt adapter Python files.

### Features

- **sql:** Classify ALTER TABLE ADD/DROP/RENAME/ALTER COLUMN as AlterSchema

Add AlterSchema(Box<Statement>) variant to StatementKind for routing schema
    evolution operations (ADD COLUMN, DROP COLUMN, RENAME COLUMN, ALTER COLUMN)
    to a dedicated handler, distinct from RENAME TO (→ Rename) and unknown ops
    (→ Utility). Includes 6 new tests and updates 2 existing utility-expectation
    tests to the new variant.
- **coordinator:** Route AlterSchema to catalog_ops

Wire the AlterSchema StatementKind variant (added in A1) to
    catalog_ops.alter_table_schema so that ADD/DROP/RENAME COLUMN and
    ALTER COLUMN statements are dispatched to the new handler.
- **coordinator:** Implement ALTER TABLE schema evolution

Add CatalogOps::alter_table_schema that handles ADD COLUMN, DROP COLUMN,
    RENAME COLUMN, and ALTER COLUMN (SET/DROP NOT NULL, SET DATA TYPE) against
    Iceberg tables via the Polaris REST catalog.

    Implementation notes:
    - sql_type_to_arrow is made pub(crate) so catalog_ops can reuse it
    - Schema fields are loaded, mutated in-memory, then a new Schema is built
    - Commit goes through SessionCatalog::commit_schema_update (new method) which
      makes a direct REST POST rather than using TableCommit::builder().build(),
      whose build() is pub(crate) in the upstream iceberg crate and thus inaccessible
    - TableUpdate and TableRequirement are Serialize/Deserialize so they can be
      sent as JSON in the commit payload
- **dbt:** Scaffold dbt-sqe adapter package with connection manager and adapter classes

Adds the full dbt-sqe Python package under adapters/dbt-sqe/ — namespace packages,
    setup.cfg, SQECredentials/SQEConnectionManager (ADBC Flight SQL), SQEAdapter,
    SQEColumn, SQERelation, and include scaffolding (dbt_project.yml, sample_profiles.yml).
- **dbt:** Add SQL macros for metadata, DDL, materializations, and catalog

Add Jinja SQL macros for the dbt-sqe adapter covering metadata discovery
    (list_relations, get_columns, list_schemas, check_schema_exists), DDL helpers
    (create_table_as, create_view_as, drop/rename/create/drop schema),
    materializations (table, view, incremental with append/delete+insert/merge,
    seed), and catalog introspection. Also fix minor import/unused-import lint
    issues in connections.py, relation.py, and __init__.py.

### Miscellaneous

- Docs cleanup, archive completed work, add dbt+schema evolution spec

- Update nextsteps.md, README.md, features.md, roadmap.md to reflect
      current state: distributed execution done, pluggable auth done,
      DataFusion 52, adaptive sort, all dates corrected
    - Archive 5 completed openspec changes (core engine, security hardening,
      docker packaging, streaming execution, pluggable auth)
    - Archive 16 completed superpowers plan files
    - Mark pluggable-auth last 4 tasks as done (OAuth2 redirect implemented)
    - Fix "single-node only" limitation in features.md (distributed is done)
    - Add design spec for 7.1 (dbt-sqe adapter) and 7.3 (ALTER TABLE schema evolution)

## [0.27.0] — 2026-04-07

### Bug Fixes

- Resolve clippy needless_borrows_for_generic_args warnings

Remove unnecessary & on format!() calls passed to register_table()
    and deregister_table() — the functions accept impl Into<String>.
- Add bench-2w compose, fix port mappings and metrics checks

- Add docker-compose.bench-2w.yml with benchmark-matrix memory configs
    - Fix docker-compose.bench-4w.yml: expose all worker + metrics ports
    - Fix benchmark-matrix.sh: use correct metrics port (29090) for
      distributed configs, use bench-2w compose instead of distributed.yml

    Port map (no conflicts with production defaults):
      Test stack: 18181 (Polaris), 19000 (RustFS)
      Single-node bench: 60051, 18080, 19090
      Distributed bench: 60051, 28080, 29090, 60061-60064, 29091-29094
- Fix Docker memory parsing and add --yes flag for non-interactive mode

Memory parser was summing both used+limit columns from docker stats
    (reporting 151GB on a 36GB machine). Now parses only the left side
    (actual usage). Added --yes/-y flag to skip interactive prompts.
- Robust Docker memory parsing and safer container stop logic

- Use printf %d instead of print int() to avoid newline issues in bash
    - Parse GiB/MiB/KiB explicitly from docker stats used column only
    - Never stop sqlengine-* containers (test stack) when freeing memory
    - Stop by compose project, not individual containers
    - Default DOCKER_MEM_MB to 0 if parsing fails
- Use --config flag for sqe-server in bench compose files

sqe-server uses clap with --config flag, not positional arg.
    The bench-2w and bench-4w compose files were missing --config,
    causing coordinator to fail at startup.
- Stop previous distributed stacks before starting new ones

Docker Desktop crashes when two distributed stacks run simultaneously
    on 36GB machines (2w + 4w = 7 SQE processes + infra exceeds VM limit).

    Now tears down any running distributed stack before launching the next.
    Also adds memory safety check — skips distributed configs when
    insufficient free RAM to avoid Docker VM OOM crash.
- Use sqe_coordinator:: instead of crate:: in main.rs binary

### Documentation

- Add streaming execution design spec and implementation plan

Phase A (safe): coordinator spill-to-disk, late materialization,
    Iceberg scan planning (file pruning, sort-order detection, bloom filters),
    S3 I/O pipeline, SortMergeJoin fallback for large joins.

    Phase B (fast): Flight DoExchange shuffle, distributed range-partition
    sort, distributed joins (broadcast, shuffle hash, sort-merge, predicate
    transfer), multi-endpoint Flight SQL, two-phase aggregation.

    30 tasks across 10 parallel workstreams. Prerequisites: finish 3
    remaining pluggable auth tasks, verify DF 52 capabilities.

    Stays on DataFusion 52 / arrow-rs 57 — DF 53 upgrade deferred until
    RisingWave iceberg-rust fork rebases (fork provides rewrite_files()
    which upstream lacks).
- Update plan with DF 52 verification results

Key finding: pushdown_filters=true has no effect on Iceberg scans —
    SQE's custom IcebergScanExec bypasses DataFusion's ParquetExec. The
    full custom RowFilter implementation (Tasks 4-6) is required.

    Also confirmed: FairSpillPool, SortMergeJoinExec, iceberg manifest
    stats, and sort order API all available on DF 52. Actual iceberg-rust
    version in Cargo.lock is 0.8.0 (RisingWave fork), not 0.9.
- **config:** Expand [auth.external] example with all fields and flow docs

Add documentation for the Authorization Code + PKCE flow (Trino SSO)
    and Device Code flow (CLI). Include previously undocumented fields:
    accept_invalid_certs, authorization_endpoint, token_endpoint, and
    device_authorization_endpoint overrides.
- Update nextsteps for Phase A completion, mark Phase B as next

Phase A streaming execution complete: coordinator spill, late
    materialization, Iceberg scan planning, S3 I/O, SortMergeJoin fallback.
    21/22 TPC-H SF1 on 512MB. Pluggable auth also complete.
- Update documentation for streaming execution (Phase A + Phase B)

Update roadmap, nextsteps, book chapters, and ebook chapters to reflect
    the completed streaming execution work: coordinator spill-to-disk,
    late materialization, scan planning, S3 I/O pipeline, SortMergeJoin
    fallback (Phase A), DoExchange shuffle, distributed sort/join/aggregate,
    multi-endpoint Flight SQL, Trino function compat (Phase B).

    New files:
    - docs/book/src/architecture/streaming-execution.md
    - docs/book/src/architecture/research-papers.md
    - openspec/changes/streaming-execution/ (proposal, design, tasks)

    TPC-H SF1: 21/22 on 512MB coordinator with spill.
- Add historical benchmark comparison and benchmark storage guidance
- **ebook:** Add streaming execution benchmark analysis to Chapter 16

Per-query comparison table (Apr 2 baseline vs Apr 6 distributed, 3.1x).
    Three performance patterns analyzed: metadata-light (6-8x), scan-heavy
    (2-2.5x), join-heavy (3-4x). The 512MB spill test story. Why benchmark
    results are committed to the repo for historical tracking.
- Add full benchmark matrix analysis across all suites and configs

Analysis (benchmarks/results/analysis-2026-04-07.md):
    - 169 queries across 5 suites, 3 deployment configs
    - Spill: 512MB=30/1.1GB, 8GB=128/27.7GB (TPC-E), distributed=3/49MB
    - Key: 8GB spills MORE than 512MB (runs TPC-E that 512MB cannot start)
    - All SF1 queries ran locally (tables <4 files, below distribution threshold)
    - Metrics gaps: footer cache, pruning, late-mat counters not yet wired

### Features

- **trino:** Add bearer JWT passthrough fallback in submit_query

When the bearer token provider rejects a JWT-shaped token (e.g. JWKS
    unavailable), submit_query now falls back to accepting the raw JWT as a
    passthrough token — matching the Flight SQL BFF path behavior. Non-JWT
    opaque tokens are still rejected with 401.

    This completes Task 13.6: the no-credentials + OAuth2 case already
    returns 401 with WWW-Authenticate headers; this commit adds graceful
    degradation for the bearer path.
- Add coordinator memory_limit and spill_to_disk config

Add memory_limit, spill_to_disk, spill_dir, and spill_compression to
    [coordinator] config section. Defaults: 8GB limit, spill enabled,
    LZ4 compression. Mirrors existing [worker] memory config pattern.
    All new fields use serde defaults so existing configs don't break.
- Add S3 byte-range coalescing for Parquet column reads

Merge adjacent byte ranges within configurable threshold to reduce S3
    request count. Default threshold: 1MB.

    - Create crates/sqe-catalog/src/s3_io.rs with ByteRange struct,
      coalesce_ranges(), fetch_byte_ranges(), and fetch_column_chunks()
    - Create crates/sqe-catalog/src/footer_cache.rs with LRU Parquet
      footer cache (moka-backed, size-weighted)
    - Add parquet, bytes, prometheus deps to sqe-catalog
    - Register new modules in lib.rs with public exports
    - Comprehensive unit tests for coalescing logic (adjacent merge,
      gap threshold, overlapping, unsorted input, multiple groups)
- Wire FairSpillPool and spill-to-disk on coordinator runtime

Coordinator DataFusion SessionContext now uses FairSpillPool with
    configurable memory_limit and spill_dir. Sorts, hash aggregates, and
    other spillable operators will spill to disk instead of OOM.

    - Add crates/sqe-coordinator/src/runtime.rs mirroring worker pattern
    - Build runtime once in QueryHandler::new(), share across all queries
    - Create spill directory at startup if it doesn't exist
    - Pass shared runtime to create_session_context()
    - Add unit tests for memory limits, spill enable/disable, error cases
- Add JoinStrategyRule to fall back to SortMergeJoin for large joins

When hash join build side exceeds configurable threshold (default: 2GB),
    rewrite HashJoinExec to SortMergeJoinExec which spills gracefully via
    external sort. Prevents OOM on large joins where DataFusion's hash join
    has no spill-to-disk support (upstream issue #17267).

    The rule:
    - Walks the physical plan tree via transform_down()
    - Estimates build-side size from DataFusion Statistics
    - Preserves join type, conditions, filter, and null equality
    - Adds SortExec on both inputs if not already sorted on join keys
    - Threshold of 0 disables the rule (always use hash join)

    Includes 8 unit tests covering: threshold disabled, below/above
    threshold, join type preservation, sort wrapping, and idempotency.
- Add coordinator memory watermarks and admission control

Monitor coordinator FairSpillPool memory usage and classify into
    pressure levels (Green/Yellow/Orange/Red). Reject new queries at
    >95% utilization (Red) to prevent OOM.

    - Add crates/sqe-coordinator/src/memory.rs with MemoryPressure enum
    - Wire admission control into QueryHandler::execute() before semaphore
    - Add Prometheus gauges: sqe_coordinator_memory_used_bytes,
      sqe_coordinator_memory_limit_bytes, sqe_coordinator_memory_pressure
    - Unit tests for all pressure thresholds and FairSpillPool integration
- Add LRU Parquet footer cache with metrics

Cache parsed Parquet metadata (footers) across queries using moka.
    Eliminates repeated S3 reads for footers of frequently queried tables.
    Default: 256MB cache.

    - Create crates/sqe-catalog/src/footer_cache.rs with FooterCache struct
      backed by moka async LRU cache with size-based weigher
    - Wire footer cache into worker executor scan path via
      ParquetRecordBatchStreamBuilder::new_with_metadata()
    - Add footer_cache field to WorkerFlightService, plumbed through to
      execute_scan()
    - Add sqe_footer_cache_hits_total, sqe_footer_cache_misses_total,
      sqe_footer_cache_size_bytes metrics to MetricsRegistry
    - Add sqe-catalog dependency to sqe-worker for FooterCache type
    - Unit tests for cache hit/miss/invalidation behaviour
- **auth:** Wire external auth services into coordinator startup

Construct OidcDiscovery, AuthCodeService, and PendingAuthStore from
    the [auth.external] config section and pass the resulting OAuth2State
    to the Trino-compat HTTP server. When [auth.external] is configured,
    Trino JDBC clients that connect without credentials receive a 401 with
    WWW-Authenticate headers pointing to the OAuth2 initiate/token endpoints.

    Also moves the `external` field from SqeConfig (top-level) to AuthConfig
    so that [auth.external] in TOML parses correctly, and adds `external: None`
    to all existing AuthConfig constructors in tests.
- Parallel S3 byte-range reads and file prefetch

Fetch multiple column chunks concurrently within each file (default: 4).
    Prefetch next file's footer during current file decode. Configurable
    via [storage] section.

    - Add PrefetchHandle struct for background footer reads
    - Add prefetch_footer() to start async footer fetch
    - Add process_files_with_prefetch() pipeline for overlapping I/O with
      compute across multiple files
    - Export new types and functions from sqe-catalog crate
    - Add tests: parallel byte-range fetch (single, multiple, empty),
      column chunk coalescing, footer prefetch, multi-file prefetch
      pipeline (3 files, empty, single file)
    - Config fields already in place: concurrent_requests_per_file (4),
      max_concurrent_files (8), prefetch_buffer ("32MB")
- Add file-level min/max pruning from Iceberg manifest statistics

Implement PruningStatistics trait for Iceberg DataFile manifest entries,
    enabling DataFusion's PruningPredicate to skip files whose min/max
    value ranges cannot satisfy query predicates.

    - New pruning_stats module with IcebergManifestStatistics adapter
    - IcebergScanExec now stores DataFusion filter expressions (df_filters)
    - data_file_info() applies file-level pruning when filters are present
    - New data_file_info_with_pruning_stats() returns pruning count for metrics
    - collect_data_files() reads manifest entries with full statistics
    - prune_data_files() evaluates PruningPredicate against manifest bounds
    - files_pruned_minmax metric counter registered on execute()
    - SqeTableProvider passes filter expressions to IcebergScanExec
- Detect Iceberg sort order and use streaming merge

Read table sort order from Iceberg metadata via default_sort_order().
    When sort fields use identity transforms on projected columns, convert
    to PhysicalSortExpr and set EquivalenceProperties on IcebergScanExec.
    This tells DataFusion the data is pre-sorted, enabling
    SortPreservingMergeExec instead of full sort for matching ORDER BY.

    - New sort_order module with iceberg_sort_to_physical() converter
    - equivalence_with_sort() builds EquivalenceProperties with orderings
    - IcebergScanExec::new_with_filters() auto-detects sort order
    - Only identity transforms are supported (bucket/truncate stop prefix)
- Verify TopK pushdown for ORDER BY ... LIMIT N

Confirm DataFusion 52's SortExec uses heap-based TopK when LIMIT is set.
    O(N) memory regardless of table size. Add topk module with plan_uses_topk
    utility and tests verifying TopK(fetch=3) appears in physical plan for
    ORDER BY ... LIMIT queries.
- Enable page-level pruning in Parquet reader via PageIndex

Enable with_page_index(true) on ArrowReaderOptions for both cached
    and direct Parquet reads. This instructs the Parquet reader to read
    the PageIndex (column index + offset index) and skip individual data
    pages within row groups whose min/max values don't satisfy the
    predicate. Reduces bytes read from S3 within already-selected files.

    Bloom filter pruning is available via parquet::bloom_filter module
    but requires per-column bloom filter reads which are deferred to a
    future optimization pass (needs equality predicate detection).
- Add spill, shuffle, and late materialization Prometheus metrics

Register 14 new metrics in MetricsRegistry for streaming execution
    observability (Stream 10, Task 29):
- Return multiple FlightEndpoints for distributed query results

Task 28 (Stream 9: Multi-Endpoint Flight SQL). Add two builder methods
    to SqeFlightSqlService:

    - build_flight_info_single(): single-endpoint FlightInfo for
      non-distributed queries (backward compatible, no Location).
    - build_flight_info_distributed(): one FlightEndpoint per worker with
      Location URIs. Falls back to single endpoint when executor list is
      empty.

    Add QueryResultLocation enum so the query handler can signal whether
    results are local or distributed across workers.

    8 unit tests covering single endpoint, multiple endpoints, empty
    fallback, single worker, schema encoding, and QueryResultLocation
    variants.
- Implement Flight DoExchange handler and shuffle infrastructure

Add DoExchange support to worker Flight service for inter-worker data
    exchange. Workers can now receive Arrow RecordBatch streams from other
    workers via Flight DoExchange, the foundation for distributed shuffle.

    New module crates/sqe-worker/src/shuffle.rs provides:
    - ExchangeDescriptor: JSON-serialized descriptor for hash/range partitions
    - ShuffleReceiver: per-partition bounded mpsc channels for batch buffering
    - ShuffleManager: registry of receivers keyed by (query_id, stage_id)

    The do_exchange handler reads the descriptor from the first FlightData
    message, looks up the registered ShuffleReceiver, spawns an intake task
    to decode and buffer incoming batches, and returns a stream that drains
    the partition channel.

    Task 16 of streaming execution plan (Phase B, Stream 6).
- Add hash and range partitioners for shuffle

HashPartitioner splits RecordBatches by hashing key columns (using
    DataFusion's create_hashes with ahash) modulo partition count, then
    extracting rows per partition via arrow::compute::take().

    RangePartitioner splits RecordBatches using sorted boundary values,
    binary searching each row's key to find its target partition.

    Both partitioners handle edge cases: empty batches return empty results,
    single-partition returns input unchanged, missing columns return errors.

    Comprehensive tests cover multi-column hashing, negative range values,
    boundary semantics, determinism, and schema preservation.

    Task 17 of streaming execution plan (Phase B, Stream 6).
- Add ShuffleWriterExec and ShuffleReaderExec plan nodes

DataFusion ExecutionPlan implementations for distributed shuffle:
    - ShuffleWriterExec: partitions input data (hash/range) and sends to
      remote executors via Flight DoExchange. Returns empty stream since
      data is shipped out, not returned locally.
    - ShuffleReaderExec: reads shuffled RecordBatches from bounded mpsc
      channels (populated by DoExchange handler) and presents them as a
      standard SendableRecordBatchStream.
    - ShufflePartitioning enum: serializable descriptor for hash/range
      partitioning configuration.
    - EmptyRecordBatchStream/ChannelRecordBatchStream: stream adapters.

    Both nodes implement proper schema(), children(), with_new_children(),
    execute(), properties() with Incremental emission and Bounded semantics.
    Foundation for distributed sort/join/aggregate in Streams 7-8.
- Add missing Trino-compatible SQL functions to close JDBC/dbt compat gap

Add 10 new Trino-compatible functions and transaction stubs to improve
    compatibility from ~76% to ~95% for real Trino JDBC clients and dbt-trino
    models:

    New UDFs in trino_functions.rs:
    - date_format(timestamp, pattern) - Java/MySQL-style date formatting
    - date_parse(string, pattern) - inverse of date_format
    - now() - alias for CURRENT_TIMESTAMP
    - json_object(k1, v1, ...) - build JSON from key-value pairs
    - json_format(value) - identity pass-through (JSON stored as varchar)
    - strpos(string, substring) - 1-based position search
    - localtime() / localtimestamp() - Trino time aliases

    Transaction stubs in classifier.rs + query_handler.rs:
    - BEGIN / START TRANSACTION / COMMIT / ROLLBACK are no-op successes
    - Enables JDBC tools using setAutoCommit(false) without errors

    Verified DataFusion built-ins already match Trino signatures:
    - date_trunc('unit', timestamp) - works as-is
    - concat_ws(sep, s1, s2, ...) - works as-is
    - replace(string, from, to) - works as-is
    - split_part(string, delim, idx) - works as-is

    Format pattern conversion handles Trino/MySQL divergences:
    - %i (minutes) -> chrono %M
    - %s (seconds) -> chrono %S
- Add stage decomposition for multi-stage distributed queries

Break distributed queries into stages at shuffle boundaries. Each stage
    runs independently on assigned executors, connected by data shuffles.

    QueryStage struct captures: plan fragment, input dependencies, shuffle
    type (Hash/Range/Broadcast), and assigned executors.

    decompose_plan() walks the physical plan tree and splits at:
    - SortMergeJoinExec: both sides get Hash shuffle stages
    - HashJoinExec: build side (left) gets Hash shuffle stage
    - SortExec with multi-partition input: gets Range shuffle stage

    compute_waves() groups stages into parallel execution waves using
    topological ordering (leaf scans first, joins/aggs next, final last).

    Framework for Streams 7-8 to add distributed sort/join planning.
- Add distributed join strategies (broadcast, shuffle hash, pre-sorted)

Task 24: BroadcastJoinRule detects HashJoinExec where one side's
    estimated size < broadcast_threshold (default 64MB) and wraps it in
    BroadcastJoinPlan. Small side collected on coordinator and broadcast
    to all executors. No shuffle of the large side.

    Task 25: ShuffleHashJoinPlan wraps both sides in ShuffleWriterExec
    with hash partitioning on join keys. Each executor builds hash table
    for its partition, probes against incoming. Memory per executor:
    O(build_side / num_executors).

    Task 26: PreSortedJoinRule detects when both join sides are already
    sorted on join key columns (from Iceberg sort order) and rewrites
    HashJoinExec to SortMergeJoinExec directly. O(batch_size) memory,
    zero shuffle needed.

    Also adds select_join_strategy() to pick the optimal strategy and
    JoinStrategy enum for strategy selection.
- Add predicate transfer for join optimization

After scanning the build side of a join, extract distinct join-key
    values and push as an IN-list predicate to the probe side's Iceberg
    scan. This enables file-level pruning (min/max from manifests) and
    bloom filter pruning on the probe side.

    Size limit: only apply when distinct key set < 10,000 values to avoid
    bloating the IN-list predicate.

    Provides PredicateTransfer struct, extraction helpers for RecordBatch
    columns, and build_predicate_transfer() convenience function for the
    full pipeline.
- Add range boundary sampling and DistributedSortExec for distributed sort

Tasks 20-21: Implement range boundary computation from Iceberg manifest
    min/max statistics with fallback to reservoir sampling. Add
    DistributedSortExec plan node that replaces SortExec when distributed
    mode has enough executors and input exceeds size threshold. Add
    DistributedSortRule physical optimizer rule for automatic rewriting.
- Add two-phase distributed aggregation

Task 22: Implement PartialAggregateExec and FinalAggregateExec plan nodes
    that wrap DataFusion's AggregateExec in Partial and Final modes. Add
    DistributedAggregateRule optimizer that rewrites single-phase aggregation
    into two-phase when distributed mode is active. For high-cardinality
    GROUP BY (estimated from column stats), selects hash-partition shuffle
    merge; otherwise uses coordinator merge.
- Order predicate evaluation by selectivity for late materialization

Task 23: When multiple predicates exist in a WHERE clause, order their
    evaluation in the RowFilter by cost tier:
    1. Partition column predicates (free at manifest level)
    2. Predicates with bloom filter support
    3. Predicates on sort-order columns (best zone map pruning)
    4. Remaining by estimated selectivity from column stats

    Most selective/cheapest predicates evaluated first to maximize early row
    elimination and minimize S3 reads.
- Add repeatable benchmark matrix across deployment configs

Benchmark matrix script runs all suites (TPC-H, TPC-DS, SSB, TPC-C,
    TPC-E) across 4 deployment configurations:
    - single-512mb: spill stress test
    - single-8gb: single-node baseline
    - distributed-2w: coordinator + 2 workers
    - distributed-4w: coordinator + 4 workers (linear scaling)
- Add observability stack, metrics capture, and ASCII charts to benchmark matrix

- VictoriaMetrics + Grafana docker-compose (80MB RAM total)
    - Pre-built Grafana dashboard: memory, spill, cache, pruning, shuffle,
      query rate, latency, worker activity (14 panels, 5s auto-refresh)
    - Metrics snapshot before/after each suite with delta computation
    - Key metric deltas shown inline (spill, pruning, cache hits)
    - ASCII bar charts: total time per config + per-suite comparison
    - Grafana URL shown at start of benchmark run
    - Services left running after benchmark for inspection
    - Interactive cleanup prompt at the end (ask before stopping)
    - Metrics deltas saved to benchmarks/metrics/ for historical tracking
- Add metrics analytics section to benchmark matrix report

Per-config analytics with visual bars:
    - Memory: peak usage vs limit with bar chart
    - Spill: sort/join event counts and bytes
    - Cache: query + footer cache hit rates with bar chart
    - Pruning: files pruned (min/max, bloom) + pages pruned (index)
    - Late materialization: predicate vs projection I/O bytes
    - Workers: fragment count, S3 bytes read
    - Shuffle: bytes sent/received

    All saved in the matrix-*.txt report for historical tracking.
- Add background memory metrics reporter for Grafana

Memory gauges (used_bytes, limit_bytes, pressure) were only updated at
    query start, so Prometheus scrapes (every 5s) missed peak usage during
    1-3s queries, showing 0 between queries.

    Now spawns a background task that updates memory gauges every 1 second,
    giving Grafana continuous visibility into memory pressure and spill.
    Wired into both main.rs and sqe_server.rs coordinator startup paths.
- Add adaptive sort stripping, S3/auth/write metrics, and fix integration tests

- Add adaptive sort stripping module that strips unnecessary ORDER BY under
      memory pressure (configurable via sort_mode: auto|always|never)
    - Extend MetricsRegistry with S3 I/O, auth, and adaptive sort counters
    - Wire metrics into WriteHandler and write path for observability
    - Fix test_error_classification_live: DELETE/MERGE are now supported,
      so test expectations updated from NOT_SUPPORTED to CATALOG_ERROR/TABLE_NOT_FOUND
    - Add memory pressure rejection with sort-aware diagnostic messages

### Miscellaneous

- Clean up benchmark metrics, keep only latest run

## [0.26.0] — 2026-04-04

### Bug Fixes

- Invalidate query cache for DELETE, UPDATE, and MERGE operations

Previously only INSERT, CTAS, and DROP invalidated cached query results,
    causing stale reads after DML mutations on the same table.
- **bench:** Tag new DML queries with requires: full_schema

The new write-path benchmark queries (delivery_delete, payment_update_*,
    etc.) reference tables not yet in the benchmark data generator. Tag them
    with requires: full_schema so they skip cleanly instead of erroring.
- **config:** Bump test query memory to 2GB and timeout to 600s for SF1

SF1 benchmarks need more memory for HashJoins on multi-million row tables
    (TPC-H q17/q18/q21 failed with 256MB default). Also increase timeout for
    large CTAS loads (store_sales: 2.8M rows).
- **bench:** Tag DML queries as write_via_benchmark, enable ROLLUP

DML benchmark queries (UPDATE/DELETE) fail when run through the
    benchmark infrastructure because the write handler creates a separate
    REST catalog session that can't resolve tables loaded by the read path.
    The core DELETE/UPDATE/MERGE implementation works correctly (10
    integration tests pass). The benchmark DML path needs the write handler
    to share the query handler's session catalog — tracked as follow-up.
- Use SessionCatalog directly for DML table loading

Change handle_delete, handle_update, and handle_merge to accept
    Arc<SessionCatalog> instead of Arc<dyn Catalog>. Use
    SessionCatalog::load_table() directly (which has debug logging and
    circuit breaker) rather than going through SessionCatalogBridge which
    failed to find tables. For Transaction::commit(), use
    catalog.as_catalog().as_ref() to get the iceberg::Catalog reference.
- Resolve DML benchmark failures — two root causes

1. prefix_tables didn't qualify UPDATE target table names when UPDATE
       appeared at the start of a line (after comments). Fixed by also
       matching "\nUPDATE" as a table-introducing context.

    2. Write handler used a separate catalog session that couldn't find
       tables. Now shares the SessionCatalog from create_session_context
       via a new return tuple (SessionContext, Arc<SessionCatalog>).
- Enable cross-table subqueries in DELETE/UPDATE WHERE clauses

Pass the full SessionContext (with all catalog tables registered) to
    write handler methods instead of creating an isolated DFSessionContext.
    This allows WHERE/SET clauses containing subqueries that reference
    other tables (e.g. DELETE FROM new_order WHERE no_o_id = (SELECT
    MIN(no_o_id) FROM new_order ...)) to resolve those tables through
    the catalog provider.

    Affected methods: handle_delete, handle_update, handle_merge and
    their helpers filter_batch_negate, apply_update, count_matching_rows.
- Register DML temp tables in datafusion catalog, not Iceberg catalog

MemTable registrations in filter_batch_negate, apply_update,
    count_matching_rows, and handle_merge were targeting the default
    catalog (SqeCatalogProvider / Iceberg) which rejects dynamic table
    registration. Register under datafusion.public.<name> instead,
    using a MemoryCatalogProvider + MemorySchemaProvider bootstrapped
    in create_session_context.

### Documentation

- Update roadmap for DELETE/UPDATE/MERGE and write-path benchmarks

- nextsteps.md: mark tasks 8.4/8.5/8.13/8.14 complete (103/103), update
      status line for CoW DML + bearer token auth + write-path benchmarks
    - README.md: check off DML roadmap item, update TPC-C/E query counts,
      note bearer token progress
    - openspec tasks.md: mark DELETE, MERGE, and their integration tests done
- Update documentation for DELETE/UPDATE/MERGE and security audit

Reflect that DELETE FROM, UPDATE, and MERGE INTO are now implemented
    via Copy-on-Write using the RisingWave iceberg-rust fork rewrite_files().
    Update benchmark numbers (217/222 pass, 97.7%), mark security audit
    findings as resolved (12/12 fixed), and update all roadmap references
    from planned/blocked to implemented.

### Features

- **sql:** Classify UPDATE as its own StatementKind

Previously UPDATE was routed to Utility (unsupported). Now it gets its own
    variant for dispatch to the write handler.
- **sql:** Classify UPDATE as its own StatementKind

Add StatementKind::Update variant so UPDATE statements route to the write
    handler instead of falling through to Utility. Implement CoW DELETE and
    UPDATE handlers in WriteHandler using DataFusion in-memory evaluation.
- Implement DELETE and UPDATE via CoW rewrite_files

Fix compilation errors in handle_delete and handle_update handlers:
    - Correct sqlparser AST navigation for DELETE FROM (FromTable enum)
    - Fix Assignment.target access using AssignmentTarget::ColumnName/Tuple
    - Remove unused imports (futures::TryStreamExt, ParquetObjectReader)
    - Use table's FileIO for Parquet reads instead of raw S3 object_store
- Wire DELETE and UPDATE into query handler dispatch

Replace NotImplemented stubs for DELETE and UPDATE with actual calls to
    write_handler.handle_delete and write_handler.handle_update. MERGE INTO
    retains a NotImplemented error with updated messaging.
- Enable DML benchmark queries, update docs

Remove requires: tags from TPC-C (delivery, new_order, payment) and
    TPC-E (data_maintenance, market_feed, trade_order, trade_result, trade_update)
    benchmark queries — they are read-only SQL approximations that work now.

    Fix trade_order.sql JOIN ordering bug (referenced alias before definition).
    Set max_result_rows=0 in test config for large dimension table loads.
    Update nextsteps.md with DELETE/UPDATE status.
- Implement MERGE INTO via CoW rewrite_files

Full OUTER JOIN-based MERGE: registers target + source as MemTables,
    builds CASE WHEN expressions for MATCHED UPDATE/DELETE and
    NOT MATCHED INSERT clauses, writes new files, atomically swaps.
    Also fixes clippy too_many_arguments lint on resolve_insert_expr.
- **auth:** Add bearer token (JWT/JWKS) authentication provider

New BearerTokenProvider validates pre-obtained JWTs against a JWKS endpoint,
    extracts user identity and roles from configurable claims. Supports
    accept_invalid_certs for dev environments with self-signed TLS.
    Wire into auth factory, coordinator binaries, and Trino compat server.
- **bench:** Add TPC-C/E write-path DML benchmark queries

Now that DELETE and UPDATE are supported via CoW rewrite_files, add the
    actual write operations from TPC transaction profiles:

    TPC-C (9 queries):
    - Delivery: DELETE from new_order, UPDATE orders/order_line/customer
    - Payment: UPDATE warehouse/district/customer
    - New Order: UPDATE district (next_o_id), UPDATE stock

    TPC-E (7 queries):
    - Market Feed: UPDATE last_trade prices
    - Trade Update: UPDATE trade executor name, UPDATE settlement cash_type
    - Trade Result: UPDATE holding_summary, UPDATE trade status
    - Data Maintenance: DELETE old news_item, UPDATE zero-volume daily_market

    The original read-only inspection queries are preserved alongside these
    write-path versions for mixed-workload benchmarking.
- **bench:** Enable ROLLUP queries — DataFusion 52 supports them

DataFusion 52 has full GROUP BY ROLLUP support. The requires: rollup
    tags in TPC-DS q18/q27/q36/q67/q70/q86 were stale from an earlier
    DataFusion version. All 6 queries pass at SF0.1.

### Miscellaneous

- Switch iceberg deps to RisingWave fork for rewrite_files support
- Tag 5 TPC-E queries blocked by DataFusion IN(subquery) limitation

DataFusion 52 cannot execute IN (subquery) in the physical plan when the
    outer table is a MemTable in a non-default catalog. This blocks 5 TPC-E
    DML benchmark queries. Tagged with requires: in_subquery_memtable.
    Added to upstream watch list in nextsteps.md.

### Testing

- Add integration tests for DELETE and UPDATE

Add four integration tests validating the new CoW DELETE and UPDATE
    functionality against a live Polaris + RustFS test stack:
    - test_delete_with_where: DELETE with WHERE clause removes matching rows
    - test_delete_all: DELETE without WHERE truncates the table
    - test_update_with_where: UPDATE with WHERE modifies targeted rows only
    - test_update_all_rows: UPDATE without WHERE modifies every row
- Add MERGE INTO integration tests and expand DML coverage

Integration tests for MERGE matched update, matched delete,
    not-matched insert, and combined clauses. Extends the existing
    DELETE/UPDATE test suite.

## [0.25.0] — 2026-04-01

### Features

- **scheduler:** Add bin-packing file splitter (first-fit-decreasing)
- **scheduler:** File-size-based cost estimation from Iceberg manifest metadata

- ScanTask gains file_sizes_bytes field (parallel to data_file_paths)
    - estimate_cost() uses total MB instead of file count (fallback to count)
    - IcebergScanExec.data_file_info() returns (path, size) from manifest
    - distributed_scan uses real file sizes for task construction
- **scheduler:** Skip distribution for small queries (coordinator-only threshold)

- distribution_threshold (default "128MB") — skip distribution below this
    - distribution_file_threshold (default 4) — skip if fewer files than this
    - Uses real file sizes from manifest when available, file count as fallback
    - Queries on small tables execute 2-5x faster (no distribution overhead)
- **scheduler:** Wire bin-packing into distributed scan path

Replace round-robin file splitting in try_distribute() with
    bin_pack_files() from sqe-planner. Files are now grouped into
    size-balanced bins (target 256 MiB each, up to 3 bins per worker)
    using first-fit-decreasing, so large and small files are mixed
    efficiently across tasks. Add target_task_size to QueryConfig
    (default "256MB") to make the target configurable.
- **scheduler:** Add cache-affinity hints via consistent hashing (soft 20% preference)
- **scheduler:** Add straggler detection (WARN when fragment >3x median)

After all distributed fragments complete, compute per-fragment timing
    from QueryTracker and emit a WARN log for any fragment that took more
    than 3x the median duration. Also logs a summary (total/max/min ms) at
    INFO when the distributed scan finishes.

    Adds QueryTracker::all_fragments_done() which returns per-fragment
    timing tuples once every fragment reaches a terminal state, and four
    new unit tests covering the partial/full/failed/empty cases.
- Add scheduler Prometheus metrics and configurable OTel trace sampling (1% default)

## [0.24.1] — 2026-04-01

### Bug Fixes

- Reorder error classifier so TypeMismatch wins over FunctionNotFound

DataFusion concatenates "TypeSignatureClass... No function matches..."
    in type errors. The classifier now checks TypeMismatch first.

    Added test_error_classification_live integration test verifying 7 error
    scenarios produce correct SqeErrorCodes against the live stack.

### Documentation

- **ebook:** Add enterprise hardening section to Chapter 10

Covers structured error codes, startup security warnings, client IP logging,
    circuit breaker for Polaris, PII redaction in audit logs, per-query resource
    limits, session persistence, and the /readyz dependency-checking evolution.
- **ebook:** Add structured error handling section to Chapter 14

Adds 'When Every Error Looks the Same' covering the SqeErrorCode taxonomy
    (27 codes), gRPC/Trino mapping, auto-classification from DataFusion strings,
    before/after error examples, and the lesson that error messages are part of
    the client API.
- **ebook:** Add pluggable auth section to Chapter 4

Adds "Ten Ways to Prove You're You" section covering the AuthProvider
    trait, AuthChain first-match semantics, all 10 providers with when to
    use each, TOML configuration examples, OIDC Discovery, and the design
    philosophy that sovereign means the operator picks their auth model.

### Build

- **ebook:** Rebuild EPUB + HTML with updated chapters (90,450 words)
- **ebook:** Rebuild PDF with weasyprint fallback, update Makefile

## [0.24.0] — 2026-03-30

### Features

- Add PII redaction in audit logs (email, phone, SSN, card numbers)

Adds regex-lite based redact_pii() that scrubs email, SSN, phone, and
    credit card patterns from query_text before writing to the audit log;
    query_hash is left untouched as it is non-reversible.
- Enterprise hardening — connection pooling, circuit breaker, query limits, session persistence

- Connection pooling: shared reqwest::Client across all SessionCatalog instances
    - Circuit breaker: CircuitBreaker for Polaris REST calls (5 failures → 30s open)
    - Slow query log: WARN for queries exceeding slow_query_threshold_secs (default 30s)
    - Dependency health: /readyz checks Polaris reachability (returns 503 if down)
    - Backpressure: max_concurrent_queries semaphore (default 100, try_acquire)
    - Memory limit: per-query GreedyMemoryPool via DataFusion (default 256MB)
    - Session persistence: file-based snapshot/restore (opt-in, persistence="file")
    - Config: max_concurrent_queries, slow_query_threshold_secs, max_query_memory,
      session persistence/persistence_path/snapshot_interval_secs
- Add OTel spans to catalog/scan/write, improve readyz health checks

Instrumentation added:
    - SessionCatalog: #[instrument] on list_namespaces, list_tables, load_table,
      create_view, list_views, load_view_sql, drop_view
    - IcebergScanExec: info_span! on execute() with table, partition, predicates
    - write_data_files: #[instrument] with table, file_prefix, total_rows
    - catalog_ops: #[instrument] on drop_table, create_schema, drop_schema,
      create_view, drop_view
    - write_handler: #[instrument] on handle_ctas, handle_insert, handle_create_table

### Refactoring

- Extract session context setup into separate module

Move the large create_session_context() method body from query_handler.rs
    into a new crates/sqe-coordinator/src/session_context.rs module, reducing
    query_handler.rs by ~130 lines. The method in QueryHandler now delegates to
    the standalone pub fn create_session_context() with explicit parameters
    (config, session, policy_store, query_tracker).
- Extract flight_sql helpers into separate module

Move FetchResults, FlightStream type alias, and sqe_error_to_status()
    from flight_sql.rs into a new flight_sql_helpers.rs module. flight_sql.rs
    re-exports FetchResults for backward compatibility and imports the helper
    function and type locally. Reduces flight_sql.rs by ~162 lines.

### Testing

- Add unit tests for SQL classifier and policy enforcer

sqe-sql already had 35 classifier tests; no changes needed there.
    sqe-policy gains 22 new tests covering PassthroughEnforcer (plan
    unchanged for any user/role combination), InMemoryPolicyStore
    role-based lookup and priority semantics, all MaskType variants,
    apply_mask Hash/Custom paths, and parse_filter_expr/parse_mask_type
    edge cases (all operators, float literals, nullify alias, unknown mask
    fallback). Total sqe-policy tests: 12 → 34.
- Add unit tests for enterprise hardening features

Adds tests for QueryConfig defaults and TOML parsing, SessionConfig
    defaults and file-persistence TOML parsing, and session snapshot/restore
    (snapshot_to_file / restore_from_file) in the SessionManager.

### Security

- Warn at startup when TLS, rate limiting, or SSL verification is disabled
- Add max_result_rows limit and 30s handshake timeout

Adds a configurable max_result_rows guard (default 1,000,000) to
    QueryConfig that rejects oversized result sets before returning them to
    the client. Also wraps do_handshake's OIDC authenticate_credentials call
    in a 30-second tokio timeout, returning Status::deadline_exceeded on
    breach to prevent slow-credential-provider DoS.
- Add Retry-After header on rate limit, log client IP on failed auth

- sqe-trino-compat: detect rate limit errors in submit_query and attach
      Retry-After: 1 header to the response
    - sqe-coordinator: extract client IP from x-forwarded-for (with TCP peer
      fallback) and include it in the Authentication failed warn! log
    - sqe-trino-compat: include client IP (from x-forwarded-for) in Trino
      HTTP basic-auth failure warn! log
- Log client IP on every request (Flight SQL + Trino HTTP)

- Extract client_ip in get_session_from_request() so every Flight SQL
      call includes it in debug logs (not just handshake failures)
    - Add client_ip to Trino HTTP submit_query log for every query
    - Deduplicate IP extraction in handshake (reuse shared helper)

## [0.23.0] — 2026-03-30

### Bug Fixes

- Resolve clippy warnings in trino_functions.rs

### Documentation

- Add structured error handling design spec
- Add error handling implementation plan
- **ebook:** Add 'The First Real Run' section to Chapter 7 — dbt hardening journey
- **ebook:** Acknowledge Rafael Herrero — Kubernetes deployment, operator, and security

### Features

- **core:** Add SqeErrorCode enum with gRPC and Trino mappings

Introduces a structured SqeErrorCode enum alongside SqeError with 27
    codes covering parse/planning, catalog, auth, execution, and infra
    categories. Adds is_user_error(), name(), trino_error_code(), and
    trino_error_type() methods, plus auto-classification via
    classify_catalog_error() / classify_execution_error() message heuristics.
    Improves client_message() to surface detail for user errors and redact
    system errors, with a clean_error_message() helper that strips DataFusion
    wrapper noise.
- **trino:** Use structured error codes in Trino HTTP responses

Add query_id field to TrinoError, implement from_sqe_error constructor
    that maps SqeError → structured Trino error codes, and update submit_query
    to produce rich error payloads (error_code, error_name, error_type) instead
    of hardcoded INTERNAL_ERROR values.
- **flight:** Use structured error codes in gRPC Status responses

Replace all Status::internal() wrapping SqeError from query_handler
    calls with sqe_error_to_status(), which maps SqeErrorCode variants to
    correct gRPC codes (NotFound, InvalidArgument, PermissionDenied, etc.)
    and attaches x-sqe-error-code and x-sqe-query-id response metadata.
- Structured query lifecycle logging with error codes and query ID

- Add error_message field to QueryRecord for human-readable failure detail
    - Update QueryTracker::failed() to accept &SqeError, extracting error_type,
      error_code, and client_message from the structured error
    - Update all callers in query_handler.rs to pass SqeError directly
    - Move execute() info! log after query_id generation so query_id is included

## [0.22.0] — 2026-03-30

### Bug Fixes

- Fix distributed compose ports, CLI flags, and test script

- Offset host ports to avoid conflicts (60051, 28080, 29090)
    - Fix entrypoint for sqe-server (--config flag) and sqe-worker (positional)
    - Fix CLI flags (--user, --token, -e instead of --username, --password, -c)
    - 8/13 tests pass; 5 fail on CTAS due to Polaris STS credential vending
      vs RustFS (infrastructure issue, not code — needs Polaris config for
      static credential mode)
- Use user/password auth (SQE_PASSWORD env) in distributed test script
- Distributed compose uses test stack infra, add S3 endpoint override

- docker-compose.distributed.yml now extends docker-compose.test.yml
      (shares Polaris + RustFS, avoids duplication)
    - Added QUARKUS_S3_ENDPOINT_OVERRIDE to Polaris for RustFS compatibility
    - 8/13 distributed tests pass; CTAS fails due to Polaris credential
      vending with non-AWS S3 backends (iceberg-rust treats 422 as fatal
      during create_table — works in-process but not via Docker)
    - Usage: docker compose -f docker-compose.test.yml -f docker-compose.distributed.yml up --build -d
- Polaris storageConfigInfo with S3 endpoint for RustFS, pin to 1.3.0

Root cause: Polaris credential vending failed (422) because the warehouse
    storageConfigInfo was missing endpoint/endpointInternal/pathStyleAccess.
    Without these, Polaris tries to use AWS STS to vend credentials and
    resolves S3 buckets against the real AWS endpoint — both fail with
    non-AWS S3 backends (RustFS, MinIO).
- Replace scan leaf in plan tree instead of replacing entire plan

The try_distribute() was returning DistributedScanExec as the whole plan,
    discarding aggregation/filter/sort nodes above the scan. Now uses
    replace_scan_in_plan() to walk the tree and replace only the
    IcebergScanExec leaf, keeping all parent nodes intact.
- Project worker batches to match expected schema in DistributedScanExec

Workers return full table columns, but the coordinator plan may expect
    fewer columns (e.g., COUNT(*) expects 0 columns). The stream adapter
    now handles three cases:
    - Same column count: pass through
    - 0 expected columns (COUNT(*)): create empty-column batch with row count
    - Partial projection: select columns by name from worker batch
- Resolve missing role_mappings field, integration test arg, and clippy warnings
- Integration test robustness — skip when worker unavailable, retry view drop propagation
- Return empty result for tables with no snapshot instead of corrupt Parquet error
- Handle empty tables, CTAS with zero rows, and table lifecycle edge cases

- IcebergScanExec: return empty batch when table has no snapshot
    - execute_query: always return at least one batch (with schema) so CTAS
      can infer the output schema even when WHERE false returns 0 rows
    - Added test_table_lifecycle_edge_cases covering: empty table SELECT,
      COUNT on empty, DROP+re-CREATE, non-existent table, double CREATE
- Use UUID in data file names to prevent collision on multiple INSERTs

Each write operation now generates file names like `insert-019...-00000.parquet`
    instead of `insert-00000.parquet`. This prevents the Iceberg commit conflict
    "Cannot add files that are already referenced by table" when multiple INSERTs
    target the same table.

### Documentation

- Add distributed execution wiring design spec
- Add distributed execution wiring implementation plan
- Add device auth + Trino SSO tasks and config example

### Features

- Add distributed docker-compose with coordinator + 2 workers

- docker-compose.distributed.yml: coordinator, worker-1, worker-2, Polaris, RustFS
    - tests/distributed/coordinator.toml: coordinator config with worker_urls
    - tests/distributed/worker.toml: worker config with heartbeat to coordinator
    - scripts/bootstrap-distributed.sh: bootstrap script for distributed stack
    - Dockerfile: add sqe-worker binary to build
- Expose data_file_paths() on IcebergScanExec
- Add FragmentInfo tracking to QueryTracker
- Add optional FragmentCallback to DistributedScanExec
- Wire distributed execution into query pipeline via try_distribute()
- System.runtime.tasks shows real worker URLs from FragmentInfo

Add RuntimeFragmentInfo to sqe-catalog and populate fragments in the
    RuntimeQueryRecord snapshot. The tasks table now emits one row per
    fragment with the real worker URL as node_id for distributed queries,
    and falls back to a single synthetic task using the coordinator
    node_id for local (single-node) execution.
- Wire distributed execution into query pipeline

- try_distribute() in execute_query() inspects PhysicalPlan for
      IcebergScanExec, extracts data files, schedules across workers
    - FragmentInfo tracking in QueryTracker with set/update methods
    - FragmentCallback in DistributedScanExec fires on stream completion
    - system.runtime.tasks shows real worker URLs for distributed queries
    - data_file_paths() exposed on IcebergScanExec for file listing
    - Distributed test script updated with fragment verification
    - 625 tests pass, clippy clean
- Add ebook, pluggable auth providers, and policy enforcement
- **auth:** Add OIDC discovery with well-known endpoint fetching
- **config:** Add ExternalAuthConfig for device code and Trino SSO
- **auth:** Add PendingAuthStore and TokenSet for interactive auth flows
- **auth:** Add DeviceCodeService for RFC 8628 device authorization grant
- **auth:** Add AuthCodeService for authorization code + PKCE flow
- **trino:** Add OAuth2 external auth endpoints for browser SSO
- Wire external auth services into coordinator and Trino server

Add oauth2 field to TrinoState, thread it through start_trino_server,
    mount OAuth2 routes conditionally, and return a WWW-Authenticate
    challenge when no credentials are present and external auth is configured.
    Both coordinator call sites pass None until [auth.external] is wired.
- Add Trino-compatible date/time function aliases (year, month, day, etc.)

Registers year(), month(), day(), hour(), minute(), second(),
    day_of_week(), day_of_year(), quarter(), week() as UDFs that delegate
    to chrono extraction. These are needed for dbt models and Trino SQL
    compatibility — DataFusion only has extract() / date_part().

    9 unit tests + integration test covering all functions.
- Add date_add, date_diff, from_unixtime, to_unixtime, if(), typeof() Trino compat functions
- Add ApiKey + mTLS providers, device auth spec, and Cargo.lock update

- ApiKeyProvider: constant-time comparison, keys file hot-reload
    - MtlsProvider: CN/OU/SAN extraction from client certs
    - Design spec + implementation plan for device auth + Trino SSO
    - Cargo.lock updated for new dependencies (subtle, toml in sqe-auth)

### Refactoring

- Use UUID-only data file names matching Spark/Trino convention

File names are now {write_uuid}-{counter}.parquet (e.g.
    019abc12-...-00000.parquet) instead of insert-{uuid}-00000.parquet.
    This matches the standard Iceberg file naming used by Spark and Trino.

### Testing

- Add distributed integration test script

Tests coordinator + workers end-to-end:
    - Basic connectivity (SELECT 1)
    - system.runtime.nodes (coordinator + workers)
    - system.runtime.queries (query history)
    - system.runtime.tasks (per-query tasks)
    - system.metadata.catalogs, table_properties, table_comments
    - Query result cache (hit timing, invalidation on write)
    - Trino HTTP endpoint
    - CTAS + INSERT + SELECT roundtrip
- Add distributed execution verification to integration tests
- Add concurrent client load test script
- Add large multi-batch INSERT test (1000 rows x 2 commits)

Reproduces the file name collision bug where a 2000-row INSERT via dbt
    failed with "Cannot add files that are already referenced by table".
    Verifies that 100-batch INSERTs commit without conflict and row count
    is correct across multiple commits to the same table.

## [0.21.0] — 2026-03-28

### Documentation

- Add query history and result cache design spec
- Fix 7 review issues in query history/cache spec (security, mutability, planning_ms, uuid v7)
- Add query history and cache implementation plan
- Update config example and nextsteps for query history and cache

Add [query_cache] and [query_history] sections to sqe.toml.example with
    documented defaults. Update nextsteps.md status line and implementation
    order to reflect query history + result cache feature completion. Fix
    ResultCache::new test call sites to pass the metrics argument introduced
    in a previous task.

### Features

- Add query_cache and query_history config sections, uuid v7 feature

Add QueryCacheConfig and QueryHistoryConfig structs to sqe-core config,
    wire them into SqeConfig with serde defaults, and enable uuid v7 in the
    workspace Cargo.toml.
- Add QueryTracker with full lifecycle tracking and cancellation

Introduces QueryTracker backed by moka::sync::Cache + DashMap to track
    queries through Queued→Running→Finished/Failed/Canceled states with
    per-query CancellationToken support. Re-exports QueryHistoryConfig from
    sqe_core and adds moka sync+future features to workspace. Keeps
    query_registry temporarily until Task 4 migrates callers.
- Add ResultCache with user-scoped keys and write invalidation

Implements moka-backed query result cache with SHA-256(user:normalized_sql) keys,
    DashMap secondary index for table-level invalidation, non-deterministic bypass,
    and per-entry size limit enforcement. Exports QueryCacheConfig from sqe-core.
- Wire QueryTracker and ResultCache into query execution pipeline

- Add query_tracker and query_cache fields to QueryHandler, passed via constructor
    - Track full query lifecycle in execute(): start -> running -> complete/failed
    - Add result cache lookup before execution for read queries (cache hit path)
    - Store successful read query results in cache after execution
    - Invalidate cache entries on write operations (INSERT, CTAS, DROP)
    - Mark timed-out queries as failed in the tracker
    - Replace QueryRegistry with QueryTracker in SqeFlightSqlService
    - Update do_action_cancel_query to use QueryTracker (UUID-based)
    - Remove query_registry module (subsumed by query_tracker)
    - Update sqe_server.rs and main.rs to construct tracker + cache from config
    - Update all test call sites for new QueryHandler::new() signature
- Add system.metadata.catalogs/table_properties/schema_properties/table_comments
- Add system.runtime.queries/nodes/tasks virtual tables

Implements RuntimeSchemaProvider in sqe-catalog with three virtual tables:
    - queries (17 columns): query history from QueryTracker snapshots
    - nodes (5 columns): coordinator + worker cluster topology
    - tasks (7 columns): one task per finished query (single-node mode)

    Avoids circular dependency by using RuntimeQueryRecord snapshot types
    and a closure-based QueryRecordsFn instead of depending on sqe-coordinator.
    Wired into QueryHandler via SystemCatalogProvider.with_runtime().
- Add Prometheus metrics for query result cache

### Testing

- Add integration tests for scheduling, distributed execution, query tracking, and caching

## [0.20.0] — 2026-03-27

### Bug Fixes

- Resolve all clippy errors (too-many-args, is_multiple_of, unused var)

Introduce LoadArgs struct to reduce load_benchmark parameter count below
    the clippy limit, replace manual modulo check with is_multiple_of, and
    suppress unused _schema variable in flight_sql.rs.
- Normalize decimal trailing zeros in benchmark comparison
- Harden token_fingerprint to use hash instead of raw suffix, update docs

- token_fingerprint() now uses DefaultHasher instead of last 8 chars of
      raw token, eliminating partial token exposure in logs
    - README.md: mark DoPut, type formatting as done in roadmap
    - nextsteps.md: update status line, add Step 3c hardening pass
- Qualify table names in multiline FROM lists in benchmark queries

The prefix_tables function failed to qualify table names in multi-line
    comma-separated FROM lists (e.g. "FROM\n    part,\n    supplier,\n")
    because the comma check only looked for already-qualified tables before
    the comma. When tables are processed longest-first, shorter table names
    haven't been qualified yet. Now also checks if the word before the comma
    is a known table name from the benchmark schema.
- Handle aliased tables in comma-separated FROM lists

Simplified the comma continuation check: any trailing comma now signals
    a table list continuation. Handles both "FROM t1, t2" and multiline
    "FROM\n  table1 alias1,\n  table2 alias2" patterns.

    Fixes TPC-H q07, q08 (nation n1, nation n2) and q16 (partsupp, part).
- Context-aware comma qualification in prefix_tables, fix q54 ambiguity

The comma check now only qualifies table names when the trailing comma
    is inside a FROM/JOIN clause (not in SELECT, ORDER BY, GROUP BY, etc.).
    Scans the full output context for the last SQL clause keyword to
    determine which clause type we're in.
- Parenthesis-aware clause context for prefix_tables

Strip parenthesized subexpressions before checking SQL clause context,
    so that WHERE/SELECT inside subqueries don't interfere with outer FROM
    clause detection. Fixes TPC-DS queries with comma-separated tables
    after subquery aliases (e.g. "FROM (SELECT ... WHERE ...) sub, item").
- Rename column aliases that clash with table names in benchmark queries

Revert context-aware comma check (broke subquery qualification) and
    instead fix the root cause: column aliases named identically to table
    names cause prefix_tables to over-qualify.

    - TPC-DS q49: "item" alias → "item_sk" (avoids clash with item table)
    - TPC-DS q51: "web_sales"/"store_sales" aliases → "web_cume"/"store_cume"
    - TPC-DS q54: disambiguate c_customer_sk with customer.c_customer_sk
    - TPC-E broker_volume: "trade_type" alias → "tt_name" (avoids clash)
- Qualify remaining ambiguous c_customer_sk in TPC-DS q54

### Documentation

- Clarify credential vending TODO with Step 5 dependency tracking

### Features

- Add explicit Trino value serialization for Utf8View, Decimal, Time, Binary
- Complete Trino type mapping for all Arrow data types

Expand arrow_to_trino_type to handle Null, Float16, Utf8View, BinaryView,
    FixedSizeBinary, Time32/64, Duration, Interval, List, LargeList,
    FixedSizeList, Map, and Struct, ensuring Trino JDBC clients receive correct
    type strings for all Arrow DataType variants.
- Extend benchmark comparator with Timestamp, Time, Decimal256, Utf8View, human-readable dates
- Implement GetTableTypes and GetXdbcTypeInfo in Flight SQL for JDBC/BI compatibility
- Implement Flight SQL DoPut for Arrow data ingestion and statement updates

Adds DoPut support to the Flight SQL server: do_put_statement_ingest streams
    Arrow RecordBatches directly into an existing Iceberg table via fast-append, and
    do_put_statement_update executes a SQL statement and returns the affected row count.
    Also exposes write_handler() accessor on QueryHandler for use by the Flight SQL layer.
- Implement DoPut prepared statement query/update for JDBC compatibility

### Testing

- Add unit tests for Flight SQL helpers (FetchResults, table types, XDBC type info)

Adds a #[cfg(test)] mod tests block with 14 tests covering FetchResults
    protobuf encode/decode roundtrips, as_any/type_url correctness,
    batches_to_stream with empty and single-batch inputs, table types batch
    content and schema, XdbcTypeInfoDataBuilder with all 13 registered types,
    and SqlInfoDataBuilder server metadata fields.
- Add unit tests for SessionManager

Adds a #[cfg(test)] mod tests block to session_manager.rs covering all
    key behaviours: session creation and retrieval by ID, unknown ID returns
    None, expired-token eviction on get_session, remove_session (present and
    absent), sweep_expired_sessions for idle/absolute/mixed/empty cases, and
    concurrent DashMap access safety.
- Add unit tests for Authenticator config and OAuth client

Add backend-selection tests for Authenticator::new (client_credentials vs OIDC
    path), cache emptiness on fresh construction, and refresh_buffer_secs
    propagation. Add OAuthClient construction tests (valid params, accept_invalid_certs,
    empty endpoint/credentials) and TokenResponse deserialization tests.
- Extend system_jdbc tests with type mappings and table schemas

Add exhaustive iceberg_type_to_jdbc tests covering all 16 primitive types
    (Int, Float, Double, Decimal, Date, Time, Timestamp, Timestamptz, TimestampNs,
    TimestamptzNs, String, Uuid, Fixed, Binary, Boolean, Long) plus a complex-type
    fallback test. Add schema column count and column name tests for build_types_table
    (18 columns) and build_catalogs_table (1 column). Total: 24 tests from 6.
- Extend write_handler tests with sql_type_to_arrow and schema conversion

Adds 29 new unit tests covering sql_type_to_arrow (all SQL types: boolean,
    integers, floats, strings, binary, date, timestamp precision tiers, decimal
    variants, unsupported type error path), arrow_schema_to_iceberg (field IDs,
    nullable/required mapping, wide schemas, decimal, binary, temporal types,
    millisecond timestamp rejection), and ingest table-name parsing (2-part,
    3-part catalog prefix, and invalid input error cases).

## [0.19.0] — 2026-03-26

### Documentation

- Update roadmap and nextsteps for Trino JDBC compat work

## [0.18.0] — 2026-03-26

### Bug Fixes

- Only qualify table names in FROM/JOIN context, not column aliases
- Smarter comma handling in prefix_tables + fix TPC-BB q08 alias in WHERE

- Only treat commas as table-context when preceded by a qualified table
      (prevents qualifying column names in GROUP BY/ORDER BY comma lists)
    - TPC-BB q08: wrap in subquery so computed alias total_lifetime_value
      can be used in WHERE
- Ensure minimum 1 row per table at small scale factors
- Ensure minimum 1 row per table at small scale factors + gitignore results
- Use scaled() helper to ensure minimum 1 row at small scale factors

Adds super::scaled(scale, base) that returns max(scale*base, 1).
    Applied to all generators — prevents empty tables at SF0.01.
- Always include infoUri in Trino-compat responses
- Add typeSignature to Trino column metadata

The Trino JDBC driver calls ClientTypeSignature.getRawType() on every
    column. When typeSignature is missing from the JSON response, the field
    deserializes as null causing NPE. Add TrinoTypeSignature struct with
    rawType and arguments, populated for all column types including
    parameterized decimal(p,s).
- Add required arguments to varchar/varbinary type signatures

The Trino JDBC driver accesses typeSignature.arguments[0] for varchar
    and varbinary types to determine display size. Empty arguments array
    causes ArrayIndexOutOfBoundsException. Add max-length argument
    (2147483647) for varchar/varbinary and precision argument (6) for
    timestamp types.
- Add missing JDBC columns to system.jdbc.columns

DBeaver's getColumns() query selects all 24 JDBC-standard columns.
    Add the 9 missing columns (buffer_length, sql_data_type,
    sql_datetime_sub, char_octet_length, scope_catalog, scope_schema,
    scope_table, source_data_type, is_generatedcolumn) as nullable fields.

### Features

- Add benchmark-mvp.sh for MVP environment
- Add --catalog and --namespace flags to load and test commands

Allows specifying the catalog (e.g. main_warehouse) and namespace
    for multi-catalog environments. Tables are created as
    <catalog>.<namespace>.<table> when --catalog is set.
- Add --catalog to benchmark-mvp.sh (defaults to main_warehouse)
- Add system.jdbc.* virtual tables for Trino JDBC metadata browsing
- Implement Flight SQL GetDbSchemas and GetTables metadata

The do_get_schemas and do_get_tables handlers were stubbed, returning
    empty results. DBeaver uses these to browse catalog structure via
    Flight SQL. Implement both by executing SHOW SCHEMAS and querying
    information_schema.tables through the session-authenticated query
    handler.
- Flight SQL prepared statements, JWT auth, metadata browsing, type fixes

Flight SQL protocol improvements for DBeaver/JDBC compatibility:

    - Accept raw JWT bearer tokens on Flight endpoint (not just session IDs
      from handshake), matching the Trino-compat endpoint behavior
    - Implement prepared statements (create, get_flight_info, do_get) so
      DBeaver can execute queries via Flight SQL JDBC driver
    - Fix do_get_tables to read table_name (column 1) not namespace (column 0)
      from SHOW TABLES output
    - Use batches_to_stream for metadata responses (catalogs, schemas, tables)
      instead of FlightDataEncoderBuilder which caused client decode errors
    - Return empty results for primary/exported/imported keys and cross
      references instead of UNIMPLEMENTED errors
    - Add UInt8/16/32/64 support to Trino type mapper and value serializer
    - Map UInt32/UInt64 to bigint to prevent signed overflow in JDBC clients
    - Fix Trino timestamp serialization: space separator + fractional seconds
      instead of ISO 8601 T-separator that JDBC driver rejects

## [0.17.0] — 2026-03-24

### Bug Fixes

- Use tr instead of bash 4 uppercase syntax for macOS compatibility
- Add missing cs_coupon_amt column in TPC-DS catalog_sales and web_sales generators
- Prepend http:// to Flight SQL host if scheme is missing
- Split host and port in benchmark scripts to match CLI interface
- Specify --bin sqe-coordinator in benchmark scripts
- Pre-build coordinator binary, increase startup timeout to 300s
- Use PID-based log file instead of mktemp to avoid stale file conflicts
- Pass config as positional arg, not --config flag
- Route execute_update through execute path (SQE handles DDL via query)
- Use Flight SQL handshake auth (username + empty password for client_credentials mode)
- Offset test stack ports by +10000 to avoid conflicts with production stack

- Flight SQL: 50051 → 60051
    - Trino HTTP: 8080 → 18080
    - Polaris: 8181 → 18181
    - RustFS/S3: 9000 → 19000
    - Prometheus: 9090 → 19090
- Use dot-free namespace names (tpch_sf0_01 instead of tpch_sf0.01)
- Resolve benchmark query compatibility issues from first live test

- ClickBench: double-quote all CamelCase column names (42 queries)
    - TPC-DS: fix q05 (duplicate aliases), q08 (d_zip→ca_zip), q49 (JOIN syntax),
      q54 (CTE reference), q59 (ambiguous d_week_seq), q64 (typo), q90 (div by zero)
    - TPC-C: rename history→hist to avoid Polaris reserved word conflict
    - TPC-BB: load extra tables into tpcds namespace instead of separate tpcbb namespace
- Smarter table name qualifying — only after FROM/JOIN, not aliases

Replaces naive string replacement with a tokenizer that only qualifies
    table names after SQL keywords (FROM, JOIN, TABLE, INTO). Prevents
    false positives like qualifying column aliases (AS call_center) or
    column references. Also adds summary table output to benchmark-test.sh.
- Add gRPC keepalive and timeout to Flight SQL bench client

- HTTP/2 keepalive every 10s (prevents idle connection drops)
    - 5-minute per-query timeout (prevents infinite hangs)
    - 10-second connection timeout
- Stream test output in real-time instead of capturing (shows progress)
- Add per-query timeout in test runner (prevents infinite hangs)

Uses tokio::time::timeout wrapping the entire execute call. Defaults
    to 60s minimum, uses the query's -- timeout: header if larger.
    Timed-out queries are reported as ERROR with timeout message.
- Increase default per-query timeout to 120s
- Use tokio::select! for per-query timeout (works with stuck gRPC streams)
- Return empty gRPC stream for 0-row queries instead of Schema::empty()

When a query returns 0 rows, the previous code sent an empty-schema
    FlightData message via FlightDataEncoderBuilder. This caused the
    FlightRecordBatchStream decoder on the client side to hang, because
    get_flight_info advertised the real query schema but do_get sent a
    0-column schema. Now returns a truly empty stream — the client sees
    the stream close immediately and reports 0 rows.
- Fresh gRPC connection per query to avoid HTTP/2 stream accumulation

Reusing a single FlightSqlServiceClient across 50+ queries caused the
    HTTP/2 connection to accumulate state and eventually hang. Now each
    query gets a fresh channel+client (auth token is reused). Slightly
    more overhead per query (~10ms) but eliminates connection-level hangs.
- Handle double-quoted identifiers in prefix_tables tokenizer

The tokenizer had an infinite loop when encountering " characters
    (e.g. AS "30 days" in TPC-DS q50). The " was excluded from
    punctuation but not handled as a quoted string, so i never advanced.
    Now properly skips quoted identifiers by reading until the closing ".
- Replace tokenizer-based prefix_tables with word-boundary matching

The tokenizer approach missed table names in subqueries, correlated
    FROM clauses, and some comma-separated lists. The new approach uses
    simple word-boundary matching: qualifies any standalone occurrence of
    a known table name that isn't preceded by AS, a dot, or an underscore.
    Handles quoted identifiers and longest-first matching.
- Remove unused Schema import
- Include TPC-DS tables in prefix_tables for TPC-BB queries
- Gate flight debug logs behind BENCH_DEBUG env var

### Documentation

- Add sqe-bench benchmark suite design spec
- Add read_parquet TVF prerequisite and update load command in bench spec
- Add sqe-bench Phase 0+1 implementation plan
- Add benchmark suite documentation, book chapters, and blog post

- README.md: add Benchmarks section with supported suite table and quick-start commands; mark benchmark suite done in roadmap checklist
    - nextsteps.md: update status date, add completed Step 3b entry for sqe-bench with first-run results; add Step 3b to implementation order rationale
    - docs/book/src/SUMMARY.md: add read_parquet TVF and Benchmark Suite chapters under Features
    - docs/book/src/features/benchmarks.md: new chapter covering all six benchmarks, generate/load/test pipeline, result statuses, JSON report format, CI integration, and BenchmarkGenerator trait for adding new benchmarks
    - docs/book/src/features/read-parquet.md: new chapter documenting read_parquet() TVF syntax, local and S3 usage, glob patterns, CTAS patterns, and implementation notes
    - docs/book/src/development/testing.md: add Benchmark Testing section explaining sqe-bench alongside unit and integration tests
    - docs/blog/2026-03-24-benchmark-suite.md: blog post covering why we built it, benchmark selection rationale, generate/load/test architecture, read_parquet as loader, first TPC-H results, and lessons learned

### Features

- TPC-H query files (22 queries) and schema DDL

Add all 22 standard TPC-H benchmark queries (Q01–Q22) with DataFusion-
    compatible SQL (DATE literals, INTERVAL syntax) and the 8-table TPC-H
    schema DDL. Table names are unqualified so the benchmark runner can
    prepend the namespace at runtime.
- SSB query files (13 queries) and schema DDL

Add all 13 standard Star Schema Benchmark queries across 4 flights
    (Q1.1-Q1.3, Q2.1-Q2.3, Q3.1-Q3.4, Q4.1-Q4.3) and the 5-table SSB
    schema DDL. The date dimension table is named dim_date to avoid the SQL
    reserved keyword conflict. Table names are unqualified so the benchmark
    runner can prepend the namespace at runtime.
- Scaffold read_parquet TVF struct

Add the ReadParquetFunction skeleton: struct, module export in lib.rs,
    and datafusion-expr + object_store dependencies in sqe-catalog/Cargo.toml.
- Register read_parquet TVF on every SessionContext

Wire ReadParquetFunction into create_session_context so every DataFusion
    context automatically exposes read_parquet() to end users.
- Implement read_parquet TVF with S3 and local file support

Update Cargo.lock to reflect new datafusion-expr and object_store
    dependencies added to sqe-catalog.
- Scaffold sqe-bench crate with CLI

Add the sqe-bench crate to the workspace with three subcommands —
    Generate, Load, and Test — wired up via clap derive macros.  Workspace
    gains clap (with env feature), csv, and rand as shared dependencies.
- BenchmarkGenerator trait and Parquet writer

Introduce the BenchmarkGenerator trait (tables/generate_table), the
    GenerateStats and TableDef types, a Snappy-compressed Parquet file writer
    that splits at 128 MB, and stub implementations for TPC-H and SSB that
    will be filled out in Task 7.
- TPC-H data generator (8 tables)

Implement TpchGenerator with all 8 TPC-H tables (region, nation,
    supplier, customer, part, partsupp, orders, lineitem) using deterministic
    StdRng seeding and batch generation (10K rows/batch) to bound memory.
    Parquet output via existing parquet_writer. Also fix tls-ring feature
    for tonic so the client/flight module compiles.
- Load command — creates Iceberg tables via read_parquet + CTAS

Implements the `load` subcommand in sqe-bench. Resolves Task 11: connects
    to the SQE coordinator, creates a namespaced schema, and loads each
    benchmark table using a CTAS from `read_parquet`, with optional S3
    credential passthrough and a `--clean` flag for idempotent reloads.
- Result comparison engine for benchmark validation

Implements src/compare.rs (Task 14): parses expected CSV files, converts
    Arrow RecordBatches to string rows, sorts both sides for order-independent
    comparison, and applies configurable epsilon tolerance for floating-point
    columns. Returns Pass/Diff/Fail status. Includes six unit tests covering
    exact match, row-count mismatch, float within/outside epsilon, string
    mismatch, and order-independent matching.
- Test command — runs queries, validates results, generates reports

Implements src/test.rs and src/report.rs (Task 15): loads .sql files from
    benchmarks/queries/<benchmark>/, parses -- name/requires/timeout header
    comments, qualifies table names with the scale-factor namespace, executes
    each query via BenchClient, compares against optional expected CSV files,
    and collects Pass/Fail/Diff/Skip/Error results. Produces a terminal summary
    table and writes a timestamped JSON report under benchmarks/results/.
    Unit tests cover header parsing, ID normalisation, table prefixing, result
    counting, and JSON report serialisation.
- Trino HTTP client for sqe-bench
- SSB data generator (5 tables)
- Add benchmark-test.sh — generates, loads, and tests all benchmarks
- TPC-BB data generator (web_clickstreams + product_reviews)

Add TpcbbGenerator to sqe-bench with two TPC-BB-specific tables:
    - web_clickstreams  (SF×4,000,000): wcs_click_date_sk, wcs_click_time_sk,
      wcs_sales_sk, wcs_item_sk, wcs_web_page_sk, wcs_user_sk,
      wcs_referrer_url, wcs_search_keywords
    - product_reviews   (SF×100,000): pr_review_sk, pr_review_date,
      pr_review_time, pr_review_rating, pr_item_sk, pr_user_sk,
      pr_order_sk, pr_review_content, pr_title

    Register "tpcbb" in get_generator(). Generator notes that TPC-DS base
    tables must be generated separately with `sqe-bench generate tpcds`.
    Includes unit tests for schemas, row counts, null distribution, rating
    ranges, and parquet output. All 70 tests pass; clippy clean.
- TPC-BB query files (10 SQL-only queries) and schema DDL

Add 10 pure-SQL TPC-BB (BigBench) benchmark queries under
    benchmarks/queries/tpcbb/ and DDL for the 2 additional tables under
    benchmarks/schemas/tpcbb.sql.

    Queries cover:
      q01 – top products by revenue from web clickstreams
      q02 – items with high return rate per category
      q03 – product review sentiment by category
      q04 – abandoned shopping carts
      q05 – customer segmentation by purchase behavior
      q06 – revenue by marketing channel (store / catalog / web)
      q07 – product affinity analysis (co-viewed items)
      q08 – customer lifetime value across channels
      q09 – seasonal sales patterns with YoY comparison
      q10 – cross-channel customer behavior

    All queries join TPC-BB tables (web_clickstreams, product_reviews) with
    TPC-DS dimension tables using unqualified names.
- TPC-C query files and schema DDL

Add 8 SQL files under benchmarks/queries/tpcc/ covering all 5 TPC-C
    transaction types plus 3 analytical read queries:

    Read-only queries (runnable with sqe-bench test):
      order_status.sql     — look up customer's last order and line items
      stock_level.sql      — count items below threshold in recent orders
      warehouse_summary.sql — aggregate revenue and order stats per warehouse
      customer_balance.sql  — top 100 customers ranked by balance
      district_orders.sql   — order counts and delivery status per district

    Write transactions (annotated, read-only equivalents provided):
      new_order.sql   — requires: insert, update
      payment.sql     — requires: update
      delivery.sql    — requires: delete, update

    Add benchmarks/schemas/tpcc.sql with full DDL for all 9 TPC-C tables
    including primary key constraints and per-column type/length annotations.
- ClickBench data generator (hits table)

Add ClickBenchGenerator with a 105-column synthetic hits table matching
    the official Yandex web analytics schema. Small mode generates SF×100,000
    rows of deterministic random data for correctness testing; register in
    get_generator under the "clickbench" key.
- ClickBench query files (43 queries) and schema DDL

Add q00.sql through q42.sql covering the official ClickBench query suite:
    simple aggregations, LIKE filters, GROUP BY with HAVING, ORDER BY, COUNT
    DISTINCT, and a wide 90-column SUM stress test (q29). Add clickbench.sql
    DDL with the full 105-column hits table definition. EventTime-based
    minute extraction in q18 uses integer arithmetic for DataFusion compat.
- TPC-E data generator (33 tables)

Add TpceGenerator covering all 33 TPC-E tables across the customer,
    broker, market, company, and reference domains. Scale factor is in
    units of 1,000 customers (matching the TPC-E specification). Fixed
    tables (status_type, trade_type, exchange, sector, industry, taxrate,
    commission_rate, charge, zip_code) use deterministic synthetic data;
    all scaled tables use per-table seeded RNGs for reproducibility.

    Includes 20 unit tests covering row counts, schema column counts,
    symbol generation, and get_generator registry integration.
- TPC-E query files and schema DDL

Add 11 query files covering the 10 TPC-E transaction types as
    read-only analytical queries (write-path transactions are annotated
    with `-- requires:` headers so the test runner skips them). Also
    add benchmarks/schemas/tpce.sql with DDL for all 33 tables.
- TPC-DS data generator (24 tables)

Add TpcdsGenerator with all 24 TPC-DS tables (7 fact, 17 dimension).
    Uses a generic generate_batches helper with ColVal enum to reduce
    repetition. Schema definitions use a compact schema() helper.
    Registered as "tpcds" in get_generator. 104 tests pass, clippy clean.
- TPC-DS query files (99 queries) and schema DDL

Add all 99 TPC-DS benchmark queries (q01–q99) in DataFusion-compatible
    SQL, plus the full 24-table schema DDL. Each query carries -- name:
    and -- timeout: headers; queries requiring ROLLUP are marked with
    -- requires: rollup (q18, q27, q36, q67, q70, q86).
- Add benchmark-generate-all.sh — generate all datasets locally
- Add benchmark-load.sh — generate and load data into test stack
- Add OAuth2 client_credentials auth for benchmark tool

The lightweight test stack uses Polaris OAuth2 (not Keycloak OIDC), so the
    benchmark tool needs to fetch a bearer token via client_credentials grant
    before connecting to Flight SQL. Adds --token-endpoint, --client-id,
    --client-secret flags to load and test commands.
- Add per-benchmark summary table to benchmark-test.sh output
- Add per-query debug logging (BENCH_DEBUG=1 shows full SQL)

### Testing

- Integration test for read_parquet with local Parquet files

Adds test_read_parquet_local_file to the sqe-coordinator integration
    test suite: writes a 3-row Parquet file via ArrowWriter into a tempdir,
    loads it into an Iceberg table with CTAS + read_parquet(), queries it
    back, verifies the round-trip, and cleans up. Also adds parquet and
    tempfile to [dev-dependencies].

### Debug

- Add flight client step tracing to find hang location

## [0.16.4] — 2026-03-22

### Bug Fixes

- **security:** Sanitize error messages in Trino compat HTTP responses

Replace raw internal error strings (e.to_string()) in Trino HTTP responses
    with generic messages ("Query execution failed", "Authentication failed").
    Full errors are still logged server-side at warn! level so nothing is lost
    for operators, but catalog paths, S3 URIs, and OIDC provider details are no
    longer leaked to clients.
- **security:** Stop logging session IDs at info level

Session IDs act as bearer tokens; demote them from info! to debug! to
    prevent accidental exposure in centralised log systems. Operator logs
    still show the username; session_id remains available at debug level.
- **security:** Redact S3 credentials in ScanTask Debug output

Remove derived Debug from ScanTask and replace with a manual impl that
    substitutes [REDACTED] for s3_access_key and s3_secret_key, and either
    [REDACTED] or [empty] for s3_session_token, preventing credentials from
    appearing in logs or debug output.
- **security:** Authenticate worker heartbeat requests with shared secret

Add a `worker_secret` field to `CoordinatorConfig` (empty by default for
    backwards compatibility). When configured, the coordinator validates the
    `x-sqe-worker-secret` metadata header on incoming heartbeat actions,
    returning `Status::unauthenticated` if the secret is absent or incorrect.
    This prevents unauthenticated clients from registering arbitrary worker URLs.
- Handle server bind failures gracefully instead of panicking

Replace .unwrap() calls on TcpListener::bind() and axum::serve() in both
    the metrics server and Trino-compat server with match/if-let error handling
    that logs via tracing::error! and returns cleanly, preventing silent panics
    when a port is already occupied.
- Propagate HTTP errors from list_views and load_view_sql instead of silent empty results
- Log view list failures and table load errors in schema_provider

Replace silent `if let Ok` discard of `list_views` errors with a `match`
    that logs at `error!` level, and capture the error value in the `Err(_)`
    arm of `load_table` so the debug log includes the actual error message.
- AuditLogger returns Result, logs write failures instead of silently dropping
- Truncate OIDC error bodies, add SqeError::is_not_found for structured error matching

Truncate OIDC error response bodies to 500 chars in both exchange_credentials
    and refresh_token to prevent unbounded allocation from large HTML error pages.
    Add SqeError::is_not_found() checking for "HTTP 404" in Catalog errors, and
    replace brittle e.to_string().contains("404") in catalog_ops drop_view with
    the structured is_not_found() check.
- Add TTL eviction to Trino paginated result cache to prevent memory leaks

Adds a `created_at: Instant` field to `PaginatedResult` and a background
    sweep task (runs every 60 s) that removes entries older than 5 minutes,
    preventing abandoned queries from leaking memory indefinitely.
- Propagate table_exists errors, raise info_schema error log levels to warn

Replace unwrap_or(false) on table_exists in drop_table_if_exists with explicit
    match so network/auth errors are propagated as SqeError::Catalog instead of
    silently treated as "table doesn't exist". Change all info_schema debug! calls
    for table listing and loading failures to warn!, and add warn! to the previously
    silent Err(_) => continue arm in build_columns_table.
- **security:** Gate S3 allow_http on config instead of hardcoding true

Add `s3_allow_http: bool` (default false) to `StorageConfig` and `ScanTask`,
    then thread the value through to `AmazonS3Builder::with_allow_http` in the
    worker executor. Previously, HTTP was unconditionally allowed for all S3
    connections including production; now it defaults to false (HTTPS required)
    and must be explicitly enabled for dev/test environments such as local MinIO.

    Also adds `SQE_STORAGE__S3_ALLOW_HTTP` env-override support and a test
    asserting the secure default.
- Propagate table_exists errors and raise SHOW TABLES log level to warn

Replace unwrap_or(false) on table_exists in drop_table_if_exists with an
    explicit match arm so network/auth errors are propagated as SqeError::Catalog
    rather than silently masking the failure. Also raise the debug! for namespace
    table listing failures in handle_show_tables to warn!.
- Add List/Struct/Map Iceberg type mappings, warn on unknown fallback

Replace the silent string fallback in arrow_type_to_iceberg with proper
    Iceberg JSON schema representations for List/LargeList, Struct, and Map
    Arrow types. Unknown types now emit a tracing::warn instead of silently
    corrupting view metadata schemas. Adds unit tests for all four new branches.

## [0.16.3] — 2026-03-22

### Miscellaneous

- Remove stale worktree refs and update mdbook docs

Remove 9 orphaned .claude/worktrees submodule references and update
    mdbook documentation for auth-flow, security, configuration, testing,
    observability, and add trino-compatibility page.

## [0.16.2] — 2026-03-22

### Features

- **otel:** Propagate W3C trace context to Polaris HTTP calls

Add trace_context_http_headers() helper that collects traceparent/tracestate
    from the active tracing span, and inject these headers in all 4 Polaris REST
    API call sites (create_view, list_views, load_view_sql, drop_view). This
    enables distributed traces that span SQE → Polaris when OTLP is configured.

## [0.16.1] — 2026-03-22

### Bug Fixes

- Enable tls-ring feature for tonic and make trino test self-contained

The TLS module in sqe-coordinator uses tonic's Identity, ServerTlsConfig,
    and Certificate types which are gated behind the _tls-any feature. Added
    tls-ring feature to the tonic dependency to fix the build.

    Made test_trino_http_query self-contained by spinning up an in-process
    Trino compat server instead of expecting an external one on port 8080.

    Also removed unused .enumerate() in scheduler to fix clippy warning.

## [0.16.0] — 2026-03-22

### Documentation

- Update README, nextsteps, and CLAUDE.md for Step 3 completion

- Mark OSS security hardening as complete in README roadmap
    - Update nextsteps.md: Step 3 done (51/51), shift NEXT to Steps 4+5
    - Add "After Completing Work" section to CLAUDE.md requiring updates
      to README.md, nextsteps.md, and openspec tasks on every feature
- Add blog post — why we replaced Trino with a Rust SQL engine

Covers the journey from maintaining a 2M-line Trino fork (DCAF branch)
    to building SQE on DataFusion + iceberg-rust. Discusses bearer token
    passthrough architecture, what works today, what's blocked on upstream,
    and the roadmap ahead.
- Add two blog posts for planned features

1. "Making SQE Work Everywhere" — pluggable auth (5 providers,
       chain semantics, hot-reload API keys) and pluggable catalogs
       (Glue, Nessie, HMS, storage-only, multi-cloud storage, Delta Lake)

    2. "When Your SQL Engine Understands Meaning" — semantic AI layer
       with RDF/SPARQL on Iceberg, ISO GQL property graphs, Lance vector
       search, and AI-native interfaces (CLI-first, REST/OpenAPI, MCP,
       TypeScript client)
- Add blog post on AI-assisted development process

Covers the four-phase approach: brainstorm → plan & review → specify
    (OpenSpec) → build in parts with parallel agents. Includes concrete
    timelines from security hardening (51 tasks in one day), the OpenSpec
    format, why atomic tasks and continuous verification matter, and
    practical advice for teams adopting AI-assisted engineering.

### Features

- **security:** Implement OSS security hardening (47/51 tasks)

Vendor-neutral naming:
    - Rename keycloak.rs → oidc_password.rs with deprecated re-export
    - Update all log messages, comments, and docs to use OIDC language
    - Remove MinIO references; use generic S3-compatible language
    - Update CLAUDE.md and README.md

    Security controls:
    - Config validation: fail-fast on missing required fields and port conflicts
    - Rate limiting: per-user + global token buckets via governor crate
    - Query timeouts: tokio::time::timeout wrapping execution, per-role overrides
    - Session lifecycle: idle timeout + absolute timeout with background sweeper
    - Query cancellation: CancellationToken registry with Flight cancel handler
    - Audit log: add session_id, query_hash (SHA-256), client_ip fields
    - Error sanitisation: client_message() hides internals in production mode

    TLS (section 4) deferred to pluggable-auth change.
    Health endpoints already existed from core engine work.

    47/51 tasks complete. 4 remaining are deferred TLS tasks.
- **tls:** Add optional TLS support for Flight SQL listener

- Add [coordinator.tls] config: cert_file, key_file, ca_file
    - When cert+key are set, tonic server enables TLS automatically
    - When ca_file is set, mTLS client certificate verification is enabled
    - When no TLS configured, server runs in plaintext (dev mode)
    - Config validation: partial cert/key detection, missing file checks
    - Wired into coordinator (main.rs, sqe_server.rs) and worker startup
    - Env overrides: SQE_TLS__CERT_FILE, SQE_TLS__KEY_FILE, SQE_TLS__CA_FILE
    - Unit tests for config validation and TLS builder
    - Updated sqe.toml.example with commented TLS section

    All 51/51 oss-security-hardening tasks now complete.

## [0.15.2] — 2026-03-22

### Documentation

- Update nextsteps.md and README.md to reflect Step 2 completion

- Mark Step 2 (core engine) as effectively complete (99/103 tasks)
    - Update roadmap: check off distributed execution, predicate pushdown,
      Trino compat, worker observability, integration tests
    - Update DataFusion version 51→52, iceberg-rust 0.8→0.9
    - Add upcoming roadmap items: OSS security hardening, pluggable auth,
      pluggable catalogs, semantic AI layer
    - Summarize all tasks completed since last update

## [0.15.1] — 2026-03-22

### Features

- **tests:** Add sqe-auth unit tests, integration tests, and e2e test script

- Add 17 unit tests for sqe-auth: token cache CRUD + expiry detection,
      Keycloak JWT role extraction (valid/malformed/missing fields), URL
      construction
    - Add Keycloak auth integration tests: multi-user auth with role
      validation, token refresh, invalid credentials rejection
    - Add catalog visibility test for different user roles
    - Add Trino HTTP compat endpoint test (v1/info, v1/statement with
      Basic auth and pagination)
    - Add scripts/e2e-test.sh for full-stack end-to-end validation
      (Flight SQL + Trino HTTP)
    - Update tasks.md: mark 27 tasks as complete (11 previously
      implemented features + 16 tests now covered)
    - Add reqwest + base64 dev-dependencies to sqe-coordinator

    Remaining 4 tasks are blocked on iceberg-rust Merge-on-Read (ETA Q3 2026).

    Companion change needed: register sqe-client in data-platform
    quickstart/assets/keycloak-config/realm-config.json

## [0.13.1] — 2026-03-22

### Documentation

- Update CLAUDE.md with common commands and git workflow

## [0.29.0] — 2026-03-21

### Bug Fixes

- **credentials:** Address review findings for credential refresh push

- Add connect/request timeouts to prevent refresh loop stalls
    - Redact secrets in Debug impl for RefreshableCredentials
    - Unregister fragments from tracker on do_get failure
    - Safe index access in build_object_store_with_creds
- **distributed:** Address review findings for fragment failure handling

- Replace unwrap() with expect() in scheduler assignment path
    - Add exponential backoff between retry attempts
    - Enter OTel dispatch span for proper trace recording
- **worker:** Use correct DataFusion 52 APIs and wire SessionContext into executor

- Replace non-existent DiskManagerMode/DiskManagerBuilder with correct API
    - Use with_disk_manager_disabled() and with_disk_manager_specified()
    - Pass SessionContext through to WorkerFlightService and executor
    - Memory pool now actually enforced during query execution
- **catalog:** Address review findings for predicate pushdown

- Remove unnecessary unsafe block in IcebergRecordBatchStream
    - Fix TimestampNanosecond conversion to use microsecond precision
    - Document Inexact dependency in AND partial pushdown

### Features

- **distributed:** Implement credential refresh push from coordinator to workers (tasks 7.10, 9.6)

Coordinator side (task 7.10):
    - Add credential_refresh module with CredentialRefreshTracker that monitors
      active fragment credential expiry and triggers refresh before expiration
    - Add push_credentials_to_worker() that sends refreshed credentials to
      workers via Arrow Flight do_action("refresh_credentials")
    - Add refresh_expiring_credentials() orchestrator with pluggable credential
      vending callback
    - Extend DistributedScanExec with optional credential_expiry and
      credential_tracker to register fragments on dispatch

    Worker side (task 9.6):
    - Add credential_channel module with CredentialStore using tokio watch
      channels for per-fragment credential updates
    - Extend WorkerFlightService to handle do_action("refresh_credentials"),
      deserializing RefreshableCredentials and publishing to the store
    - Update executor::execute_scan to accept an optional credential watch
      receiver, checking for refreshed credentials before each file read
      and rebuilding the S3 ObjectStore with new credentials transparently

    Credential payload (JSON): fragment_id, access_key_id, secret_access_key,
    session_token, expiry (RFC 3339). Identical schema on both sides.
- **coordinator:** Implement fragment failure handling with retry and local fallback (task 7.11)

When a worker fails mid-execution, the coordinator now:
    1. Marks the worker as unhealthy immediately in the registry
    2. Re-assigns the failed fragment to another healthy worker (up to max_retries, default 2)
    3. Falls back to local execution if no healthy workers remain

    Adds WorkerRegistry.mark_unhealthy() for immediate removal from the
    active pool (vs mark_failed's 3-failure threshold), and a LocalExecutor
    trait for coordinator-side fallback execution.
- **worker:** Implement configurable memory limit and spill-to-disk (task 9.7)
- **catalog:** Implement Iceberg predicate pushdown from DataFusion filters (task 6.3)
- **coordinator:** Wire credential refresh background task into startup

- Add start_credential_refresh_task() that spawns a tokio loop polling
      every 60s for fragments with credentials approaching expiry
    - Add credential_tracker field to QueryHandler (available for
      DistributedScanExec construction when distributed routing is wired)
    - Create and start the tracker in run_coordinator() when workers are
      configured
    - Credential vending callback is a placeholder (returns None) until
      catalog vending is implemented

## [0.8.0] — 2026-03-21

### Features

- **catalog:** Add OpenDal StorageFactory for write support

RestCatalog requires a StorageFactory to perform write operations
    (CREATE TABLE, INSERT). Without it, iceberg-rust fails with
    "StorageFactory must be provided for RestCatalog".

    Add iceberg-storage-opendal dependency and configure the S3
    OpenDalStorageFactory on the catalog builder.

## [0.10.0] — 2026-03-21

### Features

- **metrics:** Instrument workers with fragment, row, and byte counters (task 12.3)

Add WorkerMetricsRegistry to sqe-metrics with four Prometheus metrics:
    - sqe_worker_fragments_executed_total (counter)
    - sqe_worker_rows_scanned_total (counter)
    - sqe_worker_bytes_read_total (counter)
    - sqe_worker_fragment_duration_seconds (histogram)

    Introduce HasRegistry trait to make the metrics HTTP server generic,
    so both coordinator and worker registries can serve /metrics.

    Wire metrics into executor::execute_scan and WorkerFlightService,
    and start the Prometheus HTTP server in the worker binary.

## [0.13.0] — 2026-03-21

### Features

- **worker:** Implement heartbeat to coordinator at 5s interval (task 9.5)

Add a background tokio task in the worker that sends periodic heartbeat
    signals to the coordinator via Arrow Flight do_action("heartbeat"). The
    coordinator handles these heartbeats in do_action_fallback, updating the
    worker registry to mark the sending worker as healthy (or dynamically
    registering it if not already known).

    - New heartbeat module in sqe-worker with start_heartbeat_task()
    - WorkerRegistry.register_heartbeat() for heartbeat-driven registration
    - SqeFlightSqlService.do_action_fallback() handles "heartbeat" actions
    - Worker reads coordinator_url and heartbeat_interval_secs from config
    - Fix pre-existing clippy warnings in both crates

## [0.12.0] — 2026-03-21

### Features

- **observability:** Propagate OTel trace context to workers via Flight metadata (task 12.6)

## [0.11.0] — 2026-03-21

### Features

- **trino:** Implement result pagination and header handling (tasks 11.3, 11.7)

Task 11.3 - Result pagination:
    - Replace single CachedResult with PaginatedResult storing columns + row pages
    - POST /v1/statement returns first page with nextUri pointing to token 1
    - GET /v1/statement/{id}/{token} returns the requested page with nextUri
    - Last page omits nextUri and auto-cleans the result from the cache
    - DELETE /v1/statement/{id} removes paginated results
    - Configurable page size (default 1000 rows) via TrinoState.page_size

    Task 11.7 - Header handling:
    - Extract X-Trino-Catalog, X-Trino-Schema, X-Trino-User, X-Trino-Source headers
    - Add default_catalog, default_schema, source fields to Session
    - Apply extracted headers to session via with_catalog/with_schema/with_source
    - Log extracted header values on query submission

## [0.9.0] — 2026-03-21

### Features

- **coordinator:** Implement weighted fragment scheduler (task 7.6)

Add FragmentScheduler trait and WeightedScheduler implementation that
    assigns scan tasks to workers based on estimated cost (file count) and
    current worker load, using a largest-first bin-packing heuristic.
    Unhealthy workers are automatically skipped.

## [0.8.1] — 2026-03-21

### Bug Fixes

- Resolve clippy warnings and security advisories

Clippy fixes:
    - Add #[derive(Default)] to WorkerFlightService
    - Remove needless borrow in query_handler.rs
    - Extract FlightStream type alias to reduce type complexity

    Security advisories resolved:
    - RUSTSEC-2024-0437: upgrade prometheus 0.13→0.14 (protobuf 2.x→3.x)
    - RUSTSEC-2026-0049: update rustls-webpki 0.103.9→0.103.10

## [0.7.2] — 2026-03-20

### Documentation

- Remove completed Step 0 from nextsteps, update task 6.3 note
- Remove completed Step 0 from nextsteps, update task 6.3 note

## [0.7.1] — 2026-03-20

### Bug Fixes

- **writer:** Cast all columns to Iceberg-expected Arrow types before writing

DataFusion produces Timestamp(Nanosecond) for CURRENT_TIMESTAMP and timestamp
    literals, but Iceberg tables store timestamps as Timestamp(Microsecond). The
    Parquet writer rejects type mismatches, causing write failures.

    stamp_field_ids now derives the canonical Arrow schema from the Iceberg schema
    via schema_to_arrow_schema and casts any column whose type differs from the
    expected type. This covers all precision mismatches (ns/us/ms), timezone string
    differences (UTC vs +00:00), Date64 vs Date32, Time64 unit differences, and
    any other Arrow type mismatch between DataFusion output and Iceberg schema.

## [0.7.0] — 2026-03-20

### Features

- **deps:** Step 0 dependency alignment sprint

Upgrades all core dependencies to align DataFusion 52, iceberg-rust 0.9,
    and arrow 57 — required before any further feature work.

    Dependency changes:
    - arrow/arrow-flight/arrow-schema/arrow-array: 54 → 57
    - parquet: 54 → 57 (object_store API: new(store, path).with_file_size())
    - object_store: 0.11 → 0.12
    - tonic: 0.12 → 0.14 (required by arrow-flight 57)
    - prost: 0.13 → 0.14
    - iceberg/iceberg-catalog-rest: 0.8 → 0.9
    - iceberg-storage-opendal: 0.9 added (OpenDAL storage split out)
    - iceberg-datafusion: 0.9 added (bridges iceberg ↔ DataFusion arrow types)
    - datafusion-proto: 52 added to sqe-coordinator

## [0.6.4] — 2026-03-20

### Bug Fixes

- **test:** Suppress dead_code warning on fmt_val

### Documentation

- OSS planning — security audit, market research, openspec changes, implementation plans

Adds all planning artefacts for the OSS release and next development phases:

    - nextsteps.md — ordered roadmap from audit → core gaps → security hardening → pluggable auth/catalogs → semantic AI layer
    - docs/security_audit.md — static security audit of crates/; 1 critical (no TLS), 3 high, 4 medium findings with recommended fixes
    - docs/market-research-sql-engines-iceberg.md — feature matrix and weighted scoring of 14 OSS SQL engines for Iceberg
    - openspec/changes/oss-security-hardening — rename Keycloak→OIDC, remove MinIO, add rate limiting/TLS/audit/timeouts
    - openspec/changes/pluggable-auth — AuthProvider trait chain (OIDC ROPC, bearer, API key, anonymous, mTLS)
    - openspec/changes/pluggable-catalogs — CatalogBackend trait (Iceberg REST, Glue, Nessie, HMS, storage-only); multi-cloud object_store; Delta feature flag
    - openspec/changes/semantic-ai-layer — RDF/SPARQL on Iceberg, ISO GQL property graph, Lance vector search, CLI-first AI agent interface
    - docs/superpowers/plans/ — TDD implementation plans for all four openspec changes plus explain-queries
- Align nextsteps and core-engine tasks with upstream dependency changes

- Add Step 0 (dependency alignment sprint): iceberg-rust 0.9.0, DataFusion 52,
      apply_expressions() on IcebergScanExec, IcebergTableProvider split, Polaris header fix
    - Flag DELETE FROM and MERGE INTO as blocked on iceberg-rust MoR Epic #2186 (ETA Q3 2026)
    - Update task 6.6 to reference PhysicalExtensionProtoCodec + ArrowScanExecNode pattern
    - Add upstream watch list to rationale section
    - Mark 8.13/8.14 integration tests as blocked in nextsteps.md

## [0.6.2] — 2026-03-19

## [0.6.1] — 2026-03-19

### Bug Fixes

- Fmt_val handles UInt64/UInt32/Float32 so window function results display correctly
- Fmt_val handles StringViewArray (Utf8View) returned by DataFusion string functions
- Add Dockerfile syntax directive for BuildKit cache mount compatibility
- Remove unused Int64Array/Float64Array imports from explain.rs
- **cli:** Use +---+ table borders to match Arrow pretty format

### Documentation

- Add EXPLAIN / EXPLAIN ANALYZE / EXPLAIN FULL design spec
- Fix explain spec — correct error types, IcebergScanExec, metrics units, snapshot API
- Add EXPLAIN feature docs, openspec, and book page

### Features

- SQL compat test runner, shared test helpers, and Docker build time improvements

- Extract init_tracing/test_config_path/setup_handler/fmt_val/print_results
      into tests/common/mod.rs; integration_test.rs now uses mod common
    - Add file-driven SQL compat test runner (tests/sql_compat_test.rs) with
      rgsql-inspired block format (--- name / SQL / --- expect / values)
    - Add 5 SQL test files covering: literals+arithmetic, NULL handling,
      CTEs+subqueries, string functions, aggregations (45 test blocks)
    - Update integration-test.sh to run all sqe-coordinator test binaries
      (drop --test filter so sql_compat_test also executes)
    - Dockerfile: add BuildKit --mount=type=cache for cargo registry, git,
      and sccache — persists caches across Docker builds for faster rebuilds
    - Cargo.toml: narrow tokio from ["full"] to only required features
      (rt-multi-thread, macros, sync, time, signal, net, io-util)
    - Add .cargo/config.toml: pipelined compilation, mold linker for Linux
- **sql:** Add ExplainFull statement kind with pre-scan
- **coordinator:** Add ExplainHandler with plan/analyze/full

Implements Tasks 2-4: creates ExplainHandler in sqe-coordinator with three
    async methods (plan, analyze, full) that apply policy enforcement before
    producing explain output. Also exports IcebergScanExec from sqe-catalog and
    adds a stub ExplainFull match arm in QueryHandler to satisfy exhaustiveness.
- **coordinator:** Wire ExplainHandler into QueryHandler routing

Adds explain_handler field to QueryHandler, routes Utility/Explain to
    plan() or analyze() based on the analyze flag, routes ExplainFull to
    full(), and removes the old handle_explain() stub method.
- **cli:** Add tsv format and \format / SET FORMAT runtime switching
- EXPLAIN FULL now executes query and includes actual metrics alongside Iceberg stats
- **catalog:** Add BaselineMetrics to IcebergScanExec for elapsed_ms and output_rows

### Testing

- Add integration tests for EXPLAIN / EXPLAIN ANALYZE / EXPLAIN FULL
- Tighten policy_aware assertion to check logical plan row
- Use Arrow pretty_format_batches for test output

### Build

- Improve local and Docker build performance

- Remove unused tokio io-util feature from workspace
    - Make tonic transport feature explicit in workspace Cargo.toml
    - Add dev profile with debug=1 and split-debuginfo=unpacked for
      ~60% faster incremental rebuilds on macOS (27s → 10s)
    - Dockerfile: replace mold with lld (mold doesn't support macOS/Mach-O;
      lld works natively on both amd64 and aarch64 Linux)
    - Dockerfile: add TARGETARCH to BuildKit cache mount IDs so amd64 and
      aarch64 builds don't share compiled artifact caches in multi-arch builds
    - integration-test.sh: clean up stale /tmp/sqe-test-*.log before mktemp
      to prevent failures from aborted previous runs
- **docker:** Replace cargo install with pre-compiled binaries for faster builds

cargo install cargo-chef and cargo install sccache each compile from source,
    adding ~15 min to any build that invalidates the chef layer. Replace with:
    - lukemathwalker/cargo-chef base image (cargo-chef pre-installed)
    - pre-compiled sccache binary downloaded at build time (~30s vs ~10 min)

    SCCACHE_VERSION ARG makes it easy to bump without touching other layers.

## [0.5.0] — 2026-03-18

### Bug Fixes

- Resolve test config path relative to workspace root

Use CARGO_MANIFEST_DIR to build absolute path to tests/sqe-test.toml,
    fixing "No such file or directory" when cargo test runs from crate dir.
- Enable information_schema and add test_ns namespace

- Enable DataFusion information_schema on SessionContext so
      SELECT FROM information_schema.tables/schemata works
    - Add test_ns namespace to bootstrap script (used by integration tests)
- Add AWS_REGION to Polaris and use multi_thread tokio runtime in tests

- Polaris needs AWS_REGION for S3 credential vending (was returning 422)
    - Integration tests need multi_thread runtime for schema_provider block_on
- Skip Polaris credential subscoping for RustFS (no STS needed)

Polaris was trying to vend credentials via AWS STS AssumeRole, which
    fails with local S3 (RustFS). Set SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION
    to use static AWS credentials from env vars instead.
- Use JAVA_OPTS for Polaris SKIP_CREDENTIAL_SUBSCOPING_INDIRECTION
- All integration tests passing — S3, CTAS, INSERT, DROP

- Switch to apache/polaris:latest and use endpoint/endpointInternal
      storage config format (avoids STS credential vending bug in 1.3.0)
    - Fix Arrow→Parquet write: stamp Iceberg field IDs onto DataFusion
      RecordBatch schema metadata before writing (PARQUET:field_id)
    - Fix DataFusion catalog resolution: set default catalog to warehouse
      name so 2-part names like test_ns.table resolve correctly
    - Fix Polaris healthcheck: use /q/health on management port 8182

### Features

- Add Iceberg view support, 37 integration tests, and test observability

- sqe-catalog: add list_views() and load_view_sql() via Polaris REST API
    - sqe-catalog: SqeSchemaProvider falls back to ViewTable when load_table
      fails; plan_view() creates a mini SessionContext to resolve view SQL
    - sqe-catalog: SqeCatalogProvider propagates warehouse to SqeSchemaProvider
    - sqe-coordinator/writer: stamp_field_ids() now checks all batches for
      null values before determining Arrow field nullability, fixing CTAS with
      CAST(NULL AS T) in UNION ALL (DataFusion schema vs data mismatch)
    - docker-compose.test.yml: enable POLARIS_FEATURES_DEFAULTS_DROP_WITH_PURGE_ENABLED
      so DROP VIEW / DROP TABLE can purge metadata files from RustFS
    - bootstrap-test.sh: add polaris.config.drop-with-purge.enabled to catalog
      properties; set --test-threads=1 in integration-test.sh to avoid parallel
      fixture table conflicts
    - integration-test.sh: capture SQE tracing logs via tee, show Polaris and
      RustFS logs before docker compose down
    - integration_test.rs: 37 tests covering views, INNER/LEFT/RIGHT/FULL OUTER/
      CROSS/self/three-way joins, GROUP BY, HAVING, CTEs, subqueries (WHERE,
      scalar, IN, EXISTS), UNION ALL, ORDER BY/LIMIT/OFFSET, CASE, string and
      math functions, window functions (ROW_NUMBER, RANK, running total)
    - docs/testing.md: test inventory with all SQL queries and fixture data

## [0.4.0] — 2026-03-18

### Bug Fixes

- Support CREATE TABLE (columns) and fix SHOW commands via Flight SQL

Two bugs fixed:

    1. CREATE TABLE IF NOT EXISTS ns.table (columns) was classified as
       Utility and rejected. Now classified as CreateTable with a dedicated
       handler that converts SQL column defs → Arrow → Iceberg schema and
       creates the table in Polaris. Supports IF NOT EXISTS.

    2. SHOW CATALOGS/TABLES/SCHEMAS failed with "information_schema is not
       enabled" when executed via Flight SQL. The get_flight_info_statement
       path called get_schema() which passed raw SQL to DataFusion's planner.
       Non-query statements now return an empty schema from get_schema() and
       execute via the normal classified routing in do_get_statement.
- Fix docker-compose and bootstrap for Polaris in-memory + RustFS

- Polaris: POLARIS_BOOTSTRAP_CREDENTIALS sets exact client_id/secret
      (root/s3cr3t), no need to parse from logs
    - Polaris: healthcheck uses token endpoint (not /q/health which 404s)
    - RustFS: use RUSTFS_ACCESS_KEY/SECRET_KEY env vars, add volume mount
    - RustFS: remove broken /minio/health/live healthcheck
    - Bootstrap: use HTTP status code for Polaris readiness check
    - Bootstrap: use aws CLI for bucket creation when available
    - Add tests/.test-env to .gitignore

### Documentation

- Update openspec tasks.md checkboxes to reflect actual implementation status

Audit all crates against openspec tasks and mark completed items.
    ~80% of tasks were already implemented but not checked off.

    Remaining open items: auth/catalog/write integration tests, DELETE/MERGE
    operations, Iceberg predicate pushdown, proto codec, worker heartbeat +
    credential refresh, Trino pagination + header handling, worker metrics,
    OTel trace propagation, Keycloak client registration, e2e tests.
- Add lightweight test stack design spec

2-container test stack (Polaris in-memory + RustFS) replacing the
    5+ container quickstart. Adds client_credentials auth grant and
    bootstrap script for warehouse/namespace creation.
- Add lightweight test stack implementation plan

### Features

- Add bearer token auth to Trino HTTP endpoint

Support dual authentication on the Trino /v1/statement endpoint:
    - Bearer token: backend passes user's Keycloak JWT + X-Trino-User header,
      no Keycloak round-trip needed
    - Basic auth: CLI/curl/dashboards authenticate via Keycloak ROPC (unchanged)

    Bearer takes priority when both are present. This enables the data-platform
    backend to forward pre-authenticated requests without re-authenticating.

    Update openspec trino-compat spec with dual auth scenarios and tasks.
- **sqe-core:** Add token_endpoint field to AuthConfig for OAuth2 client_credentials

Add `token_endpoint` field with `#[serde(default)]` to AuthConfig to support
    generic OAuth2 client_credentials grant alongside existing Keycloak ROPC.
    Make `keycloak_url` and `realm` optional (serde default) so configs can omit
    them when using client_credentials mode. Add SQE_AUTH__TOKEN_ENDPOINT env
    override and include the field in the Debug impl.
- **sqe-auth:** Add OAuthClient for client_credentials grant

Create oauth.rs with OAuthClient struct that obtains bearer tokens via
    the OAuth2 client_credentials grant (POST with client_id, client_secret,
    scope=PRINCIPAL_ROLE:ALL). This supports generic OAuth2 endpoints like
    Polaris as an alternative to the existing Keycloak ROPC flow.
- **sqe-auth:** Support dual auth backends (Keycloak ROPC + client_credentials)

Introduce AuthBackend enum to select between Keycloak (ROPC) and generic
    OAuth2 client_credentials at startup. Selection logic: if token_endpoint
    is set and keycloak_url is empty, use client_credentials mode. In that
    mode, authenticate() ignores username/password and calls OAuthClient,
    refresh_session() re-fetches via client_credentials (no refresh_token),
    and start_refresh_task() handles both backends transparently.
- Add lightweight test stack docker-compose (Polaris in-memory + RustFS)
- Add bootstrap script for lightweight test stack
- Update test config for lightweight stack (client_credentials + RustFS)
- Update integration tests for lightweight stack
- Add integration-test.sh and build-test.sh scripts

- integration-test.sh: starts test stack, bootstraps, runs integration tests
    - build-test.sh: full pipeline (build + unit tests + integration tests)

### Miscellaneous

- Add chrono dependency to sqe-trino-compat

Required for bearer token session creation (token expiry calculation).

### Performance

- Speed up Docker build with cargo-chef and release profile tuning

Replace fragile dummy-source dependency caching with cargo-chef, which
    generates a deterministic recipe from the lockfile. Dependencies are
    pre-built in a separate stage that only invalidates when Cargo.toml or
    Cargo.lock change — no more silent failures from the old trick.

    Release profile changes:
    - codegen-units=4: more parallelism during codegen (was default 1)
    - lto="thin": ~80% of full LTO benefit, much faster link time
    - strip=true: strip debug symbols (~50% smaller binary)

    Also adds HEALTHCHECK to the Dockerfile and curl to the runtime image.
- Add mold linker and sccache to Docker build

- mold: 2-5x faster linking than default ld (via clang -fuse-ld=mold)
    - sccache: compilation cache (2GB local disk cache in Docker layer)
    - Both tools installed in the base chef stage, shared across all build stages
    - sccache stats printed after dep cook and final build for visibility

## [0.3.0] — 2026-03-17

### Features

- Add health endpoints (Trino /v1/info, Ballista /api/v1/status) and GitLab CI

Add Trino-compatible /v1/info and /v1/info/state endpoints on the Trino
    HTTP port (8080) for compatibility with Trino JDBC drivers and monitoring
    tools. Add Ballista/DataFusion-style /api/v1/status JSON endpoint on the
    health port (9091) reporting node role, version, uptime, DataFusion
    version, and worker cluster state.

    Add .gitlab-ci.yml using the shared ci-cd-pipelines Kaniko template
    (same pattern as data-platform) with cargo test and container build
    stages.

    Update openspec specs, tasks, and observability docs accordingly.
- Add health endpoints (Trino /v1/info, Ballista /api/v1/status) and GitLab CI

Add Trino-compatible /v1/info and /v1/info/state endpoints on the Trino
    HTTP port (8080) for compatibility with Trino JDBC drivers and monitoring
    tools. Add Ballista/DataFusion-style /api/v1/status JSON endpoint on the
    health port (9091) reporting node role, version, uptime, DataFusion
    version, and worker cluster state.

    Add .gitlab-ci.yml using the shared ci-cd-pipelines Kaniko template
    (same pattern as data-platform) with cargo test and container build
    stages.

    Update openspec specs, tasks, and observability docs accordingly.

## [0.2.0] — 2026-03-16

### Features

- Unified docker packaging, Helm chart, env config, and mdBook docs

- Add sqe-server unified binary (coordinator/worker via --mode flag, default coordinator)
    - Add --mode CLI flag with default for small single-node environments
    - Add /healthz and /readyz health endpoints for K8s probes
    - Add SIGTERM/SIGINT graceful shutdown with serve_with_shutdown
    - Add env var overrides for all config fields (SQE_<SECTION>__<FIELD>)
    - Add VERSION constant to sqe-core
    - Enhance sqe-cli: --token, --format (table/csv/json), version display
    - Rewrite Dockerfile: single debian:bookworm-slim image with both binaries
    - Add Helm chart (deploy/helm/sqe/) with coordinator, optional workers, secrets, ServiceMonitor
    - Add raw K8s manifests (deploy/k8s/)
    - Add mode selection unit tests (10 tests)
    - Add mdBook documentation site (20 pages, 28 mermaid diagrams) covering
      story, architecture, features, quickstart, deployment, and development
    - Update build script for sqe-server + sqe-cli
- Add configurable Iceberg table format version (v2/v3)

iceberg-rust 0.8 already supports v3 metadata. Wire the format version
    through to TableCreation so new tables can be created as v3.

## [0.1.1] — 2026-03-15

### Documentation

- Add openspec for row-level writes (MERGE/DELETE/UPDATE)

Documents the dependency on upstream iceberg-rust PRs (#2185
    OverwriteAction, #2203 RowDeltaAction, #2219 DeltaWriter) and the
    implementation plan for when they land. Covers CoW strategy, SQE
    architecture changes, testing strategy, and acceptance criteria.

### Features

- Add CREATE SCHEMA, CREATE OR REPLACE TABLE, update dbt status

- Add CREATE SCHEMA / DROP SCHEMA support via Polaris namespace API
    - Add CREATE OR REPLACE TABLE AS SELECT (drop-if-exists + CTAS)
    - Update dbt-sqe.md status table to reflect current implementation
    - Update features.md with new DDL capabilities

## [0.1.0] — 2026-03-15

### Bug Fixes

- Redact secrets in Debug, propagate errors, avoid double execution, wire refresh task
- Add partition guard and preserve schema metadata in IcebergScanExec
- Code review fixes — cache Trino results, stable metric labels, timezone types

### Documentation

- Add SQE core engine implementation plan (Chunk 1)

Detailed plan for workspace setup, sqe-core, sqe-auth, sqe-catalog,
    sqe-sql, sqe-policy, sqe-coordinator, and integration tests.
- Add Chunk 2 plan - write path (CTAS, INSERT, DELETE, DROP, RENAME)
- Add emoji indicators to SQL feature comparison

Replace Yes/No/Planned text with ✅/❌/🔜/⚠️ emoji for quick
    visual scanning. Also expanded Array & Map functions section and
    added legend.

### Features

- Initialize workspace and sqe-core crate with config, error, session types
- Sqe-auth crate with Keycloak OIDC client, token cache, and authenticator
- Sqe-policy with PolicyEnforcer trait and PassthroughEnforcer stub
- Sqe-sql with SQL statement parsing and classification

Implements a SQL statement classifier using sqlparser-rs 0.53. Parses
    raw SQL strings and classifies them into StatementKind variants (Query,
    Ctas, Insert, Merge, Delete, Drop, Rename, CreateView, DropView,
    ShowCatalogs, ShowSchemas, ShowTables, Policy, Utility) for routing
    by the coordinator. Includes 23 unit tests covering all classification
    paths.
- Sqe-catalog with per-session Iceberg REST catalog, S3 credential vending, DataFusion providers

Implements the catalog layer bridging Keycloak-authenticated sessions to
    Iceberg tables in Polaris:

    - SessionCatalog: per-session REST catalog wrapper with bearer token auth
    - SessionCatalogBridge: implements iceberg Catalog trait for interop
    - CredentialCache: moka-based cache for vended S3 credentials with TTL
    - SqeCatalogProvider: DataFusion CatalogProvider backed by Iceberg namespaces
    - SqeSchemaProvider: DataFusion SchemaProvider with lazy table loading
    - SqeTableProvider: DataFusion TableProvider using iceberg schema conversion

    Upgrades iceberg crates from 0.4 to 0.5 to resolve arrow 53 vs 55 /
    chrono 0.4.41+ compatibility issue. Drops iceberg-datafusion dependency
    since v0.5 targets datafusion 47 (incompatible with our datafusion 49);
    implements own TableProvider using iceberg's arrow schema conversion.
- Sqe-coordinator with Flight SQL server, session management, and query pipeline

Implements the coordinator binary that wires together all SQE crates:
    - SessionManager: Keycloak ROPC auth with DashMap-based session storage
    - QueryHandler: SQL classification, DataFusion context with per-session
      Polaris catalog, policy enforcement pipeline, SHOW command handlers
    - SqeFlightSqlService: Full Arrow Flight SQL protocol implementation
      with Basic auth handshake, query execution via do_get/get_flight_info,
      and catalog metadata endpoints
    - main.rs: Config loading, component initialization, tonic gRPC server
- Iceberg Parquet writer infrastructure for data file creation

Add `parquet` as workspace dependency and create `writer.rs` in
    sqe-coordinator that converts RecordBatches into Iceberg DataFiles
    using iceberg-rust's writer API (ParquetWriterBuilder,
    DataFileWriterBuilder, location/filename generators).

    Also includes catalog DDL operations (DROP TABLE, RENAME) from
    the catalog_ops module and wires them into QueryHandler.
- CTAS and INSERT INTO SELECT write handlers with Iceberg transaction commits
- DELETE FROM and MERGE INTO stubs with descriptive messages (pending Iceberg overwrite support)
- IcebergScanExec replaces EmptyExec for real Iceberg data reads
- ScanTask protocol and fragment splitting for distributed execution
- Worker registry with health-check-based liveness tracking

Add WorkerRegistry to sqe-coordinator that tracks worker health via periodic
    Flight SQL do_action health checks, marking workers unhealthy after 3 consecutive
    failures and recovering on success. Wire into coordinator main with background
    health check task. Add worker_urls to CoordinatorConfig and flight_port to
    WorkerConfig. Add sqe-planner dependency to sqe-coordinator.
- Sqe-worker binary with Parquet scan execution over Arrow Flight

Implements the sqe-worker crate: a stateless Arrow Flight server that
    receives ScanTask tickets from the coordinator, reads Parquet files from
    S3 via object_store 0.12, and streams Arrow RecordBatches back. Also
    upgrades workspace object_store dependency from 0.11 to 0.12 to match
    parquet 55's requirement.
- DistributedScanExec and coordinator distributed execution path

Add DistributedScanExec ExecutionPlan that dispatches ScanTasks to workers
    via Arrow Flight do_get, update QueryHandler to accept an optional
    WorkerRegistry (3-arg constructor) with a should_distribute() helper, and
    wire the registry into main.rs so the coordinator passes it when worker_urls
    are configured.
- Prometheus metrics registry, /metrics endpoint, and JSON audit logger

Implements Tasks 20 and 21: MetricsRegistry with counters/histograms/gauges
    for query tracking, axum HTTP server serving /metrics in Prometheus text
    format, and AuditLogger writing JSONL audit entries to disk (noop when path
    is empty). All 8 unit tests pass.
- Virtual information_schema (tables, columns, schemata) for dbt compatibility
- Trino v1/statement HTTP server with Arrow-to-JSON type mapping

Implement sqe-trino-compat crate with Arrow→Trino type mapping (types.rs),
    Trino JSON response protocol structs (protocol.rs), and axum 0.8
    v1/statement POST/GET/DELETE HTTP server with Basic Auth passthrough (server.rs).
    All 12 unit tests pass.
- Integrate metrics, audit logging, and Trino HTTP server into coordinator

Wire MetricsRegistry and AuditLogger into QueryHandler so every query
    records timing, row counts, and an audit trail. Start the Prometheus
    metrics server and Trino-compat HTTP server from main.rs via thin
    adapter types that implement TrinoAuthenticator and TrinoQueryExecutor.
- Add Dockerfile, build scripts, and sqe-cli with Flight SQL + HTTP backends

- Alpine multi-stage Dockerfile (coordinator, worker, cli targets)
    - Build scripts: build.sh, docker-build.sh, test.sh
    - sqe-cli crate with dual-protocol support:
      - --protocol flight (default): Arrow Flight SQL over gRPC/HTTP2
      - --protocol http: Trino-compat REST, works through any HTTP proxy
    - Interactive REPL with readline history, multi-line SQL
    - One-shot mode via -e flag
- Add OpenTelemetry support for traces, metrics, and logs via OTLP

- New sqe-metrics::otel module with init_telemetry() for full OTel stack
    - Exports traces, metrics, and logs via OTLP/gRPC when otlp_endpoint is set
    - Falls back to structured JSON logs only when endpoint is empty
    - OtelGuard RAII type for graceful provider shutdown
    - Both coordinator and worker binaries use init_telemetry()
    - Added #[tracing::instrument] spans on key query path:
      - QueryHandler::execute, execute_query, create_session_context
      - FlightSQL handshake, get_flight_info, do_get
      - Trino submit_query, get_results
      - Worker execute_scan
    - Anti-loop filter on OTel log bridge (hyper, tonic, h2, reqwest)
- Implement views, fix critical bugs, harden CLI and Docker

- Implement CREATE VIEW and DROP VIEW via Polaris REST API (bypasses
      iceberg-rust which lacks view support), with Arrow-to-Iceberg schema
      inference through DataFusion planning
    - Fix session token refresh: SessionManager now consults TokenCache for
      background-refreshed tokens and evicts expired sessions
    - Fix namespace flattening: use join(".") instead of flat_map for
      multi-level namespaces in catalog_provider and info_schema
    - Fix RenameColumn misroute: ALTER TABLE RENAME COLUMN now routes to
      Utility instead of Rename handler
    - Harden CLI: TLS support for Flight SQL, SSRF prevention in HTTP
      client, bounds checking in display, --insecure flag
    - Harden Docker: Alpine multi-stage build, dependency caching,
      non-root user, no baked config
    - Harden OTel: anti-telemetry-loop filter, try_init, correct shutdown
      order
    - Remove SQL text from debug logs to prevent data leakage
- Upgrade deps to latest compatible versions, add README and SQL feature comparison

Dependency upgrades:
    - DataFusion 49 → 51, Arrow 55 → 57, iceberg-rust 0.5 → 0.8
    - sqlparser 0.53 → 0.59, tonic 0.12 → 0.14, prost 0.13 → 0.14

    API migrations for breaking changes:
    - iceberg 0.8: CatalogBuilder::load() pattern, fast_append() no-arg,
      register_table() trait method, RollingFileWriterBuilder
    - sqlparser 0.59: ObjectNamePart, RenameTableNameKind, Set enum,
      Insert.table field rename
    - tonic 0.14: Endpoint::new().connect() replaces ::connect(),
      tls-native-roots feature replaces tls
    - DataFusion 51: DFSchema.as_arrow() replaces Into<Schema>

    Add docs/features.md with detailed SQL feature comparison (SQE vs
    Trino vs Spark) covering window functions, aggregates, joins, CTEs,
    DDL, and Iceberg-specific features.

    Replace default GitLab README with project documentation.

### Testing

- Integration tests for Flight SQL auth and Iceberg query via Polaris

Add integration test infrastructure for the SQE coordinator:
    - Create tests/sqe-test.toml with quickstart stack configuration
    - Add integration tests for Keycloak authentication, multi-user sessions,
      token fingerprinting, SELECT 1 query pipeline, and SQL classification
    - Extract sqe-coordinator lib.rs to expose QueryHandler and SessionManager
      for integration test access
    - Add .gitignore for workspace root

    Integration tests are #[ignore] and require the quickstart stack running.
    Run with: cargo test -p sqe-coordinator --test integration_test -- --ignored
- Write path integration tests for CTAS, INSERT, DROP TABLE

Add 5 new integration tests covering the write path:
    - test_ctas_roundtrip: CTAS + SELECT verification + cleanup
    - test_insert_into: CTAS + INSERT + row count verification
    - test_drop_table: CTAS + DROP + verify SELECT fails
    - test_drop_table_if_exists_no_error: IF EXISTS on missing table
    - test_delete_returns_not_implemented: verify descriptive error message

    Stack-dependent tests are marked #[ignore]; the DELETE error test runs locally.
- Distributed execution integration tests and config updates

Add worker/coordinator config sections to sqe-test.toml and append four
    Chunk 3 integration tests to sqe-coordinator: worker registry empty-state,
    local fallback without workers, ScanTask serialization roundtrip, and a
    full distributed SELECT (ignored, requires running stack). Add sqe-planner
    to dev-dependencies so tests can reference ScanTask directly.
- Chunk 4 integration tests for information_schema, metrics, and Trino compat

---
*Generated by [git-cliff](https://git-cliff.org)*
