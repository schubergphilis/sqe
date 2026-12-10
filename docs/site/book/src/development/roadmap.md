# Roadmap

SQE is developed in phases, each building on the previous. Last swept: 2026-10-18.

## Phase Overview

```mermaid
gantt
    title SQE Implementation Phases
    dateFormat YYYY-MM
    axisFormat %b %Y

    section Core
    Phase 1 - Single Node        :done, p1, 2026-01, 2026-02
    Phase 2 - Write Path         :done, p2, 2026-02, 2026-03
    Phase 3 - Row-Level Writes   :done, p3, 2026-03, 2026-04

    section Scale
    Phase 3b - Benchmarks        :done, p3b, 2026-03, 2026-04
    Phase 4 - Pluggable Auth     :done, p4, 2026-03, 2026-04
    Phase 4b - Streaming/Distributed :done, p4b, 2026-04, 2026-04

    section Shipped
    Phase 2c - dbt Compatibility :done, p2c, 2026-03, 2026-04
    Phase 5 - Pluggable Catalogs :done, p5, 2026-04, 2026-05
    Phase 7 - Iceberg V3         :done, p7, 2026-04, 2026-05
    Embedded Mode                :done, emb, 2026-04, 2026-05
    Phase 9 - OpenLineage        :done, p9, 2026-05, 2026-05
    Phase 6 - Security Policies  :done, p6, 2026-05, 2026-07
    Phase 10 - Benchmarks vs Trino :done, p10, 2026-06, 2026-07
    Phase 8a - Trino Wire Compat :done, p8a, 2026-06, 2026-07
    Write-Path Memory Safety     :done, wms, 2026-07, 2026-07
    MCP Endpoint (OAuth)         :done, mcp, 2026-08, 2026-08

    section Next
    SF100 Scaling                :sf100, 2026-07, 2026-09
    Phase 8b - Trino Decommission :p8b, 2026-07, 2026-09
```

---

## Phase 1 - Single-Node Engine (Done)

The foundation: a working SQL engine that queries Iceberg tables through Polaris with Keycloak auth.

- DataFusion query execution
- Keycloak OIDC authentication (ROPC grant)
- Per-session catalog with bearer token passthrough
- Arrow Flight SQL server
- CLI client (`sqe-cli`)
- `SELECT`, `SHOW CATALOGS/SCHEMAS/TABLES`, `EXPLAIN`
- Prometheus metrics + structured JSON logging

## Phase 2 - Write Path & Views (Done)

SQL write operations and catalog DDL.

- `CREATE TABLE AS SELECT`
- `CREATE OR REPLACE TABLE`
- `INSERT INTO SELECT`
- `INSERT OVERWRITE SELECT` (full-table replace; dynamic partition overwrite on partitioned tables, preserving untouched partitions)
- `CREATE VIEW` / `DROP VIEW`
- `CREATE SCHEMA` / `DROP SCHEMA`
- `DROP TABLE` / `DROP TABLE IF EXISTS`
- Parquet writer (to S3 via Iceberg)
- Write-path memory safety: pool-tracked write buffers (oversized writes fail with a typed `ResourceExhausted` instead of OOM), streaming Flight `DoPut` ingest, streaming MERGE output and (opt-in) MERGE target reads, and an opt-in `BoundedFanoutWriter` with auto-derived caps for partitioned writes (see [Write Path, Memory Safety](../features/write-path.md#memory-safety))
- Audit logging (JSONL, OCSF): canonical `AuditEvent`, OCSF class mapping, tamper-evident hash chain, GDPR-tag masking, identity enrichment, SIEM export, web operator log
- OpenTelemetry export (OTLP/gRPC)
- Trino-compatible HTTP endpoint

## Phase 2c - dbt Compatibility (Done)

Native dbt support via `dbt-sqe` adapter over ADBC Flight SQL.

- `information_schema` virtual providers (tables, schemata, columns)
- `dbt-sqe` Python adapter (connection manager, materializations)
- `ALTER TABLE RENAME`
- dbt `table`, `view`, and append-only `incremental` materializations
- `incremental` with `merge` strategy (CoW + MoR)
- OAuth profile fields: `client_id`/`client_secret` (service principal) or a pre-fetched bearer `token`, next to the original user/password flow
- Adapter lives at `adapters/dbt-sqe/dbt/`

---

## Phase 3 - Row-Level Writes (Done)

DELETE FROM, UPDATE, and MERGE INTO are implemented via Copy-on-Write using the iceberg-rust fork vendored at `vendor/iceberg-rust/` (apache `main` with the `risingwavelabs/iceberg-rust` row-level write stack merged on top), which provides `rewrite_files()` transaction support.

### Strategy: Copy-on-Write

```mermaid
graph TB
    subgraph "Copy-on-Write (Default)"
        READ["Read affected<br/>data files"] --> FILTER["Apply WHERE filter"]
        FILTER --> REWRITE["Rewrite without<br/>deleted/modified rows"]
        REWRITE --> COMMIT["Commit via<br/>rewrite_files()"]
    end

    subgraph "Merge-on-Read (Shipped, opt-in)"
        DELFILE["Write position<br/>delete files"] --> COMMITDEL["Commit via<br/>RowDeltaAction"]
        COMMITDEL --> COMPACT["CALL system.<br/>rewrite_data_files"]
    end

    style READ fill:#6f9
    style FILTER fill:#6f9
    style REWRITE fill:#6f9
    style COMMIT fill:#6f9
```

CoW rewrites affected data files entirely, and is partition-aware: only the partitions a WHERE clause touches are rewritten. MoR has shipped: set `TBLPROPERTIES ('write.delete.mode' = 'merge-on-read')` to opt in. SQE writes a position-delete file (no PK) or an equality-delete file (with PK) and commits via `FastAppendAction` / `RowDeltaAction`. CoW remains the default for backward compatibility.

### Delivered

- `DELETE FROM table WHERE condition` - removes matching rows; supports cross-table subqueries; DELETE without WHERE = truncate
- `UPDATE table SET col = expr WHERE condition` - modifies matching rows; supports CASE WHEN transformations and cross-table subqueries
- `MERGE INTO target USING source ON condition WHEN MATCHED/NOT MATCHED ...` - full outer join approach with WHEN MATCHED/NOT MATCHED clauses
- All operations atomic via Iceberg snapshot isolation
- Table maintenance procedures: `CALL system.rewrite_data_files`, `expire_snapshots`, `remove_orphan_files`, `rewrite_manifests`
- dbt `incremental` with `merge` strategy
- Integration tests against Polaris + MinIO
- TPC-C write queries (17/17 pass), TPC-E write queries enabled

### Iceberg Dependency

Uses the iceberg-rust tree vendored at `vendor/iceberg-rust/` for `rewrite_files()`. The tree is now rebased on apache `main`, with two open apache pull requests applied at a pinned tip: the merging snapshot producer and manifest filter, and the retry on 401 / 419. SQE carries its own patches on top only where upstream has no equivalent; `vendor/iceberg-rust/README.md` lists each one with its drop condition.

- [x] Rebase the vendored tree on apache `main` and drop the patches upstream now covers
- [ ] Move the remaining legacy transaction actions onto the merging snapshot producer
- [ ] Take apache's overwrite and rewrite-manifests pull requests once they merge
- [ ] Offer the SQE read-path patches upstream, one pull request each

### SQE Changes

| File | Change |
|---|---|
| `Cargo.toml` | Vendored iceberg-rust fork at `vendor/iceberg-rust/` |
| `crates/sqe-coordinator/src/delete_handler.rs` | DELETE FROM execution via CoW |
| `crates/sqe-coordinator/src/update_handler.rs` | UPDATE execution via CoW |
| `crates/sqe-coordinator/src/merge_handler.rs` | MERGE INTO execution via CoW |
| `crates/sqe-coordinator/src/query_handler.rs` | Routes Merge/Delete/Update to handlers |
| `crates/sqe-coordinator/src/write_handler.rs` | Shared CoW rewrite logic |

---

## Phase 4 - Pluggable Auth (Done)

A provider chain replaced the single hard-wired Keycloak ROPC path. Ten providers ship; several can share one listener.

- `oidc_password` (ROPC): username/password exchanged for a bearer token per session
- `bearer_token`: client-supplied JWT validated against the IdP's JWKS
- `client_credentials_passthrough`: per-connection service principals. The client presents its own `client_id`/`client_secret` as Basic auth; SQE runs the client-credentials grant per connection and forwards the resulting token, so a service principal gets the same per-query identity as a user
- Mixed-auth single listener: opt-in `fallthrough_on_reject` lets ROPC, service-principal, and bearer providers coexist on one endpoint
- The Trino HTTP Basic-auth path routes through the same chain as Flight SQL
- Token caching, session-scoped refresh, catalog token forwarding
- Catalog token exchange (`[auth.catalog_token_exchange]`): a person's `aud=sqe` token is exchanged at the IdP (RFC 8693) for the catalog audience before it reaches the catalog; identity and groups stay from the validated original token, fail closed, cached per token
- Demo: `quickstart/polaris-ranger-service-principal/`

## Phase 4b/4c - Distributed Execution (Done)

Scale-out query execution with stateless workers. Implemented via streaming execution in two phases.

```mermaid
graph TB
    subgraph Coordinator
        PLAN["Query Planner"] --> STAGE["Stage Decomposition"]
        STAGE --> SCHED["Scheduler"]
    end

    subgraph Workers
        SCHED -->|ScanTask| W1["Worker 1"]
        SCHED -->|ScanTask| W2["Worker 2"]
        SCHED -->|ScanTask| W3["Worker 3"]
    end

    W1 <-->|DoExchange shuffle| W2
    W2 <-->|DoExchange shuffle| W3
    W1 -->|Arrow stream| MERGE["Multi-endpoint merge"]
    W2 -->|Arrow stream| MERGE
    W3 -->|Arrow stream| MERGE
    MERGE --> CLIENT["Client"]
```

### Delivered

- **Phase A (spill-to-disk):** memory pool with watermarks (greedy by default, `memory_pool = "fair"` restores FairSpillPool), late materialization, file/page pruning, TopK, S3 I/O pipeline (coalescing, footer cache, prefetch), SortMergeJoin fallback
- **Phase B (distributed):** DoExchange shuffle, distributed sort (range-partition with sampling), two-phase aggregation, distributed joins (broadcast, shuffle hash, pre-sorted merge, predicate transfer), multi-endpoint Flight SQL, stage decomposition
- **Adaptive sort stripping** - memory-aware sort mode selection
- **Metrics** - spill, shuffle, late-mat, pruning, time-to-first-row, S3 I/O, auth, write path

### Benchmark Results (SF1, distributed 2-worker)

| Suite | Pass Rate | Time | Speedup vs single |
|---|---|---|---|
| TPC-H | 22/22 | 13.5s | 2.1x |
| TPC-DS | 98/99 | 36.1s | 2.8x |
| SSB | 13/13 | 5.3s | 2.7x |
| TPC-C | 17/17 | 8.6s | 2.6x |

SF10 numbers, the clean-rig methodology, and the per-shape guidance on when distribution pays live in the README performance sections.

---

## Phase 5 - Pluggable Catalogs (Done)

`CatalogBackend` trait replaced the hard-coded Polaris REST catalog. Eight catalog backends ship today:

| Backend | Status |
|---|---|
| Iceberg REST (Polaris, Lakeformation) | Done - default |
| Databricks Unity Catalog (Iceberg REST, user token passthrough) | Done - read, write and DML both ways, live-verified 2026-10-27 |
| Unity Catalog OSS (REST-compatible) | Done - read-only upstream |
| Snowflake Horizon (Iceberg REST, user token passthrough) | Done - read, write and DML both ways, live-verified 2026-11-05; `identifier_case = "upper"` folds unquoted names the Snowflake way |
| AWS Glue | Done |
| AWS S3 Tables | Done |
| Nessie | Done |
| Hive Metastore (Thrift) | Done |
| JDBC (Postgres, MySQL, SQLite) | Done |

Plus Hadoop storage-only warehouses (no catalog service). Catalogs also mount at runtime via SQL `ATTACH ... (TYPE ..., SECRET ...)`, with credentials managed by `CREATE SECRET`.

Multi-cloud storage via `object_store`: S3 (+ endpoint override for R2, Ceph, Garage, MinIO), Azure ADLS Gen2/Blob, GCS, local filesystem, HTTPS, HuggingFace `hf://`. Engine-side session-manager wiring for Delta + remaining edge cases is the only deferred item; tracked in `nextsteps.md`.

---

## Phase 6 - Security Policies (Shipped, off by default)

Fine-grained access control via LogicalPlan rewriting. Implemented and pluggable, and **off by default**: the policy engine defaults to `passthrough` and `access_control.backend` defaults to `none`, so enforcement is opt-in. See [GRANT and REVOKE](../sql-reference/grant-revoke.md) for the SQL surface, backends, and known gaps.

Shipped:

- Plan-rewriting `PolicyEnforcer` (row filters and column masks injected before optimization)
- `GRANT/REVOKE` with `ROWS WHERE` and `MASKED WITH`
- `SHOW GRANTS` / `SHOW EFFECTIVE GRANTS` / `CHECK ACCESS`
- Column restriction (invisible columns)
- Policy caching with TTL (moka)
- No-information-leakage model (PostgreSQL RLS style)
- Wired backends: Apache Ranger (production) and an in-memory store (dev / tests)

### Fine-Grained Enforcement with Apache Ranger (Done)

Landed June 2026 across five sub-phases; the end-to-end demo is `quickstart/polaris-ranger-keycloak/`.

- **GRANT/REVOKE to Ranger**: `access_control.backend = "ranger"` translates `GRANT`/`REVOKE`/`SHOW GRANTS` into Ranger Admin REST calls; Polaris's embedded Ranger authorizer enforces the coarse gate
- **Row filters + column masks** (Phase 1): `RangerStore` downloads the `hive` service policy set and feeds the plan rewriter; a query must pass both the Polaris gate and the SQE-side rewrite
- **Full mask vocabulary** (Phase 2A): MASK_NULL, full redact, show-first-4 / show-last-4, hash, date-show-year, and CUSTOM expressions, all type-preserving through the physical planner
- **Session-context functions** (Phase 2B): `current_user()`, `is_role_in_session(role)`, `current_database()`, `current_schema()` usable in policy expressions and user SQL; they const-fold to literals before plan distribution, so no session state ships to workers
- **Tag-based masking** (Phase 3a): column-to-tag associations in Iceberg `sqe.column-tags` table properties, mask-per-tag rules from Ranger `tagPolicies`, configurable contested-column precedence (`policy.mask_precedence`, default `tag`), unmappable tags fail closed
- **Tag authoring DDL**: `ALTER TABLE ... SET TAGS (col = ('PII'))` / `UNSET TAGS`, plus the Snowflake-compatible `MODIFY COLUMN ... SET TAG` form
- **Delegated tagging**: `[access_control] tag_authority = "ranger-delegate"` checks every write of `sqe.column-tags` (tag DDL, `SET TBLPROPERTIES`, `CREATE [OR REPLACE] ... TBLPROPERTIES`) per changed column against Ranger, on `alter` or, with `tag_privilege = "apply_tag"`, a separate `apply_tag` access type (#911, #917). `tag_names = "ranger-tagdefs"` refuses a tag name Ranger has no tag definition for, and fails closed when the list cannot be read (#926)
- **FUTURE grants**: `GRANT ... ON FUTURE TABLES IN SCHEMA x` via Ranger table wildcards
- **Conditional masks**: a CUSTOM mask expression can reference sibling columns of the same row; qualified references fail closed
- **Spark parity**: the same Ranger policies produce byte-exact masked output in SQE and Spark/Kyuubi (`parity-test.sh` in the quickstart)
- **Cross-engine walkthrough**: `scripts/access-control-parity-demo.sh` runs 34 comparisons over an EU retail bank fixture (a 12-row customer register, a 24-row payment ledger) covering five resource masks, GDPR data-residency row filtering, tag masks that span both tables, and four personas: an analyst, an engineer, a fraud desk that sees every jurisdiction with no customer identity, and an auditor that reads the register unmasked but the ledger only inside a retention window. Each known divergence is asserted with both engines' expected values rather than skipped

Not yet wired:

- OPA (Rego) and Cedar were removed: `opa` had a policy store nothing constructed, `cedar` had no implementation, and both only ever failed at startup. Apache Ranger is the policy engine
- Iceberg-to-Ranger tag sync (so Spark sees SQE-authored column tags) and `SHOW TAGS` read-back
- See the "Known gaps" in [GRANT and REVOKE](../sql-reference/grant-revoke.md) for SQL-surface limits (admin-only `WITH GRANT OPTION`, table-level INSERT only, scalar-only masks)

---

## Phase 7 - Iceberg V3 (Done)

Iceberg V3 table format support landed end-to-end. V3 is the default format-version for new tables. The vendored fork at `vendor/iceberg-rust/` carries V3 spec coverage. SQE Iceberg matrix score: 158/162 (97.5%) on the current rubric, rescored in October 2026 (per `docs/evidence/iceberg-matrix-state.json`). The older 167/189 score used a different rubric and is not comparable.

### V3 Features Shipped

| Feature | Status |
|---|---|
| Default values (`ALTER TABLE ADD COLUMN ... DEFAULT`) | Done |
| Schema evolution (`ALTER TABLE ADD/DROP COLUMN`, incl. nested struct fields) | Done |
| Nanosecond timestamps (`TIMESTAMP_NS`, `TIMESTAMPTZ_NS`) | Done |
| `VARIANT` columns (JSON text in and out, `variant_get`, shredded reads and writes with `write.parquet.shred-variants`) | Done |
| `JSON` stored as variant on V3 tables; `json*` functions read variants | Done |
| Compaction trigger on the deleted-row share (`delete_ratio_threshold`), which counts deletion vectors | Done |
| Partition evolution | Done |
| Equality deletes + position deletes (MoR) | Done |
| Deletion vectors (MoR DELETE on V3 writes one vector per data file) | Done |
| Workers apply position deletes and deletion vectors (equality deletes scan on the coordinator) | Done |
| Row lineage | Done |
| Unknown/VOID columns (top-level) | Done |

### V3 Features Not Yet Supported

| Feature | Status |
|---|---|
| Typed access on shredded variant fields | Shredded fields are unshredded on read. File pruning on variant bounds and row-group pruning ship |
| DATE to TIMESTAMP promotion | Refused: Iceberg Java refuses it too |
| Geometry / geography type | Created with DDL, read and written as WKB, geometry bounds in the manifest, 30 `ST_*` functions plus `ST_SRID`. DESCRIBE and SHOW CREATE TABLE print `geometry(4326)` / `geography(4326, karney)`. `ST_*` predicates prune files and row groups on the bounding box |
| Multi-arg partition transforms | Not started |

### Other Hardening

- Engine on DataFusion 56, Arrow 60, object_store 0.14 and sqlparser 0.63 (2026-11): the vendored `datafusion-physical-plan` and `object_store` copies and the recursive-CTE planner workaround are gone; `element_at` on a map follows the client protocol
- Metadata cache invalidation on DDL
- Large result-set streaming (Flight SQL `do_get` back-pressure)
- Error messages tuned for catalog and auth failures
- Partition pruning across all predicate types
- Iceberg parity harness (`test/iceberg-parity-harness`): DDL/DML/metadata/interop scenarios diffed against Trino on a shared catalog
- Black-box Iceberg matrix suite (`tests/matrix/`, `make matrix-suite`): re-measures the matrix score against a running SQE image, with a reader other than SQE confirming each write. 45 of 54 cells are measured locally; the cloud catalogs need credentials
- Security audit 2026-09-20 (#708): 33 of 38 source-first findings fixed in ten themed merge requests (2026-09-20/21). Trino OAuth2 pending sessions keyed by the client id; `aud` required when configured; SHOW GRANTS and SET TAGS gated; DML subqueries and appends under the policy enforcer; Hive metadata keyed like SELECT; worker tickets and compaction requests audience-bound; MCP fails closed on unknown table functions and the `system` catalog; redaction handles doubled quotes and ATTACH keys; production_mode refuses inline TVF credentials, HMAC tickets and unverified advertise. Open with documented seams: #716 (Hive information_schema per user), #676, #729 (Hive append), #750

---

## Embedded Mode (Done)

`sqe-cli --embedded` turned out to be a DuckDB-class single-process engine with the same SQL surface as the distributed coordinator. The story is in the blog post `docs/site/blog/2026-05-07-accidentally-duckdb.md`.

- Persistent SQLite-backed Iceberg warehouse at `~/.sqe/warehouse/`, surviving restarts
- File-format table functions: `read_parquet`, `read_csv`, `read_json`, plus bare `'file.parquet'` paths (`read_delta` was removed with the move to DataFusion 54)
- Remote sources: `s3://`, `https://`, HuggingFace `hf://` datasets
- Cross-catalog joins across multiple `--catalog NAME=PATH` mounts
- Runtime `ATTACH` / `CREATE SECRET` against any of the supported catalog backends
- `UPDATE`, `DELETE` and `MERGE INTO` on the warehouse and on attached Iceberg catalogs, through the coordinator's write handlers (copy-on-write or merge-on-read per table)
- `CREATE TABLE` on the warehouse and on attached Iceberg catalogs, through the coordinator's DDL handler: `PARTITIONED BY` transforms, `TBLPROPERTIES` / `WITH` options, nested columns, format version 3 by default
- Iceberg metadata tables (`"t$snapshots"`, `$history`, `$manifests`, `$files`, `$partitions`, `$refs`) on the warehouse and on attached Iceberg catalogs, read from the catalog the table name is qualified with; `$files` lists delete files and deletion vectors with Iceberg's `content` column, as Spark and Trino do
- `ALTER TABLE` on the warehouse and on attached Iceberg catalogs, through the coordinator's DDL handler: column add, drop, rename and type change (nested fields included), `SET TBLPROPERTIES`, partition evolution, identifier fields, branches and tags, `RENAME TO`
- `SHOW CREATE TABLE` on Iceberg tables, rendered by the same code as on a coordinator: columns, `PARTITIONED BY`, sort order and `TBLPROPERTIES`, and the printed DDL creates the table again
- Time travel (`FOR VERSION AS OF <snapshot id | 'branch' | 'tag'>`, `FOR TIMESTAMP AS OF`, `FOR SYSTEM_TIME AS OF`) on the warehouse and on attached Iceberg catalogs, resolved by the same code as the coordinator
- `CREATE [OR REPLACE] VIEW` / `DROP VIEW` on attached Iceberg REST catalogs, stored by the coordinator's view code and read back through the view; `SHOW TABLES` and `information_schema` list them, `SHOW CREATE VIEW` renders the body, the stored body names the warehouse rather than the attach name, and a view that reaches itself fails instead of recursing (on the coordinator too); the SQLite warehouse, which stores no views, refuses them
- Quack RPC (`sqe-quack-wire` / `sqe-quack-server` / `sqe-quack-client`): a pure-Rust port of DuckDB's BinarySerializer, so DuckDB clients can talk to SQE over HTTP

Full reference: [Embedded CLI](../getting-started/cli.md).

---

## Phase 9 - OpenLineage Emitter (Done)

Coordinator-side OpenLineage 2-0-2 emitter with column-level lineage. Off by default; zero hot-path overhead when disabled.

- `sqe-lineage` crate: event types, observer, emitter task, file/HTTP/spool sinks, multi-catalog dataset extractor, column-lineage trace rules across 11 LogicalPlan node types
- `OpenLineageConfig` in `sqe-core` with TOML + env-var overrides + startup validation
- Hooks in `QueryHandler::execute_statement` (START / COMPLETE / FAIL)
- Documented at `docs/site/book/src/operations/openlineage.md`

Deferrals (documented): mTLS, per-event user-OIDC bearer forwarding, MERGE per-branch column annotations, embedded CLI emit, DDL hint extraction.

---

## Web UI (Done)

A read-only ops dashboard ships in the coordinator binary, on the health port (`metrics_port + 1`). Queries with per-fragment timing, cluster nodes, live engine metrics with 12h history, and the audit operator log. Admin bearer required (`require_admin_bearer`), no build step, no external assets. Off by default; toggle with `[metrics] web_ui`. Reference: [Web UI](../operations/web-ui.md).

---

## MCP Endpoint (Done)

An MCP Streamable HTTP endpoint (protocol revision 2025-11-25) served from the coordinator binary, off by default behind `[mcp]`. It is an OAuth resource server: it validates the caller's bearer with the existing auth chain, reuses the same per-user `Session` as Flight SQL and Trino HTTP, and forwards that bearer to the source. No MCP service account.

- `sqe-mcp` crate: Streamable HTTP transport, RFC 9728 protected-resource metadata, bearer challenges, tool dispatch, response bounding
- `McpConfig` in `sqe-core` with startup validation; mounts on the existing web listener or a dedicated port
- Eleven read tools behind `read_scope` (incl. `search_tables`, a server-side LIKE over `SHOW SCHEMAS` + `SHOW TABLES`, and `sample_rows`, `SELECT * LIMIT n` as the caller, capped at 100); `execute_sql_readonly` gated by SQE's SQL parser and statement classifier as an allow-list (one statement; query and `SHOW` kinds only, everything else refused by default)
- `execute_sql_change` hidden unless `allow_writes = true`, then gated on the write scope, an SQE role in `write_roles`, and source authorization
- Runnable end-to-end stack with Codex and Claude Code templates: `quickstart/mcp/` (14/14 checks, 2026-08-28)
- `[mcp.auth] mode`: `oauth` (default), `static` principals with env/base64 bearer tokens, `anonymous` for a no-IdP deployment; anonymous refused when an IdP is configured, under `production_mode`, or with writes on
- Documented at [Model Context Protocol](../deployment/mcp.md) and [MCP with Codex and Claude](../quickstart/mcp.md)
- Audit attribution: every tool call carries `mcp:<tool>:<client>/<version>` as the session's client label (OCSF `actor.app_name`, the `source` column of `system.runtime.queries`), from the `clientInfo` sent on `initialize` and echoed through an advisory `Mcp-Session-Id`; the auth rate limit is keyed per `(peer IP, bearer fingerprint)` like the Trino path
- Catalog scoping: `write_catalogs` allowlist on the change tool resolved from the statement's parser-visible target (fail closed on unresolvable targets and target-less kinds); `[[hive.roots]]` need the explicit entry because Hive writes run on engine credentials; `default_catalog` / `default_schema` per endpoint and per static principal; classification through `SqlFrontDoor` with `WireDialect::Mcp`
- Access-control end-to-end over `/mcp` (`tests/it/mcp_access_control_e2e.rs`, runs under `scripts/access-control-test.sh`): denied-but-valid reads, `list_tables` parity with `SHOW TABLES`, Ranger masks and row filters through `execute_sql_readonly` and `sample_rows`, the change tool's role, catalog and source gates against a live Polaris grant, `search_tables` literal safety

Open: no dynamic client registration on SQE's side (the authorization server owns registration), no MCP resources or prompts (tools only), no streamed partial results, and no mode-2 arm in the quickstart (that stack is Keycloak-based).

---

## Phase 10 - Performance & Benchmarks (Done; SF100 next)

The Phase 10 plan called for systematic benchmarking against Trino. That work has run its course at SF1 and SF10; SF100 is the open frontier.

### Delivered

- **`sqe-bench` harness**: seven suites (TPC-H, TPC-DS, SSB, TPC-C, TPC-E, TPC-BB, ClickBench), 222 queries, JSON reports committed to `benchmarks/results/` with per-suite history plots at `docs/evidence/benchmark/`
- **Differential validation**: `sqe-bench compare` runs every query against both engines on the same Iceberg tables and diffs the rows; vacuous results (0/0 agreement) are classified, not counted as passes
- **Generator fidelity oracle**: generated data validated against DuckDB's official `dbgen`/`dsdgen` output; the oracle caught a TPC-C generator bug and a set of TPC-DS vocabulary gaps (see `docs/site/blog/2026-06-12-the-benchmark-that-lied.md`)
- **SF1 verdict** (2026-07-09, vs Trino 481): SQE is faster on seven of eight suites; TPC-C's sub-second OLTP reads are the exception
- **SF1 verdict** (2026-10-10, vs Trino 481): faster on all eight suites; TPC-C went from 0.77x to 4.9x
- **SF10 verdict** (2026-07-09, vs Trino 481): faster on six of seven suites, SSB at parity; TPC-H 1.7x, TPC-DS 1.5x; the bank suite is the exception
- **Forced-distribution rig**: single worker, threshold zero, every fact scan over Flight; exposed and fixed the dynamic-filter pushdown gap to workers
- **Attached golden tables for the read suites**: `scripts/benchmark-publish-iceberg.sh` publishes tpch/ssb/tpcds/tpcbb/clickbench/bank into a persistent Polaris once; `BENCH_DATA_SOURCE=attach` then runs tpch/ssb/tpcds/clickbench against the attached `golden` catalog with zero per-run load. Write suites (tpcc/tpce) still generate and load normally, as do bank (published to golden, but attach mode does not yet query it from there) and tpcbb (its own tables are not published, since it shares tpcds's namespace). Bank/tpcbb via attach, and a shallow-clone path that lets tpcc/tpce share golden data files while writing locally, are the deferred follow-up. See [Benchmark Suite](../features/benchmarks.md#fast-benchmark-runs-via-attached-golden-tables).

- **Puffin NDV statistics consumer (experimental, off)**: tables with `write.puffin.stats = 'true'` get a theta-sketch sidecar per column on every CTAS and INSERT commit, including the streaming write paths. With `query.puffin_statistics = true` the planner requests distinct counts through DataFusion's `StatisticsRequest`, the Iceberg provider answers them from the snapshot's statistics metadata without opening the sidecar, and the scan's statistics carry them to join selection. Default-on waits on the SF1 plan and runtime A/B (`BENCH_PUFFIN_STATS=1`).

Perf fixes the benchmarks drove: runtime (dynamic) filter pushdown into iceberg-rust scans with two-tier row-group/page pruning, the dynamic-filter snapshot cache (q12 161s to 2.7s), intra-file scan parallelism (`task_split_target_size`), parallel parquet decode per byte-range subtask, and the greedy memory pool.

### SF100 (Next)

SF100 inverts the SF10 playbook: broadcast joins, in-memory hash tables, and single scan streams each become the bottleneck. Needs memory-pool discipline under concurrency, a true multi-node rig (separate worker hosts), and a data path that scales. Predicted failure modes: `docs/evidence/perf/sf100-scaling-risks.md`.

Data path status:

- [x] Streaming generation for SSB, TPC-DS and TPC-BB: peak memory follows `--threads`, not table size (SSB 84 MB at SF1, 110 MB at SF10).
- [x] One table-layout definition (partitioning, sort-on-write, blooms) shared by `load` and the direct Iceberg sink; the sink refuses a table it would lay out differently.
- [x] Direct Iceberg sink writes TPC-H and TPC-C partitioned like `load`, through a bounded per-table buffer (TPC-H SF10 in 39 s at 3.5 GB peak, no staged Parquet).
- [ ] Date-ordered fact generation for SSB, TPC-DS and TPC-BB, so the direct sink clusters them without a sort; needs a fresh SF1/SF10 baseline.
- [ ] Stream TPC-C and ClickBench generation (they still build each table in memory).
- [ ] Switch the benchmark script to the direct sink for every suite, removing the staged-Parquet disk peak.
- [ ] SF100 peak-memory and load run on a dedicated host.

### Reliability Testing (Planned)

| Test | Method | What it validates |
|---|---|---|
| **Chaos: kill worker mid-query** | `kubectl delete pod` during scan | Coordinator retries/fails gracefully |
| **Chaos: kill coordinator** | SIGKILL during query | In-flight queries fail cleanly, no data corruption |
| **Chaos: Polaris unavailable** | Block network to Polaris | Graceful error, no hang, cached metadata still works |
| **Chaos: Keycloak unavailable** | Block network to Keycloak | Existing sessions continue, new auth fails cleanly |
| **Chaos: S3 latency spike** | tc netem delay on S3 | Query timeout, not hang |
| **Memory pressure** | Large query + small memory limit | Spill-to-disk or clean OOM, no silent corruption |
| **Token expiry during query** | Set very short token TTL | Refresh mid-query, or clean auth error |
| **Concurrent DDL + DML** | CTAS while DROP TABLE on same table | Iceberg conflict detection, clean error |
| **Long-running soak test** | 24h mixed workload | No memory leaks, no connection leaks, stable latency |

Also planned: performance regression CI (catch slowdowns before merge) and a memory/CPU profiling report.

---

## Phase 8 - Trino Decommission (Compat done; wind-down next)

Complete migration from the Trino DCAF fork. The compatibility half of this phase landed in the June-July 2026 push; what remains is the wind-down of the fork itself.

### Phase 8a - Wire Compatibility (Done)

- **Verified clients**: official Trino CLI 476, Trino JDBC driver, Metabase, Superset, DBeaver, dbt-trino; multi-page pagination verified live
- **Async statement protocol**: `POST /v1/statement` no longer executes inside the HTTP call. Fast queries return the first page inline; long ones return `QUEUED` with a poll route, so a 60s CTAS survives dbt-trino's hardcoded 30s request timeout
- **Two test harnesses**: `testing/tempto/` runs the upstream `trino-product-tests` Iceberg suite against SQE, and a SQE-vs-Trino parity harness diffs both engines on a shared Polaris catalog
- **Gap sweep #327-#363 closed**: parser and utility statements (SHOW CREATE SCHEMA, SET TIME ZONE, bare TABLE, nested ROW casts), scalar and aggregate functions (kurtosis, skewness, date_add/date_diff on nanosecond timestamps), type mapping (ROW/UUID/IPADDRESS casts, Trino type names in metadata), session properties and roles, time travel forms, `FETCH FIRST ... WITH TIES`, interval rendering, `SHOW STATS`, and unquoted-identifier folding to match Trino case semantics
- **Flight SQL parity for branches and time travel**: `FOR VERSION|TIMESTAMP AS OF` and `FOR INCREMENTAL BETWEEN` run over Trino HTTP, `SET WRITE_BRANCH` travels as the `iceberg.write_branch` session property, `USE` no longer fails on the coordinator, and an unqualified time-travel table resolves in the session schema
- **PREPARE / EXECUTE / DEALLOCATE** round-trip, `information_schema` scoped to the session catalog, `DESCRIBE` aliased to `SHOW COLUMNS`
- ~96% function/feature coverage per [Trino Compatibility](../features/trino-compatibility.md)

### Phase 8b - Wind-Down (Next)

- Dashboard migration playbook (Superset, Grafana, etc.)
- JDBC driver migration guide (Trino JDBC to Flight SQL JDBC)
- Performance parity validation on the production workload
- Runbook for operators
- Trino fork sunset and decommission
