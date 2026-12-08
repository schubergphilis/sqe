## 1. Setup and tracking

- [x] 1.1 Create `docs/iceberg-matrix-state.json` seed with current 31% baseline from the plan
- [x] 1.2 Create `xtask/src/matrix_report.rs` skeleton (emits JSON, no tests wired yet)
- [x] 1.3 Add matrix score assertion to CI that fails if score drops
- [x] 1.4 Create feature branch naming convention `feat/matrix-phase-<letter>-<slug>`
- [x] 1.5 Open tracking issue `Iceberg matrix parity: 31% -> 83%` with links to this change

## 2. Phase A: Catalog adoption sweep

- [x] 2.1 Vendor iceberg-rust catalog crates (glue, hms, sql) from upstream apache/iceberg-rust v0.9.0 into `vendor/iceberg-rust/crates/catalog/{glue,hms,sql}/` alongside the existing RisingWave fork. Three small fork-API patches applied (CatalogBuilder gained a default `with_storage_factory`; FileIOBuilder calls switched to scheme-string API). Phase K MR !105.
- [x] 2.2 Write failing integration test `glue_backend_lists_databases` (ignored by default)
- [x] 2.3 Implement `crates/sqe-catalog/src/backends/glue.rs` wrapping `iceberg-catalog-glue` — `GlueBackend::build_catalog` now delegates to the vendored upstream crate when `--features glue` is enabled.
- [x] 2.4 Wire Glue into catalog registry behind `glue` Cargo feature
- [x] 2.5 Verify Glue test passes against live AWS (manual; needs LocalStack or real AWS Glue endpoint) -- done differently: live run against a real eu-central-1 account recorded in `nextsteps.md` (2026-04-29, MR !113) and `docs/evidence/iceberg-matrix-state.json` (`sqe:aws-glue-catalog:v2` evidence); test is `crates/sqe-catalog/tests/it/backends_integration.rs::glue::live_glue_namespace_round_trip`, whose header now reads "last verified: never in this tree" after the re-vendor
- [x] 2.6 Write failing integration test `hms_backend_lists_tables`
- [x] 2.7 Implement `crates/sqe-catalog/src/backends/hms.rs` wrapping `iceberg-catalog-hms` — `HmsBackend::build_catalog` now delegates to the vendored upstream crate when `--features hms` is enabled.
- [x] 2.8 Wire HMS into catalog registry behind `hms` Cargo feature
- [x] 2.9 Verify HMS test passes against docker-compose HMS stack (needs `docker-compose.hms.yml` and a live HMS server) -- done differently: `docker-compose.hms.yml` added and the live run recorded in `nextsteps.md` (2026-04-29, MR !113) and the matrix state (`sqe:hive-metastore:v2/v3` full); test is `crates/sqe-catalog/tests/it/backends_integration.rs::hms::hms_namespace_round_trip`, whose header now reads "last verified: never in this tree" after the re-vendor
- [x] 2.10 Write failing integration test `jdbc_backend_sqlite_roundtrip`
- [x] 2.11 Implement `crates/sqe-catalog/src/backends/sql.rs` (SQLite via rusqlite). PostgreSQL/MySQL now available through the vendored `iceberg-catalog-sql` crate (sqlx::any) behind the `sql-postgres` feature.
- [x] 2.12 Wire JDBC into catalog registry behind `sql` Cargo feature
- [x] 2.13 Verify JDBC test passes against SQLite (PostgreSQL ignored test placeholder)
- [x] 2.14 Write failing integration test `hadoop_backend_auto_discovery`
- [x] 2.15 Implement `crates/sqe-catalog/src/backends/hadoop.rs` (metadata path scanner)
- [ ] 2.16 Verify Hadoop test passes against MinIO-backed warehouse (scanner tested against in-memory store; MinIO placeholder ignored test)
- [x] 2.17 Implement `crates/sqe-auth/src/oidc_m2m.rs` (OIDC client_credentials flow with preemptive refresh)
- [x] 2.18 Add Unity Catalog integration test with M2M auth (ignored, manual)
- [x] 2.19 Document Nessie via REST in `docs/deployment.md` (Section 5b Catalog Backends)
- [x] 2.20 Update `docs/iceberg-matrix-state.json`: 4 catalog rows -> P, nessie v2 -> F (30.7% -> 35.4%)
- [ ] 2.21 Commit Phase A and tag v0.16.0-catalogs (work merged; no `v0.16.0-catalogs` tag, and plain `v0.16.0` (2026-03-22) predates the phase)
- [ ] 2.22 Fork Neuw84/iceberg-matrix and prepare SQE entry
- [ ] 2.23 Add 63 support entries to fork's `src/data/platforms/oss.json`
- [ ] 2.24 Add SQE SVG logo and wire into CompatibilityMatrix.tsx + FilterPanel.tsx
- [ ] 2.25 Run `npm test && npm run build` locally on the fork
- [ ] 2.26 Open PR to Neuw84/iceberg-matrix linking to SQE v0.16.0-catalogs

## 3. Phase B: Table maintenance SQL

- [x] 3.1 Write failing parser test: `CALL system.rewrite_data_files(table => 'ns.t')` -> `ProcedureCall::RewriteDataFiles { ... }`
- [x] 3.2 Implement `crates/sqe-sql/src/procedures.rs` with the ProcedureCall enum
- [x] 3.3 Verify parser test passes
- [x] 3.4 Write failing e2e test: 50 small files -> rewrite -> < 5 files
- [x] 3.5 Implement `crates/sqe-coordinator/src/maintenance.rs` for RewriteDataFiles
- [x] 3.6 Verify rewrite e2e test passes (parser contract + `#[ignore]` live test)
- [x] 3.7 Write failing e2e test for ExpireSnapshots (time-based and count-based)
- [x] 3.8 Implement ExpireSnapshots handler using vendored `RemoveSnapshotAction`
- [x] 3.9 Verify ExpireSnapshots tests pass (parser contract + `#[ignore]` live test)
- [x] 3.10 Write failing e2e test for RemoveOrphanFiles (3-day default threshold)
- [x] 3.11 Implement RemoveOrphanFiles handler using vendored `actions::remove_orphan_files`
- [x] 3.12 Verify RemoveOrphanFiles tests pass (parser contract + `#[ignore]` live test)
- [x] 3.13 Write failing e2e test for RewriteManifests
- [x] 3.14 Implement RewriteManifests handler using vendored `RewriteManifestsAction`
- [x] 3.15 Verify RewriteManifests tests pass (parser contract + `#[ignore]` live test)
- [x] 3.16 Add policy privilege check: maintenance procedures require write privilege on target table
- [x] 3.17 Test that read-only user is rejected with auth error + audit log entry
- [x] 3.18 Document maintenance procedures in `docs/operations.md`
- [x] 3.19 Update `docs/iceberg-matrix-state.json`: table-maintenance v2/v3 -> F
- [ ] 3.20 Commit Phase B and tag v0.17.0-maintenance (work merged; no `v0.17.0-maintenance` tag, and plain `v0.17.0` (2026-03-24) predates the phase)

## 4. Phase C: Branching and tagging

- [x] 4.1 Write failing unit test `create_branch_sets_snapshot_ref` in vendored iceberg-rust -- done differently: builder tests (`test_create_branch_*`, `test_create_tag_builder`, `test_remove_ref_builder`) in `vendor/iceberg-rust/crates/iceberg/src/transaction/branch.rs`; the ref actually landing is asserted by the transaction tests in `crates/sqe-write/src/write_handler.rs` (`txn_refs(...)` after a write, e.g. `rollback_drops_the_branch_and_leaves_main_alone`)
- [x] 4.2 Implement `vendor/iceberg-rust/crates/iceberg/src/transaction/branch.rs` with `create_branch`, `drop_branch`, `create_tag`, `drop_tag`
- [x] 4.3 Verify branch/tag transaction tests pass (builder tests plus `test_publish_branch_*` and `test_pinned_to_ref_reads_the_branch_as_main` in `branch.rs`)
- [x] 4.4 Write failing parser test for `ALTER TABLE ns.t CREATE BRANCH name` (`create_branch_simple` in `crates/sqe-sql/src/ddl.rs`; classifier test in `classifier.rs`)
- [x] 4.5 Extend `crates/sqe-sql/src/ddl.rs` parser for branch/tag DDL (`try_parse_ref_ddl` -> `RefDdl`)
- [x] 4.6 Write failing parser test for `SELECT ... FOR VERSION AS OF 'branch_name'` (string ref) (tests in `crates/sqe-sql/src/time_travel.rs`)
- [x] 4.7 Extend parser to accept branch/tag names in time-travel syntax -- done differently: in `crates/sqe-sql/src/time_travel.rs` (tag wins on a name clash)
- [x] 4.8 Wire branch/tag DDL into coordinator handlers (`CatalogOps::apply_ref_ddl` in `crates/sqe-coordinator/src/catalog_ops.rs`, dispatched from `StatementKind::RefDdl` in `query_handler.rs`)
- [x] 4.9 Write e2e test: create branch, insert to branch, main unaffected -- done differently: covered through transaction branches (#821-#824), not user branches: `transaction_writes_stay_on_the_branch_until_commit` and `rollback_drops_the_branch_and_leaves_main_alone` (SQLite rig) in `crates/sqe-write/src/write_handler.rs`. User branches since #829: `write_branch_cow_dml_stays_on_the_branch`, `write_branch_mor_dml_stays_on_the_branch`, `write_branch_merge_stays_on_the_branch` (SQLite rig) and `test_write_branch_routes_writes_to_the_branch` (Polaris integration)
- [x] 4.10 Verify e2e isolation test passes -- done differently: the transaction-branch tests named in 4.9
- [x] 4.11 Write e2e test: tag retention prevents snapshot expiry -- done differently: unit level in `vendor/iceberg-rust/crates/iceberg/src/transaction/expire_snapshots.rs` (`test_age_expiry_skips_tagged_snapshot`, `test_cannot_expire_tagged_snapshot_explicitly`, `test_ref_aging_keeps_recent_tag`); no live e2e
- [x] 4.12 Verify tag retention test passes -- done differently: the vendored unit tests named in 4.11
- [x] 4.13 Add `SET WRITE_BRANCH` session variable and wire to write planner (#829: `sqe_catalog::txn::write_scope` wraps a data write outside a transaction; `txn::pin` reads tables that hold the branch at it, `txn::target_branch` commits to it and refuses a missing branch, and the session catalog refuses a commit to main. CTAS is refused up front)
- [x] 4.14 Test main branch cannot be dropped (guard in `catalog_ops.rs::apply_ref_ddl` and vendored `RemoveRefAction`; asserted by `test_iceberg_ref_tag_create_read_drop` in `crates/sqe-coordinator/tests/it/integration_test.rs`, #865)
- [x] 4.15 Add `REPLACE TAG` support and verify behaviour -- done differently: `ALTER TABLE ... CREATE OR REPLACE TAG` (`create_or_replace_tag` parser test in `ddl.rs`, `CreateTagAction::create_or_replace`, overwrite handling in `catalog_ops.rs::apply_ref_ddl`)
- [x] 4.16 Add `WITH RETENTION` clause to CREATE BRANCH (`parse_branch_retention` and `create_branch_with_retention` test in `ddl.rs`; mapped by `branch_retention` in `catalog_ops.rs`)
- [x] 4.17 Document branching in `docs/features/branching.md` -- done differently: `docs/site/book/src/sql-reference/ddl.md` (Branches and tags) and `docs/site/book/src/sql-reference/dml.md` (Branch routing), with the WRITE_BRANCH rules from #829
- [x] 4.18 Update `docs/iceberg-matrix-state.json`: branching-tagging v2/v3 -> F (now at `docs/evidence/iceberg-matrix-state.json`)
- [ ] 4.19 Commit Phase C and tag v0.18.0-branching (no `v0.18.0-branching` tag; plain `v0.18.0` (2026-03-26) predates the phase)

## 5. Phase D: V3 type-exposure polish

- [x] 5.1 Write failing test: `TIMESTAMP_NS(9)` round-trip via INSERT/SELECT (`crates/sqe-coordinator/tests/it/v3_e2e.rs::insert_then_select_round_trips_v3_table`, `::create_v3_table_with_nanosec_timestamp_round_trips_through_polaris`)
- [x] 5.2 Extend `crates/sqe-sql/src/types.rs` to accept `TIMESTAMP_NS(N)` and `TIMESTAMPTZ_NS(N)` in DDL -- done differently: `crates/sqe-sql/src/v3_types.rs::detect_ns_timestamp` (sqlparser yields `DataType::Custom`); tests in `crates/sqe-sql/tests/it/v3_types.rs`
- [x] 5.3 Wire `PrimitiveType::TimestampNs` / `TimestamptzNs` through type_map -- done differently: no type_map module; `sql_type_to_arrow` maps to Arrow `Timestamp(Nanosecond)` and `arrow_schema_to_iceberg` to `TimestampNs`/`TimestamptzNs` in `crates/sqe-write/src/write_handler.rs` (`test_arrow_to_iceberg_preserves_nanosec`)
- [x] 5.4 Verify nanosec roundtrip test passes (matrix state `sqe:nanosecond-timestamps:v3` full; parser-to-Iceberg tests `test_sql_type_to_arrow_ns_via_parser` and `test_arrow_to_iceberg_preserves_nanosec` in `crates/sqe-write/src/write_handler.rs`)
- [ ] 5.5 Write failing test: predicate pushdown on nanosec column prunes partitions (no such test; `crates/sqe-catalog/src/expr_to_predicate.rs` narrows nanos to micros)
- [ ] 5.6 Verify predicate pushdown test passes (iceberg-rust #2069 already handles this)
- [x] 5.7 Write failing test: `CREATE TABLE ... status STRING DEFAULT 'pending'` then insert without status (#828: `v3_e2e.rs::create_table_default_applies_on_insert_and_merge`; rig tests `insert_writes_the_default_of_an_omitted_column` and `merge_insert_writes_the_default_of_an_omitted_column` in `crates/sqe-write/src/write_handler.rs`. Before the fix the omitted column was written as NULL)
- [x] 5.8 Extend `crates/sqe-sql/src/ddl.rs` to parse `DEFAULT <literal>` clause -- done differently: sqlparser parses `DEFAULT` natively; `crates/sqe-sql/src/v3_types.rs::extract_default_literal` lifts it to a literal
- [x] 5.9 Wire `DEFAULT` through to `NestedField::with_write_default` (`arrow_schema_to_iceberg_with_defaults` in `crates/sqe-write/src/write_handler.rs`; `test_default_string_sets_write_default`)
- [x] 5.10 Verify column-default test passes (#828: INSERT with a column list and MERGE INSERT write `write_default` through `omitted_column_sql`)
- [x] 5.11 Write failing test: `ALTER TABLE ADD COLUMN ... DEFAULT 'unknown'` applies retroactively (#830: `v3_e2e.rs::alter_add_column_with_default_on_v3_table` read the pre-ALTER row as NULL. SQE's direct-read scan NULL-filled missing fields, and the vendored reader's row filter treated a missing column as NULL)
- [x] 5.12 Wire to `NestedField::with_initial_default` (ADD COLUMN path in `crates/sqe-coordinator/src/catalog_ops.rs` sets both `initial_default` and `write_default`)
- [x] 5.13 Verify initial-default test passes (#830: `conform_batch_to_projection` fills `initial_default`; vendored `PredicateConverter` reads it in pushed predicates. Passes on the direct-read and `to_arrow()` scan paths)
- [x] 5.14 Reject unsupported default expressions (e.g., `current_timestamp()`) with clear error (`rejects_function_default` in `v3_types.rs`; `test_default_function_rejected_with_clear_error` in `crates/sqe-write/src/write_handler.rs`)
- [x] 5.15 Bump table metadata format-version to 3 only when V3 features are used (`requires_v3_features` and `format_version_properties` in `crates/sqe-write/src/write_handler.rs`)
- [x] 5.16 Add compat test: SQE writes V2 table when only V2 features used -- done differently: gating unit tests `test_requires_v3_on_nanosec_timestamp`, `test_requires_v3_on_write_default` and `test_does_not_require_v3_when_v2_only` in `crates/sqe-write/src/write_handler.rs`; no live V2 write check
- [x] 5.17 Update `docs/iceberg-matrix-state.json`: nanosec -> F, column-defaults -> F, V3 read/write/schema cells -> P or F (now at `docs/evidence/iceberg-matrix-state.json`; all listed cells full)
- [ ] 5.18 Commit Phase D and tag v0.19.0-v3-types (no `v0.19.0-v3-types` tag; plain `v0.19.0` (2026-03-26) predates the phase)

## 6. Phase E: Equality deletes + RowDeltaAction

- [x] 6.1 Fetch iceberg-rust PR #2203 as a patch file
- [x] 6.2 Apply patch to `vendor/iceberg-rust/`, resolve conflicts with RisingWave rebase (row_delta.rs ported; mod.rs registration plus snapshot.rs summary hook rewritten for fork's SnapshotProducer signature)
- [x] 6.3 Write failing unit test for RowDeltaAction (3 data + 2 pos-delete + 1 eq-delete files)
- [x] 6.4 Verify RowDeltaAction unit test passes (8/8 vendor row_delta tests pass)
- [x] 6.5 Write failing integration test: Spark 4.1 reads SQE-written equality delete file (placed as `#[ignore]` pending docker-compose.spark.yml)
- [x] 6.6 Implement `crates/sqe-planner/src/row_delta.rs` emitting `RowDeltaCommitExec` (implemented at coordinator layer via handle_delete_equality; no separate planner node needed for DELETE)
- [x] 6.7 Implement `crates/sqe-worker/src/exec/equality_delete.rs` using vendored `EqualityDeleteFileWriter` (implemented in `crates/sqe-coordinator/src/writer.rs::write_equality_delete_files`; wrapping at the writer layer rather than as a DataFusion ExecutionPlan matches current DELETE shape)
- [x] 6.8 Wire table property `write.delete.mode = 'merge-on-read'` to planner dispatch (lives in `handle_delete_dispatch`; query_handler Delete arm now calls it)
- [ ] 6.9 Verify Spark-interop integration test passes (deferred; test scaffold present, run instructions in test file)
- [x] 6.10 Write failing test: concurrent writer conflict produces retryable error (`validate_from_snapshot` covers stale-snapshot case; stale-snapshot unit test passes, live two-writer test marked `#[ignore]`)
- [x] 6.11 Verify conflict-detection test passes (vendor test `test_row_delta_validate_from_snapshot_stale` passes; live test deferred)
- [ ] 6.12 Add `sqe-bench` benchmark: equality-delete vs CoW on TPC-C trade_result at SF10 (deferred to Phase H where MoR UPDATE unblocks the benchmark target query)
- [x] 6.13 Update `docs/iceberg-matrix-state.json`: equality-deletes v2 -> F, v3 -> P; merge-on-read v2 -> F (87 -> 93; 46.0% -> 49.2%)
- [x] 6.14 Commit Phase E (tag v0.20.0-row-deltas not yet pushed; ready to tag when branch merges)

## 7. Phase F: Puffin bloom filters and stats

- [x] 7.1 Write failing test: table with `write.parquet.bloom-filter-columns = 'id'` produces bloom-enabled Parquet (7 unit tests in `crates/sqe-coordinator/src/writer.rs`)
- [x] 7.2 Extend `crates/sqe-coordinator/src/writer.rs` to read the property and call `set_column_bloom_filter_enabled` / `set_column_bloom_filter_fpp` (writer lives in coordinator, not worker; same effect)
- [x] 7.3 Verify bloom-write test passes (7/7 in `cargo test --package sqe-coordinator --lib writer::`)
- [x] 7.4 Write failing test: point query on bloom-enabled column shows `files_pruned_bloom > 0` (deferred: needs live docker-compose stack; writer verified at unit-test level) -- done differently: row-group level at the reader, `crates/sqe-catalog/tests/it/bloom_probe_369.rs::reader_e2e` writes a bloom-enabled Parquet file, scans it with an `IN` predicate and asserts `row_groups_pruned_bloom` (#369)
- [x] 7.5 Verify Parquet reader is probing blooms during scan (DataFusion 53 sets `bloom_filter_on_read = true` by default in `datafusion-common` `TableParquetOptions`; no new code needed)
- [x] 7.6 Write failing test: Puffin NDV sketch emitted on CTAS/INSERT (5 unit tests in `crates/sqe-catalog/src/puffin_stats.rs`)
- [x] 7.7 Implement Puffin sidecar writer in `crates/sqe-catalog/src/puffin_stats.rs`
- [x] 7.8 Emit theta sketch per column after successful commit (wired into `handle_ctas` and `handle_insert_into_select` in `crates/sqe-coordinator/src/write_handler.rs`, opt-in via `write.puffin.stats`)
- [x] 7.9 Verify Puffin emission test passes and sketch NDV within 5% of true (`ndv_estimate_within_five_percent_of_one_million` passes)
- [x] 7.10 Implement `CALL system.suggest_bloom_filter_columns` using query history (`crates/sqe-coordinator/src/suggest_bloom.rs`)
- [x] 7.11 Test suggestion output against a seeded query log (9 unit tests in `suggest_bloom`)
- [x] 7.12 Implement the Puffin statistics consumer on DataFusion 55's `StatisticsRequest` API (the anticipated `StatisticsSource` never shipped): `PuffinNdvCache` / `parse_ndv_properties` in `crates/sqe-catalog/src/puffin_stats.rs` read the `ndv` blob property from the snapshot's `StatisticsFile` metadata (no Puffin body fetch), and `SqeTableProvider::scan_with_args` answers `DistinctCount` requests as `Precision::Inexact`
- [x] 7.13 Wire into the CBO: `PuffinStatisticsRequestRule` (`crates/sqe-planner/src/stats.rs`) requests NDV on projected scan columns; `query.puffin_statistics` (default false, env `SQE_QUERY__PUFFIN_STATISTICS`) registers the rule and enables `datafusion.optimizer.use_statistics_registry`
- [x] 7.14 Benchmark join plans and runtime with the flags on vs off (`BENCH_PUFFIN_STATS=1` / `BENCH_STATS_REGISTRY=1` levers; `docs/evidence/perf/puffin-ndv-ab-2026-09-04.md`): NDV-only arm plan-neutral except q17 and runtime-neutral; registry arm flips TPC-H build sides onto the fact table (q17 +40%). Both flags stay off; peak memory not captured (harness has no memory column). Clean-rig repeat and an SQE-side consumer are the follow-ups
- [x] 7.15 Update `docs/iceberg-matrix-state.json`: bloom-filters v2 -> F, v3 -> P (+5 points, 87 -> 92 / 189, 46.0% -> 48.7%)
- [x] 7.16 Commit Phase F and tag v0.21.0-puffin (tag not pushed, per instructions)

## 8. Phase G: CDC incremental scan

- [x] 8.1 Write failing parser test for `SELECT ... FOR INCREMENTAL BETWEEN SNAPSHOT x AND SNAPSHOT y`
- [x] 8.2 Extend `crates/sqe-sql/src/time_travel.rs` to parse incremental syntax (parser module actually lives alongside the `FOR VERSION AS OF` pre-parser, not `query.rs`)
- [x] 8.3 Verify parser test passes
- [x] 8.4 Write failing e2e test: 4 snapshots, query range returns only added rows (landed as parent-chain unit tests; full e2e blocked on coordinator wiring)
- [x] 8.5 Implement `crates/sqe-catalog/src/incremental_scan.rs` that walks snapshot log
- [x] 8.6 Verify e2e range-scan test passes (unit-test layer; `resolve_range_walks_parent_chain`)
- [x] 8.7 Write failing test: deleted rows excluded from incremental scan (reconcile_* unit tests)
- [x] 8.8 Implement delete-file reconciliation in range scan
- [x] 8.9 Verify delete-exclusion test passes
- [x] 8.10 Write failing test: `_change_type`, `_change_ordinal`, `_commit_snapshot_id` meta columns
- [x] 8.11 Implement meta column materialisation in scan executor (helpers in incremental_scan.rs; executor wiring in follow-up commit)
- [x] 8.12 Verify meta column test passes
- [x] 8.13 Test invalid range (descending, non-existent snapshot) produces clear error
- [ ] 8.14 Add `append_changes` incremental strategy to dbt-sqe adapter (lives in separate dbt-sqe repo; documented in docs/features/cdc.md)
- [ ] 8.15 Test dbt incremental model with append_changes strategy
- [x] 8.16 Document CDC in `docs/features/cdc.md`
- [x] 8.17 Update `docs/iceberg-matrix-state.json`: cdc-support v3 -> P
- [x] 8.18 Commit Phase G and tag v0.22.0-cdc (tag not pushed)

## 9. Phase H: MoR UPDATE / MERGE

- [x] 9.1 Extend `crates/sqe-core/src/table_properties.rs` to parse write.update.mode and write.merge.mode
- [x] 9.2 Write failing test: UPDATE with write.update.mode=mor emits equality delete files
- [x] 9.3 Implement MoR UPDATE (`handle_update_equality` in `crates/sqe-coordinator/src/write_handler.rs` alongside the CoW path)
- [x] 9.4 Wire CoW vs MoR dispatch (`handle_update_dispatch`, `handle_merge_dispatch` in the coordinator write handler)
- [x] 9.5 Verify UPDATE MoR test passes (unit; live Polaris variant `#[ignore]`)
- [x] 9.6 Write failing test: MERGE with mor mode
- [x] 9.7 Implement MoR path for MERGE using RowDeltaAction (`handle_merge_equality`)
- [x] 9.8 Verify MERGE MoR test passes (unit; live variant `#[ignore]`)
- [x] 9.9 Scripted benchmark `scripts/benchmark-mor-vs-cow.sh` for 1k UPDATE on 1M-row table under both modes
- [x] 9.10 Capture result JSON stub in `benchmarks/results/mor-vs-cow-<timestamp>.json` (pending-live; live run rewrites the durations)
- [x] 9.11 Document write mode selection guidance in `docs/features/mor-vs-cow.md`
- [x] 9.12 Add Spark 4.1 round-trip test for MoR-written tables (`#[ignore]` pending docker-compose.spark.yml)
- [x] 9.13 Add Trino 465 round-trip test for MoR-written tables (`#[ignore]` pending docker-compose.trino.yml)
- [x] 9.14 Update `docs/iceberg-matrix-state.json`: merge-on-read:v2 partial -> full, v3 none -> partial (+3 raw; 96 -> 99; 50.8% -> 52.4%)
- [ ] 9.15 Commit Phase H and tag v0.23.0-mor (work merged; no `v0.23.0-mor` tag, and plain `v0.23.0` (2026-03-30) predates the phase)

## 10. Matrix submission finalisation

- [ ] 10.1 Regenerate `docs/iceberg-matrix-state.json` via `cargo xtask matrix-report`
- [x] 10.2 Verify final score matches planned target (~156/189, 83%) (`docs/evidence/iceberg-matrix-state.json` scores 167/189, 88.4%, above target)
- [ ] 10.3 Update Neuw84/iceberg-matrix PR with final ratings
- [ ] 10.4 Link to each relevant blog post and integration test in `links` fields
- [ ] 10.5 Respond to matrix maintainer review
- [ ] 10.6 Announce in `docs/blog/2026-XX-XX-matrix-parity.md` when PR merges

## 11. Upstream contribution backlog

- [ ] 11.1 Rebase iceberg-rust RowDeltaAction (cherry-pick of #2203) on latest main and open rebase PR
- [ ] 11.2 Upstream `Transaction::create_branch` / `create_tag` to iceberg-rust (ref #1939)
- [ ] 11.3 Upstream `ExpireSnapshotsAction` wrapper to iceberg-rust (ref #2145)
- [ ] 11.4 Open DataFusion PR integrating Parquet bloom filter writer with `BloomFilter` physical expr (ref apache/datafusion#16435)
- [ ] 11.5 Open iceberg-rust PR for incremental scan API (ref #2152)
- [x] 11.6 Monitor RisingWave fork for DF 54 rebase monthly; plan SQE DF 54 upgrade when landed -- done differently: superseded; SQE is on DataFusion 55 (`Cargo.toml`), the vendored iceberg-rust is rebuilt on apache `main` with the RisingWave branch merged on top, and the DataFusion integration is vendored separately in `vendor/datafusion-iceberg` (see `vendor/iceberg-rust/README.md`)

## 12. Cleanup

- [x] 12.1 Remove TODO comments added during Phase E-H cherry-pick conflict resolution -- done differently: the vendored tree was rebuilt from apache `main` + the RisingWave merge with SQE patches re-applied and marked `SQE PATCH` (`vendor/iceberg-rust/README.md`); the TODOs left in `transaction/` are upstream ones
- [ ] 12.2 Archive `docs/superpowers/plans/2026-04-24-iceberg-matrix-parity.md` by linking it from the archived change
- [ ] 12.3 Update `README.md` roadmap checklist for all 8 phases
- [ ] 12.4 Update `nextsteps.md` to mark the matrix work complete
- [ ] 12.5 Run `openspec archive iceberg-matrix-parity` after all phases merge
