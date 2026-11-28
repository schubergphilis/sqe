## 1. Groundwork (on DataFusion 55, before any bump)

- [x] 1.1 Answer the zstd question: `cargo tree -i zstd@0.13.4 -e normal` lists every crate still requiring zstd 0.13 once arrow 60 is in; record the answer in design.md Open Questions
- [x] 1.2 Check whether upstream datafusion-iceberg has a DataFusion 56 commit; record the base commit to re-vendor from (or decide to bump in place)
- [x] 1.3 Record the upstream iceberg-rust commit on arrow 60 that matches DataFusion 56, and list our local commits on `vendor/iceberg-rust` since the last re-vendor
- [x] 1.4 Write the semantic hold tests and see them pass on 55: `element_at` missing map key through the Trino endpoint is NULL; mixed tz-aware/naive timestamp comparison with a session time zone; `__HIVE_DEFAULT_PARTITION__` reads NULL on a Hive external table; `->` / `->>` / `json_get*` results
- [x] 1.5 Capture a baseline: `scripts/compile-profile.sh` and a TPC-H SF1 run committed under `benchmarks/results/` (sqe-coordinator 36.4 s; `tpch-sf1-flight-2026-11-27T12:34:36.json`)

## 2. Backport datafusion-functions-json

- [x] 2.1 Vendor `datafusion-functions-json` 0.55.6 as published under `vendor/datafusion-functions-json`, with the license field treated like the other vendored crates
- [x] 2.2 Apply upstream PR #152 (datafusion 56, MSRV 1.95, unalias the `->` / `->>` operands in `src/rewrite.rs`, the one test expectation)
- [x] 2.3 Add a README to the copy naming the upstream PR and the drop condition; add the `[patch.crates-io]` entry with the same comment style as the other patches

## 3. Re-vendor the iceberg trees

- [x] 3.1 Re-vendor `vendor/iceberg-rust` from the commit in 1.3 and replay our local changes; record the new base commit
- [x] 3.2 Move `vendor/datafusion-iceberg` to DataFusion 56 per 1.2

## 4. Bump the stack

- [x] 4.1 Workspace `Cargo.toml`: `datafusion*` 56, `arrow*` / `parquet*` / `arrow-flight` 60.1, `object_store` 0.14.2, `sqlparser` 0.63; regenerate `workspace-hack` with hakari
- [x] 4.2 `cargo check-server` until green: arrow `Metadata` for field and schema metadata (mechanical, own commit), `LogicalPlan::MaterializedCte` handled in every plan walker and in `sqe-policy`, `LogicalPlan::Show` in place of `DescribeTable` (no SQE crate matches on it today; check the vendored trees)
- [x] 4.3 Replace `AggregateUDFImpl::is_nullable` in `top_row_number.rs` and `approx_distinct.rs` with the field-based API
- [x] 4.4 Re-check the statistics wrappers (`puffin_stats.rs`, `sqe-planner/src/stats.rs`) against DataFusion 56's statistics path; move them to the hook that is still consulted, and log `use_statistics_registry` as ignored instead of failing
- [x] 4.5 Check the release targets without tests (`cargo check -p sqe-server --release`) and the feature-gated test targets (sqe-coordinator `test-sqlite,glue`, sqe-catalog `sql-postgres`)

## 5. Remove what DataFusion 56 made obsolete

- [x] 5.1 Remove `vendor/datafusion-physical-plan` and its patch entry; the TPC-DS q27 ROLLUP test still passes
- [x] 5.2 Remove `vendor/object_store` and its patch entry; `cargo audit` shows no quick-xml advisory
- [x] 5.3 Remove `vendor/zstd` and its patch entry if 1.1 found no zstd 0.13 user; otherwise update its comment to name the remaining crate
- [x] 5.4 Delete the `EngineQueryPlanner` recursive-CTE workaround in `session_tuning.rs`; keep the recursive-CTE test and turn the tripwire into a plain regression test
- [x] 5.5 Re-state the reasons on what stays: the `EliminateCrossJoin` copy (upstream fix not in 56.0.0) and the ROLLUP empty-input tests (upstream issue open)

## 6. Hold behaviour

- [x] 6.1 Make `element_at` on maps follow the protocol: Trino HTTP keeps the override (NULL for an absent key), Flight SQL uses DataFusion's (`[]`); array `element_at` stays the override on both. Settle the protocol marker first (design Open Questions)
- [x] 6.1a Tests for both protocols: absent key, present key with NULL value, NULL map, array index
- [x] 6.1b The other hold tests from 1.4 pass on 56
- [x] 6.2 Update test expectations for `->>` column names under a cast; list the change in the changelog as user-visible

## 7. Gates

- [x] 7.1 `cargo nextest` workspace unit tests; `cargo clippy` with the CI feature set (7162/7163: the one failure is a temp-dir name collision in a `sqe-core` secret test that also happens on main, and it passes alone)
- [x] 7.2 `cargo deny`, `cargo audit`, the SBOM license gate, `cargo xtask budgets --check` (one raise: sqe-catalog 70900 -> 71100 for the UTC timestamp comparison rule, confirmed by the maintainer)
- [x] 7.3 `make test-integration`, `make test-distributed`, `make test-access-control`; `down -v` after each
- [x] 7.4 Trino compatibility and Spark interop suites (SF1 compare: 230/230 value-equal; Spark interop 31/31 on `apache/spark:4.1.3`, since the pinned 4.3.0 image cannot load the Iceberg 4.1 runtime on main either)
- [x] 7.5 Compare against the baseline from 1.5: compile profile and TPC-H SF1; commit the JSON under `benchmarks/results/` (sqe-coordinator 35.0 s against 36.4 s; TPC-H SF1 9.4 s against 11.5 s on main, same row counts, no query more than 30% slower)

## 8. Close out

- [x] 8.1 README roadmap, `docs/internal/status/` fragment with a NEXT line, `changelog.d/` fragment (user-visible: `element_at` on a missing map key returns `[]` over Flight SQL and stays NULL over Trino, `->>` column name under cast, `use_statistics_registry` ignored)
- [ ] 8.2 Close the Renovate DataFusion/arrow stack update as superseded once this merges
- [ ] 8.3 Follow-up: replace `vendor/datafusion-functions-json` with the published crate when upstream releases for DataFusion 56 (diff the release against the copy first)
