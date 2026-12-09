## 1. Drop (MR 1)

- [x] 1.1 Delete every row in `inventory.md` § Drop after confirming the survivor still exists and asserts what the evidence says
- [x] 1.2 Remove helpers, imports and `mod` lines left unused by 1.1 (e.g. `sqe_coordinator::__test_support` once `v3_types_integration.rs` is gone)
- [x] 1.3 Retarget docs that name dropped tests or scripts: `docs/evidence/iceberg-matrix-state.json`, `openspec/changes/iceberg-matrix-parity/tasks.md`, `CONTRIBUTING.md` (`scripts/e2e-test.sh`, `scripts/build-test.sh`)
- [x] 1.4 Gate: `cargo check --workspace --all-targets`, `make test`, `cargo xtask test-groups --check`, `make check-test-layout`

## 2. Wire (MR 1)

- [x] 2.1 `make test-sqlite` target and CI job running the `test-sqlite` tests of sqe-coordinator and sqe-write
- [x] 2.2 Add the `hms` and `s3tables` mount tests to the sqe-catalog backends CI job
- [x] 2.3 `make test-dbt` target and CI job for `adapters/dbt-sqe/tests`
- [x] 2.4 Run 2.1 and 2.3 locally and record the result; fix or file any test that fails now that it runs (test-sqlite: 148 newly compiled tests, all pass; mount_ 34 passed; dbt 46 passed)

## 3. Merge (one MR per crate)

- [x] 3.1 sqe-sql classifier tables
- [x] 3.2 sqe-trino-functions, sqe-planner, sqe-trino-compat, sqe-trino-protocol
- [x] 3.3 sqe-coordinator src
- [ ] 3.4 sqe-coordinator it (needs `make test-integration`): plain `#[test]`/`#[tokio::test]` families merged in round 2; the `#[ignore = "needs:..."]` families remain
- [x] 3.5 sqe-core, sqe-write, sqe-compaction
- [x] 3.6 sqe-policy, sqe-auth
- [x] 3.7 sqe-metrics-core and the remaining crates

## 4. Follow-ups

- [x] 4.1 Decide each `inventory.md` § Deferred row (§ Round 2, Deferred rows)
- [ ] 4.2 Map the closed issues with no test reference to tests, or write the missing tests: mapped in round 2 (§ Round 2, Issue coverage); the 20 missing tests remain
- [ ] 4.3 Make Spark-interop skips visible: designed in § Round 2; not implemented

## 5. Round 2 (MR 2, `refactor/test-suite-round2`)

- [x] 5.1 Drop the `subsumed-by`, `upstream-only`, `trivial` and `duplicate-of` rows in `round2-drops.tsv` (184)
- [x] 5.2 Merge same-shape families in every crate except the ignored integration tests (tasks 3.1-3.3, 3.5-3.7)
- [x] 5.3 Gates per batch: `cargo check --workspace --all-targets`, `make test`, `make test-sqlite`, `cargo xtask test-groups --check`, `make check-test-layout`
- [ ] 5.4 Round 3: apply the Deferred drops and merges, write the 20 missing-issue tests, implement Spark skip visibility, merge the ignored integration-test families under `make test-integration`
