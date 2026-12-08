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

- [ ] 3.1 sqe-sql classifier tables
- [ ] 3.2 sqe-trino-functions, sqe-planner, sqe-trino-compat, sqe-trino-protocol
- [ ] 3.3 sqe-coordinator src
- [ ] 3.4 sqe-coordinator it (needs `make test-integration`)
- [ ] 3.5 sqe-core, sqe-write, sqe-compaction
- [ ] 3.6 sqe-policy, sqe-auth
- [ ] 3.7 sqe-metrics-core and the remaining crates

## 4. Follow-ups

- [ ] 4.1 Decide each `inventory.md` § Deferred row
- [ ] 4.2 Map the closed issues with no test reference to tests, or write the missing tests
- [ ] 4.3 Make Spark-interop skips visible
