# A minimal test suite that still guards every issue

## Why

The workspace has about 8,000 Rust tests (about 550 of them `#[ignore = "needs:<group>"]` integration tests) plus Python, Gradle and shell harnesses. The suite was believed to hold many old and superseded tests. A function-level review of every crate and harness (December 2026) found the opposite problem is larger:

- **Few tests are superseded.** About 110 test functions and 4 harness files can go with evidence: a surviving test that asserts the same thing, a test that asserts nothing about SQE (a literal compared with itself, an empty placeholder, a check of an upstream builder) or a test no gate runs. That is under 2% of the suite. No test exercises a removed feature (shuffle, Ballista, OPA, Cedar): none are left.
- **About 350 tests are near copies** that differ only in input. Folding them into table-driven tests removes roughly 250 functions without losing a case.
- **Several hundred tests never run.** These tests are compiled only under a cargo feature that no gate enables:
  - `test-sqlite`: sqe-coordinator and sqe-write, including the committing write-handler tests, the maintenance lease, log and scheduler tests, `grant_introspection_gate_test` and `runtime_catalog_test`;
  - `hms` and `s3tables`: the sqe-catalog mount tests;
  - and the dbt-sqe pytest suite has no gate at all.

  A minimal suite is worth little if part of it is silently skipped.

## What Changes

1. **Drop** the tests in `inventory.md` § Drop. Each row names its evidence: `duplicate-of` (both tests read), `trivial` or `no-gate`.
2. **Wire** the hidden tests into gates (§ Wire): a `make test-sqlite` target and CI job, the sqe-catalog `hms`/`s3tables` mount tests in the existing catalog backends job, and a `make test-dbt` target and CI job for `adapters/dbt-sqe/tests`.
3. **Merge** near-copy families into table-driven tests (§ Merge). Each crate is a separate later MR, because each merge is a rewrite that needs its own review.
4. **Map issues to tests.** Every GitLab issue referenced from a test keeps at least one surviving test (§ Issue coverage). About 100 closed bug or audit issues are referenced by no test at all. They are listed by number for a follow-up mapping pass. Most are probably covered under another name, but that has not been checked.

**Round 2** (`refactor/test-suite-round2`, `inventory.md` § Round 2) took the stricter line: a test stays only if no survivor can be shown to assert the same thing. It adds the `subsumed-by` and `upstream-only` evidence classes, drops 184 more tests, folds same-shape families in every crate into table tests, and decides the Deferred rows. Test functions under `crates/` go from 7,862 to 5,987, with every gate green. Round 3 writes the 20 tests the issue mapping found missing, implements Spark skip visibility and merges the Docker-backed families.

Out of scope: deleting dead production code a dropped test exercised (e.g. `sqe_compaction::place_groups_largest_first`), the Spark interop tests that pass vacuously when Spark is absent (design.md § Follow-ups), and the tempto harness (owner decision, design.md).

## Capabilities

### New Capabilities

- `test-suite`: what the test suite must guarantee: every gated test runs somewhere, every referenced issue keeps a test, and the rules for removing one.

### Modified Capabilities

None.

## Impact

- Test code only, plus `Makefile`, `.gitlab-ci.yml` and docs that name dropped tests or scripts (`CONTRIBUTING.md`, `docs/site/book/src/features/trino-http.md`, `docs/evidence/iceberg-matrix-state.json`, `openspec/changes/iceberg-matrix-parity/tasks.md`).
- `cargo test --workspace` gets slightly faster. The new gates add CI time: `test-sqlite` is one more feature build of sqe-coordinator.
- No production behaviour changes.
