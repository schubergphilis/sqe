# Design

## How the inventory was made

Ten read-only reviewers each took one area: sqe-coordinator integration tests (3 chunks), sqe-coordinator unit tests, sqe-catalog, the SQL and Trino crates, policy and auth, core/write/compaction/spill, the remaining crates, and the non-Rust harnesses. Each classified every test file, and went to function level where a drop or merge was possible, under the rules in `specs/test-suite/spec.md`. The main session then removed every verdict resting on inferred evidence and checked the "no gate" claims against `Cargo.toml` feature unification and `.gitlab-ci.yml`. One claim was wrong: the `glue` mount tests do run, because sqe-server enables `sqe-coordinator/glue`.

Result per area (functions):

| area | seen | drop | merge (fns) |
|---|---|---|---|
| sqe-coordinator it | ~870 | 27 | ~75 |
| sqe-coordinator src | 928 | 5 | ~78 |
| sqe-catalog | 1253 | 0 (12 to wire) | (later pass) |
| sqe-sql, planner, trino-* | 1631 | 46 | ~64+ |
| sqe-policy, sqe-auth | 834 | 0 | 25 |
| sqe-core, write, compaction, spill | 1334 | 16 | ~62 |
| worker, bench, cli, metrics, mcp, lineage, server, quack-*, geo, xtask | 1217 | 15 | ~45 |
| harnesses | 46 pytest + rigs | 4 files | 0 |

The suite is mostly lean. No tests of removed features (shuffle, Ballista, OPA, Cedar) are left; the only remnants are comments. The cost is in copies (merge) and in tests that never run (wire).

## Decisions

- **Wire before trimming.** The `test-sqlite` feature hides the committing write-handler tests, the maintenance lease, log and scheduler suite, grant introspection and the runtime catalog tests. They are among the most valuable tests in the tree and no gate runs them. The new `make test-sqlite` is a separate target, not part of `make test`, because adding the feature to the workspace build would give sqe-coordinator a second dependency graph (CLAUDE.md: don't mix feature sets).
- **Drops and wiring in one MR; merges in per-crate MRs.** A drop is a deletion that `git diff` shows completely. A merge is a rewrite: it needs a reviewer to check every input row survived, and that is easier one crate at a time.
- **Unit tests that duplicate an integration test stay.** The integration tests run only locally (see CLAUDE.md, Integration tests); the unit test is the only CI guard.
- **Dead production code found on the way is not deleted here.** For example `sqe_compaction::place_groups_largest_first` has no caller outside a `lib.rs` re-export. Cleanups go in a later MR.

## Follow-ups (not in this change)

- **Spark interop tests pass vacuously.** About 40 tests in 5 files skip when the Spark container is absent, and `make test-integration` does not start it. Make the skip visible (fail under `SQE_REQUIRE_SPARK=1`, or print a skip count at the end).
- **Map the unreferenced issues.** `inventory.md` § Issue coverage lists closed bug and audit issues that no code cites. A pass should find each one's test and add the `#NNN`, or write the missing test.
- **tempto:** keep or remove (see `inventory.md` § Deferred).
