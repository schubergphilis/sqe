# CLAUDE.md

**SQE (Sovereign Query Engine)** -- a distributed SQL query engine for Apache Iceberg on DataFusion + iceberg-rust, querying via the Polaris REST Catalog. One binary, `sqe-server --mode coordinator|worker`.

Many design notes under `docs/site/book/src/design-notes/` are history, not the current implementation: OPA/Cedar policy engines, a Ballista-derived scheduler and a stage-based shuffle were designed but never shipped or were removed. Trust the code and the book's architecture pages (`docs/site/book/src/architecture/`) over them.

## Architecture and design decisions

- **Distributed scan only**: workers scan and stream Arrow back; every join, aggregate and sort runs on the coordinator. There is no shuffle on any query path; workers answer `DoExchange` with `Unimplemented`
- **No service account**: every query runs as the authenticated user (OIDC password grant -> bearer token passthrough to Polaris/S3)
- **Policy enforcement by LogicalPlan rewriting *before* DataFusion optimization** (row filters, column masks, column restriction). Backends: Ranger, Polaris grants, in-memory, passthrough. The optimizer can push user predicates through row filters but not through masked columns. A predicate that can fail (arithmetic, functions, lossy casts; see `crates/sqe-policy/src/leakproof.rs`) would run on hidden rows and leak them through its error, so when a plan holds one, row-filtered scans are read through `CASE WHEN <row filter> THEN col END` instead. DELETE / UPDATE / MERGE always read the target through the same guard (`policy_projection_sql`, `merge_sql::target_policy_select`), with the row-filter verdict and raw values carried in internal `__pol_` / `__sqe_raw_` aliases
- **No information leakage**: restricted columns are nullified in place (the name stays in the schema, every value is NULL, never an error), row filters are transparent -- PostgreSQL RLS model. `information_schema.columns` therefore lists restricted column names; only `SHOW STATS` drops them (#665)
- **Parser**: wrap sqlparser-rs, don't fork; SQE statements are pre-parsed in `sqe-sql`. Policies are authored with `CREATE [OR REPLACE] POLICY` / `DROP POLICY`, or `GRANT SELECT ... MASKED WITH (...) / ROWS WHERE` (one item per grantee in Ranger's single mask/filter policy per resource; `sqe-sql/src/grant_policy.rs`), and stored in Ranger
- **dbt**: native dbt-sqe adapter over ADBC Flight SQL, not the Trino compat layer

## Way of working

- **Design in the main session, long command work in cheaper agents.** Architecture, specs, reviewing a diff and deciding what to merge stay with the strongest model. Multi-step build and measure work (a profile series, a full test suite, a bisect, a mechanical move with its gate) goes to a lower-tier agent with a written brief: goal, files, what is already ruled out, the gate to run, and the report to return (raw exit codes, `git status`, `git diff --stat`). A single command is not worth a brief; run it.
- **If you were started with a brief, you are that agent.** Do the work yourself and start no further agents. Leave the tree uncommitted unless the brief says to commit, and say what you did not run.
- **One build agent per tree, one at a time.** While an agent owns a checkout, nobody else switches branch, edits or runs cargo there (see "One builder per tree" below). Read-only investigation can fan out.
- **The main session commits.** It reads the agent's diff and the raw gate output first. A summary that says "green" is not evidence; a piped gate hides its exit code.
- **Larger changes start as an OpenSpec change** (`openspec/changes/<name>/`: proposal, design, specs, tasks). The specs hold the invariants the work must keep.
- **Long functions are split by moving, not rewriting.** Split phase-shaped functions at their existing seams; lift a `match` arm into a `handle_*` function as a pure move, checked with `git diff --color-moved=zebra --color-moved-ws=allow-indentation-change`. Cleanups go in a later MR. Keep a dispatch `match` flat and exhaustive: no wildcard arm, so a new variant without a handler fails to compile.
- **Compile-time claims need a profile.** `scripts/compile-profile.sh <crate>`, before and after, alternating runs back to back. Compare self time with `typeck` as the control; call counts and wall clock under load are noise. The cost is `Send` proofs over large futures, so the fix is a non-generic inherent function returning a boxed future, not a crate split.
- **Upstream first.** Before adding a SQL function or patching `vendor/`, check whether DataFusion or iceberg-rust already has it. A function that shadows a built-in needs a stated reason (for example Trino semantics).

## Docs

- `docs/site/` -- published (book -> docs.getsqe.com, ebook, blog). Must stay publish-clean (no secrets or PII); run `make leak-scan` before publishing
- `docs/internal/` -- working history (specs, plans, reviews, status). Not on the docs site, but the public GitHub mirror carries it: no secrets, PII, customer or internal host names there either
- `docs/evidence/` -- generated artifacts (benchmark charts, perf JSON)

## Build loop

Rebuild time here is dominated by the 28-crate workspace chain, not by rustc: an edit in `sqe-core` recompiles ~15 crates (~1.5–3 min). Keep one feature set and one target dir.

```bash
cargo check-server   # type-check sqe-server only; fastest feedback
cargo dev            # sqe-server + sqe-cli; the same command `make dev` runs
cargo sweep -t 2     # reclaim old artifacts when target/ grows past ~50 GB
```

- **Don't mix feature sets.** `cargo build`, `make dev` (`--no-default-features`, two binaries) and `cargo clippy --all-features` each keep a separate copy of the whole dependency graph. A 2026-10-19 inspection found 86 fingerprints for `sqe-core` and a 128 GB `target/`; alternate between them and every build is a partial cold build.
- **`incremental = false`** in `[profile.dev]`/`[profile.test]`: measured 2× faster (`sqe-core` edit 2m50 → 1m21) and it frees ~21 GB. Use `CARGO_INCREMENTAL=1` for a one-crate loop if you want it back.
- **sccache stays off locally** (`.cargo/config.toml`): it misses on the crates that actually change. It only pays off in CI.
- **`make dev-fast`** (opt-in, needs nightly): parallel frontend + cranelift, `sqe-core` edit 31-36s instead of 1m18 and cold build 2m41 instead of 4m11. Writes to `target/fast`, so it does not invalidate the stable cache. Never ship or benchmark its binaries — `cargo dev` stays the reference build.
- **Second checkout: seed its `target/`, don't share it.** `scripts/seed-target.sh <built-checkout>`, run from the new checkout, clones `target/debug` copy-on-write (20 s, no extra disk). Cargo then rebuilds only the ~75 crates downstream of `vendor/` and the workspace instead of all ~720; a first `cargo check-server` took 2m00. Each checkout keeps its own build lock, which a shared `target-dir` or `build-dir` would not.
- **Size budgets are enforced.** `cargo xtask budgets --check` (CI on every MR, pre-push, `make check-budgets`) holds lines per file (crate totals are not capped), the first-party dependency edges and the `Cargo.lock` size to `.config/budgets.json`. `--update` only lowers; raising a ceiling or adding an edge or crate is a hand edit there, justified in the MR.
- **One builder per tree.** Concurrent cargo runs (another session, `cargo audit`, a dep bump landing) serialise on the build lock and invalidate fingerprints; a dependency refresh costs one full rebuild per session.

## Integration tests

```bash
# Local only; CI has no equivalent job, so a green pipeline says nothing
# about them. Brings up its own Polaris + RustFS stack on fixed ports.
make test-integration                             # full suite
make test-integration FILTER=test_ctas_roundtrip  # one test
make test-distributed                             # coordinator + 2 workers
make test-access-control                          # Ranger access-control e2e
make test-integration-down                        # tear the stack down
```

Read the log for the result, not the task status, and compare a failure against `main` before blaming the branch.

## Git workflow

- **Never push directly to main** -- feature branch + merge request. `origin` is GitLab; use `glab`, not `gh`. The GitHub remote is a read-only mirror
- Branch prefixes: `feat/`, `fix/`, `refactor/`, `docs/`, `test/`. One logical change per MR
- Feature work uses simple branches in the main checkout, not worktrees. A second checkout is for work that must not disturb a running build (docs, a measurement, a control run); seed its `target/` first (see Build loop) and remove it afterwards
- Edit source files with the Edit tool, not sed or Python scripts
- Commit named paths only (no `commit -a`, no stash): the checkout usually holds someone's uncommitted work. Check the commit landed before pushing
- The author of an MR does not merge it; merging is the maintainer's call

## After completing work

Before committing a feature or fix, update:

1. **`README.md`** -- the roadmap checklist (the live roadmap)
2. **`docs/internal/status/YYYY-MM-DD-<branch-slug>.md`** -- new file with a `**NEXT:**` line (template in `docs/internal/status/README.md`). Never edit `nextsteps.md`: it is only a pointer, and a shared line there made every pair of open MRs conflict
3. **`changelog.d/<branch-slug>.md`** -- the changelog entry (format in `changelog.d/README.md`). Never edit `CHANGELOG.md` in an MR; `scripts/release.sh` folds the fragments in
4. **`openspec/changes/*/tasks.md`** -- check off completed tasks
5. **`benchmarks/results/`** -- commit benchmark JSON reports (see the `benchmarks` skill)
