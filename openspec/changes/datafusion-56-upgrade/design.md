## Context

SQE is on DataFusion 55.2 / arrow 59 / object_store 0.13 / sqlparser 0.62,
with three crates patched through `[patch.crates-io]` (`object_store`,
`zstd`, `datafusion-physical-plan`) and two vendored trees (`iceberg-rust`,
`datafusion-iceberg`) built against arrow 59. Each patch carries a comment in
the workspace `Cargo.toml` naming the condition for dropping it, and all
three conditions are met by DataFusion 56.

`datafusion-functions-json` is a datafusion-contrib crate, not part of Apache
DataFusion; upstream decided (apache/datafusion#21301, closed 2026-11-19) to
keep JSON and variant out of the core. Its newest release, 0.55.6, requires
DataFusion 55. The DataFusion 56 bump is upstream PR #152: green on CI,
mergeable, unreviewed. It changes `Cargo.toml` (datafusion 56, MSRV 1.95), one
expression in `src/rewrite.rs` (unalias the operands of `->` / `->>`), and one
expected plan in its tests. SQE registers these functions in three session
builders and the Trino `json_extract` family is built on them.

## Goals / Non-Goals

**Goals:**

- One branch moves the whole stack to a single coherent version set, builds
  with one feature set, and passes the gates listed in the tasks.
- Every remaining vendor patch has a written reason and a drop condition.
- No change to policy enforcement or to results a Trino client sees.

**Non-Goals:**

- Adopting new DataFusion 56 features (skip pushdown in `scan_with_args`,
  `MaterializedCte` planning, named physical-expression decoding). Each is
  its own follow-up once the upgrade is in.
- Performance work. The benchmark run is a regression check, not a target.
- Upgrading `iceberg-rust` beyond what arrow 60 forces.

## Decisions

### Vendor `datafusion-functions-json`, do not git-pin

Vendor 0.55.6 as published plus the #152 diff under
`vendor/datafusion-functions-json`, wired with `[patch.crates-io]`, exactly
like `vendor/object_store`. The README at the top of the copy names the
upstream PR and the drop condition (a published DataFusion 56 release).

Alternatives: a git dependency on the PR's fork commit puts a personal fork
in the supply chain and trips the `cargo deny` sources gate. Waiting blocks
the whole upgrade on an unreviewed PR. Replacing the crate with our own JSON
functions is the "upstream first" opposite and far larger.

### One branch, ordered commits, not stacked MRs

The version set only compiles as a whole: arrow 60 types flow through
DataFusion, parquet, iceberg and arrow-flight. Intermediate states do not
build, so splitting into MRs would mean MRs that cannot pass CI. The branch
is ordered so each commit is reviewable on its own: (1) vendor
functions-json; (2) re-vendor iceberg trees; (3) version bump and compile
fixes; (4) removals; (5) behaviour holds; (6) docs and fragments.

### Re-vendor iceberg-rust from upstream, then port our commits

Upstream iceberg-rust main is already on arrow 60. Re-vendoring from an
upstream commit that matches DataFusion 56 and replaying our local changes is
smaller than porting arrow 60 by hand through our copy. The re-vendor follows
the existing procedure (a recorded upstream base commit; our changes as a
listed patch series). `datafusion-iceberg` follows the same path if its
upstream has moved; otherwise it is bumped in place.

### Hold Trino-visible semantics explicitly

DataFusion 56 changes three defaults that reach SQE users:

- `element_at` / `map_extract` on an absent key return `[]` instead of
  `[NULL]`. The answer depends on the protocol: Flight SQL (and ADBC, dbt,
  the CLI) follows DataFusion and returns the empty list; the Trino HTTP
  endpoint follows Trino and returns NULL. See the next decision.
- With `datafusion.execution.time_zone` set, comparisons between timezone
  aware and naive timestamps read the naive side in the session zone. Trino
  does the same, so this is a fix for us, but every place SQE sets the
  session time zone gets a test that pins the result.
- `ListingTable` reads `__HIVE_DEFAULT_PARTITION__` as NULL. That matches
  Hive and Spark. Hive external tables go through SQE's own provider; the
  Hive external tests confirm which path reads them and pin NULL.

Each hold is a test written before the bump, run on 55 and on 56. The
Flight SQL `element_at` test is the exception: it is written with the bump,
since its expected value changes.

### `element_at` semantics follow the protocol

Today the Trino function set, including the `element_at` override in
`sqe-trino-functions/src/coverage_fns.rs`, is registered in the shared
session builders (`session_tuning.rs`, `session_context.rs`, the CLI's
`embedded.rs`), so every protocol gets Trino's scalar NULL. After this change:

- Flight SQL sessions use DataFusion's `element_at` / `map_extract` and get
  `[]` for an absent key, `[NULL]` for a present key with a NULL value.
- Trino HTTP sessions keep the override and get NULL for an absent key.

The session option does not work: the two forms return different types (the
value against a list of the value), and DataFusion resolves a function's
return type without the session config. So there are two functions, both
registered in every session:

- `element_at` returns DataFusion's `map_extract` shape on a map.
- `trino_element_at` returns the value, NULL for an absent key.

The Trino front door (`WireDialect::Trino`) renames an unqualified
`element_at` call to `trino_element_at`, after the `_colN` aliasing so column
names stay the same on every protocol. The Trino adapter marks its requests
on a per-request clone of the session (`Session::with_trino_protocol`), and
the engine's front door picks the Trino dialect for a marked session, so the
rename also reaches the time-travel text the Trino server passes on raw. The
result cache keys on the marker, so a Trino and a Flight result for the same
text never share an entry. Hive and Athena view bodies are Presto SQL and go
through the Trino door, so they keep Trino semantics on every protocol, as
does a view created over Trino, which stores the renamed call.

The array form of `element_at` (1-based index, negative from the end, which
DataFusion's map function rejects) is the same in both functions, since
DataFusion has no array `element_at` to defer to. Both cast the probe key to
the map's key type, as `map_extract`'s coercion does.

Policy expressions are parsed by a plain DataFusion context and keep
DataFusion's `element_at`, as they already did on 55.

This is a user-visible change for Flight SQL clients that call `element_at`
on maps today, and it goes in the changelog.

### `use_statistics_registry` is ignored, not removed

DataFusion 56 ignores the option and deprecates the bundled statistics
providers. The statistics wrappers that feed Puffin NDV and partition stats
into join selection must be re-checked against the new
`StatisticsContext`/`partition_statistics` path. If our provider is no longer
consulted, the code moves to the new hook in this change; it is not left as
dead configuration. The config key stays accepted (and logged as ignored) so
existing deployments do not fail on startup.

### The planner workaround is removed, its test stays

The tripwire test next to the `EngineQueryPlanner` workaround already
asserts the upstream behaviour. After the bump the workaround is deleted and
the test is kept as a regression guard for recursive CTEs with MIN/MAX.

## Risks / Trade-offs

- [Upstream #152 changes before release] -> The vendored copy is replaced by
  the published crate when it appears; the drop task diffs the published
  release against the vendored copy first.
- [`->>` column names change under a cast: the alias now sits inside the
  `CAST`] -> Search the Trino compatibility and header-asserting tests for
  cast `->>` columns; update the expectations and list the change in the
  changelog as user-visible.
- [Another crate still requires zstd 0.13 (the Cargo.toml note names
  apache-avro)] -> `cargo tree -i zstd@0.13` decides it. If one remains, the
  zstd patch stays with its comment updated.
- [Policy rewriting misses the new `LogicalPlan::MaterializedCte` variant] ->
  An exhaustive match fails to compile until it handles the variant; matches
  with a wildcard arm are found by grepping for `LogicalPlan::` matches in
  `sqe-policy` and the plan walkers, and each is checked by hand. The
  access-control suite runs before merge.
- [Arrow `Metadata` type touches hundreds of metadata call sites] -> A
  mechanical change; if it is large, it lands as a separate pure-mechanical
  commit inside the branch so the review can skim it.
- [Workspace compile time] -> `scripts/compile-profile.sh` before and after;
  budgets are not raised in this change.

## Migration Plan

Deploy as a normal release. No data or catalog format change: Iceberg files
written by 55 and 56 are the same format. Rollback is the previous release.
Operators who set `datafusion.optimizer.use_statistics_registry` see a startup
log line that it is ignored.

## Open Questions

- Does any crate besides DataFusion and arrow still pin zstd 0.13
  (apache-avro 0.21 through iceberg)? Answered by the first task.
  Yes: with Arrow 60 in, `cargo tree -i zstd@0.13.4` still lists
  apache-avro 0.22 and the vendored iceberg crate. apache-avro 0.23.0
  (2026-11-17) moved to zstd 0.14, so the vendored iceberg-rust takes avro
  0.23 and zstd 0.14 as an SQE patch (`avro-0.23`), and `vendor/zstd`, its
  patch entry and its advisory ignores are removed.
- Has upstream datafusion-iceberg moved to DataFusion 56, or do we bump it in
  place? Bumped in place; the only source change is the `scan` projection
  type. The vendored iceberg-rust takes apache `6c9739191` (Bump to Arrow 60)
  on top of `b879b9626`.
- Where does the protocol marker for `element_at` live: a session config
  extension set by the Trino frontend, or protocol-specific registration?
  Neither: a front-door rename to `trino_element_at` on a session the Trino
  adapter marks (see "`element_at` semantics follow the protocol").
