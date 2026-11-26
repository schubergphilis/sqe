## Why

DataFusion 56.0.0 is out. It ships the upstream fixes that three of our
vendor patches and one planner workaround exist to carry, and every month on
55 widens the gap to the vendored iceberg-rust and to upstream fixes we want
next. The Renovate update for the DataFusion/arrow stack cannot land as
opened: it picks sqlparser 0.64 where DataFusion 56 needs 0.63, and it cannot
resolve at all while `datafusion-functions-json` has no DataFusion 56 release.

## What Changes

- Move the engine stack together: `datafusion*` 55 -> 56, `arrow*` /
  `parquet*` 59 -> 60.1, `arrow-flight` 60, `object_store` 0.13 -> 0.14.2,
  `sqlparser` 0.62 -> 0.63.
- Move the vendored `iceberg-rust` and `datafusion-iceberg` to arrow 60 /
  DataFusion 56 (re-vendor from upstream where upstream has moved, port our
  local commits on top).
- Backport `datafusion-functions-json` for DataFusion 56: vendor 0.55.6 plus
  the upstream bump (datafusion-contrib/datafusion-functions-json#152) under
  `vendor/datafusion-functions-json`, patched in via `[patch.crates-io]`.
  Dropped as soon as upstream publishes a DataFusion 56 release.
- Remove what DataFusion 56 makes obsolete:
  - `vendor/datafusion-physical-plan` (apache/datafusion#24422 is in 56.0.0)
  - `vendor/object_store` (the quick-xml fix is in object_store 0.14)
  - `vendor/zstd` (arrow 60 is on zstd 0.14), only if no other crate in the
    graph still requires zstd 0.13
  - the `EngineQueryPlanner` recursive-CTE workaround in
    `sqe-catalog/src/session_tuning.rs` (apache/datafusion#26054 is fixed in
    56.0.0); its regression test stays as a guard
- Keep, with their reasons re-stated: the `EliminateCrossJoin` copy (the
  upstream fix is not in 56.0.0) and the ROLLUP empty-input tests (upstream
  issue still open).
- Adapt to DataFusion 56 API changes: arrow `Metadata` for field and schema
  metadata, the new `LogicalPlan::MaterializedCte` variant, the deprecated
  `AggregateUDFImpl::is_nullable`, and `use_statistics_registry` now being
  ignored.
- Hold result semantics where DataFusion 56 changed defaults that SQE exposes
  with Trino semantics: mixed timezone-aware / naive timestamp comparison,
  Hive default-partition directories.
- **BREAKING (Flight SQL only):** `element_at` on a missing map key follows
  the protocol. Flight SQL returns DataFusion 56's empty list; the Trino HTTP
  endpoint keeps returning NULL. Today both return NULL because the Trino
  override is registered in every session.
- Supersedes the Renovate DataFusion/arrow stack update; that update is closed
  once this lands, not rebased.

## Capabilities

### New Capabilities

- `engine-dependency-upgrade`: the invariants an engine-stack upgrade must
  keep: one coherent version set, every vendor patch justified or removed,
  policy enforcement and Trino-endpoint results unchanged, Flight SQL
  differences listed.

### Modified Capabilities

None. No existing spec's requirements change.

## Impact

- Workspace `Cargo.toml`, `Cargo.lock`, `[patch.crates-io]`, the
  `workspace-hack` crate (hakari regenerate).
- `vendor/`: `iceberg-rust`, `datafusion-iceberg` re-vendored;
  `datafusion-functions-json` added; `datafusion-physical-plan`,
  `object_store`, `zstd` removed.
- Code: `sqe-catalog` (session tuning, puffin stats, cross-join copy),
  `sqe-planner` (stats), `sqe-policy` (plan rewriting over the new
  `LogicalPlan` variant), `sqe-trino-functions` (UDF nullability,
  `element_at`), `sqe-coordinator` (session config), and every crate touching
  arrow field metadata.
- MSRV: DataFusion 56 needs Rust 1.95; the toolchain is 1.100, no change.
- Dependency gates: `cargo deny`, `cargo audit`, the SBOM license gate and the
  reviewed-advisories list must stay green; the vendored crate needs the same
  license treatment as the other vendored crates.
