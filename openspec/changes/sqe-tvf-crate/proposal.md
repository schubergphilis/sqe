## Why

`sqe-catalog` still carries code that is not catalog code, so every edit to it recompiles more than it needs to and every catalog rebuild pays for it (#576). The file table functions `read_parquet`, `read_csv` and `read_json` are the largest piece that can leave as a pure move: about 3,300 lines in four files, used outside the crate only where the coordinator and the embedded CLI register them.

A profile of `sqe-catalog` alone (`scripts/compile-profile.sh`, rustc `-Ztime-passes` total, two runs each) measured 53.2 s / 57.0 s with the four modules and 41.7 s / 43.7 s without them: about 12 s, or 22 %, off every catalog rebuild. An edit to one of the four files would also stop recompiling `sqe-write` and `sqe-worker`, which depend on the catalog but not on the table functions.

The issue's first plan, a crate that depends on `sqe-core` only, does not hold. Two of the six `file_tvf_*` / `read_*` files are catalog infrastructure: `file_tvf_prepare` is the shared planning entry point (`plan_sql`, `create_logical_plan`) used by schema providers, the REST catalog, Hive, information_schema and the write path, and `file_tvf_common` builds the S3 stores that `mount` and `lazy_object_store` use. Both stay in `sqe-catalog`.

## What Changes

- New workspace crate `sqe-tvf` that depends on `sqe-catalog` and `sqe-core`, holding `read_csv`, `read_json`, `read_json_buffer` and `read_parquet`, moved without rewriting.
- `sqe-coordinator` and `sqe-cli` register the functions from `sqe_tvf::` instead of `sqe_catalog::`.
- Four `sqe-catalog` items the moved code uses go from `pub(crate)` to `pub`: `scoped_table::ScopedTable` and its `bind`, `scoped_table::inference_context` and `file_tvf_common::sdk_object_store_credentials_or_none`, with the `scoped_table` module made public. Nothing else widens.
- `sqe-tvf` takes `sqe-catalog` with `default-features = false, features = ["rest"]`, so it does not force the catalog's backend set on the binaries (`rest` is the smallest set the catalog builds with today).
- `zip` and `flate2` move from `sqe-catalog`'s dependencies to `sqe-tvf`'s.
- `.config/budgets.json` gains the crate and its first-party edges (hand edit, approved by the maintainer). The planner-entry lint scans the new crate.
- No behaviour change: same SQL surface, same path policy, same caller checks.

## Capabilities

### New Capabilities
- `file-table-function-crate`: where the file table functions live and which invariants the move keeps.

### Modified Capabilities

## Impact

- Code: `crates/sqe-tvf/` (new), `crates/sqe-catalog/src/{lib.rs,scoped_table.rs,file_tvf_common.rs}`, `crates/sqe-coordinator/src/session_context.rs`, `crates/sqe-cli/src/embedded.rs`, the two crates' manifests, workspace `Cargo.toml`, `workspace-hack`, `crates/sqe-coordinator/src/planner_entry_lint.rs`.
- Build: one more crate in the graph; `.config/budgets.json` edges.
- Security: the widened items are the per-statement scoped table and its inference context. They stay behind the same path policy check (`enforce_tvf_path_policy`) and caller gate; only their Rust visibility changes.
