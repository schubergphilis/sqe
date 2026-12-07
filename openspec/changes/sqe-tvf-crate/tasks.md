## 1. Baseline

- [x] 1.1 Profile `sqe-catalog` with and without the four modules (`scripts/compile-profile.sh`, two runs each): 53.2 / 57.0 s vs 41.7 / 43.7 s

## 2. Move

- [x] 2.1 Create `crates/sqe-tvf` (manifest, `lib.rs`), add it to the workspace members
- [x] 2.2 `git mv` `read_csv.rs`, `read_json.rs`, `read_json_buffer.rs`, `read_parquet.rs` into `crates/sqe-tvf/src/`; rewrite catalog paths to `sqe_catalog::`
- [x] 2.3 Remove the module declarations from `sqe-catalog/src/lib.rs`; widen `ScopedTable`, `ScopedTable::bind`, `inference_context`, `sdk_object_store_credentials_or_none` and `mod scoped_table`; fix the doc link in `iceberg_metadata_tvf.rs`
- [x] 2.4 Point `sqe-coordinator/src/session_context.rs` and `sqe-cli/src/embedded.rs` at `sqe_tvf::`; add the dependency to both manifests
- [x] 2.5 Add `sqe-tvf` to the planner-entry lint's scanned crates
- [x] 2.6 Regenerate workspace-hack (hakari, no change); add the crate and its edges to `.config/budgets.json`

## 3. Gate

- [x] 3.1 `cargo check-server`, `cargo dev`, clippy `-D warnings` on the touched crates (lib and tests)
- [x] 3.2 `cargo test -p sqe-tvf` (72, as before), `cargo test -p sqe-catalog --lib` (864), the planner-entry lint test
- [x] 3.3 `cargo xtask budgets --check`, `cargo hakari generate --diff`, `make deps-check`
- [x] 3.4 Pure-move check: the changed lines in the moved files are path rewrites, one import reorder and rustfmt (the commit hook formats a moved file as new; `read_json.rs` tests reflow)

## 4. Measure

- [x] 4.1 Profile after the move on the same worktree: `sqe-catalog` 37.7 / 37.7 s, `sqe-tvf` 1.0 s
