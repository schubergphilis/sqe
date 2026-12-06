## Context

`sqe-catalog` holds the Iceberg/Hive catalog providers, the planning entry point and, today, the file table functions. The file table functions sit at the top of the catalog's internal graph: nothing in `sqe-catalog` calls them (one doc link in `iceberg_metadata_tvf.rs`), and outside the crate only `sqe-coordinator/src/session_context.rs` and `sqe-cli/src/embedded.rs` construct them.

What the four files take from the catalog:

| Moved file | Uses from `sqe-catalog` |
|---|---|
| `read_parquet` | `file_tvf_common` (path policy, store registration, HF/Azure/GCS helpers), `file_tvf_prepare` (`PreparableTableFunction`, `PreparedProviders`), `lazy_object_store::external_store_cache_config`, `runtime_bridge::block_on_compat`, `scoped_table` |
| `read_csv` | `file_tvf_common`, `file_tvf_prepare`, `runtime_bridge`, `scoped_table`, `read_parquet` |
| `read_json` | `file_tvf_common`, `file_tvf_prepare` (`FileTableFunctions`, `plan_sql`), `scoped_table`, `read_parquet`, `read_json_buffer` |
| `read_json_buffer` | `file_tvf_common::rewrite_hf_path_in_place`, `read_json`, `scoped_table` |

## Goals / Non-Goals

**Goals:** take the four files out of `sqe-catalog` as a pure move; keep the public surface of `sqe-catalog` as small as the move allows; measure the gain with the same profile as the baseline.

**Non-Goals:** moving `file_tvf_prepare` or `file_tvf_common` (catalog infrastructure, see proposal); the other non-catalog code named in #576 (grant client, `system_jdbc`, `late_materialize`, `scan_memory`); any cleanup inside the moved files.

## Decisions

1. **`sqe-tvf` sits above `sqe-catalog`.** The alternative, a crate below it, would have to take `file_tvf_prepare` and with it `session_tuning`, `txn` and `info_schema_scope`: a redesign, not a move. Above the catalog, the crate still rebuilds on a catalog edit; the gain is the catalog's own compile time and the crates that need the catalog but not the functions.
2. **Pure move.** `git mv` the four files; inside them only `crate::<catalog module>` becomes `sqe_catalog::<catalog module>`, and references among the four stay `crate::`. Checked with `git diff -M --color-moved=zebra --color-moved-ws=allow-indentation-change`.
3. **Widen four items, nothing else.** `ScopedTable`, `ScopedTable::bind`, `inference_context`, `sdk_object_store_credentials_or_none` become `pub`; `mod scoped_table` becomes `pub mod`.
4. **Tests move with the code.** The `#[cfg(test)]` modules use only `super::*`, std, datafusion, arrow, parquet, object_store, flate2 and zip; the new crate's `[dev-dependencies]` carry what they need.
5. **Lint coverage.** `planner_entry_lint.rs` scans a fixed crate list; `sqe-tvf` joins it so direct `.sql(` / `.create_logical_plan(` calls stay forbidden in the moved code.
6. **Catalog features.** `sqe-tvf` depends on `sqe-catalog` with `default-features = false, features = ["rest"]`. With no features at all the catalog does not build (`info_schema_scope` imports the `rest`-gated `system_scope`); that is a separate issue.

## Risks / Trade-offs

- [Wider `sqe-catalog` API] -> three items, documented; the path policy and caller gate are unchanged and still run inside the moved code.
- [One more crate in the graph] -> budgets edge list and crate list updated by hand; hakari regenerated.
- [Gain smaller than the profile] -> profile again after the move on the same warm worktree; the numbers go in the MR either way.
