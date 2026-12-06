**STATUS 2026-12-06: file table functions moved into `sqe-tvf` (`refactor/sqe-tvf-576`, #576).**

`read_parquet`, `read_csv`, `read_json` (with `read_json_buffer`) left `sqe-catalog` as a pure move into the new `sqe-tvf` crate, which sits above the catalog. `file_tvf_prepare` (the planning entry point) and `file_tvf_common` stay in the catalog: the catalog itself calls them. OpenSpec change: `openspec/changes/sqe-tvf-crate/`.

Profile (`scripts/compile-profile.sh`, rustc `-Ztime-passes` total, same worktree): `sqe-catalog` 53.2 / 57.0 s before, 37.7 / 37.7 s after; `sqe-tvf` 1.0 s. Downstream crates (`sqe-coordinator`, `sqe-cli`) were not profiled.

**NEXT:** the rest of #576 (grant client, `system_jdbc`, `late_materialize`, `scan_memory`) needs its own layering check; `sqe-catalog` does not build with no features (`info_schema_scope` imports the `rest`-gated `system_scope`), worth a small fix.
