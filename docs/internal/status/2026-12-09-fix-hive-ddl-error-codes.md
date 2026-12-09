**STATUS 2026-12-09: Hive DDL errors carry specific codes (`fix/hive-ddl-error-codes`).**

`HiveError::code()` maps each variant to an `SqeErrorCode`, and `From<HiveError> for SqeError` uses it. `hive_ddl_handler.rs` converts through it instead of wrapping everything as `ExecutionFailed`. Every deny-all "table not found" site now builds its error from `HiveError::NotFound`, so a denied table matches a missing one in both code and message. This is pinned by `a_denied_hive_table_errors_exactly_like_a_missing_one`. `Validation` stays `ExecutionFailed` because it also covers corrupt manifests. `DROP TABLE IF EXISTS` still matches the "table not found" text.

Gate:
- `cargo test -p sqe-coordinator --test it hive`: 102 passed; with `--ignored`, 7 passed.
- `cargo test -p sqe-catalog hive`: 49 and 146 passed.
- Clippy on both crates (lib): clean.

**NEXT:** after the query-error-paths MR merges, give Hive insert/CTAS planning errors and EXPLAIN planning errors the DataFusion-derived code (`of_datafusion`).
