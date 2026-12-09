**STATUS 2026-12-09: planning error codes for EXPLAIN and Hive INSERT (`fix/planning-error-codes`).**

`SqeError::planning` already refined DataFusion's generic `Plan` error from its text (missing table, unknown function, type mismatch). EXPLAIN and the Hive INSERT path built their own message and hard-coded `ExecutionFailed`. The refinement is now `SqeErrorCode::of_planning`, and both paths use it:
- `explain.rs`: the three logical-planning sites use `of_planning`; the three physical-planning sites use `of_datafusion`.
- `hive_write.rs`: logical planning goes through `plan_err` (`of_planning`); the other write failures keep the #788 memory codes and otherwise take `of_datafusion`.

Tests:
- `sqe-core` `planning_errors_are_classified_from_the_plan_text` checks that `of_planning` and `SqeError::planning` agree.
- `test_error_classification_live` gains EXPLAIN (missing table → `TABLE_NOT_FOUND`) and EXPLAIN ANALYZE (unknown function → `FUNCTION_NOT_FOUND`). Run against the test stack: pass.
- `a_plain_insert_is_no_longer_rejected_by_the_hive_gate` now asserts `TableNotFound`. All `hive_` IT tests pass (101).

**NEXT:** none from this change. Open from earlier: rerun the Spark interop tests with a working Spark stack (`scripts/start-spark-interop.sh`).
