### Fixed

- EXPLAIN and Hive INSERT planning errors carry a client error code

    `EXPLAIN`, `EXPLAIN ANALYZE` and `EXPLAIN FULL` on a missing table or with an unknown function, and a Hive `INSERT` / CTAS that fails to plan, came back as `EXECUTION_FAILED` (an internal error to a BI client). They now get the same code as the statement they wrap: `TABLE_NOT_FOUND`, `FUNCTION_NOT_FOUND`, `TYPE_MISMATCH` and so on. Physical-planning and Hive write failures keep DataFusion's own code, including the memory-limit codes. Messages are unchanged.
