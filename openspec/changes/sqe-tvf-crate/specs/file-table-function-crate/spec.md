## ADDED Requirements

### Requirement: File table functions live in their own crate
The `read_parquet`, `read_csv` and `read_json` table functions SHALL be defined in the `sqe-tvf` crate. `sqe-catalog` SHALL NOT contain them and SHALL NOT depend on `sqe-tvf`.

#### Scenario: Catalog builds without the functions
- **WHEN** `sqe-catalog` is compiled on its own
- **THEN** none of `read_csv`, `read_json`, `read_json_buffer` or `read_parquet` is part of it

#### Scenario: Registration sites use the new crate
- **WHEN** the coordinator session context and the embedded CLI register file table functions
- **THEN** they construct them from `sqe_tvf::`

### Requirement: The move changes no behaviour
The SQL surface, argument parsing, path policy (`enforce_tvf_path_policy`), caller checks (`TvfCaller`) and the per-statement provider preparation SHALL behave as before the move. The unit tests of the moved modules SHALL pass unchanged in the new crate.

#### Scenario: Path policy still applies
- **GIVEN** a path the configured TVF path policy refuses
- **WHEN** `read_parquet`, `read_csv` or `read_json` is called with it
- **THEN** the call is refused with the same error as before the move

#### Scenario: Moved tests pass
- **WHEN** `cargo test -p sqe-tvf` runs
- **THEN** every test that ran in `sqe-catalog` for the four modules runs and passes

### Requirement: Planner calls in the moved code go through the entry point
The planner-entry lint SHALL scan `sqe-tvf`, so a direct `.sql(..)` or `.create_logical_plan(..)` call in its production code fails the lint.

#### Scenario: Lint covers the new crate
- **WHEN** the lint test runs
- **THEN** `crates/sqe-tvf/src` is among the scanned trees

### Requirement: The catalog's public surface widens only as needed
Only `scoped_table::ScopedTable`, `ScopedTable::bind`, `scoped_table::inference_context`, `file_tvf_common::sdk_object_store_credentials_or_none` and the `scoped_table` module SHALL change from crate-private to public for this move, unless the change lists any further item with its reason.

#### Scenario: Review of visibility changes
- **WHEN** the diff of `crates/sqe-catalog/src` is read
- **THEN** its only non-move changes are the removed module declarations and the listed visibility changes
