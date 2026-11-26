## ADDED Requirements

### Requirement: One coherent engine version set
The workspace SHALL resolve exactly one major version each of `datafusion`,
`arrow`, `parquet`, `object_store` and `sqlparser`, and those versions SHALL
be the ones DataFusion itself depends on.

#### Scenario: Single DataFusion and arrow in the lock file
- **WHEN** `cargo tree -d` runs over the workspace
- **THEN** no second major version of `datafusion*`, `arrow*`, `parquet*`,
  `object_store` or `sqlparser` appears

#### Scenario: sqlparser matches DataFusion
- **WHEN** the workspace `sqlparser` version is compared with the version
  `datafusion-sql` 56 requires
- **THEN** they are the same minor version (0.63)

### Requirement: Every vendor patch is justified
Every entry in `[patch.crates-io]` and every vendored crate SHALL carry a
written reason and a drop condition, and a patch whose drop condition is met
SHALL be removed in the same change that meets it.

#### Scenario: Obsolete patches are gone after the upgrade
- **WHEN** the upgrade is complete
- **THEN** `vendor/datafusion-physical-plan` and `vendor/object_store` are
  removed, and `vendor/zstd` is removed unless a crate in the graph still
  requires zstd 0.13, in which case its comment names that crate

#### Scenario: The functions-json backport names its exit
- **WHEN** `vendor/datafusion-functions-json` is present
- **THEN** its README names the upstream change it carries and states that
  the copy is dropped once a release for DataFusion 56 is published

### Requirement: Policy enforcement is unchanged by the upgrade
Row filters, column masks and column restriction SHALL produce the same
results before and after the upgrade, including for plans that use logical
plan variants added by the new DataFusion version.

#### Scenario: Access-control suite passes on the new stack
- **WHEN** `make test-access-control` runs on the upgraded branch
- **THEN** every test passes, with no test removed or ignored by the change

#### Scenario: New plan variant cannot bypass policy rewriting
- **WHEN** a query plans to a `LogicalPlan::MaterializedCte` over a table with
  a row filter or column mask
- **THEN** the filter and mask apply to the rows the CTE reads

### Requirement: Trino-visible results are held across the upgrade
Functions and comparisons that SQE exposes with Trino semantics SHALL return
the same results over the Trino endpoint after the upgrade, even where
DataFusion changed its own default. Flight SQL SHALL follow DataFusion's
semantics where they differ from Trino's, and each such difference SHALL be
listed in the changelog.

#### Scenario: element_at on a missing map key over the Trino endpoint
- **WHEN** `SELECT element_at(MAP(ARRAY['a'], ARRAY[1]), 'missing')` runs
  through the Trino HTTP endpoint
- **THEN** the result is NULL

#### Scenario: element_at on a missing map key over Flight SQL
- **WHEN** the same lookup runs through Flight SQL
- **THEN** the result is an empty list, following DataFusion, and a present
  key with a NULL value returns a one-element list holding NULL

#### Scenario: element_at on an array is the same on both protocols
- **WHEN** `element_at(ARRAY[10, 20, 30], 2)` runs through either endpoint
- **THEN** the result is 20

#### Scenario: Mixed timezone-aware and naive timestamp comparison
- **WHEN** a session time zone is set and a query compares a timezone-aware
  timestamp with a naive one
- **THEN** the naive operand is read in the session time zone, matching
  Trino, and a test pins the result

#### Scenario: Hive default partition reads as NULL
- **WHEN** a Hive external table has a partition directory named
  `__HIVE_DEFAULT_PARTITION__`
- **THEN** its partition column reads as NULL

#### Scenario: JSON arrow operators keep working
- **WHEN** a query uses `->`, `->>` or the `json_get*` functions on the
  upgraded stack
- **THEN** the results equal those on the previous stack, and any changed
  output column name is listed in the changelog

### Requirement: Removed workarounds keep their regression tests
When an upstream fix replaces an SQE workaround, the workaround SHALL be
deleted and the test that demonstrated the bug SHALL stay.

#### Scenario: Recursive CTE planner workaround removed
- **WHEN** the `EngineQueryPlanner` workaround for the recursive-CTE MIN/MAX
  bug is deleted
- **THEN** the recursive-CTE test still runs and passes against DataFusion's
  own planner
