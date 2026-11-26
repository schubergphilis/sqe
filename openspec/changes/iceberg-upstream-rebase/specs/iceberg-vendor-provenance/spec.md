## ADDED Requirements

### Requirement: The vendored iceberg-rust is based on apache main
`vendor/iceberg-rust` SHALL be built from one recorded apache/iceberg-rust
commit plus a listed set of patches, and SHALL NOT merge another fork's
branch wholesale.

#### Scenario: Base is recorded
- **WHEN** the vendor README is read
- **THEN** it names the apache commit the tree is built from and the date

#### Scenario: No fork merge layer
- **WHEN** the vendored tree is compared with its recorded apache base
- **THEN** every difference belongs to a patch listed in the ledger

### Requirement: Carried code prefers upstream
For each capability SQE uses that apache main lacks, the vendored tree SHALL
carry an open apache pull request when one exists and passes SQE's suites,
and SHALL carry another fork's code only when no upstream pull request
exists or the upstream one fails a suite that cannot be fixed in the patch.

#### Scenario: Upstream pull request preferred
- **WHEN** a capability has an open apache pull request
- **THEN** the ledger entry for that capability names the pull request and
  its head commit, or names the failing test that made the fallback necessary

#### Scenario: Fork code justified
- **WHEN** the ledger lists code from RisingWave or another fork
- **THEN** the entry states that no apache pull request covers it, or which
  test the apache pull request failed

### Requirement: Every carried patch has a drop condition
The vendor README SHALL list every carried patch with its source (apache PR,
fork commit, or SQE), the reason, and the condition that removes it.

#### Scenario: Upstream merge drops the patch
- **WHEN** an apache pull request in the ledger merges and the base moves
  past it
- **THEN** the patch is removed in that re-vendor, after diffing the merged
  code against the carried copy

### Requirement: A re-vendor keeps function and performance
A re-vendor SHALL NOT merge unless the write, compaction, interop and
access-control suites pass and the benchmark comparison against the previous
main shows no regression beyond run-to-run noise.

#### Scenario: Suites pass on the new base
- **WHEN** the re-vendored branch runs `make test-integration`,
  `make test-access-control`, the compaction tests and the Spark, Snowflake
  and Databricks interop suites
- **THEN** every test passes, with no test removed or ignored by the change

#### Scenario: Benchmarks hold
- **WHEN** TPC-H and TPC-DS SF1 and the write and compaction benchmarks run
  on the branch and on main on the same machine
- **THEN** the results are committed under `benchmarks/results/` and no query
  or write is slower beyond noise
