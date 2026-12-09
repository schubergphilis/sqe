## ADDED Requirements

### Requirement: Every compiled-out test has a gate

A test that a cargo feature, a `cfg` or an environment guard hides from `cargo test --workspace` SHALL be run by a named Makefile target or CI job. Otherwise it SHALL be removed.

#### Scenario: feature-gated test
- **WHEN** a test file or test carries `#[cfg(feature = "<f>")]` and `<f>` is not enabled in the workspace build
- **THEN** a Makefile target or CI job passes `--features <f>` and runs that test

#### Scenario: env-guarded test
- **WHEN** a test returns early unless an environment variable is set
- **THEN** a Makefile target, script or CI job sets that variable, or the test is removed

### Requirement: Every referenced issue keeps a test

Every GitLab issue number (`#NNN`) that a test cites in its name, its comment or the subject of the commit that added it SHALL be cited by at least one surviving test after any removal or merge.

#### Scenario: dropping the last test for an issue
- **WHEN** a test is the only one citing an issue
- **THEN** it is kept, unless the code it tests was removed

#### Scenario: merging into a table-driven test
- **WHEN** near-identical tests are folded into one table-driven test
- **THEN** every input row is kept, and a row that came from an issue-tagged test keeps the issue number in a comment on the row

### Requirement: Removal needs read evidence

A test SHALL be removed only with one of these evidence types:
- `removed-feature`: the code it tests no longer exists;
- `duplicate-of <test>`: both tests were read and assert the same thing on the same input class;
- `subsumed-by <test>`: both tests were read, and the survivor runs the same code path with the same or stricter assertions;
- `upstream-only`: it exercises only DataFusion, arrow or iceberg-rust behaviour and no SQE code;
- `no-gate`: nothing runs it and a gate is not worth adding;
- `trivial`: it asserts nothing about SQE code, such as a literal compared with itself, an empty body or an upstream builder only.

#### Scenario: security test
- **WHEN** the test covers policy rewriting, row filters, masks, leakproof guards, access control, authentication, tokens, secrets or information_schema leakage
- **THEN** it is removed only with `duplicate-of` evidence that was read, never with `trivial`, `subsumed-by`, `upstream-only` or inferred evidence

#### Scenario: unit test duplicating an integration test
- **WHEN** a unit test asserts what a Docker-backed `#[ignore]` integration test also asserts
- **THEN** the unit test is kept: it is the cheap guard that runs in CI
