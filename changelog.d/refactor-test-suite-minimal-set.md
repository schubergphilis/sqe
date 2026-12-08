### Changed

- Trim superseded tests and run the tests no gate ran (openspec `test-suite-minimal-set`)

    About 108 test functions and 4 harness files are removed. Each was a read copy of a surviving test, asserted nothing about SQE code, or was run by no gate. New `make test-sqlite` target and CI job run the `test-sqlite` tests of sqe-coordinator and sqe-write (148 tests that were compiled out everywhere; the run also repeats the crates' ordinary tests). The `catalog-live-tests` job now also runs the sqe-catalog `hms`/`s3tables` mount tests. New `make test-dbt` target and CI job run the dbt-sqe adapter pytest suite.
