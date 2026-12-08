**STATUS 2026-12-07: test suite trimmed and hidden tests wired (`refactor/test-suite-minimal-set`, openspec test-suite-minimal-set tasks 1-2).**

A function-level review found few superseded tests (under 2%) and no tests of removed features. MR 1 drops the ~108 read duplicates and trivial tests plus 4 dead harness files, and adds gates for tests nothing ran: `make test-sqlite` (148 tests newly run, all passing locally), the hms/s3tables mount tests in `catalog-live-tests` (34 passed), and `make test-dbt` (46 passed). In CI the Rust jobs could not start: the pinned `ci-deps:main` digest is gone from the registry, which breaks main too.

**NEXT:** per-crate merge MRs (tasks 3.1-3.7); decide the Deferred rows; map the ~100 closed issues no test cites; make Spark-interop skips visible.
