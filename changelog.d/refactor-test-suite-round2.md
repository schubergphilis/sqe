### Changed

- Fold same-shape tests into table tests and drop subsumed tests, round 2 (openspec `test-suite-minimal-set`)

    Test functions under `crates/` go from 7,862 to 5,987. 184 tests are dropped because a surviving test asserts the same or more, or because they test only DataFusion, arrow or iceberg-rust; each row with its survivor is in `round2-drops.tsv`. Families that differed only in input are now table tests: every input row survives, labelled with the original test name and keeping its issue number. Docker-backed integration tests are unchanged.
