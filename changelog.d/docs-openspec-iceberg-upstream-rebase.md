### Changed

- Docs: plan to rebase the vendored iceberg-rust on apache main

    An OpenSpec change (`iceberg-upstream-rebase`) moves `vendor/iceberg-rust` from apache main plus a merged RisingWave branch to apache main plus a patch ledger. Capabilities apache lacks are taken from open apache pull requests first, tested against SQE's suites, and from RisingWave only where nothing upstream exists. Function and benchmark parity with main is the merge bar. No code changes yet.
