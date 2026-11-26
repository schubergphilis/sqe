### Fixed

- Tests: the integration stack and the hive-external-s3 quickstart pin RustFS 1.0.4 instead of `latest`

    RustFS 1.0.7, `latest` since 26 Nov 2026, refuses a secret key shorter than 8 bytes and exits at startup. The suites and the quickstart use the 7-byte `s3admin`, so `make test-integration` timed out waiting for RustFS.
