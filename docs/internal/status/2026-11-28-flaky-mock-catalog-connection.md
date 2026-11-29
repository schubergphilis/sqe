**STATUS 2026-11-28: engine-credential tests keep their mock ports (#945) (`fix/flaky-mock-catalog-connection`).**

`engine_credential_keyed_table_is_refused_for_writes` failed once on CI (and passed on retry) with "error sending request" to `127.0.0.1` in its setup `load_table`. The `cargo test` lib binary runs every test of the crate in one process, each `#[tokio::test]` on its own runtime, and they all share `SHARED_HTTP_CLIENTS`. A test that drops its `MockServer` frees the port. When the OS hands that port to the next test's server, the shared client may check out the earlier test's pooled connection for the same `host:port`; its driving task died with the earlier runtime, so the send fails. The REST catalog cache, keyed by URL and token, can hand over a stale client the same way.

The tests in `rest_catalog/engine_credentials.rs` now get their server from `fresh_server()`, which leaks it: the port stays bound until the process exits, so no two tests in one process share a URL. Test code only.

Not reproduced locally: the failure needs the OS to recycle a port between two tests, which a macOS run does not force. The diagnosis matches the earlier `tests/it` cross-talk, fixed there with `common::mock_server()` and per-test tokens.

**NEXT:** the other lib-test files in `sqe-catalog` that start bare `MockServer`s (`rest_catalog.rs`, `info_schema.rs`, `catalog_provider.rs`, `config_probe.rs`, `catalog_properties.rs`) can take the same helper if they flake.
