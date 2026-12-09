**STATUS 2026-12-09: failure-path tests for the security edges, tier 1 (`test/error-paths`).**

`make coverage` (new) measured `make test` at 84% of lines but only about 46% of error-handling lines. Tier 1 covers the policy and auth edges, where a mishandled failure grants access or leaks: Ranger and Polaris grant backends, the Ranger policy store, the tag projector, the access control client, bearer tokens and the OIDC providers. Uncovered error lines: sqe-policy 63 -> 27, sqe-auth 64 -> 40.

The tests found three defects, fixed here:
- a Ranger bundle without `policies` parsed as empty (fail open);
- with `fallthrough_on_reject`, an IdP 5xx deferred to the next provider;
- upstream response bodies were echoed in client-facing errors (now debug log plus the JSON message field via `sqe_core::error::upstream_message`).

Gates, all exit 0:
- `cargo test -p sqe-core -p sqe-policy -p sqe-auth -p sqe-catalog`
- `cargo check --workspace --all-targets`
- clippy on those crates
- `scripts/check-test-layout.sh`
- `cargo xtask test-groups --check`

Not run: `make test-integration` and `make test-access-control`. The second covers the Ranger download path and should run before merge.

**NEXT:** tier 2, the write and commit failure paths (sqe-write `write_handler`, `catalog_ops`, `writer`; sqe-catalog txn and `writable_iceberg_catalog`), then tier 3, the query entry points (`query_handler`, `flight_sql`). Start with a coverage run that includes `make test-sqlite`.
