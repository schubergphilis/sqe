### Security

- A Ranger policy bundle without a `policies` list is refused instead of read as empty

    A 200 response from Ranger whose JSON lacked the `policies` key (top level
    or under `tagPolicies`) parsed as a bundle with no masks and no row
    filters, so every column read unmasked. The field is now required; such a
    response fails the policy download like any other malformed answer.

- A 5xx from the identity provider stops the auth chain

    With `fallthrough_on_reject`, the OIDC password and client-credentials
    providers treated any non-2xx token response as "not my credentials" and
    let the next provider try. An IdP outage now returns an internal error and
    stops the chain, as connection failures already did. A 4xx still defers.

- Upstream error bodies stay out of client-facing errors

    Ranger policy writes, grant mutations, tag projection and the access
    control client returned the raw upstream response body in the error
    text. The body now goes to the debug log; the client sees the HTTP status
    and, when the body is JSON, its message field (capped at 200 characters,
    control characters dropped).

### Added

- `make coverage`: line coverage of `make test` via cargo-llvm-cov, written to `target/coverage/lcov.info`

    Failure-path tests for the Ranger and Polaris grant backends, the Ranger
    policy store, the tag projector, the access control client and the OIDC
    providers (IdP errors, malformed answers, timeouts, refused connections).
