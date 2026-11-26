**STATUS 2026-11-26: flaky catalog secret-rotation test fixed (`fix/auth-rotation-test-isolation`).**

`per_catalog::tests::rotation::rotated_secret_file_is_sent_on_the_next_resolve`
failed in CI with "first token is not a rotation". The rotation tracker in
`crates/sqe-auth/src/per_catalog.rs` is process-wide and keyed by (token
endpoint, client id, scope). wiremock recycles mock servers between tests, so
the three rotation tests could share an identity and inherit each other's
secret fingerprint. The test helper now gives every call its own client id.
Production code is unchanged.

**NEXT:** none; if another test starts calling `resolve_bearer` against
wiremock, give it a unique client id too.
