**STATUS 2026-12-08: IdP error bodies moved from warn to debug logs (`fix/idp-error-body-debug`, #202).**

The OIDC password, provider, client-credentials, M2M, token-exchange, OAuth and Polaris token-fetch paths logged the rejected response body at `warn`. Each now logs status at `warn` and the (truncated) body at `debug`. A test in `oidc_password.rs` pins that the body is absent at warn level and present at debug. Polaris management calls (role and privilege operations) and Ranger still log bodies at `warn`; they are not token endpoints.

**NEXT:** decide whether the Polaris and Ranger management-API warn bodies get the same treatment.
