## Context

A provider in the `AuthChain` (`sqe-auth/src/chain.rs`) validates the credential and returns an `Identity`. `Identity::into_session` (`identity_session.rs`) makes `identity.catalog_token` the session's access token. When the provider left it `None`, the caller's fallback is used instead: the Trino bearer path (`sqe-server/src/main.rs`) and MCP (`sqe-mcp/src/lib.rs`) pass the raw bearer.

The session token goes to Polaris on two routes:
- through `per_catalog::resolve_bearer` for named catalogs and discovered warehouses (`session_context.rs`, `discovery_engine.rs`);
- directly, through `SessionCatalog::for_session(config, cache, session.access_token())`, for the default catalog on the write, DDL and maintenance paths (`write_handler.rs`, `catalog_ops.rs`, `maintenance.rs`), and in the Polaris grant backend (`access_control.rs`).

A change confined to `resolve_bearer` would miss the second route, and that is the write path vending breaks. The exchange therefore replaces the catalog token on the identity, before any session exists.

Providers and their catalog token today:
- `bearer_token`, `bearer_passthrough`, `oidc_password`: the person's own token (`Some`).
- `token_exchange`: an exchanged token (`Some`).
- `client_credentials`, `client_credentials_passthrough`: a service principal's token (`Some`).
- `api_key`, `anonymous`, `mtls`, `aws_iam`: `None`.

## Goals / Non-Goals

**Goals:**
- A token that carries a person's identity never reaches the catalog unexchanged while the block is set.
- Identity, roles and groups come only from the locally validated token.
- One exchange per subject token while it and its exchanged token are valid.

**Non-Goals:**
- Exchanging service-principal tokens (`client_credentials*`), API keys, anonymous or mTLS identities. Their behaviour is unchanged.
- Changing the `token_exchange` provider or the legacy `Authenticator` path. The block requires `[[auth.providers]]`.
- Refreshing an exchanged token mid-session. A Flight session already ends at the subject token's expiry, and a new handshake exchanges again.
- Proving the `act` chain or Polaris audit naming locally. Those are identity-provider and Polaris behaviour, and the portal's live test is the gate.

## Decisions

**1. A post-step in `AuthChain`, not a provider.**
`AuthChain` holds an optional `CatalogExchanger` and, per provider, a flag that says whether that provider carries a person's token. `factory.rs` sets the flag with an exhaustive `match` on `AuthProviderConfig`: true for `bearer_token`, `bearer_passthrough` and `oidc_password`, false for the rest. When a flagged provider returns `Ok(identity)` from `authenticate` or `authenticate_oauth`, the chain exchanges `identity.catalog_token` and replaces it.
*Why:* this runs whichever provider accepted the token, so ordering in the chain cannot skip it. It also runs before `into_session`, so the raw-bearer fallback is never reached for a flagged provider.
*Alternatives:* a `CatalogAuthConfig::TokenExchange` variant in `resolve_bearer` misses the default-catalog write path. A wrapper provider around the chain cannot tell which inner provider accepted the credential.

**2. Fail closed.**
A flagged identity with no catalog token, an empty one, or a failed exchange returns `AuthError::AuthFailed`, or `AuthError::Internal` for transport errors. Both stop the chain. The exchanged token is never `None` on success.

**3. Identity from the validated token; `sub` cross-check.**
The chain keeps every identity field. The exchanged token is decoded, without verification, only to read `sub` and `exp`. If it carries a `sub` that differs from `identity.subject`, the request is refused: an identity provider that swapped the subject would otherwise run the query in Polaris as someone else while Ranger enforces for the person. An opaque exchanged token skips the check.

**4. Cache keyed on the subject token.**
Key: SHA-256 of the subject token, audience, client id and the client-secret fingerprint. It is never keyed on `sub`: two tokens of one person can carry different `act` chains or groups. The cached value holds the exchanged token and its expiry instant. TTL is the shorter of `identity.expires_at` and the exchanged expiry (`expires_in`, else the JWT `exp`), less 30 seconds. A remaining life under 30 seconds is not cached. The moka cache is bounded (10 000 entries). `identity.expires_at` is lowered to the exchanged expiry, so a session does not outlive its catalog token.

**5. The request.**
`grant_type=urn:ietf:params:oauth:grant-type:token-exchange`, `subject_token=<catalog token>`, `subject_token_type=…:access_token`, `requested_token_type=…:access_token`, `audience`, optional `scope`, with client authentication as `client_id`/`client_secret` form fields. There is no `actor_token`: the client authentication is the actor, and the identity provider nests any existing `act`. Error bodies are logged at debug only.

**6. Configuration.**
`[auth.catalog_token_exchange]` with `token_url`, `client_id`, `client_secret` (a `SecretString`) or `client_secret_file`, `audience` and `scope`. `client_secret_file` is read on every exchange, like engine credentials (#937), so a rotated secret takes effect without a restart. A `client_secret` and a `client_secret_file` set together, empty required fields, or an empty `[[auth.providers]]` are a config error at startup. `tls_skip_verify` follows `[auth]`.

## Risks / Trade-offs

- [The identity provider is unreachable] → every person's request fails until it returns. Cached exchanges keep working until they expire. This is the requested fail-closed behaviour.
- [A long Flight session] → it ends at the shorter lifetime, as before for the subject token.
- [The `sub` check is skipped on an opaque token] → acceptable. Polaris then names whoever the identity provider minted, and the portal's live test covers the CIDP shape.
