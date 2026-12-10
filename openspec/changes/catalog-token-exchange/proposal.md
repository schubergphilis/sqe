## Why

Under credential vending, a person holds no data access types in Polaris. Polaris refuses their own token for writes (`CREATE_TABLE_DIRECT_WITH_WRITE_DELEGATION`) and for delegated reads (`LOAD_TABLE_WITH_READ_DELEGATION`). A portal in front of SQE also hands SQE a token whose audience is `sqe` alone, and SQE forwards that token to Polaris unchanged. SQE needs a Polaris token that still names the person, so Polaris and Ranger audit the person and Ranger group policies keep applying, while vending works.

The existing `token_exchange` auth provider does not cover this. It is a catch-all at the end of the chain, so a JWT provider earlier in the chain that accepts the token wins and the raw token goes to Polaris. It takes identity from the exchanged token, not the validated one. It does not map groups. And it exchanges again on every refresh, with no cache.

## What Changes

- New optional `[auth.catalog_token_exchange]` block: `token_url`, `client_id`, `client_secret` or `client_secret_file`, `audience`, optional `scope`.
- When the block is set, the auth chain does an RFC 8693 exchange right after a provider that carries a person's token has accepted the credential. The exchanged token replaces the catalog token, so every path that talks to Polaris uses it: reads, writes, DDL, grants, MCP, Trino HTTP and Flight SQL.
- Identity, roles and groups stay those of the locally validated token. The exchanged token is never decoded for identity. If it is a JWT whose `sub` differs from the validated `sub`, SQE refuses the request.
- Fail closed: a refused or failed exchange refuses the request. SQE never falls back to the raw token or to an engine identity.
- Exchanged tokens are cached per subject token (hash of the token, audience, client and secret fingerprint). The TTL is the shorter of the subject's and the exchanged token's lifetime, less a margin. The session's expiry becomes that shorter lifetime too.
- SQE sends the subject token unchanged and authenticates as its own client. Any `act` nesting is the identity provider's to add, and SQE does not alter it.
- Docs: the configuration reference, a book section, and the sentence on configured warehouse names under engine reads.

## Capabilities

### New Capabilities
- `catalog-token-exchange`: exchange a person's validated token for a catalog-audience token, keeping their identity, failing closed and caching per subject token.

### Modified Capabilities
<!-- None: no spec in openspec/specs/ covers the auth chain. -->

## Impact

- `sqe-core`: `CatalogTokenExchangeConfig` and a field on `AuthConfig`, plus validation.
- `sqe-auth`: a new `catalog_exchange` module (client, cache), and the `AuthChain` post-step on `authenticate` and `authenticate_oauth`. `factory.rs` marks which providers carry a person's token.
- No change to the existing `token_exchange` provider, to per-catalog `[catalogs.<name>.auth]`, or to engine credentials.
- No new dependencies and no wire-format change. Without the block, behaviour is unchanged.
