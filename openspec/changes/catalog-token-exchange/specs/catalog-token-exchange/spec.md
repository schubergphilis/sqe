## ADDED Requirements

### Requirement: A person's token reaches the catalog only exchanged
When `[auth.catalog_token_exchange]` is set, a request authenticated by `bearer_token`, `bearer_passthrough` or `oidc_password` SHALL carry, as its catalog token, the token returned by an RFC 8693 exchange of the validated token for the configured audience. This SHALL hold on every entry point (Flight SQL, Trino HTTP basic and bearer, MCP) and whatever the order of providers in the chain.

#### Scenario: Bearer token over Trino HTTP
- **WHEN** a client presents a valid `aud=sqe` JWT and the exchange returns token X
- **THEN** the session's access token is X, not the presented JWT

#### Scenario: MCP OAuth
- **WHEN** an MCP request authenticates through `authenticate_oauth` with a valid JWT
- **THEN** the session's access token is the exchanged token

#### Scenario: Unflagged providers unchanged
- **WHEN** a `client_credentials` or `api_key` identity authenticates with the block set
- **THEN** no exchange request is made and its catalog token is what it was before this change

### Requirement: The exchange fails closed
A refused exchange, a transport error, an unparsable response, or a flagged identity without a catalog token SHALL fail authentication. SQE SHALL NOT fall back to the presented token or to any engine identity.

#### Scenario: Identity provider refuses
- **WHEN** the token endpoint answers 400 `invalid_grant`
- **THEN** authentication fails and no session is created

#### Scenario: Identity provider down
- **WHEN** the token endpoint is unreachable
- **THEN** authentication fails with an internal auth error

### Requirement: Identity comes from the validated token
User, roles, groups, subject, email and token binding SHALL be those the accepting provider read from the validated token. If both the presented token and the exchanged token are JWTs carrying a `sub`, and the two differ, authentication SHALL fail. The check is skipped when either token has no readable `sub`. The person's refresh token SHALL be dropped from the session, since it would mint a token for the original audience.

#### Scenario: Groups kept
- **WHEN** the validated token carries groups `[eu-analysts]` and the exchanged token carries none
- **THEN** the session's groups are `[eu-analysts]`

#### Scenario: Subject swap refused
- **WHEN** the exchanged token's `sub` is `bob` and the presented token's `sub` is `alice`
- **THEN** authentication fails

#### Scenario: Opaque presented token
- **WHEN** the presented token is opaque and the exchange succeeds
- **THEN** authentication succeeds without a `sub` comparison

### Requirement: One exchange per subject token
SQE SHALL cache exchanged tokens keyed by a hash of the subject token, audience, client and secret fingerprint. A cached entry SHALL expire no later than the shorter of the subject token's and the exchanged token's expiry, less 30 seconds. The session's expiry SHALL NOT be later than the exchanged token's.

#### Scenario: Two queries, one exchange
- **WHEN** the same JWT authenticates twice within its lifetime
- **THEN** the token endpoint receives exactly one exchange request

#### Scenario: Different tokens of one person
- **WHEN** two different JWTs with the same `sub` authenticate
- **THEN** each is exchanged once

#### Scenario: Short-lived exchanged token
- **WHEN** the exchange returns `expires_in = 300` for a subject valid for an hour
- **THEN** the session expires within 300 seconds

### Requirement: The request carries the subject unchanged
The exchange request SHALL send the validated token as `subject_token`, with the configured `audience` and optional `scope`, and authenticate as the configured client. It SHALL NOT send an `actor_token` or alter the subject token.

#### Scenario: Request form
- **WHEN** an exchange runs
- **THEN** the form holds `grant_type=urn:ietf:params:oauth:grant-type:token-exchange`, the subject token verbatim, the configured `audience` and `client_id`, and no `actor_token`

### Requirement: Configuration is validated at startup
SQE SHALL refuse to start when the block is set with an empty `token_url`, `client_id` or `audience`, with both `client_secret` and `client_secret_file`, or without `[[auth.providers]]`.

#### Scenario: Both secrets
- **WHEN** `client_secret` and `client_secret_file` are both set
- **THEN** startup fails naming `auth.catalog_token_exchange`
