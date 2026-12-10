### Added

- `[auth.catalog_token_exchange]`: exchange a person's token for a catalog-audience token (RFC 8693) before it reaches the catalog

    A token minted for SQE (`aud=sqe`) is not accepted by a catalog that checks its own audience. With the block set, SQE exchanges the token of every identity from `bearer_token`, `bearer_passthrough` and `oidc_password` at the IdP, with the engine's client and the configured `audience`. User, groups and roles come from the validated original token; the IdP keeps the `act` chain in the exchanged one. Any refusal, transport error or exchanged token for another `sub` refuses the login, and the original token never reaches the catalog. Each exchanged token is cached per original token until either expires (minus 30 seconds), and the session ends with the exchanged token. The client secret can come from `client_secret`, `client_secret_file` (read per exchange) or `SQE_AUTH__CATALOG_TOKEN_EXCHANGE__CLIENT_SECRET`.

### Documentation

- `operations/catalogs.md`: a configured warehouse name always reads with the person's token, never the engine identity
