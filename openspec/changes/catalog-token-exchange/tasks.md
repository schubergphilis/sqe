## 1. Configuration

- [x] 1.1 `CatalogTokenExchangeConfig` in `sqe-core/src/config/catalog_token_exchange.rs`, an `AuthConfig::catalog_token_exchange` field, redacted `Debug`, `client_secret_value()` (file read per call)
- [x] 1.2 `AuthConfig::validate_catalog_token_exchange`, called from `build_auth_chain`; unit tests for each refusal

## 2. Exchange

- [x] 2.1 `sqe-auth/src/catalog_exchange.rs`: `CatalogExchanger` with an RFC 8693 request, `expires_in`/`exp` parsing, `sub` cross-check, and a bounded moka cache keyed on the subject-token hash, audience, client and secret fingerprint
- [x] 2.2 `AuthChain` post-step on `authenticate` and `authenticate_oauth` for flagged providers; fail closed; lower `expires_at`
- [x] 2.3 `factory.rs`: exhaustive provider flag; wire the exchanger from config

## 3. Tests

- [x] 3.1 wiremock unit tests: request form (no `actor_token`), one exchange for two authentications, separate exchanges for two tokens, refusal and transport failure fail closed, `sub` swap refused, groups kept, unflagged provider untouched, TTL capped by `expires_in`
- [x] 3.2 Config parse and validation tests

## 4. Docs and fragments

- [x] 4.1 `docs/site/book/src/deployment/configuration.md`: the `[auth.catalog_token_exchange]` block
- [x] 4.2 `docs/site/book/src/operations/catalogs.md`: under engine reads, a configured warehouse name always reads with the person's token
- [x] 4.3 Roadmap line (`development/roadmap.md`), changelog fragment, status file
