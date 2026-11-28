### Fixed

- Engine-credential unit tests no longer fail at random

    The `rest_catalog::engine_credentials` tests took their mock catalogs from wiremock's server pool, so a test could get the URL an earlier test had used. The REST client cache and the per-user circuit breakers are process-wide and keyed by that URL, so the test inherited a stale client or an open breaker and failed before its credential fetch. The tests now start unpooled servers. Test-only change.
