### Fixed

- Tests: the catalog client-secret rotation tests no longer fail at random

    The rotation tracker is process-wide and keyed by token endpoint, client id and scope. wiremock recycles mock servers between tests, so two tests sharing a client id could see each other's secret and report a rotation on a first resolve. Each test now uses its own client id.
