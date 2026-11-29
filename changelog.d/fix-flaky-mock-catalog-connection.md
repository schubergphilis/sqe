### Fixed

- Tests: the engine-credential catalog tests no longer fail now and then with "error sending request" to their mock catalog (#945)

    Each test dropped its mock server at the end, which freed the port. A later test's server could get the same port, and the process-wide catalog HTTP client then reused a pooled connection to the dead server. The mock servers now stay bound until the test process exits.
