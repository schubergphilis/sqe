### Fixed

- Tests: secret-store tests no longer share a directory under parallel runs

    Each test's store directory was named after the clock, which macOS reports in microseconds, so two test processes could start in the same directory and see each other's secrets. The name now carries the process id and a per-process counter. Test-only; no runtime change.
