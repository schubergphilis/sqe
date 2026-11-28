**STATUS 2026-11-28: secret-store test directories are unique per process and call (`fix/secret-test-temp-dir`).**

`sqe-core` secret tests named their store directory after `SystemTime` nanoseconds. On macOS the clock has microsecond resolution and nextest runs each test in its own process, so `persist_drop_removes_secret_from_snapshot` sometimes shared a directory with another test and saw its secrets (seen once in the DataFusion 56 gate, also on main). The directory name now adds the process id and a per-process counter, and `create_dir` fails instead of reusing an existing directory. `cargo nextest run -p sqe-core secret::` 20/20 on four consecutive runs.

**NEXT:** unchanged
