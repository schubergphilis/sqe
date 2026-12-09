### Security

- Spill directory is owner-only, per-process and locked; orphaned spill data is swept (#757)

    The coordinator and the worker now create `spill_dir` with mode 0700 and point DataFusion at a private `sqe-<pid>-<nonce>` subdirectory (also 0700) of it. DataFusion's own `datafusion-*` directory is created with the umask, so other local users could list spill file names and sizes under the shared `/tmp` default. A `spill_dir` owned by another user now fails startup instead of being used. Each subdirectory is guarded by an exclusive lock held for the life of the process; at startup, subdirectories whose lock is free (left by a crashed or killed process) are removed, while those of live sibling processes sharing the `spill_dir` are left alone. Legacy `datafusion-*` directories directly in `spill_dir` (written by older versions) are removed after 24 hours.
