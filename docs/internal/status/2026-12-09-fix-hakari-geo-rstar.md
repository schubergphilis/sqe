**STATUS 2026-12-09: workspace-hack regenerated after the rust minor/patch update (`fix/hakari-geo-rstar`).**

Commit 7ebd1b2e8 (rust minor/patch update) left `crates/workspace-hack/Cargo.toml` pinning `geo-types` to `rstar_0_12` while the graph had moved to `rstar_0_14`, so `cargo hakari generate --diff` (the pre-commit and CI drift check) failed on main. `cargo hakari generate` fixes it; the lockfile loses the duplicate `rstar 0.12` and `heapless`.

**NEXT:** unchanged.
