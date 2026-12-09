**STATUS 2026-12-09: clippy clean on rustc 1.100 (`fix/clippy-1100-type-complexity`).**

Rust 1.100.1 made `clippy --all-targets -D warnings` fail on main: about 90 `type_complexity` hits, mostly tuple tables in test modules, and one `match_like_matches_macro`, across 16 crates. Each one is now a local `type` alias or `matches!`. There are no `#[allow]` attributes and no lint config changes. With main red, the pre-push clippy hook blocked every branch that touched one of those crates.

Gates:
- both workspace clippy commands from `scripts/pre-commit-hook.sh clippy-all`: exit 0
- `cargo check --workspace --all-targets`: exit 0
- rustfmt ratchet: passed
- `cargo test` on the touched crates: one failure, the Docker-bound `spark_harness_reads_its_own_mor_delete` (environmental; round 3 removes it)

**NEXT:** none; keep `make lint` in the toolchain-bump checklist.
