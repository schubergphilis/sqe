**STATUS 2026-11-28: per-crate line ceilings removed from the size budgets (`refactor/drop-crate-line-caps`).**

Owner decision: the per-crate line ceilings go. Nearly every feature raised one by hand in its own MR, and two open MRs editing the same ceiling conflicted. `CrateBudget` keeps only its `deps`; the 26 `lines` entries are gone from `.config/budgets.json` (the struct still denies unknown fields, so a stale `lines` key fails the parse). `evaluate` and `tighten` no longer read crate lines, and the report prints lines, deps and rebuild fan-out without a ceiling column. Still enforced by the same `cargo xtask budgets --check` (CI, pre-push hook, `make check-budgets`): the per-file line ceilings and the 3,000-line default, the exact first-party edge list per crate, and the `Cargo.lock` package and duplicate-name ceilings. Book page `development/crates.md`, `CLAUDE.md`, the Makefile help line and the CI script comment are updated to match.

**NEXT:** none for this change.
