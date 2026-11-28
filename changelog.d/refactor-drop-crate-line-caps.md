### Changed

- Size budgets no longer cap lines per crate

    `cargo xtask budgets --check` drops the per-crate line ceilings from `.config/budgets.json`. Crate line counts still appear in the `cargo xtask budgets` report. The per-file line ceilings, the exact first-party dependency edges and the `Cargo.lock` ceilings stay enforced in CI, before every push and through `make check-budgets`.
