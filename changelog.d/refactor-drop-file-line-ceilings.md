### Changed

- Size budgets no longer cap lines per source file

    `cargo xtask budgets --check` drops the 3,000-line default and the 21 recorded per-file ceilings from `.config/budgets.json`. The `cargo xtask budgets` report lists the twenty largest source files instead. The exact first-party dependency edges and the `Cargo.lock` ceilings stay enforced in CI, before every push and through `make check-budgets`.
