### Changed

- `rust-toolchain.toml` installs the minimal rustup profile plus clippy and rustfmt

    A toolchain that rustup installs for this repository no longer brings rust-docs (about 45,000 files), which made installs and removals slow and took disk on every developer machine and CI image. clippy and rustfmt are listed as components, so the pre-commit and pre-push hooks still find them. Toolchains already installed are unchanged; the profile applies on the next install.
