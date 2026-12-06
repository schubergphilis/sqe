**STATUS 2026-12-06: rust-toolchain.toml uses the minimal rustup profile with clippy and rustfmt (`chore/rust-toolchain-minimal-profile`).**

The pinned 1.100.1 toolchain now installs without rust-docs. On a scanned laptop, installing or removing a default-profile toolchain took about 15 minutes, mostly the docs tree. clippy and rustfmt are named so the hooks keep working. Only new installs change; an existing 1.100.1 install keeps whatever it has. Cross targets are still added by the scripts that need them.

**NEXT:** after merge, developers may run `rustup set profile minimal` so other toolchains (nightly for `make dev-fast`) install minimal too.
