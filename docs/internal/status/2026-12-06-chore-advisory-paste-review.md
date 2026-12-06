**STATUS 2026-12-06: `paste` advisory re-accepted until 2027-03-06 (`chore/advisory-paste-review`).**

RUSTSEC-2024-0436 was due for review on 2026-12-25. `cargo tree -i paste` shows one path: `datafusion-functions-json` (vendored). Its 0.56.0 release still depends on `paste`, so moving to it does not clear the advisory. The upstream change that drops `paste` from the crate is datafusion-contrib/datafusion-functions-json#156. The ignore entries in `deny.toml` and `.cargo/audit.toml` move to 2027-03-06.

**NEXT:** when a datafusion-functions-json release carries #156, move to it, drop the vendored copy and remove both ignore entries.
