## 1. Inventory

- [ ] 1.1 List every iceberg-rust API SQE calls (transaction actions, writers, scan builders, catalog extensions) and map each to merged apache code, an open apache PR, RisingWave, or an SQE patch; record the table in design.md
- [ ] 1.2 Diff the current vendor tree against apache `119fad92c` and assign every hunk to a ledger entry; nothing unassigned
- [ ] 1.3 Capture the baseline on main: TPC-H and TPC-DS SF1, write and compaction benchmarks, committed under `benchmarks/results/`

## 2. New base

- [ ] 2.1 Vendor apache `b879b9626` (last arrow 59 commit) unmodified; record it in the README
- [ ] 2.2 Re-apply the SQE patch families; drop those the base covers (geospatial writer, read-fix backports, vended credentials by prefix after a diff)
- [ ] 2.3 Point `vendor/datafusion-iceberg` at the new tree; its SQE patches stay

## 3. Upstream pull requests first

- [ ] 3.1 Apply #2203 (row delta); run the row-level write suites
- [ ] 3.2 Apply #3564 (merging snapshot producer, manifest filter), then #3300 (overwrite) on top; run the overwrite and DELETE / UPDATE / MERGE suites
- [ ] 3.3 `rewrite_files` from the #3564 stack or #3046 rebased on it; run compaction and the conflict tests
- [ ] 3.4 Apply #2543 (rewrite manifests); run manifest compaction tests
- [ ] 3.5 Apply #3769 (retry on 401/419) and drop SQE's refresh-after-401 patch if the auth tests pass
- [ ] 3.6 Apply #3590 and #3537 (position-delete statistics and file bound) if they still apply cleanly
- [ ] 3.7 For each PR that fails a suite: fix it in the patch and offer the fix on the PR, or fall back to RisingWave for that capability and record the failing test in the ledger

## 4. RisingWave only where missing

- [ ] 4.1 Port the deletion-vector writer, remove orphan files and remove dangling delete files onto #3564's snapshot producer
- [ ] 4.2 Port RisingWave fixes that apply to code we keep (#262, #265, #273; #202 once merged)
- [ ] 4.3 Decide `TaskWriter`: the `datafusion-iceberg` copy if it covers SQE's use, else RisingWave's

## 5. SQE call sites

- [ ] 5.1 Move SQE's write and maintenance call sites to the upstream PR builders; a thin `sqe-catalog` adapter where one shape repeats
- [ ] 5.2 `cargo check-server`, then the release check without tests and the feature-gated test targets

## 6. Parity gate

- [ ] 6.1 Unit tests, clippy with the CI feature set, `cargo xtask budgets --check` (no ceiling raised)
- [ ] 6.2 `make test-integration`, `make test-distributed`, `make test-access-control`; `down -v` after each
- [ ] 6.3 Spark, Snowflake and Databricks interop suites; compaction tests
- [ ] 6.4 Benchmarks against the 1.3 baseline; carry a RisingWave performance commit (#255, #178, #263) only where the gap is beyond noise

## 7. Close out

- [ ] 7.1 Rewrite the vendor README: base, patch ledger (source, reason, drop condition), the re-vendor recipe
- [ ] 7.2 Offer the SQE read-path patches upstream, one PR each; link them in the ledger
- [ ] 7.3 README roadmap, `docs/internal/status/` fragment with a NEXT line, `changelog.d/` fragment
