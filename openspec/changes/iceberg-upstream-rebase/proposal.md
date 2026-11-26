## Why

The vendored `iceberg-rust` is three layers: apache main from 2026-09-24, the
RisingWave `dev_rebase_main_20260807` branch merged on top for the row-level
write stack, then SQE's own patches. The RisingWave branch is on arrow 58 /
DataFusion 54, behind us, so every engine upgrade means porting their whole
tree forward ourselves. Apache main is 181 commits ahead of our base, is on
arrow 60, and now has open pull requests for most of the write stack we took
from RisingWave. Rebasing on apache and taking those pull requests is the
smallest fork we can carry without losing function or speed.

## What Changes

- Re-vendor `vendor/iceberg-rust` from apache main at the last commit before
  its arrow 60 bump (`b879b9626`, arrow 59), so the move happens on DataFusion
  55 and the DataFusion 56 upgrade only steps 31 commits forward.
- Stop merging the RisingWave branch. For each capability SQE uses, take it
  in this order of preference:
  1. merged apache code;
  2. an open apache pull request, applied as a patch and tested against SQE's
     suites before it is accepted;
  3. the RisingWave implementation, only where apache has neither.
- Every carried patch is listed in the vendor README with its source (apache
  PR, RisingWave commit, or SQE), the reason, and its drop condition.
- Drop SQE patches and backports that apache main now contains (the
  geospatial writer, the read-fix backport rounds, vended credentials by
  prefix once diffed).
- Hold function and performance level: the write, compaction, interop and
  access-control suites and the TPC-H / TPC-DS / write benchmarks are compared
  against the current main before merge.
- Offer SQE's own read-path patches upstream, one pull request each.

## Capabilities

### New Capabilities

- `iceberg-vendor-provenance`: how the vendored iceberg trees are built (base,
  the source order for carried code, the patch ledger) and the parity bar a
  re-vendor must meet.

### Modified Capabilities

None.

## Impact

- `vendor/iceberg-rust` (re-vendored), its README patch ledger.
- `vendor/datafusion-iceberg`: path dependencies only; its SQE patches stay.
- SQE call sites of the write actions where an apache pull request's API
  differs from RisingWave's (`sqe-catalog`, `sqe-coordinator` write and
  maintenance paths).
- No user-visible change intended; any result or performance difference is a
  defect of the re-vendor.
- Prerequisite for `datafusion-56-upgrade` tasks 1.2, 1.3 and 3.
