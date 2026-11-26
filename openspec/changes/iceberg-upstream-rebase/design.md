## Context

SQE calls these iceberg-rust write and maintenance APIs today: `fast_append`,
`rewrite_files`, `overwrite_files`, `row_delta`, `rewrite_manifests`,
`expire_snapshots`, `remove_orphan_files`, `replace_sort_order`, the
`ReplaceTableShapeAction` (SQE), the deletion-vector and position-delete
writers, and `TaskWriter`. Most of the write stack came from RisingWave.

State of each upstream source on 2026-11-26:

| Capability | apache main | apache open PR | RisingWave |
|---|---|---|---|
| fast append | merged (#3474 snapshot producer) | | yes |
| expire snapshots | merged | #3038 unreferenced files | yes |
| position-delete writer | merged (#2986, #3230) | #3590 full stats, #3537 file bound | yes |
| row delta | no | #2203 (approved once, active) | yes |
| merging snapshot producer, manifest filter | no | #3564 (active, changes requested) | yes |
| rewrite files | no | #3046 (stale), or on top of #3564 | yes |
| overwrite | no | #3300 (stacks on #3564) | yes |
| rewrite manifests | no | #2543 (changes requested) | yes |
| deletion-vector writer | no | none | yes |
| remove orphan files | no | none | yes |
| remove dangling delete files | no | none | yes (#168) |
| refresh after 401 | no | #3769 | SQE patch |
| geospatial writer | merged (#3342) | | SQE patch |
| concurrent manifest parse | merged (#3670) | | parallel manifest IO (#255) |

`TaskWriter` moved to `datafusion-iceberg` upstream; SQE's use of it is
checked against that crate.

## Goals / Non-Goals

**Goals:**

- Base on apache main; no wholesale merge of another fork.
- Prefer upstream pull requests over fork code, accepted only after SQE's
  suites pass on them.
- No loss of function or performance against the current main.
- A patch ledger that shows exactly what we carry and when each item goes.

**Non-Goals:**

- Arrow 60 / DataFusion 56: that is `datafusion-56-upgrade`, which follows.
- New iceberg features beyond what SQE uses today.
- Rewriting RisingWave code into apache's shape where apache has no PR.

## Decisions

### Base at the last arrow 59 commit of apache main

`b879b9626` is the parent of apache's arrow 60 bump (#3257). It carries 146
of the 181 commits we are behind, builds against DataFusion 55, and leaves
the DataFusion 56 upgrade a 31-commit step to `90e454aa5`, the commit
apache's `datafusion-iceberg` pins. Alternative: re-vendor at arrow 60 inside
the DataFusion 56 branch. Rejected: it puts our riskiest change (the write
path) and the engine bump in one diff with no stable stack to compare to.

### Source order: merged, then upstream PR, then RisingWave

An upstream pull request is the code most likely to become the merged API, so
carrying it now makes the eventual drop a no-op. It is applied as a patch at
a recorded PR head commit. It is accepted only when SQE's write, compaction
and interop suites pass on it and its benchmarks hold. When it fails a test,
we fix it in the patch and offer the fix on the pull request; if it cannot be
fixed in reasonable time, the RisingWave implementation is used for that
capability and the ledger says why.

Stacked pull requests are taken as a stack: #3564 first, then #3300 on top;
`rewrite_files` comes from whichever of #3564's follow-ups or #3046 matches
#3564's producer.

### RisingWave code only where nothing upstream exists

Today that is the deletion-vector writer, remove orphan files and remove
dangling delete files, plus RisingWave correctness fixes that apply to the
code we keep (#262, #265, #273, and #202 when it merges). Performance commits
(#255 parallel manifest IO, #178 parallel fanout close, #263 merged delete
manifests) are carried only if the benchmarks show a loss without them on the
apache base.

### SQE patches: keep, drop, or send upstream

Each SQE patch family in the README is re-checked against the new base. A
patch apache now covers is dropped (geospatial writer; vended credentials by
prefix after a diff against #2651's merge). The read-path patches
(`Utf8View`, static row filter opt-out, `RowGroupPruner`, partial page
index, 429 retry, `update_namespace`, `path_prefix`) stay and are offered
upstream one pull request each.

### API differences are absorbed at SQE's call sites

Where an apache PR's builder differs from RisingWave's (for example
`overwrite_files` versus #3300's overwrite action), SQE's call sites change;
the vendored PR is not reshaped to RisingWave's API. A thin adapter in
`sqe-catalog` is allowed when one call shape is used in many places.

## Risks / Trade-offs

- [An upstream PR changes before it merges] -> The ledger records the PR head
  commit; on merge we diff the merged code against our copy before dropping
  the patch.
- [An upstream PR is slower or less correct than RisingWave's code] -> The
  suites and benchmarks decide; RisingWave is the fallback per capability,
  not per tree.
- [Conflicts between stacked PRs and RisingWave fallbacks touching the same
  snapshot producer] -> One snapshot producer only: #3564's. RisingWave
  actions kept as fallback are ported onto it, not carried with their own.
- [Performance regression from upstream manifest handling] -> TPC-H / TPC-DS
  SF1 and the write and compaction benchmarks are compared against main
  before merge; budgets are not raised.

## Migration Plan

No data or format change. Tables written before and after are read by both.
Rollback is the previous release.

## Open Questions

- Does #3564 carry a `rewrite_files` action, or do we take #3046 rebased onto
  it? Settled when the stack is applied.
- Does `TaskWriter` in `datafusion-iceberg` cover SQE's use, or do we keep
  RisingWave's in `iceberg`?
