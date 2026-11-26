**STATUS 2026-11-26: iceberg-rust upstream rebase planned (`docs/openspec-iceberg-upstream-rebase`).**

`openspec/changes/iceberg-upstream-rebase/` plans the re-vendor of
`vendor/iceberg-rust` onto apache main at `b879b9626` (the last arrow 59
commit, 146 of the 181 commits we are behind). The RisingWave branch is on
arrow 58 / DataFusion 54 and is no longer merged wholesale. Source order per
capability: merged apache code, then an open apache PR (#2203 row delta,
#3564 + #3300 snapshot producer and overwrite, #2543 rewrite manifests, #3769
auth retry) tested against our suites, then RisingWave only where nothing
upstream exists (deletion-vector writer, remove orphan files, remove dangling
deletes). Prerequisite for `datafusion-56-upgrade`.

**NEXT:** task 1.1, map every iceberg-rust API SQE calls to its source, and
1.3, the benchmark baseline on main.
