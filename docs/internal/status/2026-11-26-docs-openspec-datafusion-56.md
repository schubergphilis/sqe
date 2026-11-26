**STATUS 2026-11-26: DataFusion 56 upgrade planned (`docs/openspec-datafusion-56`).**

`openspec/changes/datafusion-56-upgrade/` holds the proposal, design, spec and
tasks for moving to DataFusion 56 / arrow 60.1 / object_store 0.14.2 /
sqlparser 0.63. It supersedes the Renovate stack update, which picks
sqlparser 0.64 and cannot resolve while datafusion-functions-json has no
DataFusion 56 release. The plan vendors functions-json 0.55.6 plus upstream
PR #152, re-vendors the iceberg trees, drops the physical-plan, object_store
and (if nothing else needs it) zstd patches and the recursive-CTE planner
workaround. `element_at` on a missing map key becomes protocol-specific:
`[]` over Flight SQL, NULL over Trino.

**NEXT:** settle the protocol marker for `element_at` (session option vs
Trino-only registration), then start tasks 1.1-1.5 on DataFusion 55.
