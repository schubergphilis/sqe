**STATUS 2026-11-30: column lineage on dbt mart shapes (`fix/lineage-column-shapes-940`).**

A downstream check of a retail dbt showcase against sqlglot found three wrong shapes in SQE's `columnLineage` facet. `crates/sqe-lineage/tests/it/model_shapes_test.rs` plans each as a small query under the CTAS wrapper:

1. UNNEST had no trace rule, so a model that explodes a list in a CTE had no column edges. `trace_unnest` maps output i to input `dependency_indices[i]`; unnested columns become DIRECT/TRANSFORMATION, the rest pass through.
2. A selected join key losing its DIRECT edge: did not reproduce in the extractor (plain tables, LEFT JOIN, staging views wrapped as optimized `ViewTable`s, three-way join). The tests stay as regression guards. The downstream report was taken on v0.59.1 and edges persist across runs, so older rows may explain it; re-check on the showcase after this ships.
3. Join, GROUP BY and filter keys recorded as DIRECT on computed values: `deps_for_refs` re-tagged every child dep, INDIRECT ones included, with the new step's DIRECT transformation. `retag` now keeps INDIRECT deps as they are (and drops exact duplicates); the join rule uses it too.

Found on the way: an untraced node returned a zero-width trace, so in a join or union the other child's columns shifted onto its positions. Untraced nodes now return their width with no deps.

**NEXT:** re-run the showcase lineage check after the release and drop its strict xfail for keys recorded as DIRECT; chase shape 2 there if it persists.
