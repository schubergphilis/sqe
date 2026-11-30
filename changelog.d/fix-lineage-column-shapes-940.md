### Fixed

- Lineage: column lineage now traces through UNNEST, and join, GROUP BY and filter keys stay INDIRECT when the column they shaped is summed or computed on

    A column computed from an aggregate (`round(sum(x), 2)`) or from a joined or filtered input used to record every join, GROUP BY and filter key below it as a DIRECT input; those keys now keep their INDIRECT `JOIN` / `GROUP_BY` / `FILTER` edge. UNNEST had no trace rule, so a model that explodes a list (`unnest(...)` in a CTE) emitted no column edges at all; an unnested column is now a DIRECT `TRANSFORMATION` of its list and the columns beside it pass through. A node with no trace rule keeps its width, so a join or union with such a node on one side no longer shifts the other side's columns onto the wrong outputs.
