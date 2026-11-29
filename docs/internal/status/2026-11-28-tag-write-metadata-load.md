**STATUS 2026-11-28: column tag writes load metadata only (#946) (`fix/tag-write-metadata-load`).**

On an engine-credential catalog, `set_column_tags` loaded its table with `load_table_for_write`, the delegated client that sends `X-Iceberg-Access-Delegation`. A person with the tag privilege and SELECT, but no catalog data grant, got 403 `LOAD_TABLE_WITH_READ_DELEGATION` before the tag check ran. `SessionCatalog::load_table_metadata` now does the person's plain `loadTable` (no delegation header, no gate, no engine keys, not cached; the table carries the read-denied marker) and `set_column_tags` uses it. Outside engine mode it is `load_table_for_write`, so nothing changes there. Table, schema and catalog tags already loaded through the plain read path.

Not verified on a live rig: the following `SetProperties` commit goes to the catalog as the person, so a catalog that also requires a table-properties grant for that commit will still refuse it.

**NEXT:** re-run the live tag-write probe on the next release to confirm the commit step passes for an APPLY TAG holder.
