**STATUS 2026-11-28: tag writes write a `tag_change` audit record (#958) (`feat/tag-write-audit`).**

Every committed tag write now reaches the audit log as one `tag_change` record per changed object: column, table, schema and catalog `SET/UNSET TAGS`, `SET/UNSET MASKING POLICY`, and `SET TBLPROPERTIES` on `sqe.column-tags` / `sqe.table-tags`. The record holds the actor, the object and the tags before and after, no statement text, and joins its statement record by `trace_id` and `session_id`. OCSF class 3004, details under `unmapped.tag_change`. `CatalogOps` reports through a `TagWriteSink` (sqe-write gains no audit dependency); the coordinator implements it with the `AuditLogger`. A refused or no-op write records nothing; a write committed while its statement failed (projection and rollback both failed) records with the error. A `sqe.table-tags`-only property write now takes the per-table tag lock to read the value it replaces; its checks are unchanged.

Not audited yet: column tags carried by `DROP/RENAME COLUMN`, `CREATE TABLE AS` with tag properties, re-keying of column tags on a schema change. The rollback-failure path is covered by the sink unit test only, not by a write-path test.

**NEXT:** audit the remaining tag rewrite paths (DROP/RENAME COLUMN, CTAS tag properties, re-keying) if the drift consumer needs them.
