## 1. Write side

- [x] 1.1 `catalog_ops/tag_audit.rs`: `TagWrite`, `TagScope`, `TagSource`, `TagWriteSink`, `CatalogOps::with_tag_write_sink`, the per-column diff; unit tests (order-insensitive equality, key-only tags, removed column)
- [x] 1.2 `set_column_tags`: record after the commit and projection; record with the error when the rollback fails
- [x] 1.3 `set_table_tags`, `set_schema_tags`, `set_catalog_tags` (last closure call wins)
- [x] 1.4 `set_table_properties_guarded`: read live tags under the lock for any tag key write; record column and table diffs after the commit

## 2. Audit side

- [x] 2.1 `AuditKind::TagChange`, `AuditEvent::tag_change`, OCSF class and `unmapped.tag_change`; every `AuditEvent` literal
- [x] 2.2 `sqe-coordinator/src/tag_write_audit.rs`: the sink, wired in `QueryHandler::new`
- [x] 2.3 Tests: set, re-value, remove by statement and by property; refused write; no-op; rollback failure; no text with `omit_query_text` on and off; statement type labels pinned

## 3. Docs

- [x] 3.1 `operations/audit-logging.md`: the event, the fixed statement types, what is not audited
- [x] 3.2 Changelog fragment and status file
