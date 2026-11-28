## Why

Tags drive masking, so a tag write is a policy change. Today the audit log
records the statement that wrote a tag (`statement_type` `settags`,
`setobjecttags`, `setmaskingpolicy` or `altertableprops`), but not what it
changed: which column or object, which keys, and the values before and after.
A governance tool that watches tag drift on Iceberg properties cannot tell a
tag SQE wrote for a known person from one written out of band, and with
`omit_query_text` on, the statement text that would name the column is gone.

## What Changes

- A new audit event kind, `tag_change`, one event per changed object for
  every committed tag write: the column (`ALTER TABLE ... SET/UNSET TAGS`,
  `SET/UNSET MASKING POLICY`, `SET TBLPROPERTIES ('sqe.column-tags' = ...)`),
  the table (`ALTER TABLE ... SET/UNSET TAGS` on the table,
  `SET TBLPROPERTIES ('sqe.table-tags' = ...)`), the schema and the catalog.
- The event carries the actor as the statement record names it, the object
  (catalog, namespace, table, column), the tags before and after, and no
  statement text. OCSF class 3004 like other policy DDL, the change block in
  `unmapped.tag_change`.
- A write that changes nothing emits no event. A refused write emits none.
  A write that committed but then failed (the Ranger projection failed and
  the rollback failed too) emits one event with failure status.
- The four `statement_type` values of the tag statements are documented as
  fixed and pinned by a test.

## Capabilities

### New Capabilities

- `tag-write-audit`: the audit record of every committed tag write.

### Modified Capabilities

None.

## Impact

- `sqe-write`: a `TagWriteSink` hook on `CatalogOps`, called after each tag
  commit with the changed objects. `set_table_properties_guarded` reads the
  live tags under the table lock whenever the statement writes a tag key, not
  only when a guard or the projector is on.
- `sqe-metrics`: `AuditKind::TagChange`, `AuditEvent::tag_change`, the OCSF
  mapping.
- `sqe-coordinator`: the sink that turns a tag write into an audit event.
- Docs: `operations/audit-logging.md`.
- Out of scope, listed as not audited: `DROP COLUMN` and `RENAME COLUMN`
  rewriting tag keys, CTAS with tag properties, and a table property named
  `sqe.schema-tags` (schema tags are a namespace property; a table property
  of that name tags nothing).
