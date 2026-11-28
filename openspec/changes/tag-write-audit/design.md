## Context

Tag writes go through four `CatalogOps` methods in `sqe-write`:
`set_column_tags` (column statements and masking policies),
`set_object_tags` (table, schema, catalog) and
`set_table_properties_guarded` (raw `SET TBLPROPERTIES`). Each holds the
before and after state only inside itself: the column map under the table
lock, the raw JSON of an object's tag list, or the value inside the catalog
property compare-and-set closure. `sqe-write` depends on `sqe-metrics-core`,
not on `sqe-metrics`, so it cannot build an `AuditEvent` itself.

## Goals / Non-Goals

**Goals:** one event per changed object, for every committed tag write, with
before and after; no event for a refusal or a no-op; no statement text.

**Non-Goals:** auditing tag keys rewritten by `DROP COLUMN` / `RENAME COLUMN`,
CTAS with tag properties, or Ranger-only writes
(`system.reproject_column_tags`). They are listed in the book as not audited.

## Decisions

### A sink on `CatalogOps`, not a returned diff

`CatalogOps` takes an optional `Arc<dyn TagWriteSink>`
(`catalog_ops/tag_audit.rs`). Each writer calls it once its outcome is known:
after a successful commit, or with the error when the tags were committed but
the statement fails (Ranger projection and rollback both failed). A returned
diff would be lost on that error path, and the next run of the statement
would find nothing to change and emit nothing.

The trait carries plain data (`TagWrite`: scope, catalog, namespace, table,
column, before, after, source). The coordinator implements it with the audit
logger, so `sqe-write` stays free of `sqe-metrics`.

### One event per changed object

A column statement can change several columns; each changed column is one
event. Two tag lists are equal when they hold the same `(key, value)` pairs
in any order. Unchanged objects are left out; a write with no changed object
emits nothing.

### Where before and after come from

- Column: the applied map read under the table lock and the map written.
- Table, schema: the raw property before and the JSON written.
- Catalog: `update_catalog_property` may call its closure more than once on a
  version conflict. The closure records each call's `(before, after)` and the
  last call's pair is the one committed.
- Raw property: `set_table_properties_guarded` now reads the live properties
  under the table lock whenever the statement writes `sqe.column-tags` or
  `sqe.table-tags`. Before, it read them only when a guard or the projector
  was on. A value that is not a tag list counts as empty on either side,
  as reads treat it.

### Event shape

`AuditKind::TagChange` (OCSF 3004, like `AdminDdl`). `AuditEvent::tag_change`:

```json
{"scope": "column", "catalog": "lake", "namespace": ["sales"],
 "table": "orders", "column": "email", "source": "statement",
 "action": "tag", "before": {"pii": null},
 "after": {"pii": null, "class": "secret"}}
```

`action` is `untag` when the write only removed keys, otherwise `tag`.
`before` / `after` map key to value (`null` for a key-only tag). `source` is
`statement` (SET/UNSET TAGS, masking policy) or `property` (SET
TBLPROPERTIES). `resources` names the table for column and table scope.
`query` is `None`, so `omit_query_text` has nothing to drop; `trace_id` and
`session_id` join the event to its statement record. The actor goes through
`log_event`, so `omit_actor_identity` applies as it does to statements.

The query-history reader only lists `query` kind events with a query id, so
the new kind does not show up as a statement row.

### Budget

`catalog_ops.rs` and `query_handler.rs` are near their line ceilings. New code
goes in `catalog_ops/tag_audit.rs` and `sqe-coordinator/src/tag_write_audit.rs`.

## Risks / Trade-offs

- [The raw property path now locks the table and loads it for every tag key
  write] -> one extra metadata load on an admin statement; the lock is the
  one `SET TAGS` already takes.
- [Consumers built on an older log format meet an unknown `kind`] -> the
  field and kind are additive; records without a tag change serialise byte
  for byte as before.
