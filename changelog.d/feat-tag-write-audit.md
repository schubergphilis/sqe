### Added

- Tag writes write a `tag_change` audit record (#958)

    Column, table, schema and catalog tag statements, masking policies and
    `SET TBLPROPERTIES` on the tag properties now write one `tag_change`
    record per changed object, with the actor, the object and the tags
    before and after (OCSF class 3004, `unmapped.tag_change`). The record
    carries no statement text and joins its statement record by `trace_id`
    and `session_id`. Refused and no-op writes record nothing.
