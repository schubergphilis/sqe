## ADDED Requirements

### Requirement: Every committed tag write is audited per object
SQE SHALL write one `tag_change` audit event for each column, table, schema or catalog whose tags a committed statement changed. The event SHALL name the actor as the statement record names it, the object (catalog, namespace, table and column where they apply), and the tags before and after.

#### Scenario: Set by statement
- **WHEN** a user runs `ALTER TABLE lake.sales.orders ALTER COLUMN email SET TAGS ('pii')`
- **THEN** one `tag_change` event names the user, column `email` of `lake.sales.orders`, `before` without `pii` and `after` with it, `action` `tag`

#### Scenario: Re-value by statement
- **WHEN** a column carries `class = 'internal'` and a user sets `class = 'secret'`
- **THEN** one event carries `before` `{"class": "internal"}` and `after` `{"class": "secret"}`

#### Scenario: Remove by statement
- **WHEN** a user unsets the only tag of a column
- **THEN** one event carries `after` `{}` and `action` `untag`

#### Scenario: Raw property write
- **WHEN** an admin runs `ALTER TABLE t SET TBLPROPERTIES ('sqe.column-tags' = ...)` that adds a tag to column `a` and removes one from column `b`
- **THEN** two events are written, one per column, with `source` `property`

#### Scenario: Object tags
- **WHEN** a user sets or unsets tags on a table, a schema or a catalog
- **THEN** one event names that object with `scope` `table`, `schema` or `catalog`

### Requirement: No event without a change
SQE SHALL NOT write a `tag_change` event for a refused write, a write that failed before its commit, a write whose projection failure was rolled back, or a write that leaves every tag list as it was.

#### Scenario: Refused write
- **WHEN** a user without tag authority runs `SET TAGS`
- **THEN** no `tag_change` event is written

#### Scenario: Same tags again
- **WHEN** a statement sets a tag the column already carries with the same value
- **THEN** no `tag_change` event is written

### Requirement: A committed write that fails is audited as a failure
When the tags were committed but the statement fails because the Ranger projection and the rollback both failed, SQE SHALL write the `tag_change` events with failure status.

#### Scenario: Rollback fails
- **WHEN** the projection fails after the commit and the rollback commit fails too
- **THEN** the statement returns an error and one failure `tag_change` event per changed column is written

### Requirement: The event holds no statement text
A `tag_change` event SHALL carry no statement text, whether or not `omit_query_text` is set.

#### Scenario: Text kept for statements
- **WHEN** `omit_query_text` is off and a tag statement runs
- **THEN** the statement record carries the text and the `tag_change` event has no `query` block

### Requirement: Tag statement types are fixed
The statement record of a tag write SHALL carry `statement_type` `settags` (column SET/UNSET TAGS), `setobjecttags` (table, schema, catalog), `setmaskingpolicy` (SET/UNSET MASKING POLICY) or `altertableprops` (SET TBLPROPERTIES).

#### Scenario: Classifier labels
- **WHEN** each of the four statement forms is classified
- **THEN** its kind name is the documented value
