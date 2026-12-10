## ADDED Requirements

### Requirement: Engine writes are opt-in per catalog
SQE SHALL write with engine keys only for a catalog with `credentials` and `engine_write = true`, or a discovered warehouse that passed the membership proof under a template with both. Every other catalog SHALL write with the person's delegated `loadTable`, unchanged.

#### Scenario: Flag off
- **WHEN** a catalog has `credentials` and no `engine_write`
- **THEN** an INSERT loads the target with the delegation header as the person and makes no engine `/credentials` call

### Requirement: Person first, gate second, keys last
For an engine-write catalog, SQE SHALL load or create the write target with the person's token and no delegation header, then require the policy engine to grant the person `update` on the table, and only then fetch storage keys with the engine identity. A gate answer of false, an error, or unknown tag state SHALL refuse the statement with `AccessDenied` before any key fetch and before any object is written.

#### Scenario: Update granted
- **WHEN** the person's `loadTable` succeeds and Ranger grants the person `update`
- **THEN** SQE fetches `/credentials` as the engine and the INSERT commits as the person

#### Scenario: Update denied
- **WHEN** Ranger grants the person `select` but not `update`
- **THEN** the INSERT fails with `AccessDenied`, no `/credentials` call is made, and no object is written

#### Scenario: Person cannot load
- **WHEN** the person's own `loadTable` gets 403
- **THEN** the statement fails and the engine identity is never used

### Requirement: Create is gated before it reaches the catalog
For CTAS and CREATE TABLE in an engine-write catalog, the policy engine SHALL grant the person `create` on the new table's name (a schema policy with `table = *` grants it, as in Hive), with no `create` tag deny on the schema's and catalog's inherited tags, before `createTable` is sent. CTAS and `register_table` SHALL also need `update` on the name, checked before `createTable` or the register request. A refusal SHALL send no `createTable` and fetch no key.

#### Scenario: CTAS refused
- **WHEN** a person without `create` on `sales.new_t` runs `CREATE TABLE sales.new_t AS SELECT ...`
- **THEN** no `createTable` request is sent, no table exists afterwards, and the statement fails with `AccessDenied`

#### Scenario: Update is not create
- **WHEN** a person holds `update` but not `create` on schema `sales`
- **THEN** `CREATE TABLE sales.new_t ...` fails with `AccessDenied` and sends no `createTable`

#### Scenario: CTAS with create only
- **WHEN** a person with `create` on schema `sales` and no `update` runs `CREATE TABLE sales.new_t AS SELECT ...`
- **THEN** no `createTable` request is sent, no table exists afterwards, and the statement fails with `AccessDenied`

#### Scenario: Empty create with create only
- **WHEN** the same person runs `CREATE TABLE sales.new_t (id INT)`
- **THEN** the table is created, and a following `INSERT INTO sales.new_t ...` fails with `AccessDenied` and makes no `/credentials` call

### Requirement: A refused load carries no keys
When the write gate refuses, the load SHALL return the table with no storage keys and the marker `sqe.write-denied`, never cached. Every data write SHALL refuse such a table with `AccessDenied` before writing. Metadata-only DDL MAY proceed on it; Polaris decides that commit as the person.

#### Scenario: ALTER without update
- **WHEN** a person without `update` runs `ALTER TABLE ... SET TBLPROPERTIES`
- **THEN** no `/credentials` call is made and the commit goes to Polaris as the person

### Requirement: Tag denies refuse writes
The write gate SHALL refuse when an enabled tag-service access policy denies `update` to the person on a tag carried by the table, its schema or its catalog. Tag allows SHALL NOT grant.

#### Scenario: Tag deny
- **WHEN** Ranger grants the person `update` on the table and a tag policy denies `update` on a tag one column carries
- **THEN** the INSERT fails with `AccessDenied` and no `/credentials` call is made

### Requirement: Writes that read their target need select
In an engine-write catalog, DELETE, UPDATE, MERGE and TRUNCATE SHALL also pass the read gate on the target before writing.

#### Scenario: Update without select
- **WHEN** a person holds `update` but no readable `select` on the target
- **THEN** a DELETE fails with `AccessDenied` and writes nothing

### Requirement: Every reload is gated
Each reload of an engine-write target (commit conflict retry, cache hit, ETag revalidation) SHALL run the write gate again.

#### Scenario: Grant revoked during retries
- **WHEN** a commit conflicts and the person's `update` is revoked before the retry
- **THEN** the retry fails with `AccessDenied` and fetches no key

### Requirement: Catalog decisions stay the person's
Every `loadTable`, `createTable` and commit for an engine-write target SHALL be sent with the person's token. The engine token SHALL be used only for `/credentials`.

#### Scenario: Commit identity
- **WHEN** an engine-write INSERT commits
- **THEN** the `updateTable` request carries the person's bearer

### Requirement: Read keys never write, write keys never serve a read
Tables filled with engine read keys SHALL be refused by every write path. Tables filled with engine write keys SHALL NOT be served from, or stored in, the read table cache.

#### Scenario: Read-keyed table reaches the writer
- **WHEN** a write path receives a table marked `sqe.key-source = engine`
- **THEN** the write is refused

### Requirement: Fail closed on unsupported backends
Startup SHALL refuse `engine_write = true` unless the catalog passes the engine-read validation, the policy engine is Ranger, and `policy.ranger.catalog_scoped` is true.

#### Scenario: Unscoped Ranger
- **WHEN** `engine_write = true` and `catalog_scoped = false`
- **THEN** the server refuses to start

#### Scenario: Passthrough policy
- **WHEN** `engine_write = true` and the policy engine is passthrough
- **THEN** the server refuses to start

### Requirement: Audit names the person
Each engine write key fetch, successful or not, SHALL write an audit event with the person as actor, the engine client id, the table and `purpose = write`. A gate refusal SHALL write an authorization deny event naming the table and the statement kind. No storage key SHALL appear in any log or audit event.

#### Scenario: Fetch audited
- **WHEN** an engine-write INSERT fetches keys
- **THEN** one audit event names the person, the engine client id, the table and `purpose = write`
