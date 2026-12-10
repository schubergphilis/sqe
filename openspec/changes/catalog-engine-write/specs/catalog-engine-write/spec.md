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
Startup SHALL refuse `engine_write = true` unless the catalog passes the engine-read validation and the policy engine is Ranger.

#### Scenario: Passthrough policy
- **WHEN** `engine_write = true` and the policy engine is passthrough
- **THEN** the server refuses to start

### Requirement: Audit names the person
Each engine write key fetch, successful or not, SHALL write an audit event with the person as actor, the engine client id, the table and `purpose = write`. A gate refusal SHALL write an authorization deny event. No storage key SHALL appear in any log or audit event.

#### Scenario: Fetch audited
- **WHEN** an engine-write INSERT fetches keys
- **THEN** one audit event names the person, the engine client id, the table and `purpose = write`
