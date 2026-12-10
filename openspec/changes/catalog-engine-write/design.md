## Context

Today, in engine mode (`[catalogs.<name>.credentials]`), a session catalog has two clients:

- `inner`: the person's token, no delegation header. Reads load through it, pass `ReadGate::may_read` (`select`), then `fetch_engine_credentials` fills a FileIO marked `sqe.key-source = engine` (`engine_credentials.rs`).
- `write_inner`: the person's token with `X-Iceberg-Access-Delegation: vended-credentials`. `write_view()` / `into_write_catalog()` / `load_table_for_write()` route INSERT, UPDATE, DELETE, MERGE, TRUNCATE, CTAS, DDL and the write probe through it. `refuse_engine_keyed` stops any write on an engine-keyed table.

Under a Polaris deployment where the person holds catalog privileges but no table-data privilege (G6.3), `write_inner`'s delegated `loadTable` and `createTable` get 403. Exchanging the token (!2064) does not help: Polaris's Ranger authoriser sees the same principal name.

The read path already contains every piece the write path needs: the person-first load, a policy gate, the engine token source, the `/credentials` fetch, audit, and the key-source marker.

## Goals

- A person with SQE `update` on a table, and catalog write privileges in Polaris, can INSERT/UPDATE/DELETE/MERGE/CTAS through SQE when Polaris gives table-data-write only to the engine.
- No engine write key exists in a session before the person's own catalog call succeeded and the gate allowed `update`.
- A person denied `update` writes nothing, and SQE fetches no write key.
- Catalog-side decisions (load, create, commit) stay with Polaris, as the person.

## Non-goals

- Replacing Polaris's commit authorisation. Polaris still decides `updateTable` as the person.
- Maintenance writes (own principal), Hive writes, file TVF writes.

## Decisions

### D1. Opt-in key `engine_write`, sibling of `credentials`

`credentials` is a `CatalogAuthConfig` enum, so the flag sits next to it: `[catalogs.<name>] engine_write = true`. It needs `credentials`. On the discovery template it carries over only to warehouses that passed the membership proof of `discovered-catalog-engine-read`; failed-proof warehouses keep delegated writes.

Rejected: always on whenever `credentials` is set. It would silently widen every existing engine-read deployment to engine writes, against what both earlier changes promised.

### D2. `write_view` in engine-write mode

With `engine_write`, `write_view()` returns a view on `inner` (no delegation), not `write_inner`, and tags it `WRITE_CACHE_TAG` as today. `write_inner` is not built. Its `load_table` path calls `engine_write_table` instead of `engine_read_table`:

1. person's plain `loadTable` (already done by the load);
2. `WriteGate::may_write(table, loaded, schema_tags, catalog_tags)`, false or error refuses with `AccessDenied` and no key fetch;
3. `fetch_engine_credentials(.., purpose = Write)`;
4. rebuild the FileIO with `sqe.key-source = engine-write`.

A write that also reads its target (DELETE, UPDATE, MERGE) reads through this table. The scan still goes through the plan rewriter's row-filter and mask guards (`policy_projection_sql`, `target_policy_select`), so the write keys add no read reach beyond what `select` policy already shapes. A person with `update` and no `select` reads the target as denied rows (the existing write-target guard), never through raw keys.

### D3. Key-source markers

- `engine`: read keys. `refuse_engine_keyed` still refuses writes on it.
- `engine-write`: write keys. Accepted by the writer, the DML storage probe and the commit path; refused by the read path cache (`WRITE_CACHE_TAG` already separates the caches; the marker check is a second fence).

`refuse_engine_keyed` becomes `refuse_read_keyed` with the same callers; a new test proves a read-keyed table still cannot be written in engine-write mode.

### D4. The gate: `TablePrivilege::Update`

`TablePrivilege` gains `Update` (Ranger `update`, the `hive` servicedef type that covers INSERT, UPDATE and DELETE). An allow item's `all` carries it, like `alter` and `drop`. `PolicyStore::grants_table_privilege` already defaults to `false`, so a backend without a privilege model refuses. `WriteGate` is wired next to `PolicyReadGate` with the same policy key (`resolve_policy_key_for_ident_scoped`, catalog-scoped) and the same tag inheritance. Unknown tag state fails the write.

Startup refuses `engine_write` unless `policy.engine = "ranger"`. The read path's validation (`require_vended_credentials`, enforcing policy engine) applies unchanged.

### D5. CREATE TABLE and CTAS

`create_table` in engine-write mode sends the person's `createTable` without the delegation header (Polaris needs `TABLE_CREATE` only, not create-with-write-delegation). The returned table goes through D2 steps 2 to 4 before any data file is written. If the gate refuses after creation, CTAS drops the new empty table as the person and reports `AccessDenied`. A plain CREATE TABLE writes no data and needs no keys.

### D6. Commits as the person

Every `updateTable` / transaction commit goes through `inner` with the person's token. SQE's write probe (`catalog_write_check`) stays the person's. The storage half (`storage_write_check`) uses the engine-write FileIO, so a refused key scope shows up before the statement writes.

Open: Polaris's authorisation of a data commit. SQE's own write probe comment already assumes `updateTable` needs `TABLE_WRITE_PROPERTIES`, not `TABLE_WRITE_DATA`. If the Ranger authoriser asks for table-data-write on a snapshot-adding commit, the person's commit gets 403 and this design does not work without granting the person a privilege it was meant to withhold. Task 1.1 measures this first.

### D7. Audit

`EngineFetchEvent` gains `purpose: Read | Write`. The event keeps the person as actor and the engine client id in `app_name`. A gate refusal writes an `authorization` deny event with the table and `update`. No key value reaches a log.

### D8. Reach

Engine writes apply only where engine reads apply: configured catalogs with `credentials` and `engine_write`, and proved discovered warehouses. The engine token, catalog URL and token endpoint come only from configuration. A session catalog chosen by the client (USE, bare names) does not change which identity writes.

## Risks

- **The engine principal can write data in every warehouse it serves.** A gate bug becomes a write-anywhere bug. Mitigations: default deny (`grants_table_privilege` false), fail-closed on unknown tags, person-first catalog load, keys fetched per table and scoped by Polaris to that table's location, audit on every fetch.
- **Polaris commit privilege (D6 open).** If P's commit needs table-data-write, the model fails; measured before building.
- **People with catalog write-properties can commit metadata directly against Polaris**, for example snapshot removal, without SQE. That property comes with the deployment model (G6.3), not with this change, and belongs in that deployment's documentation.
- **Delete files and position deletes** written by MoR UPDATE/DELETE use the same FileIO and need no extra handling, but the IT covers both CoW and MoR.
