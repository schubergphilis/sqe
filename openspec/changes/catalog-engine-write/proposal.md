## Why

The engine credential identity (`engine-credential-identity`, #934) and its discovered-warehouse extension (`discovered-catalog-engine-read`) read with the engine's keys and write with the person's own delegation. Both changes chose that on purpose: "the engine identity never supplies write keys; the engine principal should hold read-data only."

A data service that vends through Polaris with the Ranger authoriser measured (G6.3 probe, 2026-11-21) that the person's delegated write is impossible there. Polaris builds the Ranger user from the principal name only and passes no token claims. A delegated `loadTable` or `/credentials` call with the person's token, or with that token exchanged by the engine client (`catalog-token-exchange`, !2064), gets 403. In that model only engine principals hold table-data-read and table-data-write. Reads already work through the engine identity. Writes through SQE fail with 403 for everyone.

This change lets SQE write with engine keys, under the same rules as engine reads: the person's own catalog calls first, then the person's write privilege in SQE's policy engine, and only then the engine's keys. It reverses the "writes stay delegated" decision of the two changes above, for catalogs that opt in.

## What changes

- **Opt-in per catalog, default off.** `[catalogs.<name>] engine_write = true` next to `credentials` (on the discovery template too, where it carries over to proved warehouses under `discovery_engine_read = "template"`). Off is today's behaviour: writes load with the person's delegation.
- **Catalog operations stay the person's.** The write target is loaded with the person's plain `loadTable` (no delegation header). CTAS and CREATE TABLE create with the person's plain `createTable`, after the policy engine allowed `create` on the new name (CTAS: `create` and `update`, since the catalog authorizes the first snapshot as `update`). Every commit (`updateTable`, transactions) is sent with the person's token. Polaris and its Ranger authoriser decide each of those as the person.
- **One engine account.** Writes use the same `credentials` client as reads. The engine principal therefore holds table-data-read and table-data-write (owner decision; a separate write client was considered and declined).
- **Write gate before keys.** Before any key fetch, SQE's policy engine must allow the person `update` on the target table (a new `TablePrivilege::Update`, Ranger `update` access type, the same evaluator as the read gate's `select`, with tag inheritance). Denied, unknown or unreadable policy state refuses the statement before any key is fetched or any object written.
- **Engine keys for the write only.** After the gate passes, the engine's `client_credentials` token fetches `/credentials` for the table. The keys go into a write-purpose FileIO marked `sqe.key-source = engine-write`. The writer accepts that marker and still refuses read-purpose engine keys (`engine`). The write cache tag keeps write and read tables apart.
- **Same reach limits as reads.** Engine writes apply only to catalogs where engine reads apply: configured catalogs with `credentials`, and discovered warehouses that passed the membership proof. The engine token, catalog URL and token endpoint come only from configuration.
- **Write probe.** `check_write_access` keeps its catalog half as the person. Its storage half runs with the engine write keys, so it tests what the statement will actually use.
- **Audit names the person.** Each write key fetch writes the existing `auth` event with the person as actor, the engine client id, and `purpose = write`. Failures are audited. The commit itself stays attributed to the person in Polaris.
- **Startup validation** refuses `engine_write = true` unless the catalog already passes the engine-read validation (policy engine enforces grants, `require_vended_credentials`) and the policy backend can answer `update`: Ranger with `catalog_scoped = true`, so a bare table name cannot resolve to another catalog's policy. Passthrough, in-memory and Polaris-grant backends refuse.

## Out of scope

- Maintenance procedures and auto-compaction: they run as the maintenance principal, unchanged.
- Hive catalogs, file TVFs, and catalogs without `credentials`.
- Column-level write privileges. The gate is table-level `update`; Ranger column resources on `update` are not evaluated.
- An append-only grant. Ranger `update` covers INSERT, UPDATE and DELETE alike; a person who may insert may also delete.
- Granting the engine principal narrower write scope (per-warehouse engine roles). The engine token is the same one reads use.

## Impact

- `sqe-core` config: one key, validation.
- `sqe-catalog`: `write_view` gains the engine-write load, `create_table` without delegation, key-source marker, `refuse_engine_keyed` split, write probe.
- `sqe-policy-api` / `sqe-policy`: `TablePrivilege::Update` and its table check next to `select` (`access_grants_table_type` already takes the access type).
- `sqe-coordinator`: `WriteGate` wiring next to `PolicyReadGate`.
- Docs: vended-credentials and catalogs pages.
- **Security posture:** the engine principal gains table-data-write in every warehouse it serves. SQE becomes the only enforcement point for data writes on those catalogs, as it already is for data reads.
