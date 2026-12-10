## 1. Polaris behaviour

- [x] 1.1 Person with MODIFY commits a snapshot without table-data-write; SELECT-only is 403 (consumer probe, Polaris 1.9.0 + Ranger 2.8.0)
- [x] 1.2 Engine keys PUT only when the engine principal holds table-data-write (same probe); documented in 5.1. DELETE under engine keys (CoW cleanup, CTAS rollback) still to be shown in the consumer's live run

## 2. Config and policy

- [x] 2.1 `[catalogs.<name>] engine_write` (default false), carried by the discovery template to proved warehouses only (D1, D8)
- [x] 2.2 Startup validation: needs `credentials`, engine-read validation, `policy.engine = "ranger"`, `catalog_scoped = true` (D4)
- [x] 2.3 `TablePrivilege::Update` (`update`), carried by `all`; Ranger store tests for allow, deny, `all` (D4)
- [x] 2.4 `PolicyStore::tag_denies_access` (default false), Ranger deny-only tag access evaluation; tests for tag deny, deny exception, tag allow not granting (D4)
- [x] 2.5 `WriteGate` trait in `sqe-catalog`, `PolicyWriteGate` in the coordinator next to `PolicyReadGate` (D4)

## 3. Catalog

- [x] 3.1 `write_view` on `inner` in engine-write mode, keeps engine identity; `engine_write_table` gate then fetch; refused gives keyless `sqe.write-denied` table, never cached (D2)
- [x] 3.2 Key-source `engine-write`; `check_write_access` refuses `write-denied` and read keys, accepts `engine-write` (D3)
- [x] 3.3 Pre-create gate before `createTable` (CTAS new, CTAS OR REPLACE creating, CREATE TABLE) (D5)
- [x] 3.3a Pre-create gate asks `create` (`TablePrivilege::Create`); CTAS and `register_table` ask `create` and `update` before the create (`CreateKind::WithData`); no first-write exemption (D5)
- [x] 3.4 DML entries (DELETE, UPDATE, MERGE, TRUNCATE) also run the read gate in engine-write mode (D4)
- [x] 3.5 `engine_cached_still_writable` on cache hit and 304 (D6)
- [x] 3.6 `load_table_metadata` honours engine-write mode (D2)
- [x] 3.7a `refuse_write_denied` in `check_write_access` (before the pass cache), `commit_with_retry` after each reload, and the file-touching maintenance procedures (D2, D6)
- [x] 3.7 `EngineFetchEvent.purpose`; gate refusal audit event (D7)

## 4. Tests

- [ ] 4.1 wiremock: granted path (person `loadTable` without delegation header, one engine `/credentials`, `updateTable` with person bearer). Load and fetch are covered; no test drives a commit, so the `updateTable` bearer is not asserted yet
- [x] 4.2 wiremock: denied gate makes no `/credentials` call; `check_write_access` refuses
- [x] 4.3 wiremock: flag off keeps the delegated load
- [x] 4.4 wiremock: refused CTAS sends no `createTable`
- [x] 4.4a wiremock: create-only CTAS pre-check refused with no `createTable` sent, an empty create passes and is not writable, register refused with no request sent; gate unit tests for `create` and create-with-data; Ranger bundle test for `create` at `table = *`
- [x] 4.5 read-keyed table refused by the writer in engine-write mode
- [x] 4.6 cached write table re-gated after revoke
- [ ] 4.7 IT on the Ranger stack: INSERT, CoW and MoR UPDATE/DELETE, MERGE, CTAS as a person with `update`; a person with only `select` writes nothing (run by the consumer live if the local stack cannot model G6.3)

## 5. Docs

- [x] 5.1 Vended-credentials and catalogs pages: the opt-in, the gate, tag denies, the engine principal needs table-data-write where writes are allowed, no append-only grant (`update` covers INSERT, UPDATE, DELETE)
