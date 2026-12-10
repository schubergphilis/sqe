## 1. Polaris behaviour (owner chose to build first; settled by 4.5 and the consumer's live test)

- [ ] 1.1 Against Polaris with the Ranger authoriser, a person holding catalog write-properties and no table-data privilege: plain `loadTable`, plain `createTable`, and an `updateTable` that adds a snapshot and sets `main`. Record which succeed. If the commit needs table-data-write, report it and revisit D6.
- [ ] 1.2 Same setup: the engine principal's `/credentials` on a table it holds table-data-write on returns keys that can PUT and DELETE under the table's data path.

## 2. Config and policy

- [ ] 2.1 `[catalogs.<name>] engine_write` (default false), carried by the discovery template to proved warehouses only (D1, D8)
- [ ] 2.2 Startup validation: needs `credentials`, engine-read validation, `policy.engine = "ranger"`, `catalog_scoped = true` (D4)
- [ ] 2.3 `TablePrivilege::Update` (`update`), carried by `all`; Ranger store test for allow, deny, `all`, tag inheritance (D4)
- [ ] 2.4 `WriteGate` trait in `sqe-catalog`, `PolicyWriteGate` in the coordinator next to `PolicyReadGate`, same policy key and tag handling (D4)

## 3. Catalog

- [ ] 3.1 `write_view` on `inner` in engine-write mode; `engine_write_table` with gate then fetch (D2)
- [ ] 3.2 Key-source `engine-write`; `refuse_engine_keyed` refuses read keys only (D3)
- [ ] 3.3 Gate on the new name before `createTable`; `create_table` without delegation; no second gate after create (D5)
- [ ] 3.4 Write probe: catalog half as the person, storage half with the engine-write FileIO (D6)
- [ ] 3.5 `EngineFetchEvent.purpose`; gate refusal audit event with statement kind (D7)
- [ ] 3.6 Commit retries and key reloads go through the gated write view; test a revoked grant between retries (D6)

## 4. Tests

- [ ] 4.1 wiremock: granted path (one person `loadTable` without delegation header, one engine `/credentials`, commit with person bearer)
- [ ] 4.2 wiremock: denied gate makes no `/credentials` call and writes nothing
- [ ] 4.3 wiremock: flag off keeps the delegated load
- [ ] 4.3a wiremock: refused CTAS sends no `createTable`
- [ ] 4.4 read-keyed table refused by the writer in engine-write mode
- [ ] 4.5 IT on the Ranger stack: INSERT, CoW and MoR UPDATE/DELETE, MERGE, CTAS as a person with `update`; the same as a person with only `select` writes nothing

## 5. Docs

- [ ] 5.1 Vended-credentials and catalogs pages: the opt-in, the gate, the engine principal's write reach, no append-only grant (`update` covers INSERT, UPDATE, DELETE)
