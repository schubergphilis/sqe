## Context

Today, in engine mode (`[catalogs.<name>.credentials]`), a session catalog has two clients:

- `inner`: the person's token, no delegation header. Reads load through it, pass `ReadGate::may_read` (`select`), then `fetch_engine_credentials` fills a FileIO marked `sqe.key-source = engine` (`engine_credentials.rs`).
- `write_inner`: the person's token with `X-Iceberg-Access-Delegation: vended-credentials`. `write_view()` / `into_write_catalog()` / `shared_write_catalog()` / `load_table_for_write()` route INSERT, UPDATE, DELETE, MERGE, TRUNCATE, CTAS, DDL and the write probe through it. The bridge (`SessionCatalogBridge`) sends `create_table`, `register_table` and `update_table` through `write_handle()` (the delegated client) and its `load_table` through `load_table_for_write`; `drop_table`, `rename_table` and `commit_transaction` already use `inner`.

Under a Polaris deployment where the person holds catalog privileges but no table-data privilege (G6.3), `write_inner`'s delegated `loadTable` and `createTable` get 403. Exchanging the token (!2064) does not help: Polaris's Ranger authoriser sees the same principal name.

The read path already contains every piece the write path needs: the person-first load, a policy gate, the engine token source, the `/credentials` fetch, audit, the key-source marker, and a keyless "denied" table (`sqe.read-denied`).

### What the consumer's probe settled (task 1.1)

Polaris 1.9.0 with Ranger 2.8.0: Polaris authorises a commit as its sender. A person holding MODIFY commits a snapshot-adding `updateTable` without table-data-write; a SELECT-only person gets 403. Keys from a principal with table-data-write can PUT; keys from a table-data-read-only principal cannot. So the person commits, and the engine principal must hold table-data-write wherever engine writes are allowed, or the keys are read-only and the write probe fails at plan time.

## Goals

- A person with SQE `update` on a table, and catalog write privileges in Polaris, can INSERT/UPDATE/DELETE/MERGE/CTAS through SQE when Polaris gives table-data-write only to the engine.
- No engine write key exists in a session before the person's own catalog call succeeded and the gate allowed `update`.
- A person denied `update` writes nothing, and SQE fetches no write key.
- Catalog-side decisions (load, create, commit) stay with Polaris, as the person.

## Non-goals

- Replacing Polaris's commit authorisation. Polaris still decides `updateTable` as the person.
- Maintenance run by the scheduler's own principal, Hive writes, file TVF writes.
- Refreshing keys during one long write. No write path refreshes keys today (delegated or not); a write uses the keys from its load.

## Decisions

### D1. Opt-in key `engine_write`, sibling of `credentials`

`credentials` is a `CatalogAuthConfig` enum, so the flag sits next to it: `[catalogs.<name>] engine_write = true`. It needs `credentials`. On the discovery template it carries over only to warehouses that passed the membership proof of `discovered-catalog-engine-read`; failed-proof warehouses keep delegated writes.

Writes use the same engine client as reads (owner decision). Rejected: a separate `write_credentials` client, which would keep the read principal read-only at the cost of one more principal; declined for setup cost.

Rejected: always on whenever `credentials` is set. It would silently widen every existing engine-read deployment to engine writes, against what both earlier changes promised.

### D2. `write_view` in engine-write mode

With `engine_write`, `write_view()` returns a view on `inner` (no delegation) that keeps the engine identity and both gates, is marked engine-write, and uses `WRITE_CACHE_TAG`. `write_inner` is not built, so `write_handle()` is `inner` and the bridge's `create_table`, `register_table` and `update_table` go out as the person without the header. A load on the view calls `engine_write_table`:

1. the person's plain `loadTable` (already done by the load);
2. `WriteGate::may_write(table, loaded, schema_tags, catalog_tags)`;
3. allowed: `fetch_engine_credentials(.., purpose = Write)` and a FileIO marked `sqe.key-source = engine-write`;
4. refused (false): a FileIO with no keys and the marker `sqe.write-denied = true`, never cached; an error or unknown tag state fails the load.

The refused table is still returned, not an error, because metadata-only DDL (ALTER, SET/UNSET TAGS, branches and tags, partition evolution, identifier fields, format upgrade) loads through the same bridge and needs no keys: Polaris decides those commits as the person. Every data write runs `check_write_access` before it writes (CTAS, INSERT, all DML entries, DoPut ingest, snapshot properties, `rewrite_data_files`); it refuses a `write-denied` table with `AccessDenied`. No path relies on a keyless FileIO failing at storage: the FileIO may still carry static keys from `storage_config` or reach ambient credentials. So `refuse_write_denied(&table)` is called explicitly by `check_write_access` (before its 60 s pass cache, like `refuse_engine_keyed`), by `commit_with_retry` after every reload, and by every maintenance procedure that writes or deletes files (`rewrite_data_files`, `rewrite_manifests`, `expire_snapshots`, `remove_orphan_files`, `purge_orphan_locations`) right after its load.

`load_table_metadata` checks engine-write mode on the write view (today its engine branch is dead in production because `session_catalog_for` always returns a write view without the engine-read prop).

### D3. Key-source markers

- `engine`: read keys. `refuse_engine_keyed` still refuses writes on it.
- `engine-write`: write keys. Accepted by the writer, the storage probe and the commit path.
- `sqe.write-denied`: no keys; refused by `check_write_access`.

`WRITE_CACHE_TAG` keeps write-keyed tables out of the read cache; the marker check is a second fence. A new test proves a read-keyed table still cannot be written in engine-write mode.

### D4. The gate: `TablePrivilege::Update`, plus tag denies

`TablePrivilege` gains `Update` (Ranger `update`, the `hive` servicedef type that covers INSERT, UPDATE and DELETE). An allow item's `all` carries it, like `alter` and `drop`. `PolicyStore::grants_table_privilege` already defaults to `false`, so a backend without a privilege model refuses. `PolicyWriteGate` is wired next to `PolicyReadGate` with the same policy key (`resolve_policy_key_for_ident_scoped`, catalog-scoped).

`grants_table_privilege` reads resource policies only. SQE evaluates no tag-service access policy on any path today (tag masks and row filters only), so a tag deny on `update` would be ignored. The write gate closes that for writes: a new `PolicyStore::tag_denies_access(user, tags, access_type)` (default `false`) evaluates enabled tag-service access policies deny-only (deny items minus deny exceptions, `all` counts, conditions ignored, which only narrows). Tag-service access types are prefixed with the resource servicedef in the bundle (`hive:update`, see `tag_bundle_live_sample.json`, which shows `hdfs:write` and the like); the evaluator matches `update`, `<any>:update`, `all` and `<any>:all`. Matching any prefix only widens a deny. The table's column tags plus inherited schema and catalog tags go in. Tag allows never grant. Unknown tag state fails the write.

DELETE, UPDATE, MERGE and TRUNCATE read their target. In engine-write mode their `check_write_access` call also runs the read gate (`may_read`), so a person with `update` but no readable `select` is refused before any data is written. The plan rewriter's target guard (`policy_projection_sql`, `target_policy_select`) still shapes what they see.

Startup refuses `engine_write` unless `policy.engine = "ranger"` and `policy.ranger.catalog_scoped = true`, as `discovery_engine_read` already requires: without catalog scoping a bare table name can resolve to another catalog's policy. The read path's validation (`require_vended_credentials`, enforcing policy engine) applies unchanged.

### D5. CREATE TABLE and CTAS: gate before create, plain create

SQE never uses a staged create: CTAS creates the table, loads it, probes, writes, commits, and rolls back the create on failure. So there is no staged-create key problem to solve.

The gate asks `create` (`TablePrivilege::Create`, Ranger `create`, carried by `all`) on the new table's name before `createTable`, with the schema's and catalog's inherited tags (a new table has no column tags of its own yet). A schema policy (database `<catalog>.<ns>`, table `*`, column `*`) grants it, the Hive shape. Refused: no create, no key fetch, `AccessDenied`. Allowed: the person's `createTable` without the delegation header (Polaris needs `TABLE_CREATE`), then the bridge load of the new table runs D2.

Create with data. CTAS (`check_create_with_data_allowed`, `CreateKind::WithData`) and `register_table` ask `create` and `update` on the new name, both before `createTable`. A plain CREATE TABLE (and LIKE, and the maintenance log table) asks `create` only (`CreateKind::New`). There is no first-write exemption and no `{OWNER}` support: Ranger's `{OWNER}` macro needs an owner SQE cannot prove from Polaris metadata.

Rejected: the creating statement writes its first data with `create` alone (shipped in 46dc3eb94, removed). The consumer's live run showed Polaris's Ranger authorizer maps the first snapshot commit (`ADD_TABLE_SNAPSHOT`) to `update`, so the commit fails as the person regardless of SQE's gate. The CTAS rollback then needs DROP, which a create-only person lacks, so the empty table stays registered and a retry fails on the existing name. Asking `update` before the create refuses that person with nothing registered.

Rejected: `update` for create. A person who may write every table in a schema is not the same as one who may add tables to it, and the consumer's Ranger mapping keeps them apart.

Rejected: create first and drop on refusal. It leaves a table behind when the drop fails, and it would let a refused person's create reach Polaris.

### D6. Commits as the person; every reload gated

Every `updateTable` / transaction commit goes through `inner` with the person's token. The write probe's catalog half stays the person's; its storage half uses the engine-write FileIO, so read-only keys fail before the statement writes.

Commit conflict retries (`commit_with_retry`, `Transaction::commit`) reload through the bridge, which loads through the write view, so each reload runs D2. An INSERT retry needs no new keys (its files are written), so `commit_with_retry` checks the reloaded table with `refuse_write_denied` and refuses before it commits. Metadata DDL commits through `commit_schema_update`, not this loop, and is unaffected. A cached write-view table re-runs the write gate on a cache hit and on an ETag revalidation (`engine_cached_still_writable`, the write sibling of `engine_cached_still_readable`), so a revoked grant is not served from cache: the reload returns the keyless denied table and the retry's probe refuses it.

### D7. Audit

`EngineFetchEvent` gains `purpose: Read | Write`. The event keeps the person as actor and the engine client id in `app_name`. A gate refusal writes an `authorization` deny event with the table and `update`. No key value reaches a log.

### D8. Reach

Engine writes apply only where engine reads apply: configured catalogs with `credentials` and `engine_write`, and proved discovered warehouses. The engine token, catalog URL and token endpoint come only from configuration. A session catalog chosen by the client (USE, bare names) does not change which identity writes.

### D9. Callers

- Data writes, person statements: INSERT, CTAS (new and OR REPLACE), DELETE (CoW, MoR, equality), UPDATE, MERGE, TRUNCATE, DoPut ingest. D2 plus the probe.
- Metadata DDL: no keys needed; denied tables are fine, Polaris decides the commit.
- Procedures a person CALLs through the write view (`rewrite_data_files`, `rewrite_manifests`, `expire_snapshots`, `remove_orphan_files`): gated like any load. Only `rewrite_data_files` probes; the others fail at storage on a denied table.
- The maintenance scheduler uses `for_session()` under its own principal, but the bridge still loads through `load_table_for_write`, so on an engine-write catalog the maintenance principal is gated like a person: it needs Ranger `update` on the tables it maintains (and the engine principal table-data-write there). Documented in 5.1. The maintenance log table commits through `commit_with_retry` and needs the same grant, plus `create` on its schema if SQE is to create it.
- Distributed compaction ships the coordinator's static S3 keys to workers, not vended keys; it runs only after `rewrite_data_files`' probe, so a denied table never reaches it. Unchanged.
- The DML target scan runs on the coordinator; write keys never travel to workers.

## Risks

- **The engine principal can write data in every warehouse it serves.** A gate bug becomes a write-anywhere bug. Mitigations: default deny (`grants_table_privilege` false), tag denies, fail-closed on unknown tags, person-first catalog load, keys fetched per table and scoped by Polaris to that table's location, audit on every fetch.
- **One engine principal for reads and writes.** A bug that skips the write gate writes with the same principal that every read uses. The key-source markers keep read keys from writing, but not the reverse risk of a broad engine grant.
- **People with catalog write-properties can commit metadata directly against Polaris**, for example snapshot removal, without SQE. That property comes with the deployment model (G6.3), not with this change, and belongs in that deployment's documentation.
- **Delete files and position deletes** written by MoR UPDATE/DELETE use the same FileIO and need no extra handling, but the IT covers both CoW and MoR.
