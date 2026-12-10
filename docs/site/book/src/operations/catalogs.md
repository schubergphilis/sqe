# Runtime catalog management

SQE supports DuckDB-style `ATTACH` and `DETACH` for mounting Iceberg
catalogs from SQL at runtime. Credentials live in a session-local
secret store managed with `CREATE SECRET` / `DROP SECRET`. The same
six backends documented in [Catalog backends](../getting-started/catalogs.md)
work here, plus a SQLite backend for local prototyping.

Use this when:

- An analyst wants to point at a partner's catalog for a single
  session without redeploying.
- The dev loop needs a quick local catalog without editing TOML.
- Operators want to provision shared bearer tokens or AWS profiles
  centrally and have queries reference them by name.

ATTACH is process-local. Catalogs attached via SQL are wiped on
coordinator restart. Static TOML catalogs (the `[catalog]` and
`[catalogs.*]` blocks) are the right shape for "this is part of the
deployment." ATTACH is the right shape for "this is part of this
session."

## Syntax

```sql
ATTACH '<location>' AS <name> (TYPE <kind>, <key> = <value>, ...);

DETACH <name>;

CREATE SECRET <name> (TYPE <kind>, <key> = <value>, ...);
DROP SECRET <name>;
SHOW SECRETS;
```

`<location>` is the connection target (URL, ARN, file path) and its
meaning depends on `TYPE`. Option keys are case-insensitive. String
values are single-quoted. The one exception is `SECRET <name>` which
takes a bare identifier so it can be looked up in the secret store.

## Catalog kinds

| `TYPE` value     | `<location>` shape                            | Required options          | Optional options                |
|------------------|-----------------------------------------------|---------------------------|---------------------------------|
| `iceberg_rest`   | URL of the Iceberg REST endpoint              | `WAREHOUSE`               | `SECRET` (bearer or oauth2), `PREFIX`, `ACCESS_DELEGATION`, `IDENTIFIER_CASE`, `S3_*` |
| `glue`           | empty string (region drives discovery)        | `WAREHOUSE`               | `SECRET` (aws), `REGION`        |
| `s3tables`       | empty string                                  | `TABLE_BUCKET_ARN`        | `SECRET` (aws), `ENDPOINT_URL`  |
| `hms`            | Thrift URI (`thrift://host:9083`)             | `WAREHOUSE`               |                                 |
| `jdbc`           | JDBC connection string                        | `WAREHOUSE`               | `SECRET` (basic)                |
| `sqlite`         | local directory path                          |                           |                                 |
| `hadoop`         | warehouse path on object store or local FS    |                           |                                 |

## Secret kinds

| `TYPE` value | Required keys                                | Used by                |
|--------------|----------------------------------------------|------------------------|
| `bearer`     | `TOKEN`                                      | `iceberg_rest`         |
| `oauth2`     | `CLIENT_SECRET`; optional `CLIENT_ID`, `TOKEN_URL`, `SCOPE` | `iceberg_rest` |
| `basic`      | `USERNAME`, `PASSWORD`                       | `jdbc`                 |
| `aws`        | any of `ACCESS_KEY_ID`, `SECRET_ACCESS_KEY`, `SESSION_TOKEN`, `REGION`, `PROFILE` | `glue`, `s3tables` |

A bearer secret stores one token. When that token expires, the catalog
stops answering until someone replaces the secret. An oauth2 secret
stores a client credential instead, and the REST client trades it for
a token itself. A basic secret stores a username
and password. An AWS secret can hold any combination of credential
fields; missing fields fall through to the standard AWS credential
chain (env vars, profile, IMDS).

## Object store of an `iceberg_rest` catalog

The REST catalog hands back table locations; reading the files under them
needs S3 settings. These options set them:

| Option             | Sets                                   |
|--------------------|----------------------------------------|
| `S3_ENDPOINT`      | endpoint URL, for RustFS, MinIO, StorageGRID and other S3-compatible stores |
| `S3_REGION`        | signing region                         |
| `S3_ACCESS_KEY`    | access key id                          |
| `S3_SECRET_KEY`    | secret access key                      |
| `S3_SESSION_TOKEN` | STS session token, with temporary keys |
| `S3_PATH_STYLE`    | `'true'` for path-style requests       |

Credentials the catalog vends replace these keys for the tables it vends
them for. Some catalogs, Unity Catalog among them, vend on every
`loadTable`. Others, Snowflake Horizon and Polaris among them, vend only
when the request asks with the `X-Iceberg-Access-Delegation` header. Add
`ACCESS_DELEGATION 'vended-credentials'` to the ATTACH to send it. The
option is off by default, as in Trino and Spark, because a catalog that
cannot vend may answer the header with an error. `'none'` is the default;
remote signing is not supported.

On a cluster, an ATTACH with no `S3_*` option falls back to the standard
AWS credential chain. It never borrows the coordinator's `[storage]` keys,
because every query runs as its user.

In embedded mode (`sqe-cli --embedded`), an ATTACH with no `S3_*` option
reads the store the CLI is configured for: `--s3-endpoint` and the other
`--s3-*` flags, `SQE_STORAGE__S3_*`, then `AWS_*`. Name any `S3_*` option
and the ATTACH uses only its own options, nothing from the CLI's settings.
So a catalog whose data sits on another store than the CLI's (a remote AWS
catalog while the CLI points at a local MinIO, say) is attached with its
own `S3_ENDPOINT`, `S3_REGION` and keys.

## Example: REST catalog with bearer token

```sql
CREATE SECRET partner_tok (TYPE bearer, TOKEN 'eyJhbGciOiJSUzI1...');

ATTACH 'http://catalog.example.com:9090/api/catalog' AS partner
  (TYPE iceberg_rest, WAREHOUSE 'analytics', SECRET partner_tok);

SELECT * FROM partner.sales.orders LIMIT 10;

DETACH partner;
DROP SECRET partner_tok;
```

The token never appears in plan history or query logs after the
`CREATE SECRET` statement; subsequent statements reference it by
name. The token bytes are zeroized when the secret is dropped or
the coordinator exits cleanly.

## Example: REST catalog with an OAuth2 client credential

Short-lived tokens, such as a Databricks Unity Catalog token, expire
within the hour. An oauth2 secret holds the service principal's client
ID and secret. The catalog runs the OAuth2 client-credentials grant at
`TOKEN_URL` and sends the returned token as a bearer. On a 401 it
fetches a new token and retries the request once.

```sql
CREATE SECRET uc_sp (TYPE oauth2,
  CLIENT_ID = 'a1b2c3d4-...',
  CLIENT_SECRET = 'dose...',
  TOKEN_URL = 'https://workspace.example.com/oidc/v1/token',
  SCOPE = 'all-apis');

ATTACH 'https://workspace.example.com/api/2.1/unity-catalog/iceberg-rest' AS uc
  (TYPE iceberg_rest, WAREHOUSE 'main', SECRET uc_sp);
```

Without `TOKEN_URL`, the client posts to the catalog's own
`<location>/v1/oauth/tokens` endpoint, as Polaris expects. Without
`SCOPE`, it asks for the `catalog` scope. Without `CLIENT_ID`, it
sends only the client secret.

The client secret works like a service account: every session that
reads through the attached catalog uses the principal's grants, not
the querying user's. Give the principal only the grants the catalog
needs.

## Example: Snowflake Horizon

Snowflake serves its Iceberg tables over the REST protocol at
`/polaris/api/catalog`, with a database as the warehouse. Get a token
by posting a key-pair JWT as `client_secret` to the catalog's
`/v1/oauth/tokens` endpoint, with the scope `session:role:<ROLE>`.
Horizon vends storage credentials only on request, so the ATTACH needs
`ACCESS_DELEGATION`:

```sql
CREATE SECRET horizon (TYPE bearer, TOKEN 'eyJhbGciOiJ...');

ATTACH 'https://<account>.snowflakecomputing.com/polaris/api/catalog' AS sf
  (TYPE iceberg_rest, WAREHOUSE 'ANALYTICS', SECRET horizon,
   ACCESS_DELEGATION 'vended-credentials', IDENTIFIER_CASE 'upper');

SELECT order_id, region FROM sf.sales.orders WHERE region = 'EU';
```

A burst of catalog calls can draw 429 Too Many Requests from Horizon.
The REST client waits and retries a throttled call up to six times.

### Identifier case

SQE folds unquoted names to lower case, as PostgreSQL and Trino do.
Snowflake folds them to upper case. Both then match names exactly, so
without help a Snowflake table needs quotes in SQE:
`sf."SALES"."ORDERS"` and `"ORDER_ID"`.

`IDENTIFIER_CASE 'upper'` folds unquoted names for that catalog to upper
case instead, the way Snowflake does. The schema and table parts of a
name in the catalog fold. Columns, aliases and CTE names fold too when
every table in the statement lives in upper-case catalogs. A statement
that joins an upper-case catalog with a lower-case one folds only the
table names, so quote the Snowflake columns there. Quoted names keep
their case, function and type names never fold, and the columns of
metadata tables (`$snapshots`, `$files`) stay lower case. One- and
two-part names fold when the session catalog, or else the default
catalog, is an upper-case catalog. `USE sf.sales` folds its schema the
same way, so a later `SELECT * FROM orders` reads `sf."SALES"."ORDERS"`.
The embedded CLI has no `USE`, so name the schema there.

The fold mirrors Snowflake, including its cost. A table that SQE wrote
with lower-case names into an upper-case catalog needs quotes in SQE,
just as it does in Snowflake: `sf.sales."daily_totals"`.

The fold runs before policy rewriting, so a folded statement is
governed exactly like the same statement quoted by hand. Policies bind
to the stored name. Row-filter expressions are parsed without the fold,
so a filter on a Snowflake column quotes it: `"REGION" = 'EU'`. An
unquoted `region` there names a column that does not exist, and the
query fails instead of returning rows.

A configured catalog sets the same with `identifier_case = "upper"`:

```toml
[catalogs.sf]
catalog_url = "https://<account>.snowflakecomputing.com/polaris/api/catalog"
warehouse = "ANALYTICS"
access_delegation = "vended-credentials"
identifier_case = "upper"
```

## Example: AWS Glue with explicit credentials

```sql
CREATE SECRET aws_dev (TYPE aws,
  ACCESS_KEY_ID = 'AKIA...',
  SECRET_ACCESS_KEY = 'wJalrXUt...',
  REGION = 'eu-central-1');

ATTACH '' AS glue_dev
  (TYPE glue, WAREHOUSE 's3://my-warehouse/', SECRET aws_dev);

SELECT * FROM glue_dev.public.events LIMIT 5;
```

## Example: AWS Glue using the standard credential chain

Skip `SECRET` and the AWS SDK uses its default chain (env vars,
shared profile, IMDS, container credentials).

```sql
ATTACH '' AS glue_prod
  (TYPE glue, WAREHOUSE 's3://prod-warehouse/');
```

This is the same chain `aws-sdk-glue` uses everywhere else. EKS
service accounts, EC2 instance roles, and `~/.aws/credentials`
profiles all work without an explicit `CREATE SECRET`.

## Example: SQLite for local prototyping

```sql
ATTACH '/tmp/sqe-dev' AS local (TYPE sqlite);

CREATE SCHEMA local.tutorial;
CREATE TABLE local.tutorial.events (id BIGINT, ts TIMESTAMP);
INSERT INTO local.tutorial.events VALUES (1, NOW());
```

The location is a directory. SQE creates `<dir>/catalog.db`
(SQLite-backed Iceberg catalog) and a `<dir>/warehouse/` subdirectory
for table data. Useful for dbt model development without a Polaris
deployment.

## Example: a shared PostgreSQL catalog over JDBC

```sql
CREATE SECRET pg_cat (TYPE basic, USERNAME 'iceberg', PASSWORD 's3cr3t');

ATTACH 'jdbc:postgresql://db.internal:5432/iceberg' AS shared (
  TYPE jdbc,
  WAREHOUSE 's3://lake/warehouse',
  SECRET pg_cat
);

SELECT * FROM shared.analytics.events LIMIT 10;
```

The backend is the same SQL catalog `TYPE sqlite` uses, so PostgreSQL, MySQL,
and SQLite all work through one code path. Write the location either as
`jdbc:postgresql://...`, the form Java tools use, or as `postgresql://...`; the
`jdbc:` prefix is stripped when present.

`WAREHOUSE` is required because a SQL catalog stores table metadata pointers
rather than the data itself, so the data root cannot be inferred from the
connection URL.

Credentials belong in a `basic` secret rather than inline in the URL. The secret
wins if the URL also carries a `user:password@` pair, which keeps rotating the
secret meaningful. Characters that would otherwise break a URL, such as `@`,
`:`, and `/`, are percent-encoded on the way in, so a password does not need
pre-escaping.

A `sqlite:` URL is served by the pure-Rust SQLite engine (`sql-sqlite-rs`,
in the default build); every other scheme needs `sql-postgres` (sqlx). A
binary built without the matching feature reports which one is missing.

## SHOW CATALOGS and SHOW SECRETS

`SHOW CATALOGS` includes every TOML-configured catalog plus the two
coordinator-registered system catalogs (`system`, `datafusion`) plus
every name added via `ATTACH`. The list updates immediately after
each ATTACH or DETACH.

```sql
SHOW SECRETS;
```

returns a two-column result (`name`, `type`). Secret values are not
exposed; the table is for inventory only.

## Authorization

ATTACH, DETACH, CREATE SECRET, DROP SECRET, and SHOW SECRETS require
an admin role from `[auth] admin_roles` (default `service_admin` and
`catalog_admin`). Any other session gets a permission-denied error
before the statement reaches the registry. An empty `admin_roles` list
denies these statements to everyone.

## Lifecycle and persistence

ATTACH mounts are process-local and in-memory. A coordinator restart
forgets every catalog attached via SQL. Static TOML catalogs (the
`[catalog]` and `[catalogs.*]` blocks) are the right shape for "this
is part of the deployment." ATTACH is the right shape for "this is
part of this session."

`CREATE SECRET` is memory-only by default. Set
`[session] secrets_path` (or `SQE_SESSION__SECRETS_PATH`) to snapshot
the store as plaintext JSON after every create or drop. The file is
written at mode 0600. Startup logs a warning because the bytes are
credentials. Do not put the file on a shared volume.

The snapshot restores secrets after a restart. It does not restore
ATTACH mounts. Re-issue ATTACH after boot, or keep shared catalogs
in TOML.

Persistent ATTACH is a feature operators ask for but most do not
want once they think it through. A catalog attached at 9 AM on
Monday is in the system at 3 AM on Sunday because someone forgot
to DETACH it. The credentials behind it have rotated. Queries
against it return 401. The on-call engineer wakes up to a query
failure for a catalog they did not know existed.

## Troubleshooting

**`catalog '<name>' is already attached; DETACH it first`.** A catalog
with that name is in the registry. Issue `DETACH <name>` first or
choose a different name. The check is case-sensitive.

**`catalog '<name>' is not attached`.** DETACH was issued for an
unknown name. Check `SHOW CATALOGS` for the spelling.

**`secret '<name>' is referenced by attached catalogs: <list>`.**
DROP SECRET while one or more attached catalogs reference it. DETACH
the listed catalogs first, then retry the drop. The error names every
referencing catalog so you do not have to chase them one at a time.

**`secret '<name>' not found`.** `ATTACH ... SECRET nonexistent` was
issued without a matching `CREATE SECRET`. Names are case-sensitive.

**`Failed to list namespaces: ...`** during ATTACH. The catalog was
built but the initial `list_namespaces` call against the backend
failed. Check that `<location>` and the credentials are correct, and
that the network path between the coordinator and the catalog is
reachable. The error message includes the upstream HTTP status or
SDK error.

**Bearer token is in the request but the catalog returns 401.** Check
that the token is valid against the catalog's expected issuer. Bearer
tokens stored as secrets are forwarded as-is; SQE does not reissue
or refresh them.

## Dynamic Polaris catalog discovery

`ATTACH` and `[catalogs.*]` both name catalogs explicitly. For
dynamically-provisioned Polaris warehouses (IaC, per-tenant, random-suffixed),
enable lazy discovery instead:

```toml
[query]
catalog_discovery = "polaris-auto"   # default is "static"
```

With `polaris-auto`, a query referencing a 3-part identifier whose catalog is
not statically declared triggers a one-time probe against Polaris for a
warehouse of that name, using the caller's own bearer token. If Polaris
resolves it (and the caller is authorized), SQE registers it into the session
exactly like a static catalog -- same policy enforcement, dynamic-filter
pushdown, and credential passthrough -- and the query proceeds. No `sqe.toml`
change, no restart:

```sql
-- main_warehouse_9d679d was created in Polaris at runtime, never declared in TOML
SELECT count(*) FROM "main_warehouse_9d679d".analytics.orders;
```

Properties:

- **Authorization is unchanged.** The probe uses the caller's bearer; Polaris
  rejects warehouses they are not authorized for. A denied or nonexistent
  warehouse returns the same `unknown catalog` error -- existence is not
  leaked.
- **Per-session scoping.** The discovered catalog is registered into the
  caller's session, not shared process-wide, so vended credentials and
  visibility stay per-user. A second reference in the same session reuses it
  without re-probing.
- **Drop-out within the session TTL.** A renamed or dropped warehouse stops
  resolving on the next session refresh.
- **`static` (the default) is unchanged** -- an undeclared catalog errors with
  no Polaris probe.
- **REST/Polaris only.** Glue, S3 Tables, and HMS still require static
  declaration or `ATTACH`. `SHOW CATALOGS` lists statically-configured and
  already-discovered catalogs, not warehouses never yet referenced.

### A Polaris catalog named `system`

SQE serves four schemas of the `system` catalog itself: `runtime`,
`metadata`, `jdbc` and `information_schema`. These names are reserved.
With `polaris-auto`, every other schema under `system` comes from a
Polaris catalog named `system` when one exists:

```sql
SELECT * FROM system.runtime.queries;       -- served by SQE
SELECT * FROM system.access.audit;          -- Polaris catalog `system`, namespace `access`
SHOW SCHEMAS FROM system;                   -- jdbc, metadata, runtime, plus the Polaris namespaces
```

- **Governed like any catalog.** A table in the Polaris part is read and
  written with the caller's token and goes through the same policies,
  masks, row filters, tag policies, audit and result cache as a table in
  any other catalog.
- **Reserved names stay with SQE.** `CREATE SCHEMA system.runtime` (or
  `metadata`, `jdbc`, `information_schema`) is refused. A Polaris
  namespace with one of those names that already exists is ignored.
- **Procedures keep their meaning.** `CALL system.rewrite_data_files(...)`
  and the other procedures run as before, on the session catalog's table.
- **`ATTACH ... AS system` is refused**, as is `AS datafusion`.
- **Static mode is unchanged.** With `catalog_discovery = "static"`,
  `system` holds only the four reserved schemas.

## Metadata freshness under concurrent writers

Each session plans against a cached list of a catalog's schemas and a cached
list of each schema's tables, so that a dbt run does not ask Polaris for
them on every statement. The caches follow writes in three ways:

- DDL through SQE (`CREATE`/`DROP SCHEMA`, `CREATE TABLE`, CTAS, `INSERT`,
  `DROP`/`RENAME TABLE`) drops the cached schema list of every session, and
  drops every principal's table list for the schema it touched. A parallel
  model on another connection sees the change on its next statement.
- A statement naming a schema that is not in the cached list re-lists the
  catalog. Re-listing happens at most once every 5 seconds per session; a
  miss inside that window asks Polaris about that one schema instead, so a
  schema created moments earlier by another coordinator replica, Spark or
  Airflow is found rather than reported missing.
- Table lookups always ask Polaris, so a new table is visible to the next
  statement. Only listings (`information_schema.tables`, `SHOW TABLES`) read
  the cached table list, refreshed when older than 5 seconds.

Serializing dbt (`threads: 1`, Airflow `max_active_tasks=1`) is not needed
for schema or table visibility.

## v1 limitations

- No on-disk persistence. ATTACH does not survive a restart.
- No encryption-at-rest for secrets. The store holds plaintext bytes
  in memory; `Drop` zeroizes on clean shutdown but does not protect
  against process dumps or memory snapshots taken while running.
- No mTLS to attached REST catalogs. Bearer tokens only.
- No KERBEROS for HMS. The HMS path uses the upstream Thrift client's
  default authentication.
- Authorization is a single admin-role check (`[auth] admin_roles`).
  There is no finer per-catalog or per-secret permission.
- The embedded CLI (`sqe-cli` ad-hoc mode) supports the same syntax
  as the cluster server. Embedded ATTACH targets the same in-memory
  registry but does not share state across CLI invocations.

## Engine credential identity

By default a catalog reads storage with keys Polaris vends to the person's own
token, so every person needs storage access in Polaris. Set `credentials` on
the catalog (`[catalog]` or `[catalogs.<name>]`) to read with keys the engine
fetches instead:

1. SQE loads the table as the person, without the delegation header.
2. The policy engine decides whether the person may `select` the table.
3. If yes, SQE calls `GET .../tables/{table}/credentials` with the engine's
   `client_credentials` token and reads with those keys. If no, the table scans
   as empty and its metadata functions return nothing; no keys are fetched.
4. Each fetch is audited as an `Auth` event with the person as actor and the
   engine's client id as application name. A failed fetch fails the statement;
   there is no fallback to other keys.

Requirements: `require_vended_credentials = true`, `client_credentials` auth,
`policy.engine = "ranger"` with `catalog_scoped = true`, and an explicit
`select` grant (an engine catalog denies by default, so add the `select`
policies before you turn it on). Unless you also set `engine_write` (next
section), INSERT, UPDATE, DELETE, MERGE and DDL keep using the person's
delegated credentials, and the engine's keys are never used for a write. Views
that reference a sibling warehouse are not supported on these catalogs.

### Engine writes

Set `engine_write = true` beside `credentials` to write with the engine's keys
too, so a person needs no storage access in Polaris to write either. The flag
is opt-in and off by default. The environment form is
`SQE_CATALOGS__<NAME>__ENGINE_WRITE`.

```toml
[catalogs.lake]
engine_write = true

[catalogs.lake.credentials]
type = "client_credentials"
# ... as for engine reads
```

A write on such a catalog runs in this order:

1. SQE loads the table as the person, without the delegation header.
2. The policy engine must grant the person `update` on the table. A tag access
   policy that denies `update` on any tag the table's columns, schema or
   catalog carry also refuses the write. Tag policies only deny here; they
   never grant. An unknown tag state refuses the write too.
3. Only then does SQE fetch storage keys with the engine's token, and the
   write proceeds with them. Commits and table creation go to the catalog as
   the person.
4. A refusal returns a table with no keys that every data-write path rejects
   with an access-denied error. It is never cached, and a refusal is audited
   as an `Auth` event with the person as actor.

Creating a table needs `create`, checked on the new name before any
`createTable` request leaves. Grant it the way Hive does, on the schema:
database `<catalog>.<namespace>`, table `*`, column `*`, access type `create`
(an `all` item carries it). `update` does not grant `create`, and `create`
does not grant `update`. A CTAS needs both `create` and `update` on the new
name (and `select` on its sources), checked before `createTable`: the catalog
authorizes the first snapshot commit as `update`, so with `create` alone the
data commit would fail and leave an empty table the person may not drop.
A plain `CREATE TABLE` needs only `create`; the INSERT after it needs
`update`. Registering a table adopts existing files, so it needs both too.

`update` covers INSERT, UPDATE, DELETE and MERGE. There is no append-only
grant: a person who may insert may also update and delete. UPDATE, DELETE and
MERGE additionally need `select`, because the target is read through the
person's policy.

Requirements: everything engine reads need, plus `policy.engine = "ranger"`
with `catalog_scoped = true`. Startup rejects `engine_write` without them. The
engine principal needs the Polaris privilege for table data writes
(`TABLE_WRITE_DATA`) wherever you allow writes, because the engine's keys are
the ones that put the files. A catalog role that may only read makes every
allowed write fail at the first file put. The maintenance principal needs
`update` on engine-write catalogs, since maintenance procedures are writes and
go through the same gate, and `create` on the schema where SQE creates its
maintenance log table. `CALL system.table_health` takes the same route
even though it only reads, so on an engine-write catalog it also needs
`update`. With `engine_write` on the discovery template, a discovered
warehouse writes through the engine only after it passes the proof of
`discovery_engine_read = "template"` (below); a warehouse that fails the
proof, or any warehouse under `"off"`, writes with the person's own keys.

The identity belongs to the configured catalog, under its config name and its
`warehouse` name; `select` is denied by default under both. A warehouse that
`catalog_discovery = "polaris-auto"` finds is not configured, so by default it
never inherits the engine identity, even when the template catalog has one. It
reads with keys vended to the person's own token, so a person without storage
access on that warehouse in Polaris cannot read it. The opt-in below changes
that for warehouses you allowlist.

### Engine reads for discovered warehouses

Set `discovery_engine_read = "template"` to let a discovered warehouse read
with the template catalog's engine `credentials`:

```toml
[query]
catalog_discovery = "polaris-auto"
discovery_engine_read = "template"            # default is "off"
discovery_engine_warehouses = ["ws-*", "finance"]
```

The template is the default catalog when it is REST, else the first REST
catalog. Before a discovered warehouse gets the engine identity, SQE proves it,
in this order:

1. The name matches an entry of `discovery_engine_warehouses`. An entry is an
   exact name or a pattern where `*` stands for any run of characters.
   Matching is case-sensitive.
2. The name is not a configured catalog key, a configured `warehouse` name, a
   Hive root, `system` or `datafusion`.
3. The person's `GET /v1/config?warehouse=<name>` at the template's URL
   succeeds.
4. The engine's call succeeds too, and both answers carry the same
   `overrides.prefix`. A missing prefix on either side proves nothing.

A configured warehouse name never gets the engine identity, so it always reads
with the person's token. Keep the `[catalog] warehouse` for the person's own
reads; a warehouse meant for engine reads must be a discovered one on the
allowlist.

Any failed step leaves the warehouse on the person's delegated keys, the same
as `"off"`. A warehouse the person cannot resolve stops the proof at step 3,
so the engine is never asked.

Steps 3 and 4 prove the catalog, not a grant. Polaris answers
`/v1/config?warehouse=` for any authenticated principal, so the engine passes
step 4 on a warehouse where it holds no role. The grant check is Polaris's own
`/credentials` call at read time. Give the engine principal a catalog role on
every warehouse the allowlist covers. Without one, reads of that warehouse fail
with `ENGINE_CREDENTIALS_FAILED` and the key-fetch audit event records the 403.
They do not fall back to the person's keys. Each proof writes one `Auth` audit event with
`statement_type` `discovery_engine_proof`, naming the warehouse and, on a
refusal, the step that refused it. Key fetches on a proved warehouse carry
`discovered_engine_key_fetch`. With `"off"` no proof runs and no event is
written. Two discovered warehouses share one engine token.

The server does not start with `"template"` unless discovery is
`polaris-auto`, the template sets `client_credentials` `credentials` and
`require_vended_credentials = true`, `policy.engine = "ranger"` runs with
`catalog_scoped = true`, and the allowlist is not empty.

Ranger then denies `select` by default from startup on every catalog except
these:

- configured catalogs without `credentials`, under their config name and
  their `warehouse` name;
- Hive roots from the config file (a root attached at runtime is not exempt);
- SQE's own namespaces: `datafusion`, `information_schema`, and the reserved
  `system` schemas (`runtime`, `metadata`, `jdbc`, `information_schema`).

A Polaris catalog named `system` stays governed for every other schema.
Before you turn the opt-in on:

- grant the engine principal `TABLE_READ_DATA` on each allowlisted warehouse,
  and nothing that writes;
- write the Ranger `select` policies for every warehouse people should read,
  because a warehouse without one reads as empty;
- give the engine token a scope that activates those grants, for example
  `scope = "PRINCIPAL_ROLE:sqe_reader"` on Polaris. SQE sends the configured
  scope as written.

Writes, maintenance and DDL on a discovered warehouse keep the person's
delegated keys in both modes, unless the template catalog sets `engine_write`
and the warehouse passed the proof. Then they go through the `update` gate
and write with the engine's keys, as on a configured catalog, and the engine
principal also needs `TABLE_WRITE_DATA` on that warehouse.

The engine principal is a service account: give it read-only privileges on the
catalog (`TABLE_READ_DATA`, no write privileges) unless you set `engine_write`,
and keep its client secret
out of the config file. Two sources work:

- `client_secret_file` names a file your secret manager mounts. SQE reads it
  on every token request, so a rotated secret takes effect at the next token
  without a restart.
- `SQE_CATALOG__CREDENTIALS__CLIENT_SECRET` sets the secret through the
  environment. SQE reads it at startup, so a rotation takes a restart.

Set exactly one of `client_secret` and `client_secret_file`; the server does
not start with both, or with a file it cannot read or that is empty. The same
rule holds for a `client_credentials` `auth` block.

```toml
[catalog.credentials]
type = "client_credentials"
token_endpoint = "https://polaris.example.com/api/catalog/v1/oauth/tokens"
client_id = "sqe-engine"
client_secret_file = "/run/secrets/sqe-engine"
```

To rotate, issue the new secret at the identity provider first, then replace
the file in one step (write a temporary file and rename it over the old one),
so SQE never reads a half-written secret. Tokens already minted with the old
secret stay valid until they expire. The first token minted with the new
secret writes an `Auth` audit event with `statement_type`
`engine_secret_rotated`, naming the catalog and the client id. If the file
holds a wrong secret, token requests fail and reads on the catalog fail with
them; SQE never falls back to the old secret.
