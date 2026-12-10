# Configuration

SQE is configured via a **TOML file** with **environment variable overrides**. Environment variables take precedence over the config file.

## Config File

Default path: `sqe.toml` in the current directory. Override with:

```bash
sqe-server --config /etc/sqe/sqe.toml
# or
SQE_CONFIG=/etc/sqe/sqe.toml sqe-server
```

## Full Reference

The MCP block has its own page with the authorization model and tool reference: [Model Context Protocol](./mcp.md).

```toml
[coordinator]
flight_sql_port = 50051         # Flight SQL gRPC port
trino_http_port = 8080          # Trino-compat HTTP port (0 to disable)
trino_https_port = 0            # Trino-compat over TLS with [coordinator.trino_tls] (0 = off)
mode = "hybrid"                 # "coordinator", "worker", "hybrid", "local", "distributed"
worker_urls = []                # Worker Flight URLs for distributed mode
worker_secret = ""              # Shared secret for worker heartbeat auth (empty disables the check)
debug = false                   # When true, error messages include internal details (dev only)
flight_compression = "lz4"      # IPC compression for client DoGet responses; the
                                # JDBC and ODBC drivers (grpc-java, grpc-c++) get
                                # "none" unless they send x-sqe-flight-compression
shuffle_compression = "zstd"    # IPC compression for internal DoExchange shuffle
spill_dir = "/tmp/sqe-coordinator-spill"  # Where sorts, aggregates and joins spill
spill_compression = "lz4"       # Spill file codec: "lz4", "zstd" or "none"
spill_max_bytes = "100GB"       # Disk cap for spill files; a query that would
                                # spill past it fails, naming this setting
session_context_cache_ttl_secs = 60  # Per-user SessionContext cache TTL. Also the
                                # passive backstop for catalog-set discovery: a
                                # catalog created/rebound out-of-band appears within
                                # this window. POST /api/v1/catalogs/refresh (health
                                # port, admin or refresh role) is the instant path. Lower = fresher
                                # catalogs, more session rebuilds under concurrency.
ticket_signing_key_file = ""        # Path to Ed25519 PKCS#8 private key for signing scan tickets
                                # Empty: generate ephemeral key at boot (multi-coordinator needs this set).
                                # For multi-coordinator HA, set to the same key on all coordinators.
ticket_ttl_secs = 300           # Seconds scan tickets remain valid; workers refuse expired tickets (finding 601)
allow_unverified_advertise = false  # Accept worker heartbeats whose advertised URL doesn't match the peer (test-only, behind NAT/proxy)
distributed_credentials = "auto" # "auto" (default), "vended", "static", "worker_default"; which storage creds scan tickets carry (finding 401)


[coordinator.tls]
cert_file = ""                  # PEM certificate (TLS enabled when both cert + key are set)
                                # HTTP listeners hot-reload this every 60s; Flight needs a restart
key_file = ""                   # PEM private key
ca_file = ""                    # Optional PEM CA. Server side: requires a client certificate on
                                # every listener. Client side: trust root for https:// worker and
                                # coordinator URLs. Required for a private cluster CA.
allow_ip_advertise = false      # Permit a bare-IP worker.advertise_url under TLS (needs IP SANs)

# [coordinator.trino_tls]       # Certificate for trino_https_port; same fields as above.
# cert_file = ""                # Hot-reloaded every 60s like the other HTTP listeners.
# key_file = ""
# ca_file = ""                  # Optional: require client certificates on the Trino HTTPS port

[mcp]                           # Model Context Protocol endpoint. Off by default.
enabled = false                 # true mounts /mcp. A nonzero port alone still does, with a deprecation WARN, for one release
port = 0                        # 0 = share the health/web listener; nonzero = own listener + TLS
bind_address = ""               # Own listener's interface; empty = 127.0.0.1 under mode = "anonymous", 0.0.0.0 otherwise
resource_uri = ""               # Public MCP URL; the RFC 8707 resource / token audience
authorization_servers = []      # Issuers advertised in RFC 9728 metadata
allowed_origins = []            # Exact browser origins; native clients send no Origin
read_scope = "sqe:mcp:read"     # Scope required for discovery and all read tools
write_scope = "sqe:mcp:write"   # Additional scope required by execute_sql_change
allow_writes = false            # false hides execute_sql_change from tools/list
write_roles = ["data_writer"]   # SQE roles allowed to call execute_sql_change
max_result_rows = 1000          # Row cap per tool response
max_response_bytes = 2097152    # Byte cap per tool response (2 MiB)

[mcp.auth]                      # How callers authenticate to /mcp
mode = "oauth"                  # "oauth" (default) | "static" | "anonymous"

# mode = "static": SQE issues and verifies the tokens; roles come from the
# matched principal and there are no OAuth scopes.
# [[mcp.auth.principals]]
# user      = "mcp-reader"
# roles     = ["reader"]
# token_env = "SQE_MCP_READ_TOKEN"   # preferred; wins over token_b64
# [[mcp.auth.principals]]
# user      = "mcp-writer"
# roles     = ["data_writer"]
# token_b64 = "..."                  # base64 is encoding, not protection

# mode = "anonymous": every caller becomes one identity. Refused when an IdP
# provider is configured, under production_mode, and with allow_writes = true.
# [mcp.auth.anonymous]
# user  = "mcp-anonymous"
# roles = ["reader"]

[worker]
coordinator_url = "http://coordinator:50051"
flight_port = 50052             # Worker Flight port
advertise_url = ""              # URL the coordinator uses to reach this worker.
                                # Empty -> auto-derived (POD_IP, else HOSTNAME if
                                # an IP, else first non-loopback interface). Never
                                # advertise 0.0.0.0; the coordinator rejects it.
                                # Under TLS this must be a hostname the worker
                                # certificate covers, unless allow_ip_advertise.
heartbeat_interval_secs = 5     # Health check interval
memory_limit = "8GB"            # Worker memory limit (supports B/KB/MB/GB/TB)
spill_to_disk = true            # Allow spilling large sorts/joins to disk
spill_dir = "/tmp/sqe-spill"    # Temp directory for spilling
                                # A [worker.spill] table (backend, s3 tier) from older
                                # releases still loads but is ignored; the worker logs a
                                # warning. Remove it.
compaction_timeout_secs = 3600  # Max wall-clock seconds for do_action("compact_file_group").
                                # Default: 3600 (1 hour). Set to 0 to disable.
                                # On expiry, the worker cancels the rewrite, deletes
                                # uploaded objects, and fails with DeadlineExceeded (finding 608).
ticket_public_key = ""              # Base64 Ed25519 public key for verifying coordinator scan tickets (finding 601)
                                # Empty: receive from heartbeat response (normal). Set when heartbeat unavailable.
accept_hmac_tickets = false     # Accept legacy HMAC-signed scan tickets keyed by worker_secret (finding 601)
                                # Migration only: off by default. Turn on while rolling pre-Ed25519 coordinators.

# [worker.tls]                  # Optional. Absent means the worker inherits [coordinator.tls].
# cert_file = ""                # This worker's own certificate, covering its advertise_url
# key_file = ""
# ca_file = ""                  # Trust root for the coordinator, and client CA for this listener
# allow_ip_advertise = false    # Permit a bare-IP advertise_url under TLS (needs IP SANs)


[auth]
keycloak_url = ""               # Keycloak base URL (OIDC password grant mode)
realm = ""                      # Keycloak realm name
token_endpoint = ""             # Generic OAuth2 token endpoint (client_credentials mode)
client_id = "sqe-client"        # OIDC client ID (required)
client_secret = ""              # Set via SQE_AUTH__CLIENT_SECRET env var
token_refresh_buffer_secs = 60  # Refresh tokens this many seconds before expiry
ssl_verification = true         # Set false for dev (self-signed certs)

# [auth.catalog_token_exchange] # Exchange a person's token for the catalog audience
# token_url = ""                # IdP token endpoint
# client_id = ""                # Engine client allowed to exchange
# client_secret_file = ""       # Or SQE_AUTH__CATALOG_TOKEN_EXCHANGE__CLIENT_SECRET
# audience = "polaris"          # Audience of the token the catalog receives
# scope = ""                    # Optional

[catalog]
catalog_url = "http://polaris:8181/api/catalog"   # REST catalog endpoint
warehouse = "iceberg"           # warehouse identifier the catalog expects
metadata_cache_ttl_secs = 30    # Table metadata cache TTL; each table is revalidated
                                # after 80-100% of it, so tables cached together
                                # do not all revalidate at once
# revalidate_each_statement = true  # Default: on unless policy.engine = "passthrough".
                                # The first read of a table in each statement sends a
                                # conditional GET (304 when unchanged), so a column tag
                                # another engine commits masks the next query. Costs
                                # one catalog round trip per table per statement
default_table_format_version = 3 # Iceberg table format version (2 or 3); 2 for
                                # Trino < 481 / Spark < 4.0 / Iceberg < 1.10 readers
trust_sort_order = false        # Trust Iceberg sort order for all columns, not just partition keys
small_file_threshold_mb = 3     # Max file size for the direct-read fast path (0 to disable)
parquet_compression = "zstd"    # Write-path Parquet codec: zstd, lz4, snappy, none
access_delegation = "none"      # "none" or "vended-credentials": send X-Iceberg-Access-Delegation so
                                # the catalog vends table-scoped keys, which beat [storage] keys
require_vended_credentials = false # When true, FileIO never gets [storage] keys (issue #395); implies
                                # access_delegation = "vended-credentials"
# credentials = { type = "client_credentials", token_endpoint = "...", client_id = "...", client_secret = "..." }
                                # or client_secret_file = "/run/secrets/..." instead of client_secret:
                                # read on every token request, so a rotated secret needs no restart.
                                # Engine credential identity (#934): reads load the table as the
                                # person, then fetch the table's storage keys with THIS client
                                # after the policy engine allowed `select`. The person's own
                                # token never needs storage access. Needs
                                # require_vended_credentials = true, client_credentials
                                # auth, policy.engine = "ranger" and `catalog_scoped`.
                                # Grant `select` explicitly first: no policy means no read.
                                # Writes keep using the person's delegated credentials
                                # unless engine_write = true (opt-in): then a write needs the
                                # policy `update` grant (no tag access policy denying it),
                                # and only then uses this client's keys. Needs
                                # catalog_scoped as well. See Operations > Catalogs.
engine_write = false
tvf_prefixes = []               # Extra object-store prefixes file TVFs may read in sessions
                                # scoped to THIS catalog only; added to [storage.tvf]
                                # allowed_object_store_prefixes. Also on [catalogs.<name>].
                                # Opens only when the catalog answered the caller's own
                                # bearer (per-user REST auth), never on the name alone.
                                # Entries here and in the global list expand {user} and
                                # {catalog} (the session catalog, under the same proof).

# `catalog_url` accepts any Iceberg REST endpoint. SQE has been
# verified live against Apache Polaris, Project Nessie 0.107+,
# Unity Catalog OSS, AWS Glue Iceberg REST, and AWS S3 Tables REST.
# For AWS REST endpoints the vendored REST client signs requests
# with SigV4 when the server advertises `rest.sigv4-enabled=true`
# in its /v1/config defaults.

# When `[catalog.backend]` is omitted, SQE defaults to `type = "rest"`
# and uses `catalog_url` + `warehouse` above. To target a non-REST
# catalog (HMS, AWS Glue native, AWS S3 Tables native, JDBC, Hadoop),
# set the backend block explicitly. See `docs/book/src/getting-started/
# catalogs.md` for the full per-backend reference.

# [catalog.backend]
# type = "hms"
# uri  = "metastore.example.com:9083"
# warehouse = "s3a://my-bucket/warehouse"

# [catalog.backend]
# type   = "glue"
# region = "eu-central-1"
# warehouse = "s3://my-bucket/warehouse"
# # endpoint = "http://localhost:4566"   # optional, e.g. LocalStack

# [catalog.backend]
# type             = "s3tables"
# table_bucket_arn = "arn:aws:s3tables:eu-west-1:123456789012:bucket/my-bucket"
# # endpoint_url   = "http://localhost:4566"

# [catalog.backend]
# type      = "jdbc"
# url       = "postgresql://user:pass@host:5432/iceberg"
# warehouse = "s3://my-bucket/warehouse"

# [catalog.backend]
# type      = "hadoop"
# warehouse = "s3://my-bucket/warehouse"

# Non-REST backends dispatch through the upstream
# `iceberg-catalog-loader` crate. End-to-end SQL through HMS, Glue,
# S3 Tables, and JDBC works on main today. Hadoop has its own
# dispatch in `crates/sqe-catalog/src/backends/hadoop.rs`.

[storage]
s3_endpoint = "http://s3:9000"
s3_region = "us-east-1"
s3_access_key = ""              # Set via SQE_STORAGE__S3_ACCESS_KEY
s3_secret_key = ""              # Set via SQE_STORAGE__S3_SECRET_KEY
s3_path_style = true            # true for MinIO/Ceph, false for AWS S3
s3_allow_http = false           # Allow plaintext HTTP for S3 (dev/test only)
concurrent_requests_per_file = 4 # Max concurrent byte-range requests per file
max_concurrent_files = 8        # Max files fetched concurrently
prefetch_buffer = "32MB"        # Prefetch buffer for overlapping footer reads
# coalesce_threshold and footer_cache_size are documented in
# architecture/streaming-execution.md alongside the S3 I/O pipeline.

[storage.tvf]
# Paths file TVFs (read_parquet, read_csv, read_json) may read with the
# engine's credentials. Server mode denies every object-store path not
# listed. Never list table data: see features/read-parquet.md.
allowed_object_store_prefixes = []   # e.g. ["s3://landing/{user}/"]
allow_local_paths = false
allow_http = false

[hive]
# Where Hive external table data may live, checked for the session
# user on CREATE, ADD PARTITION and every load. File TVFs are refused under
# these prefixes. A [[hive.roots]] entry adds `data_prefixes` of its own.
# While neither is set, the [storage.tvf] list is used instead (deprecated;
# see reference/hive-external-tables.md).
allowed_data_prefixes = []           # e.g. ["s3://lake/hive/"]

# Access control and policy are two independent axes. See
# [GRANT and REVOKE](../sql-reference/grant-revoke.md) for the full model.

[access_control]
# Where GRANT/REVOKE are stored and resolved.
backend = "none"                # none (default) | polaris | ranger | chameleon

[policy]
# Fine-grained enforcement engine (row filters + column masks).
# One of: passthrough (default), in-memory, ranger.
engine = "passthrough"
# Which mask wins on a column a resource mask and a tag mask both cover:
# tag (default), resource or refuse.
mask_precedence = "tag"
# A schema's tags (ALTER SCHEMA ... SET TAGS) apply to every column of its
# tables. Off by default; with it on, a schema whose tags cannot be read
# refuses every read of its tables.
inherit_schema_tags = false
# A catalog's tags (ALTER CATALOG ... SET TAGS) apply to every column of every
# table in it, independent of inherit_schema_tags. Off by default; with it on,
# a catalog whose tags cannot be read refuses every read of its tables, so
# every principal that reads tables in it needs CATALOG_READ_PROPERTIES on the
# Polaris catalog (without it reads are refused, not unmasked).
# Enforced by SQE only, not projected to Ranger.
inherit_catalog_tags = false

[session]
idle_timeout_secs = 900         # 15 min, sessions idle longer are expired
absolute_timeout_secs = 28800   # 8 hours, hard session lifetime cap
persistence = "memory"          # "memory" (default) or "file"
persistence_path = "/tmp/sqe-sessions.json"  # Path for file-based persistence
snapshot_interval_secs = 60     # How often file persistence snapshots sessions to disk
# Optional CREATE SECRET snapshot (plaintext JSON, mode 0600). Empty = memory
# only. ATTACH mounts stay process-local even when this is set.
# secrets_path = "/var/lib/sqe/secrets.json"

# Optional: sessions of one OAuth client (matched on the token's azp) must
# carry a signed catalog scope and see only the catalogs it lists.
# See "Signed catalog scope" in the security model page.
# [session.catalog_scope]
# client_id = "orchestrator-runs"
# issuer = "https://orchestrator.example.com"
# jwks_url = "https://orchestrator.example.com/.well-known/jwks.json"
# header_name = "x-sqe-catalog-scope"   # also the Flight SQL metadata key
# token_type = "sqe-catalog-scope+jwt"  # JOSE typ read; JWT or none also read, others refused
# mode = "binding"   # binding: narrow to the scope's catalogs (default)
#                    # union: require and verify the scope, do not narrow
#                    # off: ignore the header; client_id/issuer/jwks_url not needed

[query]
timeout_secs = 300              # 5 min, max execution time per query
max_result_rows = 1000000       # Max rows per query (0 = unlimited)
max_concurrent_queries = 100    # Concurrency limit (0 = unlimited)
queue_max = 0                   # Statements that may wait for a slot when all are taken,
                                # served round robin per user. 0 refuses at once.
queue_timeout_secs = 30         # How long a queued statement waits before it is refused
max_query_memory = "256MB"      # Per-query memory limit
pressure_admission_memory = "64MB" # Per-query cap for a read admitted while the coordinator
                                # pool is red (>95% used). SHOW/DESCRIBE/EXPLAIN pass at red;
                                # every statement that is neither a read nor one of those
                                # (writes, DDL, SET, BEGIN/COMMIT/ROLLBACK) is refused.
                                # "0" refuses reads too.
slow_query_threshold_secs = 30  # WARN-log threshold for slow queries
distribution_threshold = "128MB" # Min scan size to distribute to workers
distribution_file_threshold = 4 # Min file count to distribute
target_task_size = "256MB"      # Target scan task size for bin-packing
distribution_fallback = "error" # "error" (default) fails a query whose scan could not be
                                # distributed (manifest listing, scheduling, plan rebuild);
                                # "local" logs it and runs the scan on the coordinator.
                                # Policy skips (below threshold, no workers) always run
                                # locally and are counted in
                                # sqe_scheduler_decisions_total{decision="local",reason=...}
join_fallback = true            # A read query whose hash join exhausts max_query_memory before
                                # its first row is planned once more with sort-merge joins,
                                # which spill, and run on the coordinator. Needs spill_to_disk.
                                # Counted in sqe_join_fallback_total{outcome}.
memory_rerun = true             # A read query the coordinator pool refuses before its first row,
                                # with room left under max_query_memory, waits until the pool can
                                # hold a full max_query_memory (at most half the pool) and runs
                                # again on the coordinator, one rerun at a time; the wait ends at
                                # timeout_secs. outcome="rerun" / "rerun_timeout".
sort_mode = "adaptive"          # "adaptive", "partition_only", or "strict"
max_cartesian_rows = 10000000000 # Refuse a read whose cross join or nested-loop join (no
                                # equal-key condition) would evaluate more row pairs than this,
                                # judged from the inputs' row-count statistics before it runs.
                                # Joins run on the coordinator. An input without statistics is
                                # admitted. 0 = no limit.

# Write-path memory safety (see Features -> Write Path)
write_buffer_tracking = true    # Pool-track write buffers; big writes fail with ResourceExhausted, not OOM
fanout_max_open_writers = 0     # Cap on open per-partition writers (0 = auto: pool-derived, 8..1024)
fanout_buffer_budget = "0"      # Byte budget for buffered fanout memory, "512MB" style (0 = auto: pool/8)
merge_target_streaming = false  # Stream CoW MERGE target from files instead of buffering (opt-in, needs write_buffer_tracking)

[query.role_overrides]          # Per-role timeout overrides (seconds)
# admin = 3600                  # Admins get 1 hour
# analyst = 600                 # Analysts get 10 minutes

[query_cache]
enabled = false                 # Enable query result caching (disabled by default under policy engines)
max_memory_mb = 128             # Total cache memory budget
max_entry_mb = 5                # Max size per cached result
ttl_secs = 300                  # Cache entry TTL
# Cache semantics under policy engines (Ranger, in-memory, plan rewriter):
# Each cached entry is bound to the policy fingerprint active when it was produced.
# A policy change (bundle update, row filter tighten, new mask) makes older entries
# misses. ALTER TABLE and RENAME evict everything (tag-based masks live on the table,
# outside the fingerprint), as do CREATE and DROP VIEW. Tables or views changed from
# another engine are only seen after ttl_secs; keep it short if such views restrict
# access. Engines without a fingerprint keep the cache off.
# PassthroughEnforcer has a constant fingerprint, so cache works normally.

[query_history]
max_entries = 10000             # Max queries retained in history
ttl_secs = 1800                 # History entry TTL (30 min)
lookback_secs = 86400           # system.runtime.query_history: audit log window read when the query has no bound on "end"/"created"

[rate_limit]
enabled = false                 # Enable every limiter below
# Statements a caller asked for: Flight SQL, Trino HTTP, and the MCP tools
# execute_sql_readonly, sample_rows, execute_sql_change, refresh_metadata.
per_user_queries_per_minute = 60
global_queries_per_minute = 1000
# Metadata browsing: Flight SQL GetTables/GetSchemas and one charge per MCP
# metadata tool call (list_*, describe_*, search_tables, get_table_*,
# explain_query). The SHOW statements a tool issues inside one call are not
# charged, so a search over 135 schemas costs one unit, not 136.
metadata_per_user_per_minute = 120
# Credential presentations per (peer, principal) before any provider runs;
# the per-peer budget is five times this. Denials are 429 with Retry-After
# and a JSON body naming the limiter, the window and these knobs.
auth_attempts_per_minute = 10
# How many presentations one (peer, principal) may make at once before the
# rate applies: an MCP agent fans a dozen metadata calls out in one second.
auth_burst = 20

[quack_client]
enabled = false                 # Enable quack_query(uri, sql) TVF (finding 604). Disabled by default: SSRF risk.
allowed_roles = []              # Roles permitted to call quack_query; must be non-empty when enabled
allowed_hosts = []              # Exact host:port allow-list for quack_query targets; must be non-empty when enabled
max_result_bytes = 67108864     # Byte cap for quack_query results (default 64 MiB); enforced while decoding chunks

# When enabled, quack_query(uri, sql) takes exactly two arguments (URI string and SQL string).
# The session's own bearer token is forwarded; no SQL-literal tokens accepted.
# Destinations are validated against allowed_hosts before any socket is opened.
# Loopback, link-local (169.254.x.x), and private (10/172.16/192.168) addresses must be listed explicitly.



[metrics]
prometheus_port = 9090          # Prometheus /metrics endpoint
otlp_endpoint = ""              # OTLP gRPC endpoint (empty = disabled)
traces_otlp_endpoint = ""       # trace-only OTLP gRPC endpoint
trace_sample_rate = 0.01         # 0.0 to 1.0
audit_log_path = ""             # Audit JSONL file (empty = disabled)

[metrics.audit]
format = "native"               # native | ocsf | both
queue_capacity = 10000          # bounded writer queue; drops increment
                                # sqe_audit_events_dropped_total{reason="queue_full"}
fail_mode = "open"              # open: drop events and keep serving
                                # closed: QueryHandler refuses new statements
                                # when the queue is full or the writer is gone
omit_query_text = false         # true: no SQL text, only query_hash + text_len
omit_actor_identity = false     # true: no actor email or roles

# Advisory / active auto-compaction (Phase 4a+). Off by default: no
# maintenance principal is constructed and no scheduler task runs
# unless mode is set. See "Maintenance (auto-compaction)" below.
[maintenance]
mode = "off"                    # "off" (default) | "advisory" | "active"
orphan_min_age_secs = 86400     # a deleting remove_orphan_files refuses an
                                # older_than newer than now minus this (one day)

# Required only when mode != "off" (validation rejects mode without this block).
# [maintenance.principal]
# token_endpoint = "https://idp.example.com/realms/sqe/protocol/openid-connect/token"
# client_id = "sqe-maintenance"
# client_secret = ""            # TOML-only in Phase 4a; no env var override yet
# scope = "PRINCIPAL_ROLE:sqe_maintenance"
# user_id = "svc-sqe-maintenance"   # audit display identity
# roles = ["maintenance"]
# refresh_skew_secs = 60

[maintenance.scheduler]
enabled = false                 # in-process tick loop off by default; drive via
                                 # an external Kubernetes CronJob instead, or flip
                                 # this on for an in-coordinator loop
tick_secs = 60                  # how often the loop wakes up when enabled
schedule = "0 2 * * *"          # global default cron; per-table property overrides
jitter_secs = 900               # per-table jitter so a fleet doesn't all fire at once
max_concurrent_jobs = 1         # bounded concurrency: 1 compaction at a time by default
                                # increases parallelism when > 1 (discovery cache allows this).
                                # Discovery caches properties per table across ticks.
discovery_cache_ticks = 5       # How many scheduler ticks a table's cached properties stay fresh.
                                # 0 is treated as 1 (re-load every tick). Discovery
                                # lists all tables every tick to detect new tables and changes.
lease = "catalog"               # "none" | "catalog" | "kubernetes"
lease_ttl_secs = 300
state_table = "sqe_system.maintenance_log"  # operator-created; see note below
single_scheduler_acknowledged = false       # required true for enabled=true + lease="none"

[maintenance.compaction]
target_file_size_bytes = 536870912   # 512 MiB
min_input_files = 5
delete_file_threshold = 2
delete_ratio_threshold = 0.0      # 0 < r <= 1 rewrites files with that share of rows deleted (V3); 0 = off
strategy = "binpack"             # "binpack" | "sort" | "zorder"

[maintenance.distribution]
mode = "auto"                    # "auto" (default) | "local" | "require"
min_workers = 2
max_inflight_groups_per_worker = 1
group_attempts = 2
group_timeout_secs = 3600
group_heartbeat_timeout_secs = 120
partial_progress = false
partial_progress_batch = 10
```

## Environment Variable Overrides

Every config field can be overridden via environment variable. Convention: `SQE_<SECTION>__<FIELD>` (double underscore separating section from field).

| Env Var | Config Field | Type |
|---|---|---|
| **Coordinator** | | |
| `SQE_COORDINATOR__FLIGHT_SQL_PORT` | `coordinator.flight_sql_port` | u16 |
| `SQE_COORDINATOR__TRINO_HTTP_PORT` | `coordinator.trino_http_port` | u16 |
| `SQE_COORDINATOR__MODE` | `coordinator.mode` | string |
| `SQE_COORDINATOR__DEBUG` | `coordinator.debug` | bool |
| **TLS** | | |
| `SQE_TLS__CERT_FILE` | `coordinator.tls.cert_file` | string |
| `SQE_TLS__KEY_FILE` | `coordinator.tls.key_file` | string |
| `SQE_TLS__CA_FILE` | `coordinator.tls.ca_file` | string |
| **Worker** | | |
| `SQE_WORKER__COORDINATOR_URL` | `worker.coordinator_url` | string |
| `SQE_WORKER__FLIGHT_PORT` | `worker.flight_port` | u16 |
| `SQE_WORKER__ADVERTISE_URL` | `worker.advertise_url` | string |
| `SQE_WORKER__HEARTBEAT_INTERVAL_SECS` | `worker.heartbeat_interval_secs` | u64 |
| `SQE_WORKER__MEMORY_LIMIT` | `worker.memory_limit` | string |
| `SQE_WORKER__SPILL_TO_DISK` | `worker.spill_to_disk` | bool |
| `SQE_WORKER__SPILL_DIR` | `worker.spill_dir` | string |
| **Auth** | | |
| `SQE_AUTH__KEYCLOAK_URL` | `auth.keycloak_url` | string |
| `SQE_AUTH__REALM` | `auth.realm` | string |
| `SQE_AUTH__TOKEN_ENDPOINT` | `auth.token_endpoint` | string |
| `SQE_AUTH__CLIENT_ID` | `auth.client_id` | string |
| `SQE_AUTH__CLIENT_SECRET` | `auth.client_secret` | string |
| `SQE_AUTH__TOKEN_REFRESH_BUFFER_SECS` | `auth.token_refresh_buffer_secs` | u64 |
| `SQE_AUTH__SSL_VERIFICATION` | `auth.ssl_verification` | bool |
| **Catalog** | | |
| `SQE_CATALOG__CATALOG_URL` | `catalog.catalog_url` | string |
| `SQE_CATALOG__POLARIS_URL` | `catalog.catalog_url` (legacy alias) | string |
| `SQE_CATALOG__WAREHOUSE` | `catalog.warehouse` | string |
| `SQE_CATALOG__ACCESS_DELEGATION` | `catalog.access_delegation` | `none` / `vended-credentials` |
| `SQE_CATALOG__REQUIRE_VENDED_CREDENTIALS` | `catalog.require_vended_credentials` | bool |
| `SQE_CATALOG__CREDENTIALS__*` | `catalog.credentials.*` (`type`, `token_endpoint`, `client_id`, `client_secret`, `scope`) | table |
| `SQE_CATALOG__METADATA_CACHE_TTL_SECS` | `catalog.metadata_cache_ttl_secs` | u64 |
| `SQE_CATALOG__REVALIDATE_EACH_STATEMENT` | `catalog.revalidate_each_statement` | bool |
| `SQE_CATALOG__DEFAULT_TABLE_FORMAT_VERSION` | `catalog.default_table_format_version` | u8 |
| **Storage** | | |
| `SQE_STORAGE__S3_ENDPOINT` | `storage.s3_endpoint` | string |
| `SQE_STORAGE__S3_REGION` | `storage.s3_region` | string |
| `SQE_STORAGE__S3_ACCESS_KEY` | `storage.s3_access_key` | string |
| `SQE_STORAGE__S3_SECRET_KEY` | `storage.s3_secret_key` | string |
| `SQE_STORAGE__S3_PATH_STYLE` | `storage.s3_path_style` | bool |
| **Policy** | | |
| `SQE_POLICY__ENGINE` | `policy.engine` | string |
| `SQE_POLICY__MASK_PRECEDENCE` | `policy.mask_precedence` | string |
| `SQE_POLICY__INHERIT_SCHEMA_TAGS` | `policy.inherit_schema_tags` | bool |
| `SQE_POLICY__INHERIT_CATALOG_TAGS` | `policy.inherit_catalog_tags` | bool |
| **Session** | | |
| `SQE_SESSION__IDLE_TIMEOUT_SECS` | `session.idle_timeout_secs` | u64 |
| `SQE_SESSION__ABSOLUTE_TIMEOUT_SECS` | `session.absolute_timeout_secs` | u64 |
| **Query** | | |
| `SQE_QUERY__TIMEOUT_SECS` | `query.timeout_secs` | u64 |
| `SQE_QUERY__MAX_CARTESIAN_ROWS` | `query.max_cartesian_rows` | u64 |
| **Rate Limit** | | |
| `SQE_RATE_LIMIT__ENABLED` | `rate_limit.enabled` | bool |
| `SQE_RATE_LIMIT__PER_USER_QUERIES_PER_MINUTE` | `rate_limit.per_user_queries_per_minute` | u32 |
| `SQE_RATE_LIMIT__GLOBAL_QUERIES_PER_MINUTE` | `rate_limit.global_queries_per_minute` | u32 |
| `SQE_RATE_LIMIT__METADATA_PER_USER_PER_MINUTE` | `rate_limit.metadata_per_user_per_minute` | u32 |
| `SQE_RATE_LIMIT__AUTH_ATTEMPTS_PER_MINUTE` | `rate_limit.auth_attempts_per_minute` | u32 |
| `SQE_RATE_LIMIT__AUTH_BURST` | `rate_limit.auth_burst` | u32 |
| **Metrics** | | |
| `SQE_METRICS__PROMETHEUS_PORT` | `metrics.prometheus_port` | u16 |
| `SQE_METRICS__OTLP_ENDPOINT` | `metrics.otlp_endpoint` | string |
| `SQE_METRICS__TRACES_OTLP_ENDPOINT` | `metrics.traces_otlp_endpoint` | string |
| `SQE_METRICS__TRACE_SAMPLE_RATE` | `metrics.trace_sample_rate` | f64 |
| `SQE_METRICS__AUDIT_LOG_PATH` | `metrics.audit_log_path` | string |
| `SQE_METRICS__AUDIT__QUEUE_CAPACITY` | `metrics.audit.queue_capacity` | usize |
| `SQE_METRICS__AUDIT__FAIL_MODE` | `metrics.audit.fail_mode` | string (`open` or `closed`) |
| `SQE_METRICS__AUDIT__OMIT_QUERY_TEXT` | `metrics.audit.omit_query_text` | bool |
| `SQE_METRICS__AUDIT__OMIT_ACTOR_IDENTITY` | `metrics.audit.omit_actor_identity` | bool |

Boolean values accept: `true`/`false`, `1`/`0`, `yes`/`no`.

## TLS

One TLS block configures every SQE listener and every in-cluster client hop: Flight SQL, the worker Flight port, the MCP endpoint, and the DuckDB Quack endpoint.

**Server-side TLS:** Set `cert_file` and `key_file` to enable. When both are set, the server listens on TLS; when omitted, plaintext.

**mTLS (mutual TLS):** Set `ca_file` to a PEM CA bundle. Clients must present a certificate signed by this CA. The requirement applies to all listeners, not only Flight SQL.

**Client side:** `ca_file` is also the trust root the coordinator uses to reach `https://` workers and the worker uses to reach an `https://` coordinator. Without it the client falls back to the platform trust store, which will not contain a private cluster CA. Set `ca_file` on both ends of a cluster that runs its own CA.

Every listener negotiates TLS 1.2 or TLS 1.3 and nothing older. TLS 1.2 stays on the listeners on purpose: older JDBC, ODBC and Python clients still need it, and a client that speaks 1.3 gets 1.3. The outbound OTLP and audit-export connections negotiate TLS 1.3 with any current collector. If your policy requires TLS 1.3 only, enforce it at the ingress in front of SQE.

```toml
[coordinator.tls]
cert_file = "/etc/sqe/server.crt"
key_file  = "/etc/sqe/server.key"
ca_file   = "/etc/sqe/ca.crt"    # Optional: enables mTLS, and is the client trust root
```

### Per-worker certificates

Workers inherit `[coordinator.tls]` by default, which is the single-cert development setup. In a real cluster the coordinator's certificate cannot validate for a worker's own URL, so give each worker its own identity:

```toml
[worker.tls]
cert_file = "/etc/sqe/worker.crt"
key_file  = "/etc/sqe/worker.key"
ca_file   = "/etc/sqe/ca.crt"
# allow_ip_advertise = true   # only when the certificate carries IP SANs
```

With TLS on, `worker.advertise_url` must resolve to a hostname. A worker that would advertise a bare IP, which is what the default `POD_IP` derivation produces, refuses to start: the coordinator verifies the worker certificate against the address it dials. Set `advertise_url` to the pod's DNS name, or set `allow_ip_advertise = true` when the certificate really does carry the IP SANs.

### Certificate rotation

The HTTP listeners (MCP, Quack, and the Trino HTTPS port with `[coordinator.trino_tls]`) poll `cert_file` and `key_file` every 60 seconds and swap the certificate in place. A cert-manager renewal is picked up within about a minute, with no dropped connections and no restart. A half-written pair is rejected and retried on the next poll, so the listener never serves a mismatched cert and key.

The Flight (gRPC) listener does not do this. tonic builds its TLS acceptor once at startup and offers no way to replace it on a live server, so the Flight port keeps serving the certificate it booted with. Cover that in Kubernetes with a reloader sidecar that restarts the pod when the TLS secret changes:

```yaml
metadata:
  annotations:
    reloader.stakater.com/auto: "true"
```

With `coordinator.shutdown_drain_secs` set, that restart drains in-flight queries at the graceful boundary instead of killing them.

Validation rules:
- If either `cert_file` or `key_file` is set, both must be set
- All referenced files must exist when TLS is enabled
- `ca_file` is optional; when set, it must also exist
- The same shape rules apply to `[worker.tls]`
- TLS on with `https://` entries in `coordinator.worker_urls` requires a client trust root, either `ca_file` or the platform store

## Authentication Modes

SQE supports two OAuth2 flows, selected by which config fields are populated:

### OIDC Password Grant (Keycloak)

For environments with Keycloak (or any OIDC provider supporting ROPC). The coordinator exchanges the user's username/password for tokens:

```toml
[auth]
keycloak_url = "https://keycloak.example.com"
realm = "iceberg"
client_id = "sqe-client"
```

### OAuth2 Client Credentials

For service-to-service auth or providers without ROPC support. The coordinator obtains tokens using a client ID and secret. Set `token_endpoint` directly:

```toml
[auth]
token_endpoint = "http://polaris:8181/api/catalog/v1/oauth/tokens"
client_id = "root"
client_secret = "s3cr3t"
```

At least one of `keycloak_url` or `token_endpoint` must be configured. If both are set, `keycloak_url` takes priority (OIDC mode).

### Provider chain

The two flows above are the single-provider shorthand. For anything beyond one OIDC provider, configure a chain of `[[auth.providers]]` entries. SQE tries each in order and the first that authenticates a request wins. The chain takes precedence over the legacy `[auth]` fields when it is non-empty, and the legacy fields stay backward-compatible for existing single-provider configs.

Each entry requires a `type`:

| Type | Required fields | Description |
|------|-----------------|-------------|
| `oidc_password` | `token_url`, `client_id` | OIDC Resource Owner Password Credentials |
| `client_credentials` | `token_endpoint`, `client_id`, `client_secret` | OAuth2 client credentials |
| `oidc_m2m` | `token_endpoint`, `client_id`, `client_secret` | OIDC machine-to-machine client-credentials (Unity Catalog and generic IdPs) |
| `bearer_token` | `jwks_url` | Pre-obtained JWT validated via JWKS |
| `bearer_passthrough` | none | Any bearer, forwarded to the catalog unvalidated, under one configured `user` and `roles`. Only behind a proxy that validates the token, or when the catalog is the sole check |
| `token_exchange` | `token_url`, `client_id` | RFC 8693 token exchange |
| `aws_iam` | none | AWS IAM via STS `GetCallerIdentity` |
| `api_key` | `keys_file` | API key from a TOML keys file |
| `mtls` | none | Reserved; startup rejects it because current listeners do not extract verified peer identities |
| `anonymous` | none | Fixed identity for dev / test |

The `mtls` auth provider is reserved. Transport mutual TLS through the configured client CA still verifies client certificates, but current adapters do not map those certificates to a SQL identity.

A common production chain accepts both interactive logins (password grant) and pre-minted JWTs from programmatic clients:

```toml
[[auth.providers]]
type = "oidc_password"
token_url = "https://keycloak.example.com/realms/iceberg/protocol/openid-connect/token"
client_id = "sqe-client"
client_secret = "your-client-secret"   # via SQE_AUTH__CLIENT_SECRET
roles_claim = "realm_access.roles"

[[auth.providers]]
type = "bearer_token"
jwks_url = "https://keycloak.example.com/realms/iceberg/protocol/openid-connect/certs"
issuer = "https://keycloak.example.com/realms/iceberg"
```

**Bearer Token Provider Options (finding 207):**

```toml
[[auth.providers]]
type = "bearer_token"
jwks_url = "https://keycloak.example.com/realms/iceberg/protocol/openid-connect/certs"
issuer = "https://keycloak.example.com/realms/iceberg"  # Required unless allow_unbounded_issuer = true
leeway_secs = 60                                        # Clock skew tolerance (default 60)
allow_unbounded_issuer = false                          # Allow missing/empty issuer (dev/test only)
```

- `issuer`: Required. The OIDC `iss` claim must match this value. Required unless `allow_unbounded_issuer = true`. When omitted, SQE fails at startup.
- `leeway_secs`: Clock skew tolerance for token validation, including `exp`, `nbf` and `iat` claims. Default 60 seconds.
- `allow_unbounded_issuer`: Opt-out for development. Allows tokens without issuer validation. Never set in production.
- EC keys (`ES256`, `ES384`) are supported automatically. Keys are pinned per-entry based on the JWK `alg` field.


Auth0 and Okta use the same two-provider shape, differing only in `token_url`, `jwks_url`, `issuer`, and the `roles_claim` path (Auth0 uses a namespaced claim, Okta uses `groups`).

AWS IAM verifies every access key and secret with STS `GetCallerIdentity`, then maps the caller ARN to SQE roles. There is no config-only mode: `validate_with_sts = false` fails at startup.

```toml
[[auth.providers]]
type = "aws_iam"
region = "eu-west-1"

[auth.role_mappings]
"arn:aws:iam::123456789012:role/DataAnalyst" = ["analyst", "reader"]
"arn:aws:iam::123456789012:role/DataEngineer" = ["admin"]
```

API keys read from a separate TOML file, each key carrying a user and roles:

```toml
[[auth.providers]]
type = "api_key"
keys_file = "/etc/sqe/api-keys.toml"
key_prefix = "sqe_"
```

```toml
# api-keys.toml
[[keys]]
# nosemgrep: opt.aikido.semgrep-rules.generic.secrets.gitleaks.generic-api-key -- placeholder value
key = "sqe_abc123def456"
user = "service-account-etl"
roles = ["writer"]
```

Unity Catalog REST accepts OAuth2 client-credentials (machine-to-machine) in addition to personal access tokens. The `oidc_m2m` provider caches the access token and refreshes it shortly before expiry, so catalog requests never see a stale token:

```toml
[catalog]
catalog_url = "https://<workspace>.cloud.databricks.com/api/2.1/unity-catalog"
warehouse = "main"

[[auth.providers]]
type = "oidc_m2m"
token_endpoint = "https://<workspace>.cloud.databricks.com/oidc/v1/token"
client_id = "<service-principal-application-id>"
client_secret = "<service-principal-secret>"
scope = "all-apis"
```

#### Catalog token exchange

A person's token is often minted for SQE (`aud=sqe`), while the catalog accepts only tokens minted for itself. Configure `[auth.catalog_token_exchange]` and SQE exchanges the token at the IdP (RFC 8693) before it reaches the catalog:

```toml
[auth.catalog_token_exchange]
token_url = "https://idp.example.com/realms/iceberg/protocol/openid-connect/token"
client_id = "sqe-engine"
client_secret_file = "/run/secrets/sqe-engine"   # or client_secret, or SQE_AUTH__CATALOG_TOKEN_EXCHANGE__CLIENT_SECRET
audience = "polaris"
# scope = "catalog"                              # optional
```

| Field | Required | Meaning |
|-------|----------|---------|
| `token_url` | yes | IdP token endpoint |
| `client_id` | yes | The engine's client at the IdP, allowed to exchange |
| `client_secret` / `client_secret_file` | no, at most one | Client secret; the file is read on every exchange, so a rotated secret applies without a restart |
| `audience` | yes | Audience of the token the catalog receives |
| `scope` | no | Scope requested with the exchange |

The exchange applies to identities from `bearer_token`, `bearer_passthrough` and `oidc_password`, the providers that hand the person's own token to the catalog. Service principals, API keys, AWS IAM and the `token_exchange` provider keep their own catalog token. The block needs `[[auth.providers]]`; with the legacy `[auth]` fields the server refuses to start.

User, groups and roles come from the validated original token. The exchanged token is only carried to the catalog, and the IdP keeps the `act` chain in it. A refused exchange, an unreachable IdP or an exchanged token for another `sub` refuses the login. Once the block is set, a token from those three providers never reaches the catalog as presented. SQE caches each exchanged token per original token until either token expires, minus 30 seconds, so two queries with one token make one exchange. The session ends when the exchanged token expires.

The exchanged token becomes the session's token for everything that reads with the person's token: every catalog with session-bearer auth, the Polaris and Chameleon grant backends and the bearer forwarded by `quack_query`. Give the audience access to all of them, or keep services that need the original audience out of a configuration with the exchange.

The `anonymous` provider pins a fixed identity for dev and test. SQE logs a startup warning whenever it is configured.

```toml
[[auth.providers]]
type = "anonymous"
user = "dev-user"
roles = ["admin"]
```

For browser-based logins without a username and password, configure the OAuth2 authorization-code flow under `[auth.external]`:

```toml
[auth.external]
issuer = "https://keycloak.example.com/realms/iceberg"
client_id = "sqe-cli"
scopes = ["openid", "profile"]
```

## Maintenance (auto-compaction)

`[maintenance]` configures SQE's background compaction subsystem: a
non-human service principal, an in-coordinator scheduler loop, and the
sizing knobs `CALL system.rewrite_data_files` and `CALL
system.table_health` both use. Phase 4a shipped the advisory arm: it
reports compaction debt but never mutates a table. Phase 4b adds the
active arm: with `mode = "active"`, the scheduler commits real
`rewrite_data_files` rewrites against opted-in, due tables on a cron
schedule, through the same code path `CALL system.rewrite_data_files`
uses interactively.

Advisory is the recommended first step for any new deployment. Run it
long enough to see real compaction debt and validate the schedule and
per-table knobs before opting a table into active mode. Active mode
mutates data files and commits new snapshots; treat the switch from
advisory to active per table as a deliberate, reviewed change, not a
default.

### The mode ladder

`maintenance.mode` gates the whole subsystem and only moves up a ladder an
operator chooses explicitly:

- `"off"` (default). No maintenance principal is constructed, no scheduler
  task is spawned, `[maintenance.principal]` is not required.
- `"advisory"`. The scheduler loop (if `scheduler.enabled = true`) discovers
  opted-in tables and publishes health/metrics per table, the same report
  `CALL system.table_health` returns. Nothing is rewritten.
- `"active"`. The scheduler commits real `rewrite_data_files` rewrites, on
  the configured cron schedule, against tables that are both due and
  opted in via the per-table `sqe.maintenance.enabled` property. A due,
  opted-in table with no eligible compaction debt is skipped (a `skipped`
  `maintenance_log` row, not a rewrite); see "The three gates" and
  "`sqe_system.maintenance_log`" below.

Any mode beyond `"off"` requires a `[maintenance.principal]` block.
Validation rejects the config otherwise, so a typo'd `mode` value cannot
silently run with no credentials.

`mode = "off"` is total absence, not a runtime no-op: coordinator bootstrap
constructs neither the maintenance principal nor the scheduler task when
`mode` is `"off"`, so there is nothing in the process that could reach a
table, not merely a loop that declines to run. `CALL system.table_health`
is unaffected by `mode`: it is a plain read-only procedure available to any
session with `SELECT` on the table, regardless of the maintenance
subsystem's state.

### The maintenance principal

`[maintenance.principal]` is a dedicated OAuth2 client-credentials (M2M)
identity used solely by the maintenance scheduler. It is never added to
the interactive auth chain (`[[auth.providers]]`), so the query path
cannot authenticate as this principal even by accident. Fields:
`token_endpoint`, `client_id`, `client_secret`, `scope`, `user_id` (the
audit display identity for events this principal emits), `roles`, and
`refresh_skew_secs` (pre-emptive token refresh before expiry, default 60).

`client_secret` is a `SecretString`: it never round-trips through a
config-dump path and zeroizes on drop, same treatment as `auth.client_secret`.
Unlike `auth.client_secret`, there is no `SQE_MAINTENANCE__...` environment
variable override wired up in Phase 4a, so keep it out of a checked-in TOML
file and mount it in via a file-based secret instead.

Startup validation warns (not an error) if `maintenance.principal.client_id`
matches a configured auth-provider `client_id`: sharing an identity between
the interactive and maintenance paths makes audit trails ambiguous about
which one acted.

### The scheduler loop

`[maintenance.scheduler].enabled` defaults to `false`. A `false` value
suits external-trigger deployments: leave the in-process loop off and drive
timing from a Kubernetes `CronJob` (`concurrencyPolicy: Forbid`) that issues
the maintenance `CALL` on its own schedule. Set `enabled = true` to run the
tick loop inside the coordinator instead; it wakes every `tick_secs`
seconds and evaluates `schedule` for every opted-in table.

`schedule` is a standard 5-field cron expression (minute hour day-of-month
month day-of-week), e.g. the default `"0 2 * * *"` for daily at 02:00.
SQE evaluates it in UTC, never the host's local timezone. A per-table
`sqe.maintenance.compaction.schedule` property overrides the global
`schedule` for that table; see "Per-table overrides" below.

`jitter_secs` adds a deterministic, per-table delay on top of each cron
fire time, so a fleet of tables sharing one schedule does not all fire in
the same tick and thunder against Polaris/S3 simultaneously. The delay is
a hash of the table's identifier modulo `jitter_secs`, so it is stable
across ticks and restarts for a given table. `jitter_secs = 0` removes
that stagger delay only: the effective fire instant then equals the raw
cron fire time exactly, but the cron schedule is still parsed and
enforced as normal. A table is never treated as always-due just because
its jitter is zero.

### The lease ladder

`lease` is the double-fire guard for multi-coordinator deployments: which
backend (if any) the scheduler uses to keep two coordinators from both
compacting the same table in the same window. Three settings:

- `"none"`. No lease. Fine for a single-coordinator deployment, and only
  for one: validation rejects `scheduler.enabled = true` with
  `lease = "none"` unless `single_scheduler_acknowledged = true` is also
  set, an explicit operator opt-in rather than a silent default. Running
  the in-process scheduler unleased against more than one coordinator can
  make them both dispatch a rewrite for the same table at once; see
  "Multi-coordinator HA" below for why that wastes work rather than
  corrupting data.
- `"catalog"` (default). Before dispatching the one expensive step of a
  tick, the rewrite itself, the scheduler claims a lease row in
  `state_table` (`sqe_system.maintenance_log`). A coordinator that finds
  the lease already held by another holder skips its tick for that table.
  `lease_ttl_secs` (default 300) bounds how long a crashed holder's claim
  stays valid: past the TTL with no renewal, the next coordinator to check
  steals the expired lease instead of waiting forever. Claiming and
  releasing the lease each commit a row to `state_table`, so catalog mode
  costs a couple of extra state-table commits per due table per tick
  beyond `lease = "none"`. A single-coordinator deployment that does not
  need the guard can set `lease = "none"` (with
  `single_scheduler_acknowledged = true`) to skip that overhead.
- `"kubernetes"`. Not implemented in this release. Validation rejects it
  outright when `scheduler.enabled = true`, naming `"catalog"` (works
  today for multi-coordinator HA) or `"none"` (single-coordinator only)
  as the settings that actually start. Reserved for a future Kubernetes
  `Lease`-object backend.

`tick_secs` and `lease_ttl_secs` must both be greater than zero; either at
zero fails validation.

### Multi-coordinator HA

Two supported ways to run the maintenance subsystem safely across more
than one coordinator:

- Set `scheduler.enabled = true` with `lease = "catalog"` (the default)
  on every coordinator. Each one ticks independently against the same
  cron schedule and the same tables; the catalog lease arbitrates so only
  one of them actually dispatches a rewrite for a given table in a given
  window, and the others skip that tick for that table.
- Leave `scheduler.enabled = false` on every coordinator and drive timing
  externally instead: a Kubernetes `CronJob` with
  `concurrencyPolicy: Forbid` that issues the maintenance `CALL` (e.g.
  `CALL system.rewrite_data_files(...)`) on its own schedule.
  `concurrencyPolicy: Forbid` guarantees the CronJob itself never overlaps
  its own runs, so this shape is HA-safe with no internal lease at all:
  there is only ever one caller in flight.

Neither shape depends on the lease for correctness. If a lease operation
fails, or two coordinators somehow compact the same table concurrently
anyway, Iceberg's optimistic-concurrency commit still guarantees exactly
one of them wins; the other re-plans against the winner's new snapshot and
finds a no-op. The lease only avoids paying for the loser's redundant scan
and rewrite. See
[Distributed compaction](../design-notes/distributed-compaction.md#multi-coordinator-ha-the-lease-is-an-efficiency-layer-not-a-correctness-mechanism)
for the full argument.

### Per-table overrides

A table owner can override the global schedule and every
`[maintenance.compaction]` sizing knob for one table, without touching the
coordinator's config file, via `ALTER TABLE ... SET TBLPROPERTIES`:

| Table property | Overrides |
|---|---|
| `sqe.maintenance.compaction.schedule` | `maintenance.scheduler.schedule` |
| `sqe.maintenance.compaction.target-file-size-bytes` | `maintenance.compaction.target_file_size_bytes` |
| `sqe.maintenance.compaction.min-input-files` | `maintenance.compaction.min_input_files` |
| `sqe.maintenance.compaction.delete-file-threshold` | `maintenance.compaction.delete_file_threshold` |
| `sqe.maintenance.compaction.delete-ratio-threshold` | `maintenance.compaction.delete_ratio_threshold` |
| `sqe.maintenance.compaction.strategy` | `maintenance.compaction.strategy` |

An absent or blank property falls back to the global config value. A
numeric override that fails to parse (or, for the ratio, falls outside 0
to 1) also falls back to the global
value; the scheduler logs a warning naming the property and the rejected
value rather than failing the whole tick over one bad property on one
table. In active mode the resolved, per-table value is what both gates
eligibility and drives the rewrite: a table that loosens an override
(for example a lower `min-input-files`) is evaluated against its own
knob, not the global default it opted out of.

### The three gates

Autonomous mutation requires all three to line up. The advisory scheduler
loop already respects the first two when deciding which tables to
discover and report on; active mode additionally needs the third to hold
before it will commit anything:

1. Global `maintenance.mode` is `"advisory"` or `"active"` (never `"off"`).
2. The table owner has set the per-table property `sqe.maintenance.enabled
   = true` via `ALTER TABLE`. A table without this property is never
   selected, no matter what `mode` is set to.
3. The maintenance principal holds a least-privilege Polaris grant on the
   opted-in namespace: `TABLE_READ_DATA` for advisory mode, plus
   `TABLE_WRITE_DATA` for active mode, no `CREATE`/`DROP`/admin either way.
   Polaris enforces this server-side as defense-in-depth on top of SQE's
   own gates. In active mode, a table with the property but no write grant
   never silently skips: the rewrite attempt fails, and SQE records a
   `failed` `sqe_system.maintenance_log` row plus a
   `sqe_maintenance_job_total{status="failed"}` metric sample for it.

### `sqe_system.maintenance_log`

`maintenance.scheduler.state_table` (default `sqe_system.maintenance_log`)
holds job history, last-run state, and the catalog lease rows. SQE treats
this table as operator-created: nothing in SQE creates it, and the
scheduler degrades to warn-and-skip rather than failing hard when the table
is absent. Create it once with a schema matching `(job_id, table, trigger,
principal, started_at, finished_at, status, files_in, files_out, bytes_in,
bytes_out, rows_removed, snapshot_id, error)` before turning on
`scheduler.enabled`.

`status` is `"advisory"` for every table an advisory-mode tick analyzes.
In active mode a due, opted-in table produces exactly one terminal row per
tick: `"success"` for a committed rewrite, `"skipped"` when the table had
no eligible compaction debt (or the underlying rewrite itself chose to
skip), or `"failed"` for any error along the way (session mint, token
refresh, catalog build, or the rewrite commit itself). One table's
failure never aborts the tick or blocks any other opted-in table from
being considered.

An audit event (`AuditKind::Maintenance`) accompanies every advisory-mode
analysis and every active-mode `"success"` commit. `"skipped"` and
`"failed"` rows are not paired with an audit event; the `maintenance_log`
row plus the `sqe_maintenance_job_total{status=...}` metric sample are
the record of those outcomes.

### Snapshot stamping

Every active-mode commit stamps three Iceberg snapshot-summary
properties: `sqe.maintenance.job-id` (ties the snapshot back to its
`maintenance_log` row), `sqe.maintenance.principal` (the maintenance
service identity that committed it), and `sqe.maintenance.trigger`
(currently always `"scheduled"`). A compaction snapshot is therefore
attributable in the table's own history, independent of the state table:
inspect the snapshot summary directly (Iceberg snapshot metadata, or a
future `DESCRIBE HISTORY`-style surface) rather than `CALL
system.table_health`. `table_health`'s `last_compaction_snapshot_ms`
column is reserved for this but is not yet wired to read it; it always
returns `NULL` in this release.

### Distribution: `mode` picks coordinator-local vs the worker fleet

`[maintenance.distribution]` is active: `mode` decides whether an
active-mode rewrite runs on the coordinator alone or fans its file groups
out to the worker fleet. See [Distributed
compaction](../design-notes/distributed-compaction.md) for the full data
flow (planning, dispatch, worker rewrite, coordinator commit).

- `"auto"` (default). Coordinator-local when the healthy worker count is
  below `min_workers`, fans out to the fleet once it reaches
  `min_workers`.
- `"local"`. Always coordinator-local, even with a fleet present.
- `"require"`. Always fans out; never runs coordinator-local. Below
  `min_workers` it does not fall back to `"local"`, and the two call
  paths react differently, on purpose:
  - A scheduled active-mode tick SKIPS the job loudly: a `skipped`
    `sqe_system.maintenance_log` row, the existing `AuditKind::Maintenance`
    skip event, and a dedicated
    `sqe_maintenance_skipped_total{reason="insufficient_workers"}` metric
    sample an operator can alert on independently of the generic
    `sqe_maintenance_job_total{status="skipped"}` counter (which also
    fires for "no eligible debt").
  - A manual `CALL system.rewrite_data_files(..., distributed =>
    'require')` ERRORS instead: an interactive caller who explicitly asked
    to require the fleet gets a loud failure, never a silent
    coordinator-local rewrite.

`CALL system.rewrite_data_files` also accepts a per-call `distributed =>
'auto'|'local'|'require'` argument that overrides the configured `mode`
for that one call; omit it to use `[maintenance.distribution] mode`. See
[CALL procedures](../sql-reference/procedures.md).

Other knobs, all under `[maintenance.distribution]`:

- `min_workers` (default `2`). The healthy-worker floor `"auto"` and
  `"require"` compare against.
- `max_inflight_groups_per_worker` (default `1`). Hard per-worker cap on
  concurrently dispatched groups. A worker at the cap is never chosen for
  a new group; a group that cannot fit anywhere is deferred and retried
  briefly, never force-assigned past the cap.
- `group_attempts` (default `2`). Retries for one failed group, each on a
  worker other than the one that just failed it. A group that exhausts
  every currently-healthy worker, or every attempt, fails the whole
  job -- a distributed rewrite either commits everything or nothing;
  dispatch never continues once one group has permanently failed.
- `group_timeout_secs` (default `3600`). The real end-to-end bound on one
  group dispatch attempt: from the coordinator's `do_action` call to that
  group's terminal `Done` frame. A worker computes the entire rewrite
  (read, delete-apply, re-encode) before it emits any frame at all, so
  nothing about a hung or slow worker is visible until either this fires
  or the worker finally responds. Size it for the slowest group you
  expect to dispatch.
- `group_heartbeat_timeout_secs` (default `120`). Bounds the wait between
  frames once a worker has started responding (its first `Progress`
  heartbeat). Workers now emit a `Progress` frame every few record batches
  while the rewrite is still running, an internal fixed cadence, not a
  config knob, so a fresh frame arrives well inside this window as long as
  the worker keeps making forward progress. That makes this field a real
  mid-compute liveness bound: a worker that stalls partway through, a
  wedged read or a hung write, stops producing frames and is caught here
  instead of only at the coarser `group_timeout_secs`. A stalled worker's
  group is retried on a different healthy worker, up to `group_attempts`.
- `partial_progress` (default `false`). Opt-in: commit successful groups
  in batches of `partial_progress_batch` instead of collecting every group
  and committing one all-or-nothing `RewriteFilesAction`. Off, the job
  behaves exactly as before: one atomic commit for the whole job, any
  failure commits nothing. On, a terminal failure after one or more
  batches have already committed keeps those batches (they are never
  rolled back) and records `status = "partial"` in
  `sqe_system.maintenance_log` instead of failing the whole job. Trades a
  larger commit-conflict surface, N commits instead of one, each
  independently racing concurrent writers, for incremental durability on
  very large tables, where losing an entire multi-hour job to one late
  group failure is expensive. See [Distributed
  compaction](../design-notes/distributed-compaction.md) for the full
  per-batch commit sequence and retry layering.
- `partial_progress_batch` (default `10`). Number of eligible groups
  committed per `RewriteFilesAction` when `partial_progress` is `true`.
  Ignored when `partial_progress` is `false`. Must be at least 1 when
  `partial_progress` is `true`; validation rejects `0`.

**Accepted trade-off: orphans on a commit-conflict retry.** A concurrent
writer that commits between the coordinator's read and its
`RewriteFilesAction` commit produces a retryable conflict. On retry the
coordinator re-plans and re-dispatches the whole job from scratch rather
than patch the stale attempt, the same correctness rule the local path
already follows. Whatever the superseded attempt's workers already wrote
to S3 is never referenced by any commit and becomes an orphan, left for
`CALL system.remove_orphan_files`'s normal age-thresholded sweep to
reclaim. The trade-off is deliberate: correctness comes from never
committing a stale plan, not from cleaning up every write the moment its
result turns out to be unneeded.

The whole-job re-plan above applies to the first commit of a job, with
`partial_progress` on or off. With `partial_progress` on, a conflict on a
later batch is instead retried in place against the same worker-produced
files, no re-plan and no orphaned output, up to the same retry budget; see
[Distributed compaction](../design-notes/distributed-compaction.md) for
the retry-layering detail.

### Safety notes

- **Advisory first.** Run advisory mode against a table long enough to see
  its real compaction debt and validate the schedule and per-table knobs
  before opting that table into active mode.
- **Opt-in is per table, twice over.** A table is only ever touched by
  active mode when its owner has both set `sqe.maintenance.enabled = true`
  and granted the maintenance principal `TABLE_WRITE_DATA` in Polaris.
  Neither alone is sufficient.
- **Least-privilege grant.** Give the maintenance principal only
  `TABLE_READ_DATA` / `TABLE_WRITE_DATA` on the opted-in namespace, never
  `CREATE`/`DROP`/admin.
- **Compactions are reversible within the retention window.** A
  compaction commit is an ordinary Iceberg snapshot; the data files and
  manifests it superseded remain in place until `expire_snapshots` removes
  them. Reading a compacted table's history back to a prior snapshot and
  running `CALL system.rollback_to_snapshot(table => 'ns.t', snapshot_id
  => <id>)` undoes the compaction as long as that prior snapshot has not
  aged out.
- **`distribution.mode` decides the footprint.** `"local"`, and `"auto"`
  below `min_workers`, run coordinator-local: size `target_file_size_bytes`
  and `max_concurrent_jobs` for that single-process footprint. `"auto"`
  at or above `min_workers`, and `"require"`, fan groups out to the
  worker fleet instead; see [Distributed
  compaction](../design-notes/distributed-compaction.md).
- **Commit authority never leaves the coordinator.** In distributed mode
  workers read and write S3 directly but never obtain a catalog token and
  never commit; the coordinator validates every worker's output and
  commits one atomic `RewriteFilesAction`, exactly like the local path.

## Validation

SQE validates config at startup and fails fast on errors:

- `auth.client_id` must not be empty
- `catalog.catalog_url` must not be empty
- At least one of `auth.keycloak_url` or `auth.token_endpoint` must be set
- `coordinator.flight_sql_port` must differ from `coordinator.trino_http_port`
- `coordinator.flight_sql_port` must differ from `metrics.prometheus_port`
- TLS: if either cert or key is set, both must be set; referenced files must exist
- `maintenance.mode` other than `"off"` requires a `[maintenance.principal]` block
- `maintenance.scheduler.tick_secs` and `maintenance.scheduler.lease_ttl_secs` must both be greater than zero
- `maintenance.scheduler.enabled = true` with `lease = "none"` requires `single_scheduler_acknowledged = true`
- `maintenance.scheduler.enabled = true` with `lease = "kubernetes"` is rejected outright (not implemented; use `"catalog"` or `"none"`)
- `maintenance.distribution.partial_progress = true` requires `maintenance.distribution.partial_progress_batch` to be at least 1

## Priority Order

```
CLI flags (--mode, --config) > Environment variables > Config file > Defaults
```

## Sensitive Values

Never put secrets in the TOML config file. Use environment variables or Kubernetes Secrets:

```bash
# Environment
export SQE_AUTH__CLIENT_SECRET="my-secret"
export SQE_AUTH__CATALOG_TOKEN_EXCHANGE__CLIENT_SECRET="engine-secret"
export SQE_STORAGE__S3_ACCESS_KEY="minioadmin"
export SQE_STORAGE__S3_SECRET_KEY="minioadmin"

# Kubernetes Secret (via Helm)
helm install sqe deploy/helm/sqe/ \
  --set secrets.SQE_AUTH__CLIENT_SECRET=xxx \
  --set secrets.SQE_STORAGE__S3_SECRET_KEY=xxx
```
