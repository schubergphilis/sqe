# Web UI

SQE serves a read-only web dashboard on the coordinator's health port
(`metrics_port + 1`, default `9091`). It shows the queries the engine is running
and has run, per-query timing and fragments, the cluster nodes, and live engine
metrics. The data comes from the coordinator's in-memory query tracker and
worker registry, and for the History tab also from the native audit log. The
page adds no new instrumentation and never touches the query path.

![SQE web UI: the Overview dashboard](../images/sqe-web-ui-overview.png)

## Access

- Open `http://<coordinator-host>:<metrics_port + 1>/`. With the default
  `metrics.prometheus_port = 9090`, that is `http://localhost:9091/`.
- The same port also serves `/healthz`, `/readyz`, and `/api/v1/status`.
- The UI is **off by default**. Turn it on with:

  ```toml
  [metrics]
  web_ui = true
  ```

  This is TOML-only: there is no `SQE_METRICS__*` environment override for it.

  When off, `/healthz`, `/readyz`, `/api/v1/status`, and the admin endpoints
  below still respond; the dashboard and the `/api/v1/queries*` endpoints
  return 404.

## Security

The dashboard and its JSON API (`/`, `/api/v1/overview`, `/api/v1/queries*`,
`/api/v1/workers`, `/api/v1/metrics/history`) are gated by
`require_admin_bearer` (`crates/sqe-coordinator/src/web_auth.rs`, applied in
`build_health_router` in `sqe_server.rs`). A request needs
`Authorization: Bearer <token>` for an identity that holds an admin role. No
token, a bad token, or no auth provider configured is 401. A valid non-admin
token is 403. The UI is **off by default** (`[metrics] web_ui = false`); when
off, those routes are not registered and return 404.

`/healthz`, `/readyz`, and `/api/v1/status` stay open. They are the probe
surface for Kubernetes and load balancers. The open `/api/v1/status` carries
only `status` and `node.role`; build identity, worker URLs and the `serving`
block are at `/api/v1/status/detail`, behind the same admin gate as the
catalog refresh hook. The Prometheus `/metrics` endpoint
on the metrics port is also ungated. Keep the metrics and health ports on an
internal network.

The UI is strictly read-only. It cannot submit queries, cancel them, or change
configuration. The query endpoints carry the user, roles and client IP, and SQL
text and error messages pass through the audit log's PII redaction first; the
session id is never exposed.

## Tabs

The tabs sit in two groups: **Engine** (Overview, Cluster) and **Workload**
(Queries, History). Every tab opens with a one-sentence summary of what its
numbers say, and a banner when something wants attention, with a button that
goes to the place to look. The page follows the operating system's light or
dark setting.

- **Overview** opens with the last hour in one sentence (queries, failures,
  running against the slot count, memory pool use). Banners fire when the
  memory pool is above 80%, when 90% of the query slots are in use, and when a
  query failed in the last hour; the failure banner opens History filtered to
  failed queries. Below that a metric strip shows the engine metrics (queries
  by state, rows out, average latency), each with a one-hour sparkline, then
  the query-activity histogram, the memory and concurrency gauges, and the
  node configuration (enabled protocols and ports, catalog backend and URL,
  storage, memory limit).
- **Queries** lists recent queries with id, user, state, SQL, elapsed time, rows,
  and bytes scanned. Click a row for the detail: the queue, planning, and
  execution timing, the rows/bytes/spill/peak-memory totals, and the
  per-fragment breakdown showing which worker ran each fragment.
- **History** lists finished queries (finished, failed or canceled), newest end
  time first, 50 per page with a **Load more** button. It reads the tracker and
  the native audit log, rotated generations included, so it reaches past the
  tracker's TTL and across coordinator restarts, the same rows
  `system.runtime.query_history` returns (see
  [Query history from the log](audit-logging.md#query-history-from-the-log)).
  Pick the window (last hour up to the whole log) and a state filter at the
  top; the tab does not auto-refresh, so press **Refresh** for new queries. A
  query only the log still holds opens with its row data: the log keeps no
  fragments. Without a native audit log (`metrics.audit_log_path` unset, or
  `format = "ocsf"`) the tab shows the tracker's finished queries only.
- **Cluster** shows the worker nodes with health and in-flight load, with a
  banner when a worker is unhealthy. In single-node mode the coordinator lists
  itself as one node doing both roles.

Every chart is hoverable. Pointing at a bar or a sparkline point shows the time
and value. Table headers sort: a click sorts by that column (numbers largest
first), a second click reverses, a third returns to the server's order. The
order holds across the Queries tab's two-second refresh. Elapsed time and bytes
scanned carry a bar scaled to the largest value on the page, and the query
detail splits its time into queued, planning and execution.

## JSON API

The page is a thin client over a small JSON API on the same port. The endpoints
are stable and safe to scrape directly:

| Endpoint | Returns |
|---|---|
| `GET /api/v1/overview` | node, capabilities, resources, metrics |
| `GET /api/v1/queries?state=<running\|finished\|failed\|all>&limit=<n>` | recent queries, newest first |
| `GET /api/v1/queries/history?since=<rfc3339>&state=<finished\|failed\|canceled\|all>&limit=<n>&before=<cursor>` | `{items, nextBefore}`: one page of finished queries from the tracker and the audit log, newest end first; `limit` defaults to 50 (max 1000); pass `nextBefore` as `before` for the next page |
| `GET /api/v1/queries/{id}` | one query plus its fragments (404 if unknown) |
| `GET /api/v1/workers` | worker nodes with health and in-flight load |
| `GET /api/v1/metrics/history` | time-bucketed series for the charts |
| `GET /api/v1/status` | `status` and `node.role` only (open) |
| `GET /api/v1/status/detail` | full Ballista/DataFusion-style cluster status (admin) |

## Admin endpoints

Mutating endpoints on the same port sit behind the same bearer + admin gate as
the dashboard; the refresh endpoint also takes a narrower refresh role (below). Unlike the dashboard, they are **always registered**, whether or
not `metrics.web_ui` is on: they are control-plane hooks, not part of the
read-only UI, and coupling catalog invalidation to "dashboard enabled" made the
hook silently unavailable on a default deployment. The gate fails closed, so
with no auth provider configured they answer 401 rather than running.

| Endpoint | Effect |
|---|---|
| `POST /api/v1/catalogs/refresh` | Invalidates SQE's catalog caches so a catalog created or rebound out-of-band becomes visible immediately, instead of waiting out `coordinator.session_context_cache_ttl_secs`. Drops every session's cached `SessionContext` and the shared REST-catalog cache. An optional JSON body `{"username": "<u>"}` scopes the session drop to one user; a bodyless POST invalidates all sessions. Returns `{"invalidated": "all" \| "session:<u>"}`. |

The platform's workspace-provisioning path calls this right after it creates or
binds a Polaris catalog, so a new workspace catalog is queryable at once. A
pure-SQL client that only needs to refresh its own view can instead run `CALL
system.refresh_catalog_cache()` (see [CALL procedures](../sql-reference/procedures.md)).

The caller that refreshes is usually a service account, and it does not need
an admin role. List its role in `[auth] refresh_roles` and it may call the
refresh endpoint and nothing else: the dashboard, `/api/v1/status/detail` and
every admin statement still answer 403 for it. An admin role may refresh too.
The list is empty by default, so it grants nothing until you set it.

```toml
[auth]
refresh_roles = ["catalog-refresher"]
```

Set the list in the TOML file. Like `admin_roles`, it has no environment
override of its own: `SQE_AUTH__REFRESH_ROLES__0` can only replace an entry
that the file already lists. A refresh-role holder can drop every user's
cached session, which costs a rebuild on each user's next query. It returns no
data.

```bash
# Global refresh (admin or refresh-role bearer required):
curl -XPOST -H "Authorization: Bearer $ADMIN_TOKEN" \
  http://coordinator:9091/api/v1/catalogs/refresh

# Scope the session drop to one user:
curl -XPOST -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" -d '{"username":"alice"}' \
  http://coordinator:9091/api/v1/catalogs/refresh
```

## How it is built

- One HTML page with vanilla JavaScript, embedded in the binary with
  `include_str!`. No Node toolchain, no bundler, no external assets, no web fonts
  or logos. The visual language follows the Schuberg Philis palette and layout
  with system fonts.
- The metrics history is an in-memory ring buffer. The coordinator samples query
  counts, rows, latency, active queries, and memory-pool usage every five seconds
  and keeps a rolling one-hour window. `GET /api/v1/metrics/history` aggregates
  the samples into one-minute buckets, so the charts advance a bar each minute
  and the current bar refreshes every sample.

For a longer history, scrape `/metrics` into Prometheus and chart it in Grafana.
The web UI is the at-a-glance view that ships in the binary.
