**STATUS 2026-11-28: `[auth] refresh_roles` gates the catalog refresh hook on its own (`fix/catalog-refresh-role`).**

`POST /api/v1/catalogs/refresh` moved off the shared admin layer onto `require_refresh_bearer`, which accepts an `admin_roles` or a `refresh_roles` role. `/api/v1/status/detail` and the dashboard keep `require_admin_bearer`. Both middlewares share one body (`web_auth::require_bearer`) keyed by `RoleGate`, so peer/XFF resolution, the pre-auth rate limit, audit and the 401/403/429 mapping are unchanged. Tests: `has_refresh_role` unit tests (sqe-core), guard tests (sqe-coordinator `web_auth`), and a router test that a refresh-role token gets 200 on the hook and 403 on status detail, the overview API and the dashboard.

**NEXT:** after release, grant the data service's service account a `refresh_roles` role in the deployment config.
