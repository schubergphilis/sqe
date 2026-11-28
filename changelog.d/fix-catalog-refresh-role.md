### Added

- `[auth] refresh_roles`: a role that may call only `POST /api/v1/catalogs/refresh`

    A control-plane service account that tells SQE a catalog changed no longer
    needs an `admin_roles` role. A role listed in `refresh_roles` passes the
    refresh endpoint's guard and nothing else: the dashboard,
    `/api/v1/status/detail` and every admin statement still answer 403 for it.
    An admin role still refreshes. The list is empty by default, so existing
    deployments behave as before. A refused request names the role it needed
    ("catalog refresh role required") in the 403 body and the audit line.
