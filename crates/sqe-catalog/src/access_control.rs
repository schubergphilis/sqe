//! HTTP client for the platform access control API.
//!
//! Forwards GRANT/REVOKE/SHOW GRANTS/CHECK ACCESS SQL to the configured
//! platform API URL. The user's bearer token is passed through for
//! authentication — no service account is used.

use reqwest::Client;
use serde::{Deserialize, Serialize};
use tracing::{debug, instrument};

use sqe_core::{SqeError, SqeErrorCode};

/// A non-2xx answer from the access control API. The raw body goes to
/// `debug!` only; the client sees the status and, when the body is a JSON
/// error document, its message (`sqe_core::error::upstream_message`).
fn http_failure(verb: &str, status: reqwest::StatusCode, body: &str) -> SqeError {
    debug!(http_status = %status, body = %body, "{verb} failed");
    SqeError::with_code(
        SqeErrorCode::ExecutionFailed,
        format!(
            "{verb} failed (HTTP {status}){}",
            sqe_core::error::upstream_message(body)
                .map(|m| format!(": {m}"))
                .unwrap_or_default()
        ),
    )
}

/// HTTP client for the platform access control API.
///
/// Created once per `QueryHandler` (when `platform_api_url` is configured)
/// and reused across all sessions. The user's bearer token is passed per-call
/// so that authorization is always scoped to the authenticated user.
pub struct AccessControlClient {
    client: Client,
    base_url: String,
}

#[derive(Debug, Serialize)]
pub struct GrantRequest {
    pub privilege: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    pub grantee_type: String,
    pub grantee_name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effect: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ShowGrantsParams {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grantee_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub grantee_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CheckAccessRequest {
    pub user: String,
    pub privilege: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub catalog: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
}

#[derive(Debug, Deserialize, Clone)]
pub struct GrantEntry {
    pub privilege: String,
    pub resource: String,
    pub grantee_type: String,
    pub grantee_name: String,
    pub effect: String,
    pub granted_by: Option<String>,
    pub granted_at: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CheckAccessResponse {
    pub allowed: bool,
    pub reason: Option<String>,
}

impl AccessControlClient {
    /// Create a new client targeting the given platform API base URL.
    ///
    /// The `base_url` should be something like
    /// `https://polaris.example.com/api/platform/v1/access` — the individual
    /// endpoint paths (`/grant`, `/revoke`, `/grants`, `/effective`, `/check`)
    /// are appended automatically.
    pub fn new(base_url: &str) -> sqe_core::Result<Self> {
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(30))
            .build()
            .map_err(|e| SqeError::config_src(format!("Failed to build HTTP client: {e}"), e))?;

        // Strip trailing slash for consistent URL construction.
        let base_url = base_url.trim_end_matches('/').to_string();

        Ok(Self { client, base_url })
    }

    /// POST /grant — create or update a privilege grant.
    #[instrument(skip(self, token, req), fields(privilege = %req.privilege, grantee = %req.grantee_name))]
    pub async fn grant(&self, token: &str, req: &GrantRequest) -> sqe_core::Result<()> {
        let url = format!("{}/grant", self.base_url);
        debug!("POST {url}");

        let resp = self
            .client
            .post(&url)
            .bearer_auth(token)
            .json(req)
            .send()
            .await
            .map_err(|e| {
                SqeError::execution_src(format!("Access control API request failed: {e}"), e)
            })?;

        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(http_failure("GRANT", status, &text));
        }

        Ok(())
    }

    /// POST /revoke — remove a privilege grant.
    #[instrument(skip(self, token, req), fields(privilege = %req.privilege, grantee = %req.grantee_name))]
    pub async fn revoke(&self, token: &str, req: &GrantRequest) -> sqe_core::Result<()> {
        let url = format!("{}/revoke", self.base_url);
        debug!("POST {url}");

        let resp = self
            .client
            .post(&url)
            .bearer_auth(token)
            .json(req)
            .send()
            .await
            .map_err(|e| {
                SqeError::execution_src(format!("Access control API request failed: {e}"), e)
            })?;

        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(http_failure("REVOKE", status, &text));
        }

        Ok(())
    }

    /// GET /grants — list grants matching the given filter parameters.
    #[instrument(skip(self, token, params))]
    pub async fn show_grants(
        &self,
        token: &str,
        params: &ShowGrantsParams,
    ) -> sqe_core::Result<Vec<GrantEntry>> {
        let url = format!("{}/grants", self.base_url);
        debug!("GET {url}");

        let resp = self
            .client
            .get(&url)
            .bearer_auth(token)
            .query(params)
            .send()
            .await
            .map_err(|e| {
                SqeError::execution_src(format!("Access control API request failed: {e}"), e)
            })?;

        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(http_failure("SHOW GRANTS", status, &text));
        }

        let entries: Vec<GrantEntry> = resp.json().await.map_err(|e| {
            SqeError::execution_src(format!("Failed to parse grants response: {e}"), e)
        })?;

        Ok(entries)
    }

    /// GET /effective — list effective grants for a user.
    #[instrument(skip(self, token), fields(user = %user))]
    pub async fn show_effective(
        &self,
        token: &str,
        user: &str,
    ) -> sqe_core::Result<Vec<GrantEntry>> {
        let url = format!("{}/effective", self.base_url);
        debug!("GET {url}?user={user}");

        let resp = self
            .client
            .get(&url)
            .bearer_auth(token)
            .query(&[("user", user)])
            .send()
            .await
            .map_err(|e| {
                SqeError::execution_src(format!("Access control API request failed: {e}"), e)
            })?;

        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(http_failure("SHOW EFFECTIVE GRANTS", status, &text));
        }

        let entries: Vec<GrantEntry> = resp.json().await.map_err(|e| {
            SqeError::execution_src(format!("Failed to parse effective grants response: {e}"), e)
        })?;

        Ok(entries)
    }

    /// POST /check — check whether a user has a specific privilege.
    #[instrument(skip(self, token, req), fields(user = %req.user, privilege = %req.privilege))]
    pub async fn check_access(
        &self,
        token: &str,
        req: &CheckAccessRequest,
    ) -> sqe_core::Result<CheckAccessResponse> {
        let url = format!("{}/check", self.base_url);
        debug!("POST {url}");

        let resp = self
            .client
            .post(&url)
            .bearer_auth(token)
            .json(req)
            .send()
            .await
            .map_err(|e| {
                SqeError::execution_src(format!("Access control API request failed: {e}"), e)
            })?;

        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(http_failure("CHECK ACCESS", status, &text));
        }

        let response: CheckAccessResponse = resp.json().await.map_err(|e| {
            SqeError::execution_src(format!("Failed to parse check access response: {e}"), e)
        })?;

        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Request types serialise with `None` fields omitted. Each row lists the
    /// keys that must carry a value, the keys that must be absent, and (for
    /// the empty params) the exact number of keys.
    #[test]
    fn wire_request_serialization() {
        let s = |v: &str| Some(v.to_string());
        let grant = |privilege: &str,
                     catalog: Option<String>,
                     namespace: Option<String>,
                     table: Option<String>,
                     grantee_type: &str,
                     grantee_name: &str,
                     effect: Option<String>| GrantRequest {
            privilege: privilege.to_string(),
            catalog,
            namespace,
            table,
            grantee_type: grantee_type.to_string(),
            grantee_name: grantee_name.to_string(),
            effect,
        };
        let show = |catalog, namespace, table, grantee_type, grantee_name| ShowGrantsParams {
            catalog,
            namespace,
            table,
            grantee_type,
            grantee_name,
        };
        let check = |privilege: &str, user: &str, catalog, namespace, table| CheckAccessRequest {
            user: user.to_string(),
            privilege: privilege.to_string(),
            catalog,
            namespace,
            table,
        };
        // (label, json, keys with values, keys that must be absent, exact key count)
        type Row<'a> = (
            &'a str,
            serde_json::Value,
            Vec<(&'a str, &'a str)>,
            Vec<&'a str>,
            Option<usize>,
        );
        let rows: Vec<Row> = vec![
            (
                "grant_request_serializes_full",
                serde_json::to_value(grant(
                    "SELECT",
                    s("my_catalog"),
                    s("my_schema"),
                    s("my_table"),
                    "ROLE",
                    "analyst",
                    s("ALLOW"),
                ))
                .unwrap(),
                vec![
                    ("privilege", "SELECT"),
                    ("catalog", "my_catalog"),
                    ("namespace", "my_schema"),
                    ("table", "my_table"),
                    ("grantee_type", "ROLE"),
                    ("grantee_name", "analyst"),
                    ("effect", "ALLOW"),
                ],
                vec![],
                None,
            ),
            // grantee_type and grantee_name are always present.
            (
                "grant_request_omits_none_fields",
                serde_json::to_value(grant("INSERT", None, None, None, "NONE", "alice", None))
                    .unwrap(),
                vec![
                    ("privilege", "INSERT"),
                    ("grantee_type", "NONE"),
                    ("grantee_name", "alice"),
                ],
                vec!["catalog", "namespace", "table", "effect"],
                None,
            ),
            (
                "grant_request_roundtrip_json_string",
                serde_json::from_str(
                    &serde_json::to_string(&grant(
                        "SELECT",
                        s("prod"),
                        s("sales"),
                        s("orders"),
                        "ROLE",
                        "data_eng",
                        None,
                    ))
                    .unwrap(),
                )
                .unwrap(),
                vec![("privilege", "SELECT"), ("table", "orders")],
                vec!["effect"],
                None,
            ),
            (
                "check_access_request_serializes_full",
                serde_json::to_value(check("SELECT", "alice", s("prod"), s("public"), s("users")))
                    .unwrap(),
                vec![
                    ("user", "alice"),
                    ("privilege", "SELECT"),
                    ("catalog", "prod"),
                    ("namespace", "public"),
                    ("table", "users"),
                ],
                vec![],
                None,
            ),
            (
                "check_access_request_omits_none_fields",
                serde_json::to_value(check("INSERT", "bob", None, None, None)).unwrap(),
                vec![("user", "bob"), ("privilege", "INSERT")],
                vec!["catalog", "namespace", "table"],
                None,
            ),
            (
                "show_grants_params_serializes_resource_filter",
                serde_json::to_value(show(s("prod"), s("analytics"), s("events"), None, None))
                    .unwrap(),
                vec![
                    ("catalog", "prod"),
                    ("namespace", "analytics"),
                    ("table", "events"),
                ],
                vec!["grantee_type", "grantee_name"],
                None,
            ),
            (
                "show_grants_params_serializes_grantee_filter",
                serde_json::to_value(show(None, None, None, s("ROLE"), s("admin"))).unwrap(),
                vec![("grantee_type", "ROLE"), ("grantee_name", "admin")],
                vec!["catalog", "namespace", "table"],
                None,
            ),
            (
                "show_grants_params_empty_serializes_to_empty_object",
                serde_json::to_value(show(None, None, None, None, None)).unwrap(),
                vec![],
                vec![],
                Some(0),
            ),
        ];
        let mut failures = Vec::new();
        for (label, json, present, absent, exact_len) in rows {
            for (k, v) in present {
                if json[k] != v {
                    failures.push(format!("{label}: json[{k}] = {}, want {v}", json[k]));
                }
            }
            for k in absent {
                if json.get(k).is_some() {
                    failures.push(format!("{label}: None {k} should be omitted"));
                }
            }
            if let Some(n) = exact_len {
                if json != serde_json::json!({}) || n != 0 {
                    failures.push(format!("{label}: want an empty object, got {json}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Response types deserialise from the wire shapes; each renderer prints
    /// every field so the expected string pins all of them.
    #[test]
    fn wire_response_deserialization() {
        let entry = |json: &str| {
            let e: GrantEntry = serde_json::from_str(json).unwrap();
            format!(
                "{}|{}|{}|{}|{}|{:?}|{:?}",
                e.privilege,
                e.resource,
                e.grantee_type,
                e.grantee_name,
                e.effect,
                e.granted_by,
                e.granted_at
            )
        };
        let entries = |json: &str| {
            let v: Vec<GrantEntry> = serde_json::from_str(json).unwrap();
            v.iter()
                .map(|e| {
                    format!(
                        "{}|{}|{}|{}|{}|{:?}|{:?}",
                        e.privilege,
                        e.resource,
                        e.grantee_type,
                        e.grantee_name,
                        e.effect,
                        e.granted_by,
                        e.granted_at
                    )
                })
                .collect::<Vec<_>>()
                .join(" ;; ")
        };
        let resp = |json: &str| {
            let r: CheckAccessResponse = serde_json::from_str(json).unwrap();
            format!("{}|{:?}", r.allowed, r.reason)
        };
        // (label, rendered, expected)
        let rows: Vec<(&str, String, &str)> = vec![
            (
                "check_access_response_allowed",
                resp(r#"{"allowed": true, "reason": null}"#),
                "true|None",
            ),
            (
                "check_access_response_allowed_without_reason_field",
                resp(r#"{"allowed": true}"#),
                "true|None",
            ),
            (
                "check_access_response_denied_with_reason",
                resp(r#"{"allowed": false, "reason": "No matching grant found"}"#),
                "false|Some(\"No matching grant found\")",
            ),
            (
                "grant_entry_deserializes_full_response",
                entry(
                    r#"{
            "privilege": "SELECT",
            "resource": "my_catalog.my_schema.my_table",
            "grantee_type": "ROLE",
            "grantee_name": "analyst",
            "effect": "ALLOW",
            "granted_by": "admin",
            "granted_at": "2026-04-14T10:00:00Z"
        }"#,
                ),
                "SELECT|my_catalog.my_schema.my_table|ROLE|analyst|ALLOW|Some(\"admin\")|Some(\"2026-04-14T10:00:00Z\")",
            ),
            (
                "grant_entry_deserializes_with_optional_fields_null",
                entry(
                    r#"{
            "privilege": "INSERT",
            "resource": "catalog.schema.table",
            "grantee_type": "USER",
            "grantee_name": "bob",
            "effect": "DENY",
            "granted_by": null,
            "granted_at": null
        }"#,
                ),
                "INSERT|catalog.schema.table|USER|bob|DENY|None|None",
            ),
            (
                "grant_entry_deserializes_with_optional_fields_absent",
                entry(
                    r#"{
            "privilege": "DELETE",
            "resource": "prod.analytics.events",
            "grantee_type": "ROLE",
            "grantee_name": "etl",
            "effect": "ALLOW"
        }"#,
                ),
                "DELETE|prod.analytics.events|ROLE|etl|ALLOW|None|None",
            ),
            (
                "grant_entry_list_deserializes",
                entries(
                    r#"[
            {
                "privilege": "SELECT",
                "resource": "prod.public.users",
                "grantee_type": "ROLE",
                "grantee_name": "reader",
                "effect": "ALLOW"
            },
            {
                "privilege": "INSERT",
                "resource": "prod.public.events",
                "grantee_type": "USER",
                "grantee_name": "alice",
                "effect": "ALLOW",
                "granted_by": "admin",
                "granted_at": "2026-01-01T00:00:00Z"
            }
        ]"#,
                ),
                "SELECT|prod.public.users|ROLE|reader|ALLOW|None|None ;; INSERT|prod.public.events|USER|alice|ALLOW|Some(\"admin\")|Some(\"2026-01-01T00:00:00Z\")",
            ),
        ];
        let mut failures = Vec::new();
        for (label, got, want) in rows {
            if got != want {
                failures.push(format!("{label}: got {got}, want {want}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// The client strips one trailing slash from its base URL.
    #[test]
    fn client_base_url_normalisation() {
        let mut failures = Vec::new();
        for (label, input) in [
            (
                "client_strips_trailing_slash",
                "https://api.example.com/v1/access/",
            ),
            (
                "client_preserves_url_without_trailing_slash",
                "https://api.example.com/v1/access",
            ),
        ] {
            let client = AccessControlClient::new(input).unwrap();
            if client.base_url != "https://api.example.com/v1/access" {
                failures.push(format!("{label}: got {}", client.base_url));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
