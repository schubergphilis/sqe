//! Maintenance service principal: mints ephemeral per-job sessions for the
//! advisory compaction scheduler.
//!
//! This is structurally isolated from the interactive auth chain on purpose.
//! `MaintenancePrincipal` wraps its own `OidcM2mProvider` instance, built
//! directly from `MaintenancePrincipalConfig`. It does not go through
//! `sqe_auth::factory::build_auth_chain`, and there is no
//! `AuthProviderConfig::M2m` variant: the only way to construct one is from
//! inside this module, from the `[maintenance]` config section. That keeps
//! the "who can authenticate as the maintenance identity" surface to exactly
//! one call site.
//!
//! Sessions minted here are never inserted into a `SessionManager`. They
//! exist only for the duration of a single scheduler job and are held
//! directly by the caller (the advisory scheduler, added in a later task).

use sqe_auth::{AuthProvider, FlightCredentials, Identity, OidcM2mConfig, OidcM2mProvider};
use sqe_core::config::MaintenancePrincipalConfig;
use sqe_core::{Credentials, Session, SqeError};

/// Service principal used by the maintenance subsystem to mint short-lived,
/// unregistered sessions for compaction analysis jobs.
///
/// `provider` is a private `OidcM2mProvider` owned exclusively by this
/// principal; nothing outside this module can reach it, so it cannot be
/// wired into the interactive `AuthChain` by accident.
pub struct MaintenancePrincipal {
    provider: OidcM2mProvider,
    pub user_id: String,
}

impl MaintenancePrincipal {
    /// Build a principal from the `[maintenance.principal]` config section.
    ///
    /// Construction is lazy: no network call happens here. `OidcM2mProvider::new`
    /// still validates that `token_endpoint` and `client_id` are non-empty,
    /// which closes the Task 1 gap where config validation only checked that
    /// a principal section was present, not that its contents were usable.
    pub fn from_config(cfg: &MaintenancePrincipalConfig) -> sqe_core::Result<Self> {
        let m2m_cfg = OidcM2mConfig {
            token_endpoint: cfg.token_endpoint.clone(),
            client_id: cfg.client_id.clone(),
            client_secret: cfg.client_secret.expose().to_string(),
            scope: cfg.scope.clone(),
            user_id: cfg.user_id.clone(),
            roles: cfg.roles.clone(),
            refresh_skew: std::time::Duration::from_secs(cfg.refresh_skew_secs),
            accept_invalid_certs: false,
            request_timeout: std::time::Duration::from_secs(5),
        };
        let provider = OidcM2mProvider::new(m2m_cfg).map_err(SqeError::Config)?;
        Ok(Self {
            provider,
            user_id: cfg.user_id.clone(),
        })
    }

    /// Authenticate against the token endpoint and mint an ephemeral
    /// `Session` for a single maintenance job.
    ///
    /// The network call happens in `provider.authenticate`; everything
    /// after that is pure and lives in `session_from_identity` so it can be
    /// unit-tested without a token endpoint.
    pub async fn mint_session(&self, job_id: &str) -> sqe_core::Result<Session> {
        let identity = self
            .provider
            .authenticate(&FlightCredentials::default())
            .await
            .map_err(|e| SqeError::Auth(e.to_string()))?;
        Ok(Self::session_from_identity(&identity, job_id))
    }

    /// Build the ephemeral maintenance `Session` from an already-authenticated
    /// `Identity`. Mirrors `session_manager.rs::identity_to_session`'s field
    /// mapping, but overrides the session id with the job-scoped
    /// `maintenance-job-<job_id>` form and is never registered with a
    /// `SessionManager`.
    ///
    /// Split out from `mint_session` so the session-shape (id prefix,
    /// carried user_id/roles) is testable without a network call: tests can
    /// hand-build an `Identity` and call this directly.
    fn session_from_identity(identity: &Identity, job_id: &str) -> Session {
        // Shared identity-to-session mapping (finding 204), then the
        // maintenance-only marker on top.
        let mut session = identity
            .to_session(None)
            // Explicit in-engine write-authority marker (Phase 4b). Set here,
            // once, by the maintenance principal's own minting path only.
            // `MaintenanceHandler::authorize_or_deny` honors this independent
            // of the role-name heuristic so autonomous compaction is authorized
            // by design, not by accident of "unknown role defaults to allow".
            // Polaris still enforces authorization server-side.
            .with_maintenance_authority(true);

        session.id = format!("maintenance-job-{job_id}");
        session
    }

    /// Pre-commit token refresh: fetch a fresh catalog token from the IdP and
    /// rotate it into `session`'s credential trio in place. Intended to be
    /// called by the scheduler right before a job commits, so a long-running
    /// analysis job does not fail on a token that expired mid-run.
    pub async fn refresh(&self, session: &mut Session) -> sqe_core::Result<()> {
        // `refresh_catalog_token` on `OidcM2mProvider` ignores the identity
        // argument entirely (the M2M grant has no per-session state), so an
        // empty placeholder is sufficient here.
        let placeholder = Identity {
            user_id: self.user_id.clone(),
            display_name: self.user_id.clone(),
            roles: Vec::new(),
            subject: None,
            email: None,
            groups: Vec::new(),
            catalog_token: None,
            refresh_token: None,
            expires_at: None,
            scopes: vec![],
            token_binding: None,
        };
        let refreshed = self
            .provider
            .refresh_catalog_token(&placeholder)
            .await
            .map_err(|e| SqeError::Auth(e.to_string()))?;
        let Some(new_token) = refreshed else {
            return Ok(());
        };
        // TODO(4b): `refresh_catalog_token` only returns the token, not a
        // new expiry, and M2M `authenticate` never populates
        // `Identity::expires_at` either. At mint time, `session_from_identity`
        // fabricates `token_expiry = now + 1h` because `Identity::expires_at`
        // is always None. If the real IdP token lives under an hour, this
        // UNDER-reports expiry, and a consumer that trusts `token_expiry()`
        // could attempt to use a dead token. CRITICAL: never trust
        // `token_expiry()` on a maintenance session. The future scheduler must
        // refresh unconditionally before any commit, not gated on
        // `token_expiry()`.
        session.rotate_credentials(Credentials::new(
            new_token,
            session.refresh_token().cloned(),
            session.token_expiry(),
        ));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bogus_config() -> MaintenancePrincipalConfig {
        MaintenancePrincipalConfig {
            token_endpoint: "https://idp.example/token".into(),
            client_id: "sqe-maintenance".into(),
            client_secret: "x".into(),
            scope: None,
            user_id: "svc-sqe-maintenance".into(),
            roles: vec!["maintenance".into()],
            refresh_skew_secs: 60,
        }
    }

    #[test]
    fn from_config_table() {
        let with_token_endpoint = |v: &str| {
            let mut cfg = bogus_config();
            cfg.token_endpoint = v.to_string();
            cfg
        };
        let with_client_id = |v: &str| {
            let mut cfg = bogus_config();
            cfg.client_id = v.to_string();
            cfg
        };
        // (label, config, want built user_id (None = rejected with a Config error))
        let cases = [
            (
                "principal_from_config_builds",
                bogus_config(),
                Some("svc-sqe-maintenance"),
            ),
            (
                "from_config_rejects_empty_token_endpoint",
                with_token_endpoint(""),
                None,
            ),
            (
                "from_config_rejects_empty_client_id",
                with_client_id(""),
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, cfg, want_user) in cases {
            match (MaintenancePrincipal::from_config(&cfg), want_user) {
                (Ok(p), Some(user)) if p.user_id == user => {}
                (Err(SqeError::Config(_)), None) => {}
                (Ok(p), want) => {
                    failures.push(format!("{label}: built {:?}, want {want:?}", p.user_id))
                }
                (Err(e), want) => failures.push(format!("{label}: got {e:?}, want {want:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    fn fake_identity(user_id: &str) -> Identity {
        Identity {
            user_id: user_id.to_string(),
            display_name: user_id.to_string(),
            roles: vec!["maintenance".to_string()],
            subject: None,
            email: None,
            groups: vec![],
            catalog_token: Some(sqe_core::SecretString::new("fake-token".to_string())),
            refresh_token: None,
            expires_at: None,
            scopes: vec![],
            token_binding: None,
        }
    }

    #[test]
    fn session_from_identity_fields() {
        let identity = fake_identity("svc-sqe-maintenance");
        let mint = |job_id: &str| MaintenancePrincipal::session_from_identity(&identity, job_id);
        let d = |v: &dyn std::fmt::Debug| format!("{v:?}");
        let s42 = mint("job-42");
        let s1 = mint("job-1");
        // Even though `fake_identity` sets a plain "maintenance" role (not a
        // "write"/"admin"-named one), the minted session must carry the
        // explicit maintenance-authority marker so it passes the write gate
        // independent of the role-name heuristic.
        let s9 = mint("job-9");
        // The minted session is fully formed: it carries the identity's roles,
        // groups, subject, and email as well as user_id and token. This confirms
        // it is a complete, standalone session independent of any SessionManager.
        let s7 = mint("job-7");
        // (label, got, want), both rendered with Debug
        let cases: Vec<(&str, String, String)> = vec![
            (
                "session_from_identity_has_job_prefixed_id",
                d(&s42.id),
                d(&"maintenance-job-job-42"),
            ),
            (
                "session_from_identity_carries_configured_user_id",
                d(&s1.user.username),
                d(&"svc-sqe-maintenance"),
            ),
            (
                "session_from_identity_carries_configured_user_id",
                d(&s1.access_token().expose()),
                d(&"fake-token"),
            ),
            (
                "session_from_identity_carries_maintenance_authority",
                d(&s9.has_maintenance_authority()),
                d(&true),
            ),
            (
                "session_from_identity_carries_all_identity_fields",
                d(&s7.user.roles),
                d(&vec!["maintenance".to_string()]),
            ),
            (
                "session_from_identity_carries_all_identity_fields",
                d(&s7.user.groups.is_empty()),
                d(&true),
            ),
            (
                "session_from_identity_carries_all_identity_fields",
                d(&s7.user.subject.is_none()),
                d(&true),
            ),
            (
                "session_from_identity_carries_all_identity_fields",
                d(&s7.user.email.is_none()),
                d(&true),
            ),
        ];
        let mut failures = Vec::new();
        for (label, got, want) in cases {
            if got != want {
                failures.push(format!("{label}: got {got}, want {want}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
