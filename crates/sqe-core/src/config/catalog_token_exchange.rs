//! `[auth.catalog_token_exchange]`: exchange a person's validated token for a
//! catalog-audience token (RFC 8693) before it reaches Polaris.
//!
//! Without the block, the token a person presents is forwarded to the
//! catalog as-is. With it, the auth chain exchanges the token right after a
//! provider that carries a person's token accepted it, and fails the request
//! when the exchange fails. See `sqe_auth::catalog_exchange`.

use serde::Deserialize;

use crate::SecretString;

use super::AuthConfig;

/// Where and as whom SQE exchanges a person's token.
#[derive(Deserialize, Clone)]
pub struct CatalogTokenExchangeConfig {
    /// Token endpoint of the identity provider.
    pub token_url: String,
    /// SQE's own client at the identity provider (the actor).
    pub client_id: String,
    /// Client secret. Set this or `client_secret_file`, not both.
    #[serde(default)]
    pub client_secret: SecretString,
    /// File holding the client secret, read on every exchange so a rotated
    /// secret takes effect without a restart.
    #[serde(default)]
    pub client_secret_file: Option<String>,
    /// Audience of the exchanged token, e.g. `"polaris"`.
    pub audience: String,
    /// Optional OAuth `scope` for the exchanged token.
    #[serde(default)]
    pub scope: Option<String>,
}

impl CatalogTokenExchangeConfig {
    /// The client secret: the file's contents (read now, trailing line break
    /// dropped) or the inline value. An unreadable or empty file is an error
    /// naming the path, never a fall back to the inline value. A public
    /// client with neither returns `None`.
    pub fn client_secret_value(&self) -> Result<Option<String>, String> {
        match self.client_secret_file.as_deref() {
            None if self.client_secret.is_empty() => Ok(None),
            None => Ok(Some(self.client_secret.expose().to_string())),
            Some(_) if !self.client_secret.is_empty() => {
                Err("set either client_secret or client_secret_file, not both".to_string())
            }
            Some(path) => {
                let raw = std::fs::read_to_string(path)
                    .map_err(|e| format!("client_secret_file {path}: {e}"))?;
                let secret = raw.trim_end_matches(['\n', '\r']);
                if secret.is_empty() {
                    return Err(format!("client_secret_file {path} is empty"));
                }
                Ok(Some(secret.to_string()))
            }
        }
    }
}

impl std::fmt::Debug for CatalogTokenExchangeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CatalogTokenExchangeConfig")
            .field("token_url", &self.token_url)
            .field("client_id", &self.client_id)
            .field("client_secret", &self.client_secret)
            .field("client_secret_file", &self.client_secret_file)
            .field("audience", &self.audience)
            .field("scope", &self.scope)
            .finish()
    }
}

impl AuthConfig {
    /// Refuse an `[auth.catalog_token_exchange]` block that cannot work:
    /// empty required fields, both secret sources, or no provider chain for
    /// it to run in.
    pub fn validate_catalog_token_exchange(&self) -> Result<(), String> {
        let Some(exchange) = &self.catalog_token_exchange else {
            return Ok(());
        };
        let field = "auth.catalog_token_exchange";
        for (name, value) in [
            ("token_url", &exchange.token_url),
            ("client_id", &exchange.client_id),
            ("audience", &exchange.audience),
        ] {
            if value.trim().is_empty() {
                return Err(format!("{field}: {name} must not be empty"));
            }
        }
        if exchange.client_secret_file.is_some() && !exchange.client_secret.is_empty() {
            return Err(format!(
                "{field}: set either client_secret or client_secret_file, not both"
            ));
        }
        if self.providers.is_empty() {
            return Err(format!(
                "{field} needs [[auth.providers]]; the legacy keycloak_url/token_endpoint \
                 path does not exchange"
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn exchange() -> CatalogTokenExchangeConfig {
        CatalogTokenExchangeConfig {
            token_url: "https://idp.example.com/token".into(),
            client_id: "sqe-engine".into(),
            client_secret: SecretString::new("s3cret".into()),
            client_secret_file: None,
            audience: "polaris".into(),
            scope: None,
        }
    }

    fn auth_with(exchange: CatalogTokenExchangeConfig, providers: bool) -> AuthConfig {
        let toml = if providers {
            "[[providers]]\ntype = \"anonymous\"\n"
        } else {
            ""
        };
        let mut auth: AuthConfig = toml::from_str(toml).expect("parse");
        auth.catalog_token_exchange = Some(exchange);
        auth
    }

    #[test]
    fn valid_block_passes() {
        assert_eq!(
            auth_with(exchange(), true).validate_catalog_token_exchange(),
            Ok(())
        );
    }

    #[test]
    fn absent_block_passes() {
        let auth: AuthConfig = toml::from_str("").expect("parse");
        assert!(auth.catalog_token_exchange.is_none());
        assert_eq!(auth.validate_catalog_token_exchange(), Ok(()));
    }

    #[test]
    fn refusals_name_the_block() {
        let mut empty_audience = exchange();
        empty_audience.audience = " ".into();
        let mut empty_url = exchange();
        empty_url.token_url = String::new();
        let mut empty_client = exchange();
        empty_client.client_id = String::new();
        let mut both = exchange();
        both.client_secret_file = Some("/run/secret".into());
        for (label, auth) in [
            ("audience", auth_with(empty_audience, true)),
            ("token_url", auth_with(empty_url, true)),
            ("client_id", auth_with(empty_client, true)),
            ("not both", auth_with(both, true)),
            ("[[auth.providers]]", auth_with(exchange(), false)),
        ] {
            let err = auth.validate_catalog_token_exchange().expect_err(label);
            assert!(
                err.contains("auth.catalog_token_exchange"),
                "{label}: {err}"
            );
            assert!(err.contains(label), "{label}: {err}");
        }
    }

    #[test]
    fn parses_from_toml() {
        let auth: AuthConfig = toml::from_str(
            r#"
[catalog_token_exchange]
token_url = "https://idp.example.com/token"
client_id = "sqe-engine"
client_secret = "s3cret"
audience = "polaris"
scope = "catalog"
"#,
        )
        .expect("parse");
        let exchange = auth.catalog_token_exchange.expect("block");
        assert_eq!(exchange.audience, "polaris");
        assert_eq!(exchange.scope.as_deref(), Some("catalog"));
        assert_eq!(exchange.client_secret_value(), Ok(Some("s3cret".into())));
        let debug = format!("{exchange:?}");
        assert!(!debug.contains("s3cret"), "secret leaked: {debug}");
    }

    #[test]
    fn secret_file_is_read_per_call() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("secret");
        std::fs::write(&path, "first\n").expect("write");
        let mut cfg = exchange();
        cfg.client_secret = SecretString::default();
        cfg.client_secret_file = Some(path.display().to_string());
        assert_eq!(cfg.client_secret_value(), Ok(Some("first".into())));
        std::fs::write(&path, "second").expect("rotate");
        assert_eq!(cfg.client_secret_value(), Ok(Some("second".into())));
        std::fs::write(&path, "\n").expect("empty");
        assert!(cfg.client_secret_value().unwrap_err().contains("is empty"));
    }

    #[test]
    fn public_client_has_no_secret() {
        let mut cfg = exchange();
        cfg.client_secret = SecretString::default();
        assert_eq!(cfg.client_secret_value(), Ok(None));
    }
}
