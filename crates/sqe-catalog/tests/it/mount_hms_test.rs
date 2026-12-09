//! Unit-level tests for `sqe_catalog::mount::build_catalog` with
//! `CatalogKind::Hms`. Live HMS coverage lives in
//! `backends_integration::hms::*` (--ignored, requires
//! docker-compose hms-standalone). These tests verify option
//! threading and the AUTH_MODE / SECRET validation contract only;
//! the upstream `HmsCatalogBuilder::load()` does not make a network
//! call until the first thrift method invocation, so an option
//! threading test does not need a live metastore.

#![cfg(feature = "hms")]

use std::collections::BTreeMap;

use sqe_catalog::build_catalog;
use sqe_core::{Secret, SecretStore};
use sqe_sql::{CatalogKind, OptionValue};

fn opts(pairs: &[(&str, OptionValue)]) -> BTreeMap<String, OptionValue> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

fn s(v: &str) -> OptionValue {
    OptionValue::String(v.to_string())
}

/// Option threading and the AUTH_MODE / SECRET validation contract. The builder
/// validates name, address and warehouse and returns a handle without dialing
/// the thrift endpoint.
#[tokio::test]
async fn hms_build_catalog_option_contract() {
    // (label, location, secret to create, options, Ok or the substrings the error must carry)
    let cases: Vec<(
        &str,
        &str,
        Option<(&str, Secret)>,
        BTreeMap<String, OptionValue>,
        Result<(), Vec<&str>>,
    )> = vec![
        (
            "hms_accepts_basic_options_without_panic",
            "127.0.0.1:9083",
            None,
            opts(&[("WAREHOUSE", s("s3://my-bucket/wh"))]),
            Ok(()),
        ),
        (
            "hms_requires_warehouse",
            "127.0.0.1:9083",
            None,
            BTreeMap::new(),
            Err(vec!["WAREHOUSE"]),
        ),
        (
            "hms_rejects_empty_location",
            "",
            None,
            opts(&[("WAREHOUSE", s("s3://wh"))]),
            Err(vec!["location must not be empty"]),
        ),
        (
            "hms_plain_auth_requires_secret",
            "127.0.0.1:9083",
            None,
            opts(&[("WAREHOUSE", s("s3://wh")), ("AUTH_MODE", s("plain"))]),
            Err(vec!["SECRET", "plain"]),
        ),
        (
            "hms_plain_auth_rejects_wrong_secret_kind",
            "127.0.0.1:9083",
            Some((
                "aws_creds",
                Secret::Aws {
                    access_key: Some("AKIA".to_string()),
                    secret_key: Some("sk".to_string()),
                    session_token: None,
                    region: None,
                    profile: None,
                },
            )),
            opts(&[
                ("WAREHOUSE", s("s3://wh")),
                ("AUTH_MODE", s("plain")),
                ("SECRET", OptionValue::SecretRef("aws_creds".to_string())),
            ]),
            Err(vec!["type aws", "basic"]),
        ),
        (
            "hms_plain_auth_with_basic_secret_accepted",
            "127.0.0.1:9083",
            Some((
                "hms_creds",
                Secret::Basic {
                    username: "hive".to_string(),
                    password: "hunter2".to_string(),
                },
            )),
            opts(&[
                ("WAREHOUSE", s("s3://wh")),
                ("AUTH_MODE", s("plain")),
                ("SECRET", OptionValue::SecretRef("hms_creds".to_string())),
            ]),
            Ok(()),
        ),
        (
            // The spec writes `thrift://host:port`; the upstream builder wants a
            // bare socket address, so the prefix must be stripped.
            "hms_thrift_url_prefix_supported",
            "thrift://127.0.0.1:9083",
            None,
            opts(&[("WAREHOUSE", s("s3://wh"))]),
            Ok(()),
        ),
        (
            "hms_unknown_auth_mode_errors",
            "127.0.0.1:9083",
            None,
            opts(&[("WAREHOUSE", s("s3://wh")), ("AUTH_MODE", s("oauth2"))]),
            Err(vec!["oauth2", "none"]),
        ),
    ];

    let mut failures: Vec<String> = Vec::new();
    for (label, location, secret, options, want) in cases {
        let secrets = SecretStore::new();
        if let Some((name, sec)) = secret {
            secrets.create(name, sec).expect("create secret");
        }
        let got = build_catalog(location, CatalogKind::Hms, &options, &secrets)
            .await
            .map(|_| ());
        match (&got, &want) {
            (Ok(()), Ok(())) => {}
            (Err(e), Err(subs)) if subs.iter().all(|x| e.contains(x)) => {}
            _ => failures.push(format!("{label}: got {got:?}, want {want:?}")),
        }
    }
    assert!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
}
