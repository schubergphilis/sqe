//! Sanity tests for `sqe_catalog::mount::build_catalog` with
//! `CatalogKind::S3Tables`. Live AWS coverage lives in
//! `backends_integration::s3_tables` (--ignored). These tests cover
//! option threading and error paths only.

#![cfg(feature = "s3tables")]

use std::collections::BTreeMap;

use sqe_catalog::build_catalog;
use sqe_core::{Secret, SecretStore};
use sqe_sql::{CatalogKind, OptionValue};

fn disable_imds() {
    // Safety: process-global env var, set identically by every test.
    // nosemgrep: opt.aikido.semgrep-rules.rust.lang.security.unsafe-usage -- test-only env var set (Rust 2024 requires unsafe); safety argued above
    unsafe {
        std::env::set_var("AWS_EC2_METADATA_DISABLED", "true");
    }
}

fn aws_secret(access: &str, secret: &str) -> Secret {
    Secret::Aws {
        access_key: Some(access.to_string()),
        secret_key: Some(secret.to_string()),
        session_token: None,
        region: Some("us-east-1".to_string()),
        profile: None,
    }
}

/// Option threading and the secret-kind / location contract for S3 Tables.
#[tokio::test]
async fn s3tables_build_catalog_option_contract() {
    disable_imds();
    // (label, location, secret to create, options, Ok or the substrings the error must carry)
    let cases: Vec<(
        &str,
        &str,
        Option<(&str, Secret)>,
        BTreeMap<String, OptionValue>,
        Result<(), Vec<&str>>,
    )> = vec![
        (
            "s3tables_accepts_options_without_panic",
            "arn:aws:s3tables:us-east-1:123456789012:bucket/my-bucket",
            Some(("aws_test", aws_secret("AKIAFAKEKEY", "fake-secret"))),
            BTreeMap::from([(
                "SECRET".to_string(),
                OptionValue::SecretRef("aws_test".to_string()),
            )]),
            Ok(()),
        ),
        (
            "s3tables_rejects_basic_secret",
            "arn:aws:s3tables:us-east-1:123:bucket/test",
            Some((
                "db_creds",
                Secret::Basic {
                    username: "u".to_string(),
                    password: "p".to_string(),
                },
            )),
            BTreeMap::from([(
                "SECRET".to_string(),
                OptionValue::SecretRef("db_creds".to_string()),
            )]),
            Err(vec!["type basic", "aws"]),
        ),
        (
            "s3tables_rejects_empty_location",
            "",
            None,
            BTreeMap::new(),
            Err(vec!["location must not be empty"]),
        ),
        (
            // ENDPOINT_URL must not cause the builder to error out.
            "s3tables_endpoint_url_threads_through",
            "arn:aws:s3tables:us-east-1:000000000000:bucket/local",
            Some(("aws_local", aws_secret("test", "test"))),
            BTreeMap::from([
                (
                    "SECRET".to_string(),
                    OptionValue::SecretRef("aws_local".to_string()),
                ),
                (
                    "ENDPOINT_URL".to_string(),
                    OptionValue::String("http://localhost:4566".to_string()),
                ),
            ]),
            Ok(()),
        ),
    ];

    let mut failures: Vec<String> = Vec::new();
    for (label, location, secret, options, want) in cases {
        let secrets = SecretStore::new();
        if let Some((name, sec)) = secret {
            secrets.create(name, sec).expect("create secret");
        }
        let got = build_catalog(location, CatalogKind::S3Tables, &options, &secrets)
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
