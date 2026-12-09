//! Sanity tests for `sqe_catalog::mount::build_catalog` with
//! `CatalogKind::Glue`. Full end-to-end coverage against AWS or
//! LocalStack lives in `backends_integration::glue::*` (gated on
//! `--ignored` because it needs a live stack). These tests cover the
//! option threading and error paths only.

#![cfg(feature = "glue")]

use std::collections::BTreeMap;

use sqe_catalog::build_catalog;
use sqe_core::{Secret, SecretStore};
use sqe_sql::{CatalogKind, OptionValue};

/// Disable IMDS / EC2 metadata service lookups; test hosts vary in
/// whether IMDS responds at all, and a stalled IMDS lookup makes the
/// no-creds path appear to hang.
fn disable_imds() {
    // Safety: process-global env var, set identically by every test
    // in this file. Concurrent set is a no-op rather than a race.
    // nosemgrep: opt.aikido.semgrep-rules.rust.lang.security.unsafe-usage -- test-only env var set (Rust 2024 requires unsafe); safety argued above
    unsafe {
        std::env::set_var("AWS_EC2_METADATA_DISABLED", "true");
    }
}

fn aws_secret(access: &str, secret: &str, region: &str) -> Secret {
    Secret::Aws {
        access_key: Some(access.to_string()),
        secret_key: Some(secret.to_string()),
        session_token: None,
        region: Some(region.to_string()),
        profile: None,
    }
}

fn opts(pairs: &[(&str, OptionValue)]) -> BTreeMap<String, OptionValue> {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

/// The builder constructs an AWS SDK config and Glue client. With explicit
/// credentials no network call is needed, so accepted options return a usable
/// handle; a wrong secret kind or a missing WAREHOUSE is refused up front.
#[tokio::test]
async fn glue_build_catalog_option_contract() {
    disable_imds();
    // (label, location, secret to create, options, Ok or the substrings the error must carry)
    type Case<'a> = (
        &'a str,
        &'a str,
        Option<(&'a str, Secret)>,
        BTreeMap<String, OptionValue>,
        Result<(), Vec<&'a str>>,
    );
    let cases: Vec<Case> = vec![
        (
            "glue_accepts_options_without_panic",
            "arn:aws:glue:us-east-1:123456789012:catalog/test",
            Some((
                "aws_test",
                aws_secret("AKIAFAKEKEY12345", "fake/secret", "us-east-1"),
            )),
            opts(&[
                (
                    "WAREHOUSE",
                    OptionValue::String("s3://my-bucket/warehouse".to_string()),
                ),
                ("SECRET", OptionValue::SecretRef("aws_test".to_string())),
            ]),
            Ok(()),
        ),
        (
            "glue_rejects_bearer_secret",
            "arn:aws:glue:us-east-1:123:catalog/test",
            Some((
                "polaris_token",
                Secret::Bearer {
                    token: "tok".to_string(),
                },
            )),
            opts(&[
                (
                    "WAREHOUSE",
                    OptionValue::String("s3://my-bucket/wh".to_string()),
                ),
                (
                    "SECRET",
                    OptionValue::SecretRef("polaris_token".to_string()),
                ),
            ]),
            Err(vec!["type bearer", "aws"]),
        ),
        (
            "glue_requires_warehouse",
            "arn:aws:glue:us-east-1:123:catalog/test",
            None,
            BTreeMap::new(),
            Err(vec!["WAREHOUSE"]),
        ),
        (
            // The point is that an explicit REGION option does not make the
            // builder error out (e.g. by being an unrecognised key).
            "glue_region_option_threads_through",
            "arn:aws:glue:eu-west-1:123:catalog/test",
            Some(("aws_west", aws_secret("AKIA-X", "sk-x", "us-west-2"))),
            opts(&[
                ("WAREHOUSE", OptionValue::String("s3://wh".to_string())),
                ("SECRET", OptionValue::SecretRef("aws_west".to_string())),
                ("REGION", OptionValue::String("eu-west-1".to_string())),
            ]),
            Ok(()),
        ),
    ];

    let mut failures: Vec<String> = Vec::new();
    for (label, location, secret, options, want) in cases {
        let secrets = SecretStore::new();
        if let Some((name, s)) = secret {
            secrets.create(name, s).expect("create secret");
        }
        let got = build_catalog(location, CatalogKind::Glue, &options, &secrets)
            .await
            .map(|_| ());
        match (&got, &want) {
            (Ok(()), Ok(())) => {}
            (Err(e), Err(subs)) if subs.iter().all(|s| e.contains(s)) => {}
            _ => failures.push(format!("{label}: got {got:?}, want {want:?}")),
        }
    }
    assert!(failures.is_empty(), "failures:\n{}", failures.join("\n"));
}
