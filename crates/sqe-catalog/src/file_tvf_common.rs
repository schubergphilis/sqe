//! Shared helpers for the `read_*()` table-valued functions
//! (`read_parquet`, `read_csv`, `read_json`).
//!
//! The TVFs share a uniform calling convention:
//!
//! ```sql
//! SELECT * FROM read_csv('s3://bucket/file.csv',
//!     access_key => 'AKIA...',
//!     secret_key => '...',
//!     endpoint   => 'http://minio:9000',
//!     region     => 'us-east-1');
//! ```
//!
//! This module provides:
//!
//! 1. [`FileTvfArgs`] for the path + S3 credential bag.
//! 2. [`parse_file_tvf_args`] which extracts those from the raw [`Expr`] slice
//!    DataFusion's planner hands us, accepting any extra format-specific
//!    named args via a closure.
//! 3. [`build_s3_store`] / [`extract_bucket`] which build an
//!    [`object_store::aws::AmazonS3`] from inline TVF args + falling back to
//!    the coordinator's [`StorageConfig`] defaults.
//! 4. [`register_s3_store_if_needed`] which attaches the store to a
//!    temporary [`SessionContext`] for schema-inference reads.
//!
//! Format-specific TVFs implement [`TableFunctionImpl`] and call into these
//! helpers; the only per-format work is wrapping the matching DataFusion
//! `FileFormat` in a `ListingTable`.
use std::sync::Arc;

use datafusion::common::{plan_err, ScalarValue};
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::error::{DataFusionError, Result as DFResult};
use datafusion::execution::context::{SessionContext, SessionState};
use datafusion_expr::Expr;
use object_store::aws::AmazonS3Builder;
use object_store::azure::MicrosoftAzureBuilder;
use object_store::gcp::GoogleCloudStorageBuilder;
use object_store::http::HttpBuilder;

use sqe_core::config::{StorageConfig, TvfCaller};

/// Path + storage credential bag shared by every `read_*()` TVF.
///
/// The S3 fields (`access_key`, `secret_key`, `endpoint`, `region`) cover
/// AWS S3 and S3-compatible backends (R2, MinIO, Ceph, SeaweedFS, etc.).
/// The Azure fields cover ADLS Gen2 / Blob Storage. The GCS fields cover
/// Google Cloud Storage. All are optional; falling back to the
/// coordinator-wide [`StorageConfig`] defaults when absent.
#[derive(Debug, Clone, Default)]
pub struct FileTvfArgs {
    pub path: String,

    // ── S3-family ───────────────────────────────────────────────────────
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
    pub endpoint: Option<String>,
    pub region: Option<String>,

    // ── Azure ADLS Gen2 / Blob ──────────────────────────────────────────
    /// Storage account name. Required for shared-key auth, optional for
    /// `abfss://<container>@<account>.dfs.core.windows.net/...` URLs which
    /// already encode the account.
    pub azure_account: Option<String>,
    pub azure_access_key: Option<String>,
    pub azure_sas_token: Option<String>,

    // ── Google Cloud Storage ────────────────────────────────────────────
    /// Path to a GCP service-account JSON key file.
    pub gcs_service_account_path: Option<String>,
    /// Inline service-account JSON (alternative to `gcs_service_account_path`).
    pub gcs_service_account_key: Option<String>,
}

/// `true` when the TVF call carries credentials of its own for the
/// path's storage backend, i.e. the engine's static `[storage]` key will
/// NOT be used for the read. Drives the inline-credential bypass of
/// `[storage.tvf] allowed_object_store_prefixes`.
///
/// Note `gcs_service_account_path` deliberately does NOT count: it names a
/// file on the ENGINE's filesystem, so it is engine-owned material, not a
/// caller-supplied credential.
pub fn has_inline_credentials(args: &FileTvfArgs) -> bool {
    fn set(v: &Option<String>) -> bool {
        v.as_deref().is_some_and(|s| !s.is_empty())
    }
    if is_s3_path(&args.path) {
        set(&args.access_key) && set(&args.secret_key)
    } else if is_azure_path(&args.path) {
        set(&args.azure_access_key) || set(&args.azure_sas_token)
    } else if is_gcs_path(&args.path) {
        set(&args.gcs_service_account_key)
    } else {
        false
    }
}

/// Identity-aware TVF path policy gate, shared by every `read_*()` TVF.
/// Wraps [`sqe_core::config::TvfPolicy::check_path`] with the
/// inline-credential detection above and maps denials to a plan error.
/// Denials are logged at WARN (principal + path) inside `check_path`.
pub fn enforce_tvf_path_policy(
    fn_name: &str,
    args: &FileTvfArgs,
    storage: &StorageConfig,
    caller: &TvfCaller,
) -> DFResult<()> {
    storage
        .tvf
        .check_path(&args.path, caller, has_inline_credentials(args))
        .map_err(|e| DataFusionError::Plan(format!("{fn_name}: {e}")))
}

/// Effective Azure credentials for a TVF connection, after applying the
/// inline-credential carve-out exclusivity rule.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ResolvedAzureCredentials {
    pub access_key: String,
    pub sas_token: String,
}

/// Resolve the Azure credentials that [`build_azure_store`] will attach.
///
/// Carve-out invariant (E2E-identity item 1): the policy gate opens for a
/// TVF call that carries its OWN Azure credential (`azure_access_key` or
/// `azure_sas_token`). That bypass is only sound if the engine's static
/// `[storage.azure]` credential is then NOT attached — otherwise a bogus
/// SAS-only call flips the gate open while still reading with the engine's
/// account key. So when the call supplies EITHER inline credential we use
/// ONLY the inline values and suppress every engine fallback. With no
/// inline credential, the engine config is used as before.
pub fn resolve_azure_credentials(
    args: &FileTvfArgs,
    storage: &StorageConfig,
) -> ResolvedAzureCredentials {
    let inline_access = args.azure_access_key.as_deref().filter(|s| !s.is_empty());
    let inline_sas = args.azure_sas_token.as_deref().filter(|s| !s.is_empty());
    if inline_access.is_some() || inline_sas.is_some() {
        return ResolvedAzureCredentials {
            access_key: inline_access.unwrap_or_default().to_string(),
            sas_token: inline_sas.unwrap_or_default().to_string(),
        };
    }
    ResolvedAzureCredentials {
        access_key: storage.azure_access_key.clone(),
        sas_token: storage.azure_sas_token.clone(),
    }
}

/// Effective GCS service-account credential for a TVF connection, after
/// applying the inline-credential carve-out exclusivity rule.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ResolvedGcsCredentials {
    /// Inline service-account JSON to attach, if any.
    pub service_account_key: String,
    /// Service-account key-file path to attach, if any.
    pub service_account_path: String,
}

/// Resolve the GCS credential that [`build_gcs_store`] will attach.
///
/// Carve-out invariant (E2E-identity item 1): the gate opens for a TVF
/// call that carries its own inline `gcs_service_account_key`. The bypass
/// is only sound if the engine's static credential is then NOT attached,
/// so an inline key must win over EVERYTHING — including the engine's
/// `gcs_service_account_path` (which would otherwise read an arbitrary
/// `gs://` path with the engine's identity while the attacker only had to
/// supply a junk inline key to open the gate). Inline
/// `gcs_service_account_path` is NOT a caller credential (it names a file
/// on the engine's filesystem, see [`has_inline_credentials`]), so it does
/// not trigger this exclusivity. With no inline key, engine config is used
/// (path wins over the engine's inline key, matching prior precedence).
pub fn resolve_gcs_credentials(
    args: &FileTvfArgs,
    storage: &StorageConfig,
) -> ResolvedGcsCredentials {
    if let Some(key_inline) = args
        .gcs_service_account_key
        .as_deref()
        .filter(|s| !s.is_empty())
    {
        return ResolvedGcsCredentials {
            service_account_key: key_inline.to_string(),
            service_account_path: String::new(),
        };
    }
    let key_path = args
        .gcs_service_account_path
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(storage.gcs_service_account_path.as_str());
    if !key_path.is_empty() {
        return ResolvedGcsCredentials {
            service_account_key: String::new(),
            service_account_path: key_path.to_string(),
        };
    }
    ResolvedGcsCredentials {
        service_account_key: storage.gcs_service_account_key.clone(),
        service_account_path: String::new(),
    }
}

/// Parse a `ScalarValue::Utf8` / `LargeUtf8` to `&str`.
pub fn scalar_to_str(sv: &ScalarValue) -> Option<&str> {
    match sv {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => Some(s.as_str()),
        _ => None,
    }
}

/// Returns `true` when the path looks like an S3 URL.
pub fn is_s3_path(path: &str) -> bool {
    path.starts_with("s3://") || path.starts_with("s3a://")
}

/// Returns `true` when the path looks like an HTTP / HTTPS URL.
/// (HuggingFace `hf://` URLs are resolved to HTTPS upstream of this
/// helper.)
pub fn is_http_path(path: &str) -> bool {
    path.starts_with("https://") || path.starts_with("http://")
}

/// Returns `true` when the path looks like a HuggingFace Hub URL.
/// Format: `hf://datasets/<org>/<name>[@<revision>]/<path>` or
/// `hf://models/<org>/<name>[@<revision>]/<path>`.
pub fn is_hf_path(path: &str) -> bool {
    path.starts_with("hf://")
}

/// Returns `true` when the path looks like an Azure ADLS Gen2 / Blob URL.
///
/// Accepted schemes:
/// - `abfss://<container>@<account>.dfs.core.windows.net/<path>` (Hadoop / standard form, TLS)
/// - `abfs://<container>@<account>.dfs.core.windows.net/<path>` (plaintext variant)
/// - `azure://<container>/<path>` (object_store crate's preferred shorthand)
/// - `az://<container>/<path>` (alternate shorthand)
pub fn is_azure_path(path: &str) -> bool {
    path.starts_with("abfss://")
        || path.starts_with("abfs://")
        || path.starts_with("azure://")
        || path.starts_with("az://")
}

/// Returns `true` when the path looks like a Google Cloud Storage URL.
///
/// Accepted schemes:
/// - `gs://<bucket>/<path>` (standard form)
/// - `gcs://<bucket>/<path>` (alternate)
pub fn is_gcs_path(path: &str) -> bool {
    path.starts_with("gs://") || path.starts_with("gcs://")
}

/// Extract `(container, account)` from an Azure URL.
///
/// `abfss://<container>@<account>.dfs.core.windows.net/<path>` -> `(container, account)`.
/// `azure://<container>/<path>` and `az://<container>/<path>` -> `(container, "")`. The
/// account in the shorthand forms must come from `[storage.azure]` or `azure_account`
/// inline argument.
pub fn extract_azure_container_account(path: &str) -> Option<(String, String)> {
    if let Some(rest) = path
        .strip_prefix("abfss://")
        .or_else(|| path.strip_prefix("abfs://"))
    {
        let (auth, _) = rest.split_once('/').unwrap_or((rest, ""));
        let (container, host) = auth.split_once('@')?;
        if container.is_empty() || host.is_empty() {
            return None;
        }
        let account = host
            .split_once('.')
            .map(|(a, _)| a.to_string())
            .unwrap_or_else(|| host.to_string());
        return Some((container.to_string(), account));
    }
    if let Some(rest) = path
        .strip_prefix("azure://")
        .or_else(|| path.strip_prefix("az://"))
    {
        let container = rest.split('/').next()?;
        if container.is_empty() {
            return None;
        }
        return Some((container.to_string(), String::new()));
    }
    None
}

/// Extract the bucket name from a `gs://bucket/...` or `gcs://bucket/...` URL.
pub fn extract_gcs_bucket(path: &str) -> Option<&str> {
    let after_scheme = path
        .strip_prefix("gs://")
        .or_else(|| path.strip_prefix("gcs://"))?;
    let bucket = after_scheme.split('/').next()?;
    if bucket.is_empty() {
        None
    } else {
        Some(bucket)
    }
}

/// Resolve an `hf://` URL to the corresponding HuggingFace Hub HTTPS
/// download URL. Returns `None` if the path does not match the
/// expected shape.
///
/// Format (matches the DuckDB `hf://` extension):
///
/// ```text
/// hf://datasets/<owner>/<name>[@<revision>]/<path>[?revision=<rev>]
/// hf://models/<owner>/<name>[@<revision>]/<path>[?revision=<rev>]
/// hf://spaces/<owner>/<name>[@<revision>]/<path>[?revision=<rev>]
/// ```
///
/// Two revision spellings are accepted, in priority order:
///
/// 1. `@<revision>` immediately after the repo `<owner>/<name>` segment
///    (DuckDB-style). Examples: `@v1.0`, `@main`, `@~parquet`. The
///    `~parquet` revision points at HuggingFace's auto-generated
///    parquet view (branch `refs/convert/parquet`); the resolver
///    URL-encodes the slashes so the resulting path is valid.
///
/// 2. `?revision=<rev>` query parameter at the end of the URL.
///
/// If both are supplied, the inline `@<rev>` wins and the query
/// parameter is rejected as a sanity check.
///
/// Examples:
///
/// ```text
/// hf://datasets/squad/plain_text/train-00000-of-00001.parquet
///   -> https://huggingface.co/datasets/squad/plain_text/resolve/main/train-00000-of-00001.parquet
///
/// hf://datasets/squad/plain_text/train-00000-of-00001.parquet?revision=v1.0.0
///   -> https://huggingface.co/datasets/squad/plain_text/resolve/v1.0.0/train-00000-of-00001.parquet
///
/// hf://datasets/squad/plain_text@v1.0/train-00000-of-00001.parquet
///   -> https://huggingface.co/datasets/squad/plain_text/resolve/v1.0/train-00000-of-00001.parquet
///
/// hf://datasets/foo/bar@~parquet/data.parquet
///   -> https://huggingface.co/datasets/foo/bar/resolve/refs%2Fconvert%2Fparquet/data.parquet
/// ```
///
/// The owner/name shape is whatever HF stores; SQE does not enforce
/// namespace rules. The revision defaults to `main`. Only the leftmost
/// `<owner>/<name>` is treated as the repo identifier; everything after
/// is the in-repo file path.
pub fn resolve_hf_url(path: &str) -> Option<String> {
    let after_scheme = path.strip_prefix("hf://")?;

    // Strip the optional `?revision=<rev>` query parameter. Anything
    // else after `?` is rejected so a typo doesn't silently fall
    // through to `main`.
    let (path_only, query_revision) = match after_scheme.split_once('?') {
        Some((p, q)) => match q.strip_prefix("revision=") {
            Some(r) if !r.is_empty() => (p, Some(r.to_string())),
            _ => return None,
        },
        None => (after_scheme, None),
    };

    let mut parts = path_only.splitn(2, '/');
    let kind = parts.next()?;
    if !matches!(kind, "datasets" | "models" | "spaces") {
        return None;
    }
    let rest = parts.next()?;

    // Repo id is `<owner>/<name>` (with an optional `@<revision>` glued to
    // `<name>`); the rest is the in-repo file path. Both segments must be
    // non-empty, and there must be a file path.
    let mut rest_parts = rest.splitn(3, '/');
    let owner = rest_parts.next()?;
    let name_with_rev = rest_parts.next()?;
    let file_path = rest_parts.next()?;

    if owner.is_empty() || name_with_rev.is_empty() || file_path.is_empty() {
        return None;
    }

    // Split off an optional `@<revision>` from the name. The DuckDB
    // extension treats this as inline revision pinning. We normalise
    // the special `~parquet` view to its actual branch ref name so
    // HuggingFace serves the auto-generated parquet conversion files.
    let (name, inline_revision) = match name_with_rev.split_once('@') {
        Some((n, r)) if !n.is_empty() && !r.is_empty() => (n, Some(r.to_string())),
        Some(_) => return None, // `@` present but empty side -> reject
        None => (name_with_rev, None),
    };

    // Both spellings supplied -> reject. Picking one silently would mask
    // a typo and surprise users when the wrong revision actually exists.
    if inline_revision.is_some() && query_revision.is_some() {
        return None;
    }

    let raw_revision = inline_revision
        .or(query_revision)
        .unwrap_or_else(|| "main".to_string());

    // HuggingFace's auto-generated parquet view lives on the
    // `refs/convert/parquet` branch. Slashes need URL-encoding.
    let revision = if raw_revision == "~parquet" {
        "refs%2Fconvert%2Fparquet".to_string()
    } else if raw_revision.contains('/') {
        raw_revision.replace('/', "%2F")
    } else {
        raw_revision
    };

    // `datasets` and `spaces` carry their kind prefix in HF's URL
    // scheme; `models` is bare `<owner>/<name>`.
    let prefix = match kind {
        "datasets" => "/datasets",
        "spaces" => "/spaces",
        "models" => "",
        _ => unreachable!("filtered above"),
    };

    Some(format!(
        "https://huggingface.co{prefix}/{owner}/{name}/resolve/{revision}/{file_path}"
    ))
}

/// Extract the bucket name from an `s3://bucket/...` or `s3a://bucket/...` URL.
pub fn extract_bucket(path: &str) -> Option<&str> {
    let after_scheme = path
        .strip_prefix("s3://")
        .or_else(|| path.strip_prefix("s3a://"))?;
    let bucket = after_scheme.split('/').next()?;
    if bucket.is_empty() {
        None
    } else {
        Some(bucket)
    }
}

/// Parse the raw [`Expr`] slice DataFusion passes to a TVF. Returns the
/// shared path + S3 credential args; format-specific named args are routed
/// through `extra` which is called with `(name, value)` for each unknown
/// key. If `extra` returns `false`, the unknown key produces a plan error.
pub fn parse_file_tvf_args<F>(fn_name: &str, exprs: &[Expr], mut extra: F) -> DFResult<FileTvfArgs>
where
    F: FnMut(&str, &str) -> bool,
{
    let path = match exprs.first() {
        Some(Expr::Literal(sv, _)) => scalar_to_str(sv)
            .ok_or_else(|| {
                datafusion::error::DataFusionError::Plan(format!(
                    "{fn_name}: first argument must be a non-null string literal (the path)"
                ))
            })?
            .to_string(),
        Some(_) => {
            return plan_err!("{fn_name}: first argument must be a string literal (the path)");
        }
        None => {
            return plan_err!("{fn_name}: at least one argument (the path) is required");
        }
    };

    let mut out = FileTvfArgs {
        path,
        ..Default::default()
    };

    // Shared key-dispatch closure used by both the BinaryExpr (named) arm and
    // the Literal (positional 'key=value') arm introduced for DF54.
    let mut assign = |out: &mut FileTvfArgs, name: &str, value: &str| -> DFResult<()> {
        match name {
            "access_key" => out.access_key = Some(value.to_string()),
            "secret_key" => out.secret_key = Some(value.to_string()),
            "endpoint" => out.endpoint = Some(value.to_string()),
            "region" => out.region = Some(value.to_string()),
            "azure_account" => out.azure_account = Some(value.to_string()),
            "azure_access_key" => out.azure_access_key = Some(value.to_string()),
            "azure_sas_token" => out.azure_sas_token = Some(value.to_string()),
            "gcs_service_account_path" => out.gcs_service_account_path = Some(value.to_string()),
            "gcs_service_account_key" => out.gcs_service_account_key = Some(value.to_string()),
            other => {
                if !extra(other, value) {
                    return plan_err!("{fn_name}: unknown named argument '{other}'");
                }
            }
        }
        Ok(())
    };

    for expr in exprs.iter().skip(1) {
        match expr {
            Expr::BinaryExpr(binary) => {
                use datafusion_expr::Operator;
                if binary.op != Operator::Eq {
                    return plan_err!(
                        "{fn_name}: named arguments must use '=>' / '=', got operator {:?}",
                        binary.op
                    );
                }
                let name = match binary.left.as_ref() {
                    Expr::Column(col) => col.name.as_str(),
                    other => {
                        return plan_err!(
                            "{fn_name}: named argument key must be an identifier, got {other}"
                        );
                    }
                };
                let value = match binary.right.as_ref() {
                    Expr::Literal(sv, _) => scalar_to_str(sv)
                        .ok_or_else(|| {
                            datafusion::error::DataFusionError::Plan(format!(
                                "{fn_name}: named argument '{name}' must be a non-null string"
                            ))
                        })?
                        .to_string(),
                    other => {
                        return plan_err!(
                            "{fn_name}: named argument '{name}' value must be a string literal, got {other}"
                        );
                    }
                };
                assign(&mut out, name, &value)?;
            }
            Expr::Literal(sv, _) => {
                let kv = scalar_to_str(sv).ok_or_else(|| {
                    datafusion::error::DataFusionError::Plan(format!(
                        "{fn_name}: positional argument must be a non-null 'key=value' string"
                    ))
                })?;
                let (name, value) = kv.split_once('=').ok_or_else(|| {
                    datafusion::error::DataFusionError::Plan(format!(
                        "{fn_name}: positional argument '{kv}' must be of the form 'key=value'"
                    ))
                })?;
                assign(&mut out, name, value)?;
            }
            other => {
                return plan_err!(
                    "{fn_name}: unexpected argument expression {other}; \
                     named arguments must use the form 'key => value'"
                );
            }
        }
    }

    // Expand a leading `~`/`~/` in a local path to $HOME so read_csv('~/x.csv')
    // resolves like the shell instead of listing a literal `~` directory (which
    // silently returns zero rows). Runs before the policy check, which still
    // classifies the expanded path as local — no change to the allow_local_paths
    // decision. No-op for URL-scheme paths and for `~user` forms.
    expand_local_tilde_in_place(&mut out);

    Ok(out)
}

/// Build an [`object_store::aws::AmazonS3`] from inline TVF args with
/// fallback to the coordinator-wide [`StorageConfig`] defaults.
/// The AWS SDK credential provider for object_store, when an AWS feature is
/// compiled in. `None` on a build without `glue`/`s3tables` (no `aws-config`),
/// where object_store keeps its own env/IMDS resolution. Gated here so the
/// S3 builders below stay feature-independent.
#[cfg(any(feature = "glue", feature = "s3tables"))]
pub fn sdk_object_store_credentials_or_none() -> Option<object_store::aws::AwsCredentialProvider> {
    Some(crate::aws_config::sdk_object_store_credentials())
}

#[cfg(not(any(feature = "glue", feature = "s3tables")))]
pub fn sdk_object_store_credentials_or_none() -> Option<object_store::aws::AwsCredentialProvider> {
    None
}

pub fn build_s3_store(
    fn_name: &str,
    args: &FileTvfArgs,
    storage: &StorageConfig,
) -> DFResult<object_store::aws::AmazonS3> {
    let access_key = args
        .access_key
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(storage.s3_access_key.as_str());

    let secret_key = args
        .secret_key
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(storage.s3_secret_key.expose());

    let endpoint = args
        .endpoint
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(storage.s3_endpoint.as_str());

    // Issue #46: reject inline `endpoint =>` overrides that point at
    // metadata services (IMDS at http://169.254.169.254) or other
    // out-of-allowlist HTTP hosts. The path-based check from #10 did not
    // cover this argument, so a benign s3:// path could still be paired
    // with a hostile endpoint to pivot the S3 client at IMDS.
    if args.endpoint.as_deref().is_some_and(|s| !s.is_empty()) {
        storage
            .tvf
            .check_endpoint(endpoint)
            .map_err(|e| datafusion::error::DataFusionError::Plan(format!("{fn_name}: {e}")))?;
    }

    let region = args
        .region
        .as_deref()
        .filter(|s| !s.is_empty())
        .unwrap_or(storage.s3_region.as_str());

    let bucket = extract_bucket(&args.path).ok_or_else(|| {
        datafusion::error::DataFusionError::Plan(format!(
            "{fn_name}: could not parse bucket from S3 URL '{}'",
            args.path
        ))
    })?;

    let mut builder = AmazonS3Builder::new().with_bucket_name(bucket);
    if !access_key.is_empty() {
        builder = builder.with_access_key_id(access_key);
    }
    if !secret_key.is_empty() {
        builder = builder.with_secret_access_key(secret_key);
    }
    // Only meaningful alongside an explicit key pair. Attaching it to the
    // no-credential path would override the provider chain's own token.
    let session_token = storage.s3_session_token.expose();
    if !access_key.is_empty() && !session_token.is_empty() {
        builder = builder.with_token(session_token);
    }
    // No static key: hand object_store the AWS SDK credential chain so a
    // profile, SSO session and IMDS all resolve, the same way the Glue/S3
    // Tables catalog path does. Without this, object_store's own resolver
    // sees no keys and falls through to IMDS (SQE #s3-sso).
    if access_key.is_empty() {
        if let Some(provider) = sdk_object_store_credentials_or_none() {
            builder = builder.with_credentials(provider);
        }
    }
    if !endpoint.is_empty() {
        builder = builder.with_endpoint(endpoint);
    }
    if !region.is_empty() {
        builder = builder.with_region(region);
    }
    if storage.s3_path_style {
        builder = builder.with_virtual_hosted_style_request(false);
    }
    // Allow plain HTTP when the operator opted in OR when the effective
    // endpoint is itself an `http://` URL. The table-scan path
    // (sqe-coordinator `query_handler`) already derives allow_http from the
    // endpoint scheme; deriving it here too keeps the file-reader TVFs
    // consistent — otherwise an `http://` endpoint without `s3_allow_http=true`
    // fails at object_store construction with a bare "builder error".
    if storage.s3_allow_http || endpoint.starts_with("http://") {
        builder = builder.with_allow_http(true);
    }
    builder
        .build()
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))
}

/// Build an [`object_store::aws::AmazonS3`] for `bucket` from the
/// coordinator-wide [`StorageConfig`] alone (no inline TVF arg overrides).
///
/// Used by the lazy object-store registry
/// ([`crate::lazy_object_store::LazyHttpObjectStoreRegistry::with_s3_fallback`])
/// to resolve `s3://` buckets that file-reader TVFs reference at execution time
/// but that were never pre-registered as Iceberg catalogs. Mirrors the builder
/// configuration of [`build_s3_store`], including the endpoint-derived
/// `allow_http` behaviour.
pub fn build_s3_store_for_bucket(
    bucket: &str,
    storage: &StorageConfig,
) -> DFResult<object_store::aws::AmazonS3> {
    let mut builder = AmazonS3Builder::new().with_bucket_name(bucket);
    if !storage.s3_access_key.is_empty() {
        builder = builder.with_access_key_id(storage.s3_access_key.as_str());
    }
    let secret = storage.s3_secret_key.expose();
    if !secret.is_empty() {
        builder = builder.with_secret_access_key(secret);
    }
    let session_token = storage.s3_session_token.expose();
    if !storage.s3_access_key.is_empty() && !session_token.is_empty() {
        builder = builder.with_token(session_token);
    }
    // No static key: resolve through the AWS SDK chain (profile, SSO, IMDS).
    if storage.s3_access_key.is_empty() {
        if let Some(provider) = sdk_object_store_credentials_or_none() {
            builder = builder.with_credentials(provider);
        }
    }
    if !storage.s3_endpoint.is_empty() {
        builder = builder.with_endpoint(storage.s3_endpoint.as_str());
    }
    if !storage.s3_region.is_empty() {
        builder = builder.with_region(storage.s3_region.as_str());
    }
    if storage.s3_path_style {
        builder = builder.with_virtual_hosted_style_request(false);
    }
    if storage.s3_allow_http || storage.s3_endpoint.starts_with("http://") {
        builder = builder.with_allow_http(true);
    }
    builder
        .build()
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))
}

/// If `args.path` is an S3 URL, register an [`AmazonS3`] object store on the
/// supplied [`SessionContext`] under the bucket-scoped URL so subsequent
/// listing / read operations resolve it. No-op for local paths.
///
/// `runtime_env` is the EXECUTING session's runtime environment. The
/// `ctx` registration only covers schema inference inside the TVF (the
/// temp context never executes the scan); at execution time DataFusion
/// resolves the bucket through the session's object-store registry, and
/// without this registration the lazy fallback builds a store from the
/// engine's `[storage]` config — the wrong endpoint and credentials
/// whenever the call's inline `endpoint =>` differs from the engine's.
/// The registration is session-scoped and bucket-scoped: later queries in
/// the same session reusing this bucket resolve to the caller's inline
/// credentials, never a shared/global registry.
pub fn register_s3_store_if_needed(
    fn_name: &str,
    ctx: &SessionContext,
    args: &FileTvfArgs,
    storage: &StorageConfig,
    runtime_env: Option<&datafusion::execution::runtime_env::RuntimeEnv>,
) -> DFResult<()> {
    if !is_s3_path(&args.path) {
        return Ok(());
    }
    let s3 = build_s3_store(fn_name, args, storage)?;
    let bucket = extract_bucket(&args.path).ok_or_else(|| {
        datafusion::error::DataFusionError::Plan(format!(
            "{fn_name}: could not parse bucket from S3 URL '{}'",
            args.path
        ))
    })?;
    let scheme = if args.path.starts_with("s3a://") {
        "s3a"
    } else {
        "s3"
    };
    let store_url = url::Url::parse(&format!("{scheme}://{bucket}")).map_err(|e| {
        datafusion::error::DataFusionError::Plan(format!(
            "{fn_name}: failed to build object-store URL: {e}"
        ))
    })?;
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(s3);
    ctx.register_object_store(&store_url, Arc::clone(&store));
    if let Some(env) = runtime_env {
        env.register_object_store(&store_url, store);
    }
    Ok(())
}

/// V10 httpfs: build an object store rooted at the URL's `scheme://host`
/// and register it on the supplied context. `object_store::http::HttpStore`
/// supports HTTP range requests, which is enough for parquet metadata
/// reads; CSV / JSON readers slurp the whole file. No-op for non-HTTP
/// paths.
///
/// Each unique (scheme, host, port) tuple gets one registration on the
/// context. DataFusion `register_object_store` is idempotent: re-registering
/// the same URL replaces the previous handle, which is fine because every
/// call we make builds an equivalent store.
pub fn register_http_store_if_needed(
    fn_name: &str,
    ctx: &SessionContext,
    path: &str,
) -> DFResult<()> {
    if !is_http_path(path) {
        return Ok(());
    }
    let parsed = url::Url::parse(path).map_err(|e| {
        datafusion::error::DataFusionError::Plan(format!(
            "{fn_name}: failed to parse URL '{path}': {e}"
        ))
    })?;
    let host = parsed.host_str().ok_or_else(|| {
        datafusion::error::DataFusionError::Plan(format!(
            "{fn_name}: URL '{path}' is missing a host"
        ))
    })?;
    let scheme = parsed.scheme();
    let base = match parsed.port() {
        Some(p) => format!("{scheme}://{host}:{p}"),
        None => format!("{scheme}://{host}"),
    };

    let http_store = HttpBuilder::new()
        .with_url(&base)
        .build()
        .map_err(|e| datafusion::error::DataFusionError::External(Box::new(e)))?;

    let store_url = url::Url::parse(&base).map_err(|e| {
        datafusion::error::DataFusionError::Plan(format!(
            "{fn_name}: failed to build object-store URL: {e}"
        ))
    })?;
    ctx.register_object_store(&store_url, Arc::new(http_store));
    Ok(())
}

/// Build an [`object_store::azure::MicrosoftAzure`] from inline TVF args
/// with fallback to the coordinator-wide [`StorageConfig`] defaults.
pub fn build_azure_store(
    fn_name: &str,
    args: &FileTvfArgs,
    storage: &StorageConfig,
) -> DFResult<object_store::azure::MicrosoftAzure> {
    let (container, account_from_url) =
        extract_azure_container_account(&args.path).ok_or_else(|| {
            DataFusionError::Plan(format!(
                "{fn_name}: could not parse container / account from Azure URL '{}'",
                args.path
            ))
        })?;

    // Account: URL form > inline arg > config.
    let account = if !account_from_url.is_empty() {
        account_from_url
    } else if let Some(a) = args.azure_account.as_deref().filter(|s| !s.is_empty()) {
        a.to_string()
    } else if !storage.azure_account.is_empty() {
        storage.azure_account.clone()
    } else if storage.azure_use_emulator {
        // Azurite default account name; the builder's emulator path overrides this.
        "devstoreaccount1".to_string()
    } else {
        return Err(DataFusionError::Plan(format!(
            "{fn_name}: Azure account name is required: pass `azure_account => '...'`, \
             set `[storage.azure].account`, or use an `abfss://<container>@<account>...` URL"
        )));
    };

    let creds = resolve_azure_credentials(args, storage);

    let mut builder = MicrosoftAzureBuilder::new()
        .with_account(&account)
        .with_container_name(&container);

    if !creds.access_key.is_empty() {
        builder = builder.with_access_key(&creds.access_key);
    }
    if !creds.sas_token.is_empty() {
        // The builder's `with_config` takes typed keys; a SAS token is a
        // bag of query parameters, fed verbatim.
        builder = builder.with_config(
            object_store::azure::AzureConfigKey::SasKey,
            &creds.sas_token,
        );
    }
    if storage.azure_use_emulator {
        builder = builder.with_use_emulator(true);
    }

    builder
        .build()
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

/// If `args.path` is an Azure URL, register a [`MicrosoftAzure`] object
/// store on the supplied [`SessionContext`] under the container-scoped URL.
/// No-op for non-Azure paths.
pub fn register_azure_store_if_needed(
    fn_name: &str,
    ctx: &SessionContext,
    args: &FileTvfArgs,
    storage: &StorageConfig,
) -> DFResult<()> {
    if !is_azure_path(&args.path) {
        return Ok(());
    }
    let store = build_azure_store(fn_name, args, storage)?;
    let (container, _account) = extract_azure_container_account(&args.path).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "{fn_name}: could not parse container from Azure URL '{}'",
            args.path
        ))
    })?;
    // Pick the same scheme the user gave us so DataFusion's URL matcher
    // (which keys on scheme + host) finds the store on subsequent reads.
    let scheme = if args.path.starts_with("abfss://") {
        "abfss"
    } else if args.path.starts_with("abfs://") {
        "abfs"
    } else if args.path.starts_with("azure://") {
        "azure"
    } else {
        "az"
    };
    let store_url = url::Url::parse(&format!("{scheme}://{container}")).map_err(|e| {
        DataFusionError::Plan(format!("{fn_name}: failed to build Azure store URL: {e}"))
    })?;
    ctx.register_object_store(&store_url, Arc::new(store));
    Ok(())
}

/// Build an [`object_store::gcp::GoogleCloudStorage`] from inline TVF args
/// with fallback to the coordinator-wide [`StorageConfig`] defaults.
pub fn build_gcs_store(
    fn_name: &str,
    args: &FileTvfArgs,
    storage: &StorageConfig,
) -> DFResult<object_store::gcp::GoogleCloudStorage> {
    let bucket = extract_gcs_bucket(&args.path).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "{fn_name}: could not parse bucket from GCS URL '{}'",
            args.path
        ))
    })?;

    // #728: a caller-named key file is a read of the engine's filesystem,
    // gated like every other local path. The engine's own
    // `[storage] gcs_service_account_path` is operator config and stays.
    if let Some(path) = args
        .gcs_service_account_path
        .as_deref()
        .filter(|s| !s.is_empty())
    {
        if !storage.tvf.allow_local_paths {
            return Err(DataFusionError::Plan(format!(
                "{fn_name}: gcs_service_account_path '{path}' names a file on the engine's \
                 filesystem and local paths are disabled (`[storage.tvf] allow_local_paths = false`)"
            )));
        }
    }
    // #727: object_store honours `gcs_base_url` inside the service-account
    // JSON, so an inline key is also an endpoint override; check it exactly
    // like `endpoint =>` on S3 (#46). Unparseable JSON fails in the builder.
    if let Some(base_url) = args
        .gcs_service_account_key
        .as_deref()
        .and_then(|key| serde_json::from_str::<serde_json::Value>(key).ok())
        .and_then(|json| json.get("gcs_base_url")?.as_str().map(str::to_owned))
    {
        storage
            .tvf
            .check_endpoint(&base_url)
            .map_err(|e| DataFusionError::Plan(format!("{fn_name}: gcs_base_url: {e}")))?;
    }

    let mut builder = GoogleCloudStorageBuilder::new().with_bucket_name(bucket);

    let creds = resolve_gcs_credentials(args, storage);
    if !creds.service_account_path.is_empty() {
        builder = builder.with_service_account_path(&creds.service_account_path);
    } else if !creds.service_account_key.is_empty() {
        builder = builder.with_service_account_key(&creds.service_account_key);
    }
    // When both are empty the builder will use Application Default
    // Credentials: env (`GOOGLE_APPLICATION_CREDENTIALS`), gcloud config,
    // GCE metadata server, GKE Workload Identity.

    builder
        .build()
        .map_err(|e| DataFusionError::External(Box::new(e)))
}

/// If `args.path` is a GCS URL, register a [`GoogleCloudStorage`] object
/// store on the supplied [`SessionContext`] under the bucket-scoped URL.
/// No-op for non-GCS paths.
pub fn register_gcs_store_if_needed(
    fn_name: &str,
    ctx: &SessionContext,
    args: &FileTvfArgs,
    storage: &StorageConfig,
) -> DFResult<()> {
    if !is_gcs_path(&args.path) {
        return Ok(());
    }
    let store = build_gcs_store(fn_name, args, storage)?;
    let bucket = extract_gcs_bucket(&args.path).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "{fn_name}: could not parse bucket from GCS URL '{}'",
            args.path
        ))
    })?;
    let scheme = if args.path.starts_with("gcs://") {
        "gcs"
    } else {
        "gs"
    };
    let store_url = url::Url::parse(&format!("{scheme}://{bucket}")).map_err(|e| {
        DataFusionError::Plan(format!("{fn_name}: failed to build GCS store URL: {e}"))
    })?;
    ctx.register_object_store(&store_url, Arc::new(store));
    Ok(())
}

/// Resolve an `hf://` URL to its HTTPS form, leaving everything else
/// untouched. Mutates `args.path` so the rest of the TVF pipeline only
/// has to know HTTPS / S3 / local-fs cases.
pub fn rewrite_hf_path_in_place(fn_name: &str, args: &mut FileTvfArgs) -> DFResult<()> {
    if !is_hf_path(&args.path) {
        return Ok(());
    }
    let resolved = resolve_hf_url(&args.path).ok_or_else(|| {
        datafusion::error::DataFusionError::Plan(format!(
            "{fn_name}: malformed HuggingFace URL '{}'; \
             expected hf://(datasets|models|spaces)/<org>/<name>[@<revision>]/<path>",
            args.path
        ))
    })?;
    args.path = resolved;
    Ok(())
}

/// Expand a leading `~`/`~/` in `path` to `home`. Paths with a URL scheme
/// (`s3://`, `https://`, `hf://`, ...) and the `~user` form are returned
/// unchanged. Pure helper so the logic is unit-testable without touching env.
fn expand_tilde(path: &str, home: Option<&str>) -> String {
    if path.contains("://") {
        return path.to_string();
    }
    if path == "~" || path.starts_with("~/") {
        if let Some(home) = home {
            // `&path[1..]` drops the leading '~' (1 ASCII byte): "" or "/rest".
            return format!("{home}{}", &path[1..]);
        }
    }
    path.to_string()
}

/// Expand a leading `~`/`~/` in a local filesystem path argument to `$HOME`.
/// No-op when `HOME` is unset or the path is not a bare-`~` local path.
fn expand_local_tilde_in_place(args: &mut FileTvfArgs) {
    let home = std::env::var_os("HOME").map(|h| h.to_string_lossy().into_owned());
    args.path = expand_tilde(&args.path, home.as_deref());
}

/// Error if a *local* listing URL matches no files, so a typo'd path or an
/// empty glob surfaces clearly instead of silently returning zero rows.
///
/// Scoped to local filesystem paths (`original_path` has no `://` scheme):
/// object-store and `http(s)` listing semantics vary (http stores don't
/// enumerate), and a bad key/URL surfaces as a read error on those paths. An
/// existing-but-empty file still matches (one object) and yields zero rows,
/// which is correct — only a path matching *no* objects is an error.
pub async fn ensure_local_files_exist(
    fn_name: &str,
    state: &SessionState,
    listing_url: &ListingTableUrl,
    file_extension: &str,
    original_path: &str,
) -> DFResult<()> {
    use futures::StreamExt;
    if original_path.contains("://") {
        return Ok(());
    }
    let store = state.runtime_env().object_store(listing_url)?;
    let mut files = listing_url
        .list_all_files(state, store.as_ref(), file_extension)
        .await?;
    if files.next().await.is_none() {
        return plan_err!(
            "{fn_name}: no files matched '{original_path}' \
             (file not found, or the glob matched nothing)"
        );
    }
    Ok(())
}

/// V12: pre-rewrite `'hf://...'` string literals in raw SQL to their HTTPS
/// equivalent so DataFusion's URL-table auto-detect (`SELECT * FROM 'url'`)
/// flows through V10's [`LazyHttpObjectStoreRegistry`] and finds an
/// HttpStore for huggingface.co.
///
/// Without this, `SELECT * FROM 'hf://datasets/foo/data.csv'` fails with
/// "table not found" because DataFusion's `enable_url_table()` doesn't
/// recognise the `hf` scheme. The TVF path (`read_csv('hf://...')`) is
/// unaffected; it already calls [`rewrite_hf_path_in_place`] on the
/// parsed argument.
///
/// Scans only single-quoted string literals containing `hf://`. Strings
/// outside `hf://` patterns flow through unchanged. A malformed hf://
/// string yields a parse error rather than silent failure so a typo in
/// the dataset path doesn't fall back to "table not found".
pub fn rewrite_hf_urls_in_sql(sql: &str) -> DFResult<std::borrow::Cow<'_, str>> {
    if !sql.contains("hf://") {
        return Ok(std::borrow::Cow::Borrowed(sql));
    }

    let mut out = String::with_capacity(sql.len());
    let mut chars = sql.char_indices().peekable();

    while let Some((i, c)) = chars.next() {
        if c != '\'' {
            out.push(c);
            continue;
        }

        // Find the matching closing quote. SQL doubles single quotes to
        // escape (e.g. 'O''Brien'); we skip past the doubled pair.
        let start = i + 1;
        let mut end = start;
        let mut found = false;
        while let Some((j, qc)) = chars.next() {
            if qc == '\'' {
                if matches!(chars.peek(), Some(&(_, '\''))) {
                    chars.next();
                    continue;
                }
                end = j;
                found = true;
                break;
            }
        }

        if !found {
            // Unterminated string. Let DataFusion's parser raise the
            // error with its richer diagnostics; just emit the raw text.
            out.push('\'');
            out.push_str(&sql[start..]);
            return Ok(std::borrow::Cow::Owned(out));
        }

        let inner = &sql[start..end];
        let rewritten = if inner.starts_with("hf://") {
            resolve_hf_url(inner).ok_or_else(|| {
                DataFusionError::Plan(format!(
                    "rewrite_hf_urls_in_sql: malformed HuggingFace URL '{inner}'; \
                     expected hf://(datasets|models|spaces)/<org>/<name>/<path>[?revision=<rev>]"
                ))
            })?
        } else {
            inner.to_string()
        };

        out.push('\'');
        out.push_str(&rewritten);
        out.push('\'');
    }

    Ok(std::borrow::Cow::Owned(out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::Column;
    use datafusion_expr::{BinaryExpr, Operator};

    fn make_str_literal(s: &str) -> Expr {
        Expr::Literal(ScalarValue::Utf8(Some(s.to_string())), None)
    }

    fn make_named_arg(key: &str, value: &str) -> Expr {
        Expr::BinaryExpr(BinaryExpr {
            left: Box::new(Expr::Column(Column::new_unqualified(key))),
            op: Operator::Eq,
            right: Box::new(make_str_literal(value)),
        })
    }

    #[test]
    fn tilde_expands_only_for_local_paths() {
        let home = Some("/home/u");
        // Local paths with a leading ~ expand to $HOME.
        assert_eq!(
            expand_tilde("~/Downloads/x.csv", home),
            "/home/u/Downloads/x.csv"
        );
        assert_eq!(expand_tilde("~", home), "/home/u");
        // Absolute / relative local paths are untouched.
        assert_eq!(expand_tilde("/abs/x.csv", home), "/abs/x.csv");
        assert_eq!(expand_tilde("rel/x.csv", home), "rel/x.csv");
        // URL-scheme paths are never touched, even if they contain a ~.
        assert_eq!(expand_tilde("s3://b/~/x.csv", home), "s3://b/~/x.csv");
        assert_eq!(expand_tilde("https://h/~/x.csv", home), "https://h/~/x.csv");
        // `~user` (other users' homes) is intentionally not expanded.
        assert_eq!(expand_tilde("~user/x.csv", home), "~user/x.csv");
        // HOME unset -> leave the path unchanged.
        assert_eq!(expand_tilde("~/x.csv", None), "~/x.csv");
    }

    #[test]
    fn inline_credentials_detection() {
        // S3 needs BOTH halves of the keypair to count as caller-supplied.
        let mut args = FileTvfArgs {
            path: "s3://b/f.csv".to_string(),
            access_key: Some("AKID".to_string()),
            ..Default::default()
        };
        assert!(!has_inline_credentials(&args));
        args.secret_key = Some("SECRET".to_string());
        assert!(has_inline_credentials(&args));
        // Empty strings don't count.
        args.secret_key = Some(String::new());
        assert!(!has_inline_credentials(&args));

        // Azure: a key or SAS token counts.
        let args = FileTvfArgs {
            path: "azure://c/f.csv".to_string(),
            azure_sas_token: Some("sv=...".to_string()),
            ..Default::default()
        };
        assert!(has_inline_credentials(&args));

        // GCS: only the INLINE key counts; a path references a file on the
        // engine's own filesystem and must not unlock the gate.
        let args = FileTvfArgs {
            path: "gs://b/f.csv".to_string(),
            gcs_service_account_path: Some("/var/secrets/engine.json".to_string()),
            ..Default::default()
        };
        assert!(!has_inline_credentials(&args));
        let args = FileTvfArgs {
            path: "gs://b/f.csv".to_string(),
            gcs_service_account_key: Some("{\"type\":\"service_account\"}".to_string()),
            ..Default::default()
        };
        assert!(has_inline_credentials(&args));

        // Local / http paths never report inline object-store credentials.
        let args = FileTvfArgs {
            path: "/local/f.csv".to_string(),
            access_key: Some("AKID".to_string()),
            secret_key: Some("SECRET".to_string()),
            ..Default::default()
        };
        assert!(!has_inline_credentials(&args));
    }

    #[test]
    fn enforce_policy_denies_engine_credentialed_s3_by_default() {
        let args = FileTvfArgs {
            path: "s3://prod-data/secret.parquet".to_string(),
            ..Default::default()
        };
        let storage = StorageConfig::default();
        let caller = TvfCaller::for_user("alice".to_string(), Vec::new());
        let err = enforce_tvf_path_policy("read_csv", &args, &storage, &caller).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("allowed_object_store_prefixes"), "got: {msg}");
        assert!(
            msg.contains("alice"),
            "denial must name the principal: {msg}"
        );
    }

    #[test]
    fn enforce_policy_allows_configured_staging_prefix() {
        let args = FileTvfArgs {
            path: "s3://data-platform-staging/_table-load-staging/uuid-1/x.csv".to_string(),
            ..Default::default()
        };
        let storage = StorageConfig {
            tvf: sqe_core::config::TvfPolicy {
                allowed_object_store_prefixes: vec![
                    "s3://data-platform-staging/_table-load-staging/".to_string(),
                ],
                ..Default::default()
            },
            ..StorageConfig::default()
        };
        let caller = TvfCaller::for_user("alice".to_string(), Vec::new());
        assert!(enforce_tvf_path_policy("read_csv", &args, &storage, &caller).is_ok());
    }

    /// #727: `gcs_base_url` in an inline key is an endpoint override and
    /// meets the HTTP allowlist; #728: a caller's key-file path is a local
    /// path and meets `allow_local_paths`.
    #[test]
    fn gcs_store_gates_inline_base_url_and_caller_key_path() {
        let storage = StorageConfig::default();
        let args = FileTvfArgs {
            path: "gs://b/x.csv".to_string(),
            gcs_service_account_key: Some(
                // nosemgrep: opt.aikido.semgrep-rules.generic.secrets.security.detected-google-gcm-service-account -- no key material; a fixture that only names the endpoint under test (#727)
                r#"{"type":"service_account","gcs_base_url":"http://169.254.169.254","disable_oauth":true}"#
                    .to_string(),
            ),
            ..Default::default()
        };
        let msg = build_gcs_store("read_csv", &args, &storage)
            .unwrap_err()
            .to_string();
        assert!(msg.contains("allowed_http_hosts"), "got: {msg}");

        let args = FileTvfArgs {
            path: "gs://b/x.csv".to_string(),
            gcs_service_account_path: Some("/etc/passwd".to_string()),
            ..Default::default()
        };
        let msg = build_gcs_store("read_csv", &args, &storage)
            .unwrap_err()
            .to_string();
        assert!(msg.contains("allow_local_paths"), "got: {msg}");
    }

    /// Credential resolution for GCS: a caller's inline key suppresses the
    /// engine path fallback; an inline path is not a caller credential.
    #[test]
    fn gcs_credentials_resolution() {
        // (label, args, storage, want service_account_path, want service_account_key)
        let rows: Vec<(&str, FileTvfArgs, StorageConfig, &str, &str)> = vec![
            // BITES the pre-fix bug: an attacker supplies a junk inline
            // `gcs_service_account_key` (which opens the policy gate) WHILE the
            // engine has `gcs_service_account_path` configured. The connection
            // must use ONLY the inline key, never the engine's path
            // (gate carve-out invariant).
            (
                "gcs_inline_key_suppresses_engine_path_fallback",
                FileTvfArgs {
                    path: "gs://victim-bucket/x.csv".to_string(),
                    gcs_service_account_key: Some("{\"type\":\"service_account\"}".to_string()),
                    ..Default::default()
                },
                StorageConfig {
                    gcs_service_account_path: "/var/secrets/engine-sa.json".to_string(),
                    ..StorageConfig::default()
                },
                "",
                "{\"type\":\"service_account\"}",
            ),
            // Legit engine-credentialed read (gate opened by prefix/role/trust,
            // not by inline creds): engine path is used as before.
            (
                "gcs_no_inline_key_falls_back_to_engine_path",
                FileTvfArgs {
                    path: "gs://staging/x.csv".to_string(),
                    ..Default::default()
                },
                StorageConfig {
                    gcs_service_account_path: "/var/secrets/engine-sa.json".to_string(),
                    ..StorageConfig::default()
                },
                "/var/secrets/engine-sa.json",
                "",
            ),
            // An inline `gcs_service_account_path` is NOT a caller credential
            // (it names a file on the engine's filesystem) and does NOT open
            // the gate, so it must not trigger exclusivity: the caller path
            // wins and the engine inline key is not attached.
            (
                "gcs_inline_path_does_not_suppress_engine_key",
                FileTvfArgs {
                    path: "gs://b/x.csv".to_string(),
                    gcs_service_account_path: Some("/tmp/caller.json".to_string()),
                    ..Default::default()
                },
                StorageConfig {
                    gcs_service_account_key: "engine-inline-key".to_string(),
                    ..StorageConfig::default()
                },
                "/tmp/caller.json",
                "",
            ),
        ];
        let mut failures = Vec::new();
        for (label, args, storage, want_path, want_key) in rows {
            let creds = resolve_gcs_credentials(&args, &storage);
            if creds.service_account_path != want_path {
                failures.push(format!(
                    "{label}: service_account_path = {:?}, want {want_path:?}",
                    creds.service_account_path
                ));
            }
            if creds.service_account_key != want_key {
                failures.push(format!(
                    "{label}: service_account_key = {:?}, want {want_key:?}",
                    creds.service_account_key
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Credential resolution for Azure: any inline credential suppresses the
    /// engine's other credential; with none inline the engine's both apply.
    #[test]
    fn azure_credentials_resolution() {
        // (label, args, storage, want access_key, want sas_token)
        let rows: Vec<(&str, FileTvfArgs, StorageConfig, &str, &str)> = vec![
            // BITES the pre-fix bug: a SAS-only call opens the policy gate while
            // the engine `azure_access_key` would still fall back and be
            // attached. The connection must carry ONLY the caller's SAS token.
            (
                "azure_sas_only_call_suppresses_engine_access_key",
                FileTvfArgs {
                    path: "azure://container/x.csv".to_string(),
                    azure_sas_token: Some("sv=2021-08-06&sig=junk".to_string()),
                    ..Default::default()
                },
                StorageConfig {
                    azure_access_key: "ENGINE-ACCOUNT-KEY".to_string(),
                    ..StorageConfig::default()
                },
                "",
                "sv=2021-08-06&sig=junk",
            ),
            // The engine SAS must not leak in next to a caller access key.
            (
                "azure_inline_access_key_suppresses_engine_sas",
                FileTvfArgs {
                    path: "azure://c/x.csv".to_string(),
                    azure_access_key: Some("CALLER-KEY".to_string()),
                    ..Default::default()
                },
                StorageConfig {
                    azure_sas_token: "engine-sas".to_string(),
                    azure_access_key: "engine-key".to_string(),
                    ..StorageConfig::default()
                },
                "CALLER-KEY",
                "",
            ),
            (
                "azure_no_inline_creds_falls_back_to_engine",
                FileTvfArgs {
                    path: "azure://c/x.csv".to_string(),
                    ..Default::default()
                },
                StorageConfig {
                    azure_access_key: "engine-key".to_string(),
                    azure_sas_token: "engine-sas".to_string(),
                    ..StorageConfig::default()
                },
                "engine-key",
                "engine-sas",
            ),
        ];
        let mut failures = Vec::new();
        for (label, args, storage, want_key, want_sas) in rows {
            let creds = resolve_azure_credentials(&args, &storage);
            if creds.access_key != want_key {
                failures.push(format!(
                    "{label}: access_key = {:?}, want {want_key:?}",
                    creds.access_key
                ));
            }
            if creds.sas_token != want_sas {
                failures.push(format!(
                    "{label}: sas_token = {:?}, want {want_sas:?}",
                    creds.sas_token
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn path_scheme_detection() {
        type Row<'a> = (&'a str, fn(&str) -> bool, Vec<(&'a str, bool)>);
        let rows: Vec<Row> = vec![
            (
                "s3_path_detection",
                is_s3_path,
                vec![
                    ("s3://bucket/file", true),
                    ("s3a://bucket/file", true),
                    ("/local/file", false),
                    ("relative/file", false),
                ],
            ),
            (
                "http_path_detection",
                is_http_path,
                vec![
                    ("https://example.com/file.parquet", true),
                    ("http://internal/data.csv", true),
                    ("/local/file", false),
                    ("s3://bucket/file", false),
                    ("hf://datasets/x/y/f", false),
                ],
            ),
            (
                "hf_path_detection",
                is_hf_path,
                vec![
                    ("hf://datasets/squad/plain/train.parquet", true),
                    ("https://huggingface.co/...", false),
                    ("/local/file", false),
                ],
            ),
            (
                "azure_path_detection",
                is_azure_path,
                vec![
                    (
                        "abfss://container@account.dfs.core.windows.net/path/file.parquet",
                        true,
                    ),
                    (
                        "abfs://container@account.dfs.core.windows.net/path/file.parquet",
                        true,
                    ),
                    ("azure://container/path/file.parquet", true),
                    ("az://container/path/file.parquet", true),
                    ("s3://bucket/file", false),
                    ("https://example.com/file", false),
                    ("/local/file", false),
                ],
            ),
            (
                "gcs_path_detection",
                is_gcs_path,
                vec![
                    ("gs://bucket/path/file.parquet", true),
                    ("gcs://bucket/path/file.parquet", true),
                    ("s3://bucket/file", false),
                    ("https://storage.googleapis.com/...", false),
                    ("/local/file", false),
                ],
            ),
        ];
        let mut failures = Vec::new();
        for (label, detect, inputs) in rows {
            for (input, want) in inputs {
                let got = detect(input);
                if got != want {
                    failures.push(format!("{label}: {input:?} got {got}, want {want}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Expected outcome of `rewrite_hf_urls_in_sql`.
    enum SqlWant<'a> {
        /// Output equals this string.
        Exact(&'a str),
        /// Output equals the input and borrows it (no allocation).
        Borrowed(&'a str),
        /// Output contains every string in the first slice and none in the second.
        Has(&'a [&'a str], &'a [&'a str]),
        /// Rewriting fails with a message containing this text.
        Rejects(&'a str),
        /// Rewriting must succeed without panicking; the content is not pinned.
        NoPanic,
    }

    #[test]
    fn rewrite_hf_urls_in_sql_table() {
        let rows: Vec<(&str, &str, SqlWant)> = vec![
            (
                "rewrite_hf_urls_in_sql_no_op_when_absent",
                "SELECT 1",
                SqlWant::Borrowed("SELECT 1"),
            ),
            (
                "rewrite_hf_urls_in_sql_substitutes_select_from",
                "SELECT count(*) FROM 'hf://datasets/foo/bar/data.csv'",
                SqlWant::Exact(
                    "SELECT count(*) FROM 'https://huggingface.co/datasets/foo/bar/resolve/main/data.csv'",
                ),
            ),
            (
                "rewrite_hf_urls_in_sql_handles_revision_param",
                "SELECT * FROM 'hf://datasets/foo/bar/data.parquet?revision=v1'",
                SqlWant::Exact(
                    "SELECT * FROM 'https://huggingface.co/datasets/foo/bar/resolve/v1/data.parquet'",
                ),
            ),
            (
                "rewrite_hf_urls_in_sql_leaves_other_strings_alone",
                "SELECT 'foo', name FROM t WHERE name = 'O''Brien'",
                SqlWant::Exact("SELECT 'foo', name FROM t WHERE name = 'O''Brien'"),
            ),
            (
                "rewrite_hf_urls_in_sql_multiple_occurrences",
                "SELECT * FROM 'hf://datasets/a/b/x.csv' UNION ALL \
                 SELECT * FROM 'hf://datasets/a/b/y.csv'",
                SqlWant::Has(
                    &[
                        "https://huggingface.co/datasets/a/b/resolve/main/x.csv",
                        "https://huggingface.co/datasets/a/b/resolve/main/y.csv",
                    ],
                    &["hf://"],
                ),
            ),
            (
                "rewrite_hf_urls_in_sql_rejects_malformed",
                "SELECT * FROM 'hf://malformed'",
                SqlWant::Rejects("malformed HuggingFace URL"),
            ),
            // Models have no /datasets/ prefix in the resolved URL.
            (
                "rewrite_hf_urls_in_sql_models_and_spaces_kinds (models)",
                "SELECT * FROM 'hf://models/openai/clip-vit/config.json'",
                SqlWant::Has(
                    &["https://huggingface.co/openai/clip-vit/resolve/main/config.json"],
                    &[],
                ),
            ),
            (
                "rewrite_hf_urls_in_sql_models_and_spaces_kinds (spaces)",
                "SELECT * FROM 'hf://spaces/team/demo/app.py'",
                SqlWant::Has(
                    &["https://huggingface.co/spaces/team/demo/resolve/main/app.py"],
                    &[],
                ),
            ),
            // Let DataFusion's parser raise the error rather than silently
            // truncating. The rewriter must not panic.
            (
                "rewrite_hf_urls_in_sql_unterminated_string_passes_through",
                "SELECT * FROM 'hf://datasets/foo/bar/data.csv",
                SqlWant::NoPanic,
            ),
            // The user-facing query that motivated V12.1: a quoted hf:// URL
            // with @~parquet revision and a real file path.
            (
                "rewrite_hf_urls_in_sql_at_tilde_parquet_full_path",
                "SELECT * FROM 'hf://datasets/foo/bar@~parquet/default/train/0.parquet'",
                SqlWant::Has(
                    &["https://huggingface.co/datasets/foo/bar/resolve/refs%2Fconvert%2Fparquet/default/train/0.parquet"],
                    &[],
                ),
            ),
        ];
        let mut failures = Vec::new();
        for (label, sql, want) in rows {
            let res = rewrite_hf_urls_in_sql(sql);
            match (want, res) {
                (SqlWant::Exact(w), Ok(out)) => {
                    if out != w {
                        failures.push(format!("{label}: got {out}, want {w}"));
                    }
                }
                (SqlWant::Borrowed(w), Ok(out)) => {
                    if out != w || !matches!(out, std::borrow::Cow::Borrowed(_)) {
                        failures.push(format!("{label}: expected borrowed {w}, got {out:?}"));
                    }
                }
                (SqlWant::Has(has, absent), Ok(out)) => {
                    for h in has {
                        if !out.contains(h) {
                            failures.push(format!("{label}: missing {h} in {out}"));
                        }
                    }
                    for a in absent {
                        if out.contains(a) {
                            failures.push(format!("{label}: unexpected {a} in {out}"));
                        }
                    }
                }
                (SqlWant::NoPanic, Ok(_)) => {}
                (SqlWant::Rejects(m), Err(e)) => {
                    let msg = format!("{e}");
                    if !msg.contains(m) {
                        failures.push(format!(
                            "{label}: expected error containing {m:?}, got {msg}"
                        ));
                    }
                }
                (_, Ok(out)) => failures.push(format!("{label}: expected an error, got {out}")),
                (_, Err(e)) => failures.push(format!("{label}: unexpected error {e}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Expected outcome of `resolve_hf_url`.
    enum HfWant<'a> {
        Url(&'a str),
        Rejected,
        /// The URL contains at least one of these fragments.
        ContainsAny(&'a [&'a str]),
    }

    #[test]
    fn resolve_hf_url_table() {
        let rows: Vec<(&str, &str, HfWant)> = vec![
            (
                "hf_dataset_resolves_with_default_revision",
                "hf://datasets/squad/plain/train.parquet",
                HfWant::Url("https://huggingface.co/datasets/squad/plain/resolve/main/train.parquet"),
            ),
            (
                "hf_dataset_with_explicit_revision",
                "hf://datasets/squad/plain/train.parquet?revision=v1.0.0",
                HfWant::Url(
                    "https://huggingface.co/datasets/squad/plain/resolve/v1.0.0/train.parquet",
                ),
            ),
            (
                "hf_model_path_uses_no_prefix",
                "hf://models/bert-base/uncased/config.json",
                HfWant::Url("https://huggingface.co/bert-base/uncased/resolve/main/config.json"),
            ),
            (
                "hf_spaces_path_uses_spaces_prefix",
                "hf://spaces/org/space/file.txt",
                HfWant::Url("https://huggingface.co/spaces/org/space/resolve/main/file.txt"),
            ),
            (
                "hf_unknown_kind_returns_none",
                "hf://things/org/name/file",
                HfWant::Rejected,
            ),
            // owner/name with no in-repo file path.
            (
                "hf_missing_file_path_returns_none",
                "hf://datasets/squad/plain",
                HfWant::Rejected,
            ),
            (
                "hf_empty_revision_is_rejected",
                "hf://datasets/squad/plain/train.parquet?revision=",
                HfWant::Rejected,
            ),
            // Catch typos like `?rev=` instead of silently defaulting to `main`.
            (
                "hf_unknown_query_param_is_rejected",
                "hf://datasets/squad/plain/train.parquet?rev=v1.0",
                HfWant::Rejected,
            ),
            (
                "resolve_hf_url_inline_revision_at_sign",
                "hf://datasets/foo/bar@v1.0/data.parquet",
                HfWant::Url("https://huggingface.co/datasets/foo/bar/resolve/v1.0/data.parquet"),
            ),
            // The auto-generated parquet view lives on `refs/convert/parquet`;
            // the slashes need URL-encoding so HuggingFace serves the right
            // branch ref.
            (
                "resolve_hf_url_tilde_parquet_view",
                "hf://datasets/datasets-examples/doc-formats-csv-1@~parquet/default/train/0000.parquet",
                HfWant::Url(
                    "https://huggingface.co/datasets/datasets-examples/doc-formats-csv-1/resolve/refs%2Fconvert%2Fparquet/default/train/0000.parquet",
                ),
            ),
            // The @<rev> spec is "everything until the next /"; refs with
            // slashes need URL-encoding by the user or the ?revision form.
            // Document this by asserting the simple split-once behaviour.
            (
                "resolve_hf_url_inline_revision_with_slash_is_url_encoded",
                "hf://datasets/foo/bar@refs/heads/dev/data.parquet",
                HfWant::ContainsAny(&["/resolve/refs/", "/resolve/refs%2Fheads%2Fdev/"]),
            ),
            // Both inline and query revision -> reject so the user sees the
            // typo rather than silent precedence.
            (
                "resolve_hf_url_at_revision_and_query_revision_conflict_rejected",
                "hf://datasets/foo/bar@v1.0/data.parquet?revision=v2.0",
                HfWant::Rejected,
            ),
            // `@` with empty revision is a typo not a default. Reject.
            (
                "resolve_hf_url_empty_at_sign_rejected",
                "hf://datasets/foo/bar@/data.parquet",
                HfWant::Rejected,
            ),
        ];
        let mut failures = Vec::new();
        for (label, input, want) in rows {
            let got = resolve_hf_url(input);
            match (want, got) {
                (HfWant::Url(w), Some(g)) => {
                    if g != w {
                        failures.push(format!("{label}: got {g}, want {w}"));
                    }
                }
                (HfWant::Rejected, None) => {}
                (HfWant::ContainsAny(any), Some(g)) => {
                    if !any.iter().any(|a| g.contains(a)) {
                        failures.push(format!("{label}: resolved URL was {g}"));
                    }
                }
                (HfWant::Rejected, Some(g)) => {
                    failures.push(format!("{label}: got {g}, want None"))
                }
                (_, None) => failures.push(format!("{label}: got None")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn rewrite_hf_path_in_place_table() {
        // Outcome: Ok(path starts with) / Ok(path equals) / Err(contains)
        enum Want<'a> {
            Starts(&'a str),
            Same(&'a str),
            Err(&'a str),
        }
        let rows: Vec<(&str, &str, Want)> = vec![
            (
                "rewrite_hf_path_in_place_resolves",
                "hf://datasets/squad/plain/train.parquet",
                Want::Starts("https://huggingface.co/datasets/squad/"),
            ),
            (
                "rewrite_hf_path_in_place_leaves_https_untouched",
                "https://example.com/file.parquet",
                Want::Same("https://example.com/file.parquet"),
            ),
            (
                "rewrite_hf_path_in_place_errors_on_malformed_hf_url",
                "hf://datasets/just-an-org",
                Want::Err("malformed HuggingFace URL"),
            ),
        ];
        let mut failures = Vec::new();
        for (label, path, want) in rows {
            let mut args = FileTvfArgs {
                path: path.to_string(),
                ..Default::default()
            };
            let r = rewrite_hf_path_in_place("read_parquet", &mut args);
            match (want, r) {
                (Want::Starts(p), Ok(())) => {
                    if !args.path.starts_with(p) {
                        failures.push(format!("{label}: path {}", args.path));
                    }
                }
                (Want::Same(p), Ok(())) => {
                    if args.path != p {
                        failures.push(format!("{label}: path {}", args.path));
                    }
                }
                (Want::Err(m), Err(e)) => {
                    if !e.to_string().contains(m) {
                        failures.push(format!("{label}: error {e}"));
                    }
                }
                (_, Ok(())) => failures.push(format!("{label}: expected an error")),
                (_, Err(e)) => failures.push(format!("{label}: unexpected error {e}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Argument lists that parse. Each row renders the parsed path, S3
    /// credentials, region and the (key, value) pairs handed to the
    /// format-specific callback; `accept` names the one key the callback
    /// takes (`*` = every key, empty = none).
    #[test]
    fn parse_file_tvf_args_accepts() {
        let rows: Vec<(&str, Vec<Expr>, &str, &str)> = vec![
            (
                "parse_path_only",
                vec![make_str_literal("/local/file.csv")],
                "",
                "/local/file.csv|None|None|None|[]",
            ),
            (
                "parse_with_s3_credentials",
                vec![
                    make_str_literal("s3://b/f.csv"),
                    make_named_arg("access_key", "AKID"),
                    make_named_arg("secret_key", "SECRET"),
                    make_named_arg("endpoint", "http://minio:9000"),
                    make_named_arg("region", "eu-west-1"),
                ],
                "",
                "s3://b/f.csv|Some(\"AKID\")|Some(\"SECRET\")|Some(\"eu-west-1\")|[]",
            ),
            (
                "parse_routes_format_specific_args_to_extra",
                vec![
                    make_str_literal("/local/file.csv"),
                    make_named_arg("delimiter", ","),
                    make_named_arg("has_header", "true"),
                ],
                "*",
                "/local/file.csv|None|None|None|[(\"delimiter\", \",\"), (\"has_header\", \"true\")]",
            ),
            // DF54: positional 'key=value' literal arguments.
            (
                "positional_key_value_literal_parses_s3_creds",
                vec![
                    datafusion_expr::lit("s3://bucket/data/*.parquet"),
                    datafusion_expr::lit("access_key=AKIA123"),
                    datafusion_expr::lit("secret_key=sekret"),
                    datafusion_expr::lit("region=eu-west-1"),
                ],
                "",
                "s3://bucket/data/*.parquet|Some(\"AKIA123\")|Some(\"sekret\")|Some(\"eu-west-1\")|[]",
            ),
            (
                "positional_value_may_contain_equals",
                vec![
                    datafusion_expr::lit("s3://b/x.parquet"),
                    datafusion_expr::lit("secret_key=ab==cd=="),
                ],
                "",
                "s3://b/x.parquet|None|Some(\"ab==cd==\")|None|[]",
            ),
            (
                "positional_unknown_key_goes_to_extra_callback",
                vec![
                    datafusion_expr::lit("/x.csv"),
                    datafusion_expr::lit("delimiter=;"),
                ],
                "delimiter",
                "/x.csv|None|None|None|[(\"delimiter\", \";\")]",
            ),
        ];
        let mut failures = Vec::new();
        for (label, exprs, accept, want) in rows {
            let mut seen: Vec<(String, String)> = Vec::new();
            let res = parse_file_tvf_args("read_csv", &exprs, |k, v| {
                if accept == "*" || accept == k {
                    seen.push((k.to_string(), v.to_string()));
                    true
                } else {
                    false
                }
            });
            let got = match res {
                Ok(a) => format!(
                    "{}|{:?}|{:?}|{:?}|{:?}",
                    a.path, a.access_key, a.secret_key, a.region, seen
                ),
                Err(e) => format!("error: {e}"),
            };
            if got != want {
                failures.push(format!("{label}: got {got}, want {want}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Argument lists that must be refused (the format callback takes nothing);
    /// a row may also pin text the error must contain.
    #[test]
    fn parse_file_tvf_args_rejects() {
        let rows: Vec<(&str, Vec<Expr>, Option<&str>)> = vec![
            // #46
            ("parse_no_args_errors", vec![], None),
            // #46
            (
                "parse_non_string_path_errors",
                vec![Expr::Literal(ScalarValue::Int64(Some(42)), None)],
                None,
            ),
            (
                "parse_unknown_named_arg_errors_when_extra_rejects",
                vec![make_str_literal("/f.csv"), make_named_arg("nonsense", "x")],
                Some("nonsense"),
            ),
            (
                "positional_non_kv_literal_errors",
                vec![
                    datafusion_expr::lit("/x.parquet"),
                    datafusion_expr::lit("notakeyvalue"),
                ],
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, exprs, contains) in rows {
            match parse_file_tvf_args("read_csv", &exprs, |_, _| false) {
                Ok(_) => failures.push(format!("{label}: expected an error")),
                Err(e) => {
                    if let Some(c) = contains {
                        if !e.to_string().contains(c) {
                            failures.push(format!("{label}: error {e} lacks {c:?}"));
                        }
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn enforce_policy_inline_s3_credentials_bypass_prefix_gate() {
        let args = FileTvfArgs {
            path: "s3://their-own-bucket/x.csv".to_string(),
            access_key: Some("AKID".to_string()),
            secret_key: Some("SECRET".to_string()),
            ..Default::default()
        };
        let storage = StorageConfig::default();
        let caller = TvfCaller::for_user("alice".to_string(), Vec::new());
        assert!(enforce_tvf_path_policy("read_csv", &args, &storage, &caller).is_ok());
    }

    #[test]
    fn bucket_extraction() {
        assert_eq!(extract_bucket("s3://bucket/file"), Some("bucket"));
        assert_eq!(extract_bucket("s3a://bucket/path/file"), Some("bucket"));
        assert_eq!(extract_bucket("s3:///file"), None);
        assert_eq!(extract_bucket("/local/file"), None);
    }

    #[test]
    fn build_s3_store_works() {
        let args = FileTvfArgs {
            path: "s3://bucket/data".to_string(),
            access_key: Some("AKID".to_string()),
            secret_key: Some("SECRET".to_string()),
            endpoint: Some("http://localhost:9000".to_string()),
            region: Some("us-east-1".to_string()),
            ..FileTvfArgs::default()
        };
        let storage = StorageConfig {
            s3_allow_http: true,
            tvf: sqe_core::config::TvfPolicy {
                allowed_http_hosts: vec!["localhost".to_string()],
                ..Default::default()
            },
            ..StorageConfig::default()
        };
        assert!(build_s3_store("read_csv", &args, &storage).is_ok());
    }

    #[test]
    fn build_s3_store_rejects_imds_endpoint() {
        // Issue #46: defense-in-depth against SSRF via inline endpoint.
        let args = FileTvfArgs {
            path: "s3://bucket/data".to_string(),
            endpoint: Some("http://169.254.169.254/latest/meta-data/iam/".to_string()),
            ..FileTvfArgs::default()
        };
        let storage = StorageConfig::default();
        let err = build_s3_store("read_csv", &args, &storage).unwrap_err();
        assert!(err.to_string().contains("169.254.169.254"));
    }

    // -----------------------------------------------------------------------
    // V10 httpfs + HF URL resolution
    // -----------------------------------------------------------------------

    // -----------------------------------------------------------------------
    // Azure ADLS Gen2 / Blob URL parsing
    // -----------------------------------------------------------------------

    #[test]
    fn azure_extract_container_account_from_abfss() {
        let r = extract_azure_container_account(
            "abfss://mycontainer@myaccount.dfs.core.windows.net/dir/file.parquet",
        )
        .unwrap();
        assert_eq!(r, ("mycontainer".to_string(), "myaccount".to_string()));
    }

    #[test]
    fn azure_extract_container_account_from_abfs() {
        let r =
            extract_azure_container_account("abfs://c@a.dfs.core.windows.net/x/y.parquet").unwrap();
        assert_eq!(r, ("c".to_string(), "a".to_string()));
    }

    #[test]
    fn azure_extract_container_from_short_form() {
        // azure:// and az:// shorthand: account comes from config / inline arg.
        let r = extract_azure_container_account("azure://mycontainer/dir/file.parquet").unwrap();
        assert_eq!(r, ("mycontainer".to_string(), String::new()));

        let r = extract_azure_container_account("az://c2/file").unwrap();
        assert_eq!(r, ("c2".to_string(), String::new()));
    }

    #[test]
    fn azure_extract_returns_none_on_malformed() {
        // Missing container@account separator on abfss.
        assert!(
            extract_azure_container_account("abfss://account.dfs.core.windows.net/path").is_none()
        );
        // Empty container.
        assert!(
            extract_azure_container_account("abfss://@account.dfs.core.windows.net/path").is_none()
        );
        // Not an Azure URL.
        assert!(extract_azure_container_account("s3://bucket/path").is_none());
    }

    // -----------------------------------------------------------------------
    // Google Cloud Storage URL parsing
    // -----------------------------------------------------------------------

    #[test]
    fn gcs_extract_bucket() {
        assert_eq!(
            extract_gcs_bucket("gs://my-bucket/key.parquet"),
            Some("my-bucket")
        );
        assert_eq!(extract_gcs_bucket("gcs://b/x"), Some("b"));
        assert_eq!(extract_gcs_bucket("gs://"), None);
        assert_eq!(extract_gcs_bucket("s3://bucket/key"), None);
    }
}
