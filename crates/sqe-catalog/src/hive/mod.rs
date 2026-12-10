//! Hive-style external tables with definitions in a sidecar manifest.
//!
//! Spec: `docs/superpowers/specs/2026-08-19-hive-external-tables-design.md`
//!
//! Layout: `<root>/<database>/<table>/_sqe/table.json`. The manifest mirrors
//! Glue's `TableInput`, so storing definitions in Glue or HMS later is a field
//! mapping rather than a redesign.

pub mod athena_view;
pub mod ddl_render;
#[cfg(feature = "glue")]
pub mod glue_source;
pub mod manifest;
pub mod partition;
pub mod projection;
pub mod prune;
pub mod provider;
pub mod serde_map;
pub mod source;
pub mod stats;
pub mod store;
pub mod scan_exec;
pub mod scan_mode;
pub mod worker_scan;

pub use ddl_render::{hive_spec_from_manifest, render_hive_create_table_ddl};

/// Errors from the Hive external-table path.
///
/// The code follows the cause. `Invalid` is bad input the user wrote (a
/// property, a partition spec, a location); `Unsupported` is valid input the
/// engine refuses (a SerDe, a partition-key type, ADD PARTITION on a projection
/// table); `Validation` is a corrupt or internal state (a malformed manifest, a
/// version newer than the engine, a listing failure). `Forbidden` is separate
/// because a location that fails the `[storage.tvf]` allowlist is a permission
/// answer, not a malformed input. Each maps to a different `SqeError` code at
/// the boundary.
#[derive(Debug, thiserror::Error)]
pub enum HiveError {
    /// Corrupt or internal state: a malformed stored manifest, a format
    /// version newer than this engine, a listing failure.
    #[error("hive_external: {0}")]
    Validation(String),
    /// Bad input the user wrote: a TBLPROPERTIES or `projection.*` value, a
    /// partition spec, a location, an existing or missing partition.
    #[error("hive_external: {0}")]
    Invalid(String),
    /// Valid input the engine refuses: an unsupported SerDe, input format or
    /// partition-key type, ADD/DROP PARTITION on a projection table.
    #[error("hive_external: {0}")]
    Unsupported(String),
    /// CREATE of a table whose manifest already exists.
    #[error("hive_external: {0}")]
    TableExists(String),
    #[error("hive_external: table not found: {0}")]
    NotFound(String),
    #[error("hive_external: object store error: {0}")]
    Store(String),
    #[error("hive_external: forbidden: {0}")]
    Forbidden(String),
    /// A metastore call exceeded `[hive] metadata_timeout_secs` (issue
    /// #666). Distinct from `Store` so the provider can serve a stale cache
    /// entry for this case and this case only.
    #[error("hive_external: catalog metadata timeout: {0}")]
    Timeout(String),
    /// The metastore refused or could not sign the call because the engine's
    /// AWS credentials are missing, expired or invalid (SSO session over,
    /// `AWS_SESSION_TOKEN` stale, no provider in the chain). Distinct from
    /// `Store` so the message names the cause and the region instead of the
    /// SDK's bare "dispatch failure", and so the MCP layer can report the
    /// catalog as `auth_error` rather than `unreachable`.
    #[error("hive_external: AWS credentials missing or expired for the Glue catalog ({0})")]
    Credentials(String),
}

impl HiveError {
    /// The client-facing error code for this failure. `Validation` stays
    /// `ExecutionFailed` (corrupt or internal state); `Invalid` is
    /// `InvalidArguments` (user mistake); `Unsupported` is `NotSupported`.
    pub fn code(&self) -> sqe_core::SqeErrorCode {
        use sqe_core::SqeErrorCode;
        match self {
            HiveError::Validation(_) => SqeErrorCode::ExecutionFailed,
            HiveError::Invalid(_) => SqeErrorCode::InvalidArguments,
            HiveError::Unsupported(_) => SqeErrorCode::NotSupported,
            HiveError::TableExists(_) => SqeErrorCode::DuplicateTable,
            HiveError::NotFound(_) => SqeErrorCode::TableNotFound,
            HiveError::Store(_) => SqeErrorCode::StorageError,
            HiveError::Forbidden(_) => SqeErrorCode::AccessDenied,
            HiveError::Timeout(_) => SqeErrorCode::CatalogUnavailable,
            HiveError::Credentials(_) => SqeErrorCode::StorageCredentialsUnavailable,
        }
    }
}

impl From<HiveError> for sqe_core::SqeError {
    fn from(e: HiveError) -> Self {
        sqe_core::SqeError::with_code(e.code(), e.to_string())
    }
}

#[cfg(test)]
mod error_code_tests {
    use super::HiveError;
    use sqe_core::SqeErrorCode;

    #[test]
    fn code_follows_the_cause() {
        assert_eq!(
            HiveError::Validation("x".into()).code(),
            SqeErrorCode::ExecutionFailed
        );
        assert_eq!(
            HiveError::Invalid("x".into()).code(),
            SqeErrorCode::InvalidArguments
        );
        assert_eq!(
            HiveError::Unsupported("x".into()).code(),
            SqeErrorCode::NotSupported
        );
        assert_eq!(
            HiveError::TableExists("x".into()).code(),
            SqeErrorCode::DuplicateTable
        );
        assert_eq!(
            HiveError::Invalid("x".into()).to_string(),
            "hive_external: x"
        );
        assert_eq!(
            HiveError::Unsupported("x".into()).to_string(),
            "hive_external: x"
        );
    }
}
