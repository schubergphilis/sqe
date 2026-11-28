// Future layouts here nest ~130 queries deep (flight_sql's do_get paths).
// With `QueryHandler::get_schema` boxed, rustc computes them from a deeper
// stack and the default limit of 128 overflows ("queries overflow the depth
// limit"). Compile-time only; no runtime effect.
#![recursion_limit = "256"]

// Module visibility (review 804, item 4). `pub mod` is reserved for what the
// `sqe-server` binary and the `tests/` tree reach into today; the rest is
// `pub(crate)`. Widening one back to `pub` is a one-word change, so nothing
// here is a promise of stability, only a record of who depends on what.
pub(crate) mod adaptive_sort;
pub(crate) mod audit_emitter;
pub(crate) mod audit_resources;
pub mod audit_tag_adapter;
pub(crate) mod buffered_result;
pub mod catalog_scope_gate;
pub mod channel_pool;
pub(crate) mod compaction_dispatch;
pub mod credential_refresh;
pub(crate) mod dim_build_swap;
pub(crate) mod discovery_engine;
pub(crate) mod distributed_scan;
pub mod engine_identity_wiring;
pub(crate) mod explain;
pub mod flight_client_compat;
pub(crate) mod flight_ingest;
pub mod flight_session_options;
pub mod flight_sql;
pub(crate) mod flight_sql_helpers;
pub(crate) mod flight_sql_metadata;
pub mod flight_trailers;
pub mod hive_ddl_handler;
pub mod hive_scan_tasks;
pub mod hive_tag_source;
pub(crate) mod join_fallback;
pub mod maintenance;
pub mod maintenance_lease;
pub mod maintenance_log;
pub mod maintenance_principal;
pub mod maintenance_scheduler;
pub mod memory;
pub(crate) mod memory_headroom;
pub mod metrics_history;
pub mod mode;
pub(crate) mod query_memory;
// The parallel-scan rules live in `sqe-catalog` so embedded mode (sqe-cli)
// runs them too; re-exported under their old paths.
pub(crate) use sqe_catalog::parallel_probe_scan;
pub(crate) use sqe_catalog::parallel_scan;
pub mod mcp_server;
pub mod policy_wiring;
pub(crate) mod post_planning;
pub(crate) mod prepared_statements;
pub(crate) mod quack_executor;
pub mod query_cache;
pub mod query_handler;
pub mod query_tracker;
pub mod rate_limiter;
pub mod runtime;
pub mod runtime_catalog;
pub(crate) mod scan_pushdown;
pub(crate) mod scheduler;
pub mod session_context;
pub mod session_manager;
pub mod streaming;
pub(crate) mod suggest_bloom;
pub(crate) mod system_runtime;
pub use sqe_write::table_health;
pub(crate) mod tag_write_audit;
pub(crate) mod ticket_credentials;
pub mod tls;
pub mod transport;
pub(crate) mod txn_registry;
pub mod web_auth;
pub mod web_ui;
pub mod worker_registry;

/// The write path lives in `sqe-write` since 2026-09-07 (build-time item C2,
/// `docs/internal/plans/2026-09-07-coordinator-crate-split.md`). Re-exported
/// under the old module paths so `crate::write_handler::…` inside this crate
/// and `sqe_coordinator::writer::…` in its integration tests compile
/// unchanged; new code should import from `sqe_write` directly. `catalog_ops`
/// and `tag_source_impl` followed on 2026-10-28 so the embedded CLI can run
/// `ALTER TABLE` through the same code.
pub use sqe_write::{
    catalog_ops, commit, hive_write, ident, merge_sql, merge_target_provider, puffin_carry,
    tag_source_impl, write_handler, writer,
};

/// In-process test rigs (architecture review 513), owned by `sqe-write` since
/// the split. Every consumer in this crate sits under
/// `#[cfg(feature = "test-sqlite")]`, which forwards to `sqe-write/test-sqlite`;
/// never part of a production build.
#[cfg(feature = "test-sqlite")]
pub use sqe_write::test_support;

/// `write_memory` (pool-tracked write buffers) moved to `sqe-compaction` so
/// the worker-side compaction/write path can reuse it without depending on
/// this crate. Re-exported under its original path so
/// `crate::write_memory::{TrackedBatchBuffer, WriteReservation}` call sites
/// in `write_handler.rs`/`writer.rs` compile unchanged.
pub use sqe_compaction::write_memory;

pub use mode::Mode;
pub use quack_executor::CoordinatorExecutor;
pub use query_handler::QueryHandler;
pub use runtime_catalog::{AttachedCatalog, RuntimeCatalogRegistry};
pub use session_manager::SessionManager;
pub use system_runtime::{audit_history_source, AuditHistorySource};
pub use ticket_credentials::load_ticket_signer;

/// Parse the `audit.gdpr_identifier_mode` config string.
///
/// Accepts "tokenize", "drop", or "keep" (case-insensitive).
/// Any unknown value falls back to `Tokenize` (most privacy-preserving).
pub fn parse_gdpr_mode(s: &str) -> sqe_metrics::audit::GdprIdentifierMode {
    match s.to_lowercase().as_str() {
        "drop" => sqe_metrics::audit::GdprIdentifierMode::Drop,
        "keep" => sqe_metrics::audit::GdprIdentifierMode::Keep,
        "tokenize" => sqe_metrics::audit::GdprIdentifierMode::Tokenize,
        other => {
            tracing::warn!(
                mode = other,
                "Unknown audit.gdpr_identifier_mode value; falling back to \"tokenize\""
            );
            sqe_metrics::audit::GdprIdentifierMode::Tokenize
        }
    }
}

/// Parse the `audit.format` config string into an `AuditFormat` enum value.
///
/// Accepts "native", "ocsf", or "both" (case-insensitive). Any unknown value
/// falls back to `Native` with a warning, preserving existing behavior.
pub fn parse_audit_format(s: &str) -> sqe_metrics::audit::AuditFormat {
    match s.to_lowercase().as_str() {
        "ocsf" => sqe_metrics::audit::AuditFormat::Ocsf,
        "both" => sqe_metrics::audit::AuditFormat::Both,
        "native" => sqe_metrics::audit::AuditFormat::Native,
        other => {
            tracing::warn!(
                format = other,
                "Unknown audit.format value; falling back to \"native\""
            );
            sqe_metrics::audit::AuditFormat::Native
        }
    }
}

/// Guard for the `metrics.audit.superdebug_log_results` flag.
///
/// When the flag is enabled, this function:
/// 1. Emits a loud `tracing::warn!` so the operator cannot miss the non-compliance.
/// 2. Emits a canonical `AdminDdl` audit event so the enabling action is itself
///    recorded in the audit trail (config change = auditable admin action).
///
/// When the flag is false (the default) this function is a no-op.
///
/// Contract: result rows are NEVER written to any audit sink. `AuditEvent` has no
/// field for result data. This function only guards and audits the flag itself.
///
/// The self-audit event is a best-effort record. When `audit_log_path` is empty
/// the logger is a no-op, so the event drops silently while the `warn!` still fires.
pub fn maybe_warn_superdebug(
    audit: &sqe_metrics::audit::AuditLogger,
    config: &sqe_core::SqeConfig,
) {
    if !config.metrics.audit.superdebug_log_results {
        return;
    }

    tracing::warn!(
        "WARNING: metrics.audit.superdebug_log_results = true -- \
         result-row logging is enabled. This flag is NON-COMPLIANT for production \
         deployments and violates SOC2, ISO 27001, and GDPR data-minimization \
         requirements. Disable it before going to production."
    );

    let event = sqe_metrics::audit::AuditEvent {
        time: chrono::Utc::now(),
        kind: sqe_metrics::audit::AuditKind::AdminDdl,
        actor: sqe_metrics::audit::Actor::from_parts("system".into(), None, None, vec![], vec![]),
        outcome: sqe_metrics::audit::Outcome::Success,
        resources: vec![],
        policy: None,
        timing: None,
        stats: None,
        query: Some(sqe_metrics::audit::QueryInfo {
            text: Some(
                "superdebug_log_results enabled via metrics.audit.superdebug_log_results = true"
                    .into(),
            ),
            query_hash: sqe_metrics::audit::query_hash("superdebug_log_results_enabled"),
            statement_type: "superdebug_log_results_enabled".into(),
            text_len: None,
            query_fingerprint: None,
        }),
        session_id: None,
        client_ip: None,
        trace_id: None,
        query_id: None,
        transaction: None,
        session: None,
        tag_change: None,
        integrity: sqe_metrics::audit::Integrity::default(),
    };
    audit.log_event(event);
}

/// Parse the `audit_export.start_at` config string into a `StartAt` enum.
///
/// Accepts "beginning" (case-insensitive). Anything else (including the
/// default "now") maps to `StartAt::Now`.
pub fn parse_start_at(s: &str) -> sqe_metrics::audit::export::StartAt {
    if s.eq_ignore_ascii_case("beginning") {
        sqe_metrics::audit::export::StartAt::Beginning
    } else {
        sqe_metrics::audit::export::StartAt::Now
    }
}

#[cfg(test)]
mod spool_path_tests {
    use super::parse_start_at;
    use sqe_metrics::audit::export::StartAt;

    #[test]
    fn parse_start_at_now_default() {
        assert_eq!(parse_start_at("now"), StartAt::Now);
        assert_eq!(parse_start_at(""), StartAt::Now);
        assert_eq!(parse_start_at("unknown"), StartAt::Now);
    }

    #[test]
    fn parse_start_at_beginning_case_insensitive() {
        assert_eq!(parse_start_at("beginning"), StartAt::Beginning);
        assert_eq!(parse_start_at("BEGINNING"), StartAt::Beginning);
        assert_eq!(parse_start_at("Beginning"), StartAt::Beginning);
    }
}

/// Test-only re-exports used by integration tests under `tests/`.
///
/// Kept behind a sentinel name so accidental use in production code
/// stands out in review.
#[doc(hidden)]
pub mod __test_support {
    use iceberg::spec::Schema as IcebergSchema;
    use sqe_core::Result;

    pub fn sql_type_to_arrow_public(
        sql_type: &sqlparser::ast::DataType,
    ) -> Result<arrow_schema::DataType> {
        crate::write_handler::sql_type_to_arrow(sql_type)
    }

    /// Build an Iceberg schema from a parsed `CREATE TABLE`, applying DEFAULT
    /// literals and preserving nanosecond timestamp mappings.
    pub fn build_iceberg_schema_with_defaults(
        ct: &sqlparser::ast::CreateTable,
    ) -> Result<IcebergSchema> {
        use arrow_schema::{Field, Schema as ArrowSchema};

        let arrow_fields: Vec<Field> = ct
            .columns
            .iter()
            .map(|col| {
                let arrow_type = sql_type_to_arrow_public(&col.data_type)?;
                let nullable = !col
                    .options
                    .iter()
                    .any(|opt| matches!(opt.option, sqlparser::ast::ColumnOption::NotNull));
                Ok(Field::new(col.name.value.clone(), arrow_type, nullable))
            })
            .collect::<Result<Vec<_>>>()?;
        let arrow_schema = ArrowSchema::new(arrow_fields);
        crate::write_handler::arrow_schema_to_iceberg_with_defaults(&arrow_schema, &ct.columns)
    }

    /// Report whether a `CREATE TABLE` would require Iceberg format-version 3.
    pub fn needs_v3(ct: &sqlparser::ast::CreateTable) -> Result<bool> {
        let schema = build_iceberg_schema_with_defaults(ct)?;
        Ok(crate::write_handler::requires_v3_features(
            &ct.columns,
            &schema,
        ))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use sqe_core::SqeConfig;
    use sqe_metrics::audit::AuditLogger;
    use tempfile::TempDir;

    fn config_with_superdebug(enabled: bool) -> SqeConfig {
        let toml = format!(
            r#"
[coordinator]
[auth]
[catalog]
catalog_url = "http://localhost:59999"
[metrics.audit]
superdebug_log_results = {enabled}
"#
        );
        toml::from_str(&toml).expect("config parses")
    }

    fn fresh_logger() -> (TempDir, Arc<AuditLogger>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("audit.jsonl");
        let logger = AuditLogger::with_config(
            path.to_str().unwrap(),
            sqe_metrics::audit::AuditFormat::Native,
        )
        .expect("logger");
        (dir, Arc::new(logger))
    }

    fn read_lines(dir: &TempDir, logger: &AuditLogger) -> Vec<serde_json::Value> {
        logger.flush();
        let path = dir.path().join("audit.jsonl");
        let content = std::fs::read_to_string(&path).unwrap_or_default();
        content
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| serde_json::from_str(l).expect("valid JSON line"))
            .collect()
    }

    /// When superdebug_log_results = true, maybe_warn_superdebug emits exactly
    /// one AdminDdl event with statement_type = "superdebug_log_results_enabled".
    #[test]
    fn superdebug_enabled_emits_admin_ddl_event() {
        let (dir, audit) = fresh_logger();
        let config = config_with_superdebug(true);

        super::maybe_warn_superdebug(&audit, &config);

        let lines = read_lines(&dir, &audit);
        assert_eq!(lines.len(), 1, "expected exactly one event, got: {lines:?}");

        let ev = &lines[0];
        assert_eq!(
            ev["kind"].as_str(),
            Some("admin_ddl"),
            "kind must be admin_ddl, got: {ev}"
        );
        assert_eq!(
            ev["query"]["statement_type"].as_str(),
            Some("superdebug_log_results_enabled"),
            "statement_type must identify the flag, got: {ev}"
        );
        assert_eq!(
            ev["actor"]["username"].as_str(),
            Some("system"),
            "actor must be system, got: {ev}"
        );
        assert_eq!(
            ev["status"].as_str(),
            Some("success"),
            "outcome must be success, got: {ev}"
        );
    }

    /// When superdebug_log_results = false (the default), maybe_warn_superdebug
    /// is a no-op: no event is written to the audit log.
    #[test]
    fn superdebug_disabled_emits_nothing() {
        let (dir, audit) = fresh_logger();
        let config = config_with_superdebug(false);

        super::maybe_warn_superdebug(&audit, &config);

        let lines = read_lines(&dir, &audit);
        assert!(
            lines.is_empty(),
            "no event must be emitted when flag is false, got: {lines:?}"
        );
    }
}

#[cfg(test)]
mod tpcbb_preaggregation_test;

#[cfg(test)]
mod planner_entry_lint;
