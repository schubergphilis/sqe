//! Worker runtime configuration for DataFusion.
//!
//! Configures the DataFusion [`SessionContext`] with memory limits and
//! spill-to-disk support based on [`WorkerConfig`]. Uses a
//! [`ResizableFairSpillPool`] so hot config reload can change the limit.

use std::sync::Arc;

use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use sqe_spill::ResizableFairSpillPool;
use tracing::info;

use sqe_core::config::WorkerConfig;
use sqe_core::parse_memory_limit;

/// Build a DataFusion [`SessionContext`] and the shared resizable memory pool.
///
/// The pool is returned so bootstrap can wire hot-reload without downcasting
/// through `dyn MemoryPool`.
pub fn build_session_context(
    config: &WorkerConfig,
) -> anyhow::Result<(SessionContext, Arc<ResizableFairSpillPool>)> {
    let memory_bytes = parse_memory_limit(&config.memory_limit).map_err(|e| {
        anyhow::anyhow!("Invalid worker memory_limit '{}': {e}", config.memory_limit)
    })?;

    info!(
        memory_limit = %config.memory_limit,
        memory_bytes = memory_bytes,
        spill_to_disk = config.spill_to_disk,
        spill_dir = %config.spill_dir,
        "Configuring DataFusion runtime"
    );

    let memory_pool = Arc::new(ResizableFairSpillPool::new(memory_bytes));
    let ctx = build_session_context_with_pool(config, memory_pool.clone())?;
    Ok((ctx, memory_pool))
}

/// Build a session context using an existing resizable pool (tests / custom wiring).
pub fn build_session_context_with_pool(
    config: &WorkerConfig,
    memory_pool: Arc<ResizableFairSpillPool>,
) -> anyhow::Result<SessionContext> {
    let memory_bytes = memory_pool.pool_size();
    let pool: Arc<dyn MemoryPool> = memory_pool;
    let mut builder = RuntimeEnvBuilder::new().with_memory_pool(pool);

    if config.spill_to_disk {
        builder = builder.with_temp_file_path(&config.spill_dir);
    } else {
        let disk_builder = DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled);
        builder = builder.with_disk_manager_builder(disk_builder);
    }

    let runtime = Arc::new(builder.build()?);

    let sort_spill_reservation = (memory_bytes / 4).max(1024 * 1024);
    let sort_in_place = (memory_bytes / 16).max(64 * 1024);
    let mut session_config = SessionConfig::new()
        .set_str(
            "datafusion.execution.time_zone",
            sqe_catalog::session_tuning::ENGINE_TIME_ZONE,
        )
        .set_bool("datafusion.execution.parquet.pushdown_filters", true)
        .set_bool("datafusion.execution.parquet.reorder_filters", true);
    {
        let opts = session_config.options_mut();
        opts.execution.sort_spill_reservation_bytes = sort_spill_reservation;
        opts.execution.sort_in_place_threshold_bytes = sort_in_place;
    }
    info!(
        sort_spill_reservation_bytes = sort_spill_reservation,
        sort_in_place_threshold_bytes = sort_in_place,
        "Configured DataFusion sort spill reservation (merge headroom)"
    );

    let ctx = SessionContext::new_with_config_rt(session_config, runtime);
    // The functions a pushed-down predicate may call beyond DataFusion's
    // built-ins. Keep in step with `scan_pushdown::worker_task_ctx` on the
    // coordinator, which drops a conjunct this list cannot decode. Not the
    // variant functions: a variant prune rides its own ticket field.
    sqe_geo::register_geo_functions(&ctx);
    // A decimal cast in a filter rounds through `__sqe_rescale`.
    sqe_catalog::session_tuning::register_rescale(&ctx);
    Ok(ctx)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::MemoryLimit;

    fn config_no_spill(memory_limit: &str) -> WorkerConfig {
        WorkerConfig {
            memory_limit: memory_limit.to_string(),
            spill_to_disk: false,
            ..Default::default()
        }
    }

    #[test]
    fn memory_limit_table() {
        // (label, configured limit, expected pool bytes)
        let cases: [(&str, &str, usize); 3] = [
            (
                "test_default_memory_limit_applied",
                "8GB",
                8 * 1024 * 1024 * 1024,
            ),
            ("test_custom_memory_limit_512mb", "512MB", 512 * 1024 * 1024),
            ("test_memory_limit_1gb", "1GB", 1024 * 1024 * 1024),
        ];
        let mut failures = Vec::new();
        for (label, limit, expected_bytes) in cases {
            let config = config_no_spill(limit);
            let (ctx, pool) = build_session_context(&config).expect("should build");
            let runtime = ctx.runtime_env();
            match runtime.memory_pool.memory_limit() {
                MemoryLimit::Finite(got) if got == expected_bytes => {}
                MemoryLimit::Finite(got) => {
                    failures.push(format!("{label}: limit {got}, want {expected_bytes}"));
                }
                _ => failures.push(format!("{label}: expected a finite memory limit")),
            }
            if pool.pool_size() != expected_bytes {
                failures.push(format!(
                    "{label}: pool_size {}, want {expected_bytes}",
                    pool.pool_size()
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn spill_toggle_table() {
        // nosemgrep: opt.aikido.semgrep-rules.rust.lang.security.temp-dir -- test-only spill dir; production spill_dir is operator-configured
        let tmpdir = std::env::temp_dir().join("sqe-test-spill-enabled");
        // (label, config, expected `tmp_files_enabled`)
        let cases: Vec<(&str, WorkerConfig, bool)> = vec![
            (
                "test_spill_disabled",
                WorkerConfig {
                    spill_to_disk: false,
                    ..Default::default()
                },
                false,
            ),
            (
                "test_spill_enabled_uses_temp_dir",
                WorkerConfig {
                    spill_to_disk: true,
                    spill_dir: tmpdir.to_string_lossy().to_string(),
                    ..Default::default()
                },
                true,
            ),
        ];
        let mut failures = Vec::new();
        for (label, config, want) in cases {
            let (ctx, _) = build_session_context(&config).expect("should build");
            let got = ctx.runtime_env().disk_manager.tmp_files_enabled();
            if got != want {
                failures.push(format!("{label}: tmp_files_enabled {got}, want {want}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_invalid_memory_limit_errors() {
        let config = WorkerConfig {
            memory_limit: "not_a_number".to_string(),
            spill_to_disk: false,
            ..Default::default()
        };
        let result = build_session_context(&config);
        assert!(result.is_err(), "Should error on invalid memory limit");
    }

    #[test]
    fn hot_resize_pool_visible_on_runtime() {
        let config = config_no_spill("64MB");
        let (ctx, pool) = build_session_context(&config).expect("build");
        pool.set_pool_size(128 * 1024 * 1024);
        match ctx.runtime_env().memory_pool.memory_limit() {
            MemoryLimit::Finite(n) => assert_eq!(n, 128 * 1024 * 1024),
            _ => panic!("expected finite"),
        }
    }
}
