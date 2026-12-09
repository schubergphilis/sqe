//! Consolidated integration-test harness for sqe-coordinator.
//!
//! Every module here used to be its own `tests/*.rs` binary. Twenty separate
//! binaries each linked DataFusion plus the whole engine: a one-line change
//! to the coordinator cost ~341s of mostly-serial link time before a single
//! test ran (measured 2026-06-12). One harness means one link. By 2026-09-25
//! seventeen new standalone files had grown back (about 145 CPU-s of a cold
//! test build); they are modules here now. Add new tests as a module, not as
//! a new `tests/*.rs` file.
//!
//! Test NAMES gain a module prefix (`integration_test::test_inner_join`),
//! but substring filters like `cargo test ... test_inner_join` still match.
//!
//! Modules gated on `test-sqlite` keep their `#![cfg(feature = "test-sqlite")]`
//! line and compile out without the feature; CI runs `--all-features`.
//!
//! Deliberately NOT consolidated:
//! - `tests/in_subquery_or_stack_overflow.rs`: its release-only deep-OR
//!   guards die by SIGABRT (OS-level stack overflow) on regression, which
//!   tears down the whole process; the file's own docs require one process
//!   per size.

mod common;
mod hive_diff;

mod access_control_e2e;
mod analyze_statement_test;
mod attach_dispatch_test;
mod attach_rest_test;
mod audit_e2e_test;
mod audit_planning_failure_test;
mod bloom_spec_spark_interop;
mod bound_params_e2e;
mod catalog_discovery_test;
mod catalog_scope_e2e;
mod catalog_scoped_policy_ddl_test;
mod catalog_tag_inheritance_e2e;
mod column_tag_ids_e2e;
mod compaction_benchmark;
mod compaction_distributed_benchmark;
mod configured_write_keys;
mod ctas_replace_shape_e2e;
mod ctas_write_modes_e2e;
mod discovery_engine_load;
mod distributed_delete_files;
mod distributed_failure_e2e;
mod distributed_schema_evolution_e2e;
mod dml_exists_subquery_e2e;
mod dml_in_subquery_row_alignment_e2e;
mod dml_write_precheck_e2e;
mod drain_process_e2e;
mod drop_schema_cascade_e2e;
mod engine_credential_e2e;
mod equality_delete_integration;
mod flight_ingest_e2e;
mod flight_sql_smoke;
mod full_outer_window_join_test;
mod geo_functions;
mod geo_spark_interop;
mod glue_v3_live_e2e;
mod grant_dispatch_test;
mod grant_introspection_gate_test;
mod hive_ddl_test;
mod hive_differential_test;
mod hive_external_e2e;
mod hive_info_schema_policy_test;
mod hive_partition_ddl_test;
mod hive_scan_tasks_test;
mod hive_tag_source_test;
mod hive_write_test;
mod identifier_fields_e2e;
mod in_subquery_view_rewrite;
mod incremental_replace_test;
mod incremental_scan_e2e;
mod information_schema_listing_race_e2e;
mod insert_overwrite_e2e;
mod insert_value_integrity_e2e;
mod integration_test;
mod join_fallback_e2e;
mod lease_cas_spike_test;
mod maintenance_lease_test;
mod maintenance_log_test;
mod maintenance_procedures_test;
mod maintenance_scheduler_test;
mod mcp_access_control_e2e;
mod mcp_describe_schema_e2e;
mod mcp_listener_supervision_e2e;
mod merge_row_filter_e2e;
mod merge_rows_affected_e2e;
mod mor_spark_interop;
mod multi_catalog_routing_test;
mod namespace_staleness_test;
mod order_by_hidden_sort_key_e2e;
mod partition_e2e;
mod partition_evolution_e2e;
mod quack_e2e;
mod query_error_arms_sqlite_test;
mod query_history_restart_e2e;
mod query_policy_denial_sqlite_test;
mod rewrite_data_files_deletes;
mod rewrite_data_files_distributed_parity;
mod rewrite_data_files_real;
mod rewrite_files_new_delete_conflict_test;
mod rewrite_require_mode_test;
mod rewrite_snapshot_properties_test;
mod runtime_catalog_test;
mod schema_tag_inheritance_e2e;
mod show_stats_policy_e2e;
mod spark_access_control_e2e;
mod spark_mask_parity_e2e;
mod spill_settings_e2e;
mod sql_compat_test;
mod statement_audit_records_test;
mod subscript_dot_access_e2e;
mod system_catalog_split_test;
mod table_files_json_e2e;
mod table_health_test;
mod tag_inheritance_e2e;
mod tag_projection_ddl_e2e;
mod timestamp_literals_e2e;
mod timestamp_spark_interop;
mod transaction_commit_failure_test;
mod transaction_end_unmanaged_session_test;
mod trino_cli_test;
mod trino_describe_test;
mod trino_metadata_test;
mod trino_session_catalog_test;
mod trino_stats_bytes_e2e;
mod trino_table_properties_e2e;
mod tvf_catalog_placeholder_e2e;
mod tvf_join_broadcast_e2e;
mod unknown_type_spark_interop;
mod v3_e2e;
mod variant_distributed;
mod variant_e2e;
mod variant_spark_interop;
mod vector_distance_e2e;
mod vended_credentials_e2e;
mod view_planner_parity_e2e;
mod view_policy_session_catalog_e2e;
mod view_replace_dialects_e2e;
mod view_replace_nested_e2e;
mod write_shape_e2e;
