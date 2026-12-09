# Test-suite inventory (2026-12-07)

Source: a read-only review of every crate's unit tests, every `tests/` directory and every harness under `tests/`, `testing/`, `adapters/dbt-sqe/tests` and `scripts/`. Paths are relative to the crate's directory unless they start with `crates/`, `tests/` or `scripts/`. The review was done against `main` at 71f8fedeb plus four docs/parser commits. Check that each target still exists before deleting it.

Area to path: `coord-it-*` = `crates/sqe-coordinator/tests/it/`, `coord-unit` = `crates/sqe-coordinator/src/`, `misc-crates`/`core-write`/`sql-trino` rows carry their crate in the path, `harness` rows are repo-root paths.

Verdict rules: see `specs/test-suite/spec.md`. Every row below has evidence `read`, meaning both the dropped test and its survivor were read. Rows with only inferred evidence are listed under Deferred, not here.

## Drop

| area | test or file | evidence type | evidence | read |
|---|---|---|---|---|
| coord-it-1 | analyze_statement_test::analyze_bare_table_classifies_as_analyze | duplicate-of sqe-sql/src/classifier.rs (test at ~2840, `StatementKind::Analyze(table) => assert_eq!(table,"t")`) | both call `parse_and_classify("ANALYZE <bare>")` and assert `Analyze(<same table>)`; classifier is the only code under test | read (classifier.rs 2840 seen via grep, 2977/2990 read) |
| coord-it-1 | analyze_statement_test::analyze_qualified_with_properties_classifies_as_analyze | duplicate-of sqe-sql/src/classifier.rs::test_analyze_catalog_qualified_with_properties | identical input `ANALYZE iceberg.default.t WITH (partitioning = ARRAY['x'])`, identical assertion | read |
| coord-it-1 | equality_delete_integration::write_delete_mode_property_name_matches_iceberg_spec | trivial | `assert_eq!("write.delete.mode","write.delete.mode")` literal vs literal; touches no code | read |
| coord-it-1 | equality_delete_integration::write_delete_mode_accepted_values | trivial | tautologies over local arrays (`bad != "copy-on-write"`), calls no dispatcher | read |
| coord-it-1 | equality_delete_integration::concurrent_writer_produces_retryable_commit_conflict | trivial / no behaviour | empty body, `#[ignore]` placeholder; no issue tag | read |
| coord-it-1 | equality_delete_integration::cow_update_delete_retries_on_concurrency_conflict | trivial / no behaviour | empty body placeholder. Issues #47 and #263 survive in sqe-write/src/write_handler.rs (`is_conflict_message_matches_vendor_conflicts`, `partition_prune_keeps_files_from_an_older_partition_spec`) | read (bodies); other tests seen by grep |
| coord-it-1 | catalog_discovery_test::static_mode_unqualified_query_passes_pre_flight | duplicate-of multi_catalog_routing_test::unqualified_name_skips_pre_flight | identical body (`SELECT * FROM foo`, if Err then no "unknown catalog"), only difference is explicit `static` mode, which is the default | read |
| coord-it-1 | attach_dispatch_test::drop_secret_in_use_by_attached_catalog_errors | duplicate-of attach_rest_test::drop_secret_blocked_while_catalog_attached | both: DROP SECRET on a secret referenced by an attached catalog errors naming secret and catalog; only the attach route differs (sqlite registry vs mock REST). Security area, both read | read |
| coord-it-2 | it/mor_update_merge_integration::write_update_mode_property_resolves_independently | duplicate-of crates/sqe-core/src/table_properties.rs resolve_* unit tests | both assert the property -> mode resolution for write.update.mode; not security | read |
| coord-it-2 | it/mor_update_merge_integration::write_update_mode_merge_on_read_is_recognised | duplicate-of same | MoR value recognised | read |
| coord-it-2 | it/mor_update_merge_integration::write_merge_mode_merge_on_read_is_recognised | duplicate-of same | MoR value for merge mode | read |
| coord-it-2 | it/mor_update_merge_integration::write_update_mode_rejects_typos | duplicate-of same | typo rejected | read |
| coord-it-2 | it/mor_update_merge_integration::write_merge_mode_rejects_typos | duplicate-of same | typo rejected | read |
| coord-it-2 | it/incremental_scan_e2e::parser_strips_incremental_clause | duplicate-of crates/sqe-sql/src/time_travel.rs extract_incremental_between_snapshots tests | both assert clause stripping and snapshot ids | read |
| coord-it-2 | it/incremental_scan_e2e::provider_exposes_meta_columns_in_schema | duplicate-of crates/sqe-catalog/src/incremental_provider.rs::provider_schema_includes_meta_columns | both assert the 3 meta fields in the schema | read |
| coord-it-2 | it/incremental_scan_e2e::attach_meta_columns_fills_every_row | duplicate-of crates/sqe-catalog/src/incremental_scan.rs::attach_meta_columns_populates_three_values | both assert 3 meta values on every row | read |
| coord-it-2 | it/maintenance_procedures_test::rewrite_data_files_classifies_as_procedure | duplicate-of crates/sqe-sql/src/classifier.rs::test_call_system_rewrite_data_files_is_procedure + procedures.rs parses_rewrite_data_files_bare | classification + parse covered | read |
| coord-it-2 | it/maintenance_procedures_test::expire_snapshots_classifies_as_procedure | duplicate-of procedures.rs::parses_expire_snapshots_time_and_count + classifier.rs (CALL expire_snapshots txn test) | parse covered | read |
| coord-it-2 | it/maintenance_procedures_test::rollback_to_snapshot_classifies_with_snapshot_id | duplicate-of procedures.rs::parses_rollback_to_snapshot | snapshot_id parsed | read |
| coord-it-2 | it/maintenance_procedures_test::set_current_snapshot_classifies_with_snapshot_id | duplicate-of procedures.rs::parses_set_current_snapshot | snapshot_id parsed | read |
| coord-it-2 | it/maintenance_procedures_test::unknown_procedure_falls_through_to_call_error | duplicate-of classifier.rs::test_call_system_unknown_is_plain_call | unknown -> plain call | read |
| coord-it-3 | tests/it/v3_types_integration.rs::nanosec_timestamp_round_trip_through_parser_to_iceberg_type | duplicate-of crates/sqe-write/src/write_handler.rs::tests::test_sql_type_to_arrow_ns_via_parser + test_arrow_to_iceberg_preserves_nanosec + sqe-sql v3_types::tests::ns_triggers_v3 | it test asserts parse TIMESTAMP_NS(9) -> is_v3_only_type -> Arrow ns -> Iceberg TimestampNs. The three survivors assert each hop: parser->Arrow ns, Arrow ns->Iceberg TimestampNs, is_v3_only_type. Same input class. | read |
| coord-it-3 | tests/it/v3_types_integration.rs::timestamptz_ns_round_trip_through_parser_to_iceberg_type | duplicate-of write_handler.rs::tests::test_sql_type_to_arrow_ns_via_parser + test_arrow_to_iceberg_preserves_nanosec (utcts / TimestamptzNs half) + v3_types.rs tests (TIMESTAMPTZ_NS parse at line 289) | same hops with TIMESTAMPTZ_NS(9) | read |
| coord-it-3 | tests/it/v3_types_integration.rs::default_string_lands_on_nestedfield | duplicate-of write_handler.rs::tests::test_default_string_sets_write_default | both parse `CREATE TABLE orders (id BIGINT, status STRING DEFAULT 'pending')`, build the schema through arrow_schema_to_iceberg_with_defaults, assert write_default and initial_default are String "pending". Identical. | read |
| coord-it-3 | tests/it/v3_types_integration.rs::format_version_gates_to_v3_only_when_needed | duplicate-of write_handler.rs::tests::test_requires_v3_on_nanosec_timestamp + test_requires_v3_on_write_default + test_does_not_require_v3_when_v2_only | it test asserts needs_v3 false for plain v2, true for TIMESTAMP_NS, true for DEFAULT; the three survivors assert exactly those three with the same SQL and requires_v3_features | read |
| coord-it-3 | tests/it/v3_types_integration.rs::alter_table_add_column_default_extraction | duplicate-of sqe-sql/src/v3_types.rs::tests::extracts_string_default (extraction) + tests/it/v3_e2e.rs::alter_add_column_with_default_on_v3_table (ALTER ADD COLUMN DEFAULT end to end, live) | it test parses ALTER ADD COLUMN ... DEFAULT 'unknown' with sqlparser and asserts extract_default_literal == String. Extraction asserted by the unit test; the ALTER path is exercised for real by the v3_e2e test (also asserts #828/#830 behaviour). The parse half only tests sqlparser. | read |
| coord-it-3 | tests/it/v3_types_integration.rs::unsupported_default_surfaces_error_through_coordinator | duplicate-of write_handler.rs::tests::test_default_function_rejected_with_clear_error | both use `CREATE TABLE t (ts TIMESTAMP DEFAULT current_timestamp())`, call arrow_schema_to_iceberg_with_defaults, assert the error contains "current_timestamp" and "Accepted forms". Identical (also v3_types.rs `rejects_function_default`). | read |
| coord-unit | flight_sql.rs::tests::table_types_batch_schema_has_expected_field | trivial | builds its own `RecordBatch` with `table_type` Utf8 and asserts that same schema; never calls `table_types_batch()` | read |
| coord-unit | flight_sql.rs::tests::sql_info_builder_builds_without_error | duplicate-of flight_sql.rs::tests::sql_info_data_produces_non_empty_batch | same 3-entry `SqlInfoDataBuilder`, `build().is_ok()`; the survivor also `.expect`s it and builds the batch. Both only test upstream | read |
| coord-unit | flight_sql.rs::tests::sql_info_data_produces_non_empty_batch | trivial | local builder of 3 entries, asserts >= 3 rows; no SQE symbol (`sql_info_has_the_keys_jdbc_reads` covers the real `build_sql_info_data`) | read |
| coord-unit | flight_sql.rs::tests::xdbc_type_info_first_type_is_boolean | trivial | appends one `boolean` row to a local `XdbcTypeInfoDataBuilder`, asserts it reads back. Production list is built at flight_sql.rs:2490, not here | read |
| coord-unit | flight_sql.rs::tests::xdbc_type_info_builder_produces_expected_type_count | trivial | local builder that re-types the type list and asserts the count of what it appended; does not touch production code at :2490. If the production type list should be guarded, replace by one test calling the real builder | read |
| core-write | sqe-compaction/src/dispatch.rs::placement_assigns_largest_groups_first_and_defers_the_rest_under_cap | duplicate-of sqe-compaction/src/dispatch.rs::next_assignment_places_every_group_exactly_once_respecting_the_cap | Both: largest groups placed first, cap per worker respected, smallest deferred (the survivor loops `next_group_assignment`, asserts sizes 20..50 placed, 10 and 5 deferred, per-worker count <= cap). Tested fn `place_groups_largest_first` has no caller outside `lib.rs` re-export (grep over crates) | read |
| core-write | sqe-compaction/src/dispatch.rs::placement_never_exceeds_cap_even_with_many_more_groups_than_capacity | duplicate-of same survivor | Both: 2 workers cap 2 => 4 placed, no worker above cap | read |
| core-write | sqe-compaction/src/dispatch.rs::placement_accounts_for_pre_existing_in_flight_load | duplicate-of dispatch.rs::next_assignment_skips_a_worker_at_cap | Both: w1 in_flight 1 at cap 1, only w2 gets the group (survivor additionally via `worker("w1",1)`) | read |
| core-write | sqe-compaction/src/dispatch.rs::placement_defers_everything_when_no_workers_are_available | duplicate-of dispatch.rs::next_assignment_returns_none_with_no_workers | Both: no workers => nothing placed/None | read |
| core-write | sqe-compaction/src/dispatch.rs::placement_is_a_noop_on_empty_group_list | duplicate-of dispatch.rs::next_assignment_returns_none_on_an_empty_pending_list | Both: empty group list => no placement | read |
| core-write | sqe-core/src/sql_params.rs::number_placeholders_ignores_line_and_block_comments | duplicate-of sql_params.rs::number_placeholders_skips_comments | Survivor input has `-- really?` and `/* or? */` plus real `?`; asserts `?` in both comment kinds is untouched and real ones numbered. Dropped test asserts the same two comment forms separately | read |
| core-write | sqe-core/src/error.rs::classify_catalog_genuine_401_still_auth_failed | duplicate-of error.rs::error_code_catalog_401_classifies_as_authentication_failed (and proptest `catalog_401_is_authentication_failed_under_any_noise`) | All: Catalog text containing 401/Unauthorized => AuthenticationFailed; the proptest adds arbitrary surrounding text so "401 wins over later 5xx" is covered | read |
| core-write | sqe-write/src/write_handler.rs::test_arrow_schema_to_iceberg_all_required | duplicate-of write_handler.rs::test_arrow_schema_to_iceberg_basic | basic asserts non-nullable => `required`, nullable => optional on 3 fields; all_required repeats the `required` assertion on 3 more non-nullable ints | read |
| core-write | sqe-write/src/write_handler.rs::test_arrow_schema_to_iceberg_nullable_flags | duplicate-of write_handler.rs::test_arrow_schema_to_iceberg_basic | Same assertions (field0 required, field1 not required) on a 2-field schema | read |
| core-write | sqe-write/src/write_handler.rs::test_arrow_schema_to_iceberg_field_ids_are_sequential | duplicate-of write_handler.rs::test_arrow_schema_to_iceberg_wide_schema | wide_schema asserts `field.id == i+1` and name for 20 fields; this asserts ids 1,2,3 on 3 fields | read |
| core-write | sqe-core/src/config/mod.rs::test_query_history_defaults | trivial | asserts `QueryHistoryConfig::default()` equals two literals mirroring source | read |
| core-write | sqe-core/src/config/mod.rs::test_query_cache_defaults | trivial | `QueryCacheConfig::default()` literals only | read |
| core-write | sqe-core/src/config/mod.rs::test_session_config_defaults | trivial | `SessionConfig::default()` literals only | read |
| core-write | sqe-core/src/config/mod.rs::test_worker_config_defaults | trivial | `WorkerConfig::default()` literals only (memory_limit, spill_dir, ports) | read |
| core-write | sqe-core/src/config/mod.rs::test_query_config_defaults | trivial | `QueryConfig::default()` literals only; `max_sql_bytes` default is separately exercised by `validate_production_rejects_unlimited_max_sql_bytes` and `max_sql_bytes_*` | read |
| core-write | sqe-core/src/config/mod.rs::test_distribution_threshold_config | trivial | two Default literals | read |
| harness | tests/sqe-spill-test.toml | no-gate | `git grep sqe-spill-test` matches only the file's own `spill_dir` line; no compose, script, Rust test names it | read |
| harness | tests/compare/sqe-singlenode.toml | no-gate | `git grep singlenode` hits only a status-doc history paragraph; `docker-compose.compare.yml:20` mounts `tests/distributed/coordinator.toml` instead | read |
| harness | scripts/e2e-test.sh | no-gate | invoked by no Makefile/CI/skill/doc process (CONTRIBUTING table only); its stack `quickstart/sqe` is absent (`ls quickstart`); its one real assertion shells to ignored `integration_test::test_keycloak_*`, which `needs:` groups already run | read |
| harness | scripts/build-test.sh | trivial | 22 lines: unit tests then `scripts/integration-test.sh`; `make test` + `make test-integration` do the same | read |
| misc-crates | sqe-bench/src/comparison/classify.rs::vacuous_with_canonical_zero_is_expected_empty | duplicate-of sqe-bench/tests/it/comparison_classify.rs::both_empty_with_canonical_zero_is_expected_empty | both assert classify_status(ok,ok,0,0,Some(0)) == ExpectedEmpty | read |
| misc-crates | .../classify.rs::vacuous_with_canonical_nonzero_is_vacuous_bug | duplicate-of it::both_empty_with_canonical_nonzero_is_vacuous_bug | (0,0,Some(n>0)) == VacuousBug | read |
| misc-crates | .../classify.rs::vacuous_without_manifest_entry_stays_vacuous | duplicate-of it::both_empty_without_canonical_is_vacuous | (0,0,None) == Vacuous | read |
| misc-crates | .../classify.rs::non_vacuous_unaffected_by_canonical | duplicate-of it::both_succeed_same_rows_is_match + row_diff_otherwise_stays_row_diff + engine_failures_map_to_their_arms | Match with canonical Some(0), RowDiff, SqeFailed/TrinoFailed/BothFailed all asserted there | read |
| misc-crates | .../classify.rs::rowdiff_with_sqe_matching_canonical_is_dialect_diff | duplicate-of it::row_diff_where_sqe_matches_canonical_is_dialect_diff | (6,1,Some(6)) == DialectDiff | read |
| misc-crates | .../classify.rs::rowdiff_when_neither_engine_matches_canonical_stays_rowdiff | duplicate-of it::row_diff_otherwise_stays_row_diff | (5,1,Some(6)) == RowDiff (second case there) | read |
| misc-crates | .../classify.rs::rowdiff_without_canonical_stays_rowdiff | duplicate-of it::row_diff_otherwise_stays_row_diff | (6,1,None) == RowDiff (first case there) | read |
| misc-crates | .../classify.rs::canonical_rows_builds_scale_key_and_gates | duplicate-of it::canonical_rows_resolves_scale_keys | sf key present/absent/unknown query/no manifest all asserted in both | read |
| misc-crates | sqe-bench/tests/it/run_attach_gated.rs::run_tpch_via_golden_attach | no-gate | returns early unless BENCH_STACK_UP=1; `git grep BENCH_STACK_UP` outside the tests finds only docs/superpowers plans, no Makefile/script/CI sets it | read |
| misc-crates | sqe-bench/tests/it/single_pass_compare_gated.rs::run_tpch_compare_via_golden_attach | no-gate | same BENCH_STACK_UP guard; single-pass behaviour is also unit-tested by sqe-bench/src/suite.rs::single_pass_runs_each_engine_once_for_filtered_query | read |
| misc-crates | sqe-worker/tests/it/protocol/compaction_live.rs::compact_file_group_against_live_s3 | no-gate | skips with `skipping:` and Ok unless SQE_IT_METADATA_LOCATION/SNAPSHOT_ID/GROUP_FILE_PATH are set; `git grep SQE_IT_METADATA_LOCATION` finds nothing runs it (file's own doc says it is not a make test-integration case). #807/f611 stay covered by compaction.rs unit tests | read |
| misc-crates | sqe-worker/tests/it/zero_pruning_memory.rs::phase0_reproducer_wide_batch_queue_exceeds_narrow | trivial | only sums `get_array_memory_size` of locally built arrow batches and asserts wide >= 4x narrow; never touches worker code (and writes a baseline). Product behaviour is in zero_pruning_scan_completes_under_byte_budget | read |
| misc-crates | sqe-server/src/main.rs::flip_ready_and_drain_flips_readiness_first | duplicate-of sqe-server/src/main.rs::flip_ready_and_drain_flips_readiness_with_nonzero_drain | both assert ready flips to false via flip_ready_and_drain; survivor also asserts stop() called | read |
| misc-crates | sqe-server/src/main.rs::test_cluster_status_starting | trivial | serialises a hand-built ClusterStatus and asserts json["status"]=="STARTING" (serde derive); handler behaviour covered by test_cluster_status_handler_starting | read |
| misc-crates | sqe-mcp/tests/router.rs::change_tool_refuses_catalog_outside_write_catalogs | duplicate-of sqe-mcp/src/lib.rs::change_tool_refuses_a_catalog_outside_write_catalogs | both: in-list catalog passes, out-of-list gives -32003 "not in mcp.write_catalogs" and never reaches the executor; survivor adds the unqualified-target case. SECURITY (write gating) but both read | read |
| sql-trino | sqe-sql/src/classifier.rs::test_alter_table_rename_still_works | duplicate-of | sqe-sql/src/classifier.rs::test_alter_table_rename_is_rename: both parse `ALTER TABLE foo RENAME TO bar` and assert `Ok(StatementKind::Rename(_))`, byte-identical | read |
| sql-trino | sqe-sql/src/classifier.rs::test_alter_table_add_column_still_alter_schema | duplicate-of | sqe-sql/src/classifier.rs::test_alter_table_add_column_is_alter_schema: both assert `ALTER TABLE x ADD COLUMN y INT` -> AlterSchema (only table/column names differ) | read |
| sql-trino | sqe-sql/src/classifier.rs::alter_add_column_still_alter_schema_after_partition_pre_scan | duplicate-of | sqe-sql/src/classifier.rs::test_alter_table_add_column_is_alter_schema: same ADD COLUMN -> AlterSchema assertion (input identical to the `_still_` twin above) | read |
| sql-trino | sqe-sql/src/classifier.rs::set_tblproperties_still_classifies_as_alter_table_props | duplicate-of | sqe-sql/src/classifier.rs::test_alter_table_set_tblproperties_is_alter_table_props: both `ALTER TABLE t SET TBLPROPERTIES ('write.format.default' = 'parquet')` -> AlterTableProps | read |
| sql-trino | sqe-sql/src/classifier.rs::test_set_tblproperties_still_classifies | duplicate-of | sqe-sql/src/classifier.rs::test_alter_table_set_tblproperties_is_alter_table_props: same statement class (SET TBLPROPERTIES -> AlterTableProps). #338 stays covered by test_set_properties_* tests | read |
| sql-trino | sqe-sql/src/classifier.rs::test_show_create_table_still_parses_after_schema_prefix_added | duplicate-of | sqe-sql/src/classifier.rs::test_show_create_table: both `SHOW CREATE TABLE schema.table` -> ShowCreateTable | read |
| sql-trino | sqe-sql/src/classifier.rs::show_tags_still_parses | duplicate-of | sqe-sql/src/classifier.rs::test_show_tags_dotted_name: both `SHOW TAGS ON cat.ns.t` -> ShowTags with the dotted name (survivor asserts the name too) | read |
| sql-trino | sqe-sql/tests/it/attach_parser_test.rs::show_catalogs_still_classifies | duplicate-of | sqe-sql/src/classifier.rs::test_show_catalogs: both `SHOW CATALOGS` -> ShowCatalogs | read |
| sql-trino | sqe-sql/tests/it/attach_parser_test.rs::show_grants_still_classifies | duplicate-of | sqe-sql/src/classifier.rs::test_show_grants_on_resource: both `SHOW GRANTS ON a.b.c` -> ShowGrants(OnResource) (SECURITY-adjacent; survivor is the same parse assertion, read) | read |
| sql-trino | sqe-trino-functions/src/trino_functions.rs::strpos_found | duplicate-of | sqe-trino-functions/src/string_fns/tests.rs::strpos_family_returns_bigint (asserts strpos('hello','l')=3, not-found=0, 3-arg form, type Int64) | read |
| sql-trino | sqe-trino-functions/src/trino_functions.rs::strpos_not_found | duplicate-of | same survivor (`strpos('hello','z')` = 0) | read |
| sql-trino | sqe-trino-functions/src/trino_functions.rs::strpos_at_start | duplicate-of | same survivor (match at position 1 is a plain case of the same input class) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_strpos_builtin | duplicate-of | same survivor, which is stricter (checks Int64 type, aliases, NULL) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_year | duplicate-of | sqe-trino-functions/src/trino_functions.rs::year_returns_correct_value (`year(DATE ..)` exact value) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_month | duplicate-of | trino_functions.rs::month_returns_correct_value | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_day | duplicate-of | trino_functions.rs::day_returns_correct_value | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_quarter | duplicate-of | trino_functions.rs::quarter_returns_correct_value (two quarters asserted) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_week | duplicate-of | trino_functions.rs::week_iso (exact ISO week, vs the `1..=53` range assert here) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_day_of_week | duplicate-of | trino_functions.rs::day_of_week_iso (exact Mon=1..Sun=7, guards #361; here only `0..=7` range) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_day_of_year | duplicate-of | trino_functions.rs::day_of_year_returns_correct_value | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_date_diff | duplicate-of | trino_functions.rs::date_diff_days (plus _months/_years/_on_nanosecond_timestamp) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_from_unixtime | duplicate-of | trino_functions.rs::from_unixtime_produces_timestamp and datetime_fns/tests.rs::from_unixtime_types_and_values (type + value) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_typeof | duplicate-of | trino_functions.rs::typeof_returns_trino_type_names (many types; #867) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_date_format | duplicate-of | trino_functions.rs::date_format_iso_date (`'%Y-%m-%d'` -> same string) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_split_returns_array | duplicate-of | trino_functions.rs::split_matches_trino_with_and_without_limit (asserts exact elements, limit, empty delimiter, NULL; the dup only checks `contains`) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_url_extract_host | duplicate-of | sqe-trino-functions/src/url_fns/tests.rs::components_of_an_absolute_url (host, plus type/case) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_url_extract_port | duplicate-of | same (port 8443, Int64) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_url_extract_path | duplicate-of | same (percent-decoded path) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_url_extract_protocol | duplicate-of | same (protocol `https`) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_url_extract_query | duplicate-of | same (query string decoded) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_to_base64 | duplicate-of | sqe-trino-functions/src/binary_fns.rs::base64_functions (`to_base64('hello')` = aGVsbG8= asserted verbatim) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_from_base64 | duplicate-of | binary_fns.rs::base64_functions (`from_base64('aGVsbG8=')` = 68656c6c6f) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_from_hex | duplicate-of | binary_fns.rs::hex_functions (from_hex round trip) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_soundex | duplicate-of | sqe-trino-functions/src/string_fns/tests.rs::soundex_is_standard_american (Robert = R163 asserted verbatim) | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_soundex_empty | duplicate-of | same (`soundex('')` = "") | read |
| sql-trino | sqe-trino-functions/tests/it/trino_udf_test.rs::test_hamming_distance | duplicate-of | string_fns/tests.rs::hamming_distance_is_bigint (karolin/kathrin = 3, Int64) | read |
| sql-trino | sqe-planner/src/join_strategy.rs::test_rule_rewrites_to_smj_above_threshold | duplicate-of | sqe-planner/src/join_strategy.rs::convert_without_projection_returns_bare_sort_merge_join (same Inner HashJoin over two memory plans -> `convert_to_sort_merge_join` -> SortMergeJoinExec; survivor also checks schema); test_conversion_preserves_join_types loops six join types through the same call. Test name claims a threshold rewrite but only calls the converter | read |
| sql-trino | sqe-planner/src/join_strategy.rs::exact_over_threshold_rewrites_to_sort_merge_join | trivial | asserts `match BuildSizeEstimate::Exact(4096) {Exact(s) => s > 1}` on a literal it just built; never calls the rule or the estimator (its own comment says the fixture cannot produce an exact estimate). Real threshold behaviour is covered by test_rule_disabled_when_threshold_zero, unknown_statistics_keeps_hash_join (#784), test_rule_keeps_hash_join_for_exact_small_build | read |
| sql-trino | sqe-planner/src/join_strategy.rs::test_rule_name | trivial | `assert_eq!(rule.name(), "JoinStrategyRule")` mirrors the source constant | read |
| sql-trino | sqe-planner/src/join_strategy.rs::test_rule_schema_check | trivial | `assert!(rule.schema_check())` mirrors a constant `true` | read |
| sql-trino | sqe-planner/src/star_schema_reorder.rs::test_rule_name_and_schema_check | trivial | name string + schema_check constant | read |
| sql-trino | sqe-planner/src/star_schema_reorder.rs::test_default_constructor | trivial | `StarSchemaReorderRule::default().min_ratio == DEFAULT_MIN_RATIO`, mirrors Default | read |
| sql-trino | sqe-trino-compat/src/types.rs::test_arrow_value_to_json_reexport | duplicate-of | sqe-trino-protocol/src/encode.rs::test_arrow_value_to_json_int (both: Int64Array[42] -> json!(42); this one only checks the `pub use` re-export) | read |
| sql-trino | sqe-trino-compat/src/protocol.rs::test_type_signature_decimal_unchanged | duplicate-of | sqe-trino-protocol/src/types.rs::type_signature_decimal_and_temporal (identical `decimal(10,2)` JSON assertion) | read |
| sql-trino | sqe-trino-compat/src/server.rs::test_server_info_when_ready | duplicate-of | sqe-trino-compat/tests/wire.rs::info_endpoints (real HTTP /v1/info: coordinator=true, environment=production, version, starting=false, golden file); the unit test builds the same state by hand | read |
| sql-trino | sqe-trino-compat/src/server.rs::test_server_state_active | duplicate-of | wire.rs::info_endpoints (/v1/info/state body "ACTIVE") | read |

## Deferred (evidence too weak or an owner decision)

Decided in round 2: see § Round 2, Deferred rows.

| test or file | why deferred |
|---|---|
| `crates/sqe-coordinator/tests/it/equality_delete_integration.rs::spark_harness_reads_its_own_mor_delete` | Duplicate of `mor_spark_interop` inferred from a doc comment, not read |
| `crates/sqe-coordinator/tests/it/access_control_e2e.rs::control_add_column_with_no_policy_at_all`, `control_rename_column_with_no_policy_at_all` | Security file; the survivor was not read. Their diagnostic siblings are gone, so they are probably dead. Read them before dropping |
| `crates/sqe-coordinator/tests/it/incremental_scan_e2e.rs::incremental_provider_builds_with_empty_plan` | Weak match against the schema unit tests |
| `crates/sqe-trino-functions/tests/it/engine_upgrade_hold_test.rs` (3 element_at tests) | A deliberate DataFusion-upgrade tripwire. Either keep it and drop the `coverage_fns.rs` twins, or the reverse |
| `crates/sqe-core/src/config/mod.rs::ranger_config_defaults`, `ranger_policy_config_defaults` | Trivial, but they pin security-relevant defaults |
| `scripts/trino-compat-test.sh` | No gate runs it. That parity-test.sh covers the same surface is inferred, and the book page `features/trino-http.md` documents it |
| `crates/sqe-catalog/tests/it/sqlite_rs_catalog_test.rs::a_file_written_by_the_sqlx_path_roundtrips_through_sqlite_rs` | Behind `sql-sqlite` (C libsqlite3). It guards the "an sqe.db opens under either engine" promise. Wire it or retire that promise |
| tempto harness (`testing/tempto`, `tests/tempto`, `docker-compose.tempto.yml`, `scripts/tempto-test.sh`) | Owner decision. Its `exclusions.md` is the only place #314-#344 are tracked: map them to Rust tests before removing it |

## Wire (tests that exist but no gate runs)

| tests | why they are skipped | gate to add |
|---|---|---|
| `#[cfg(feature = "test-sqlite")]` in sqe-coordinator (src: maintenance, maintenance_lease, maintenance_scheduler, lib; it: grant_introspection_gate_test, runtime_catalog_test, maintenance_lease/log/scheduler, rewrite_files_new_delete_conflict, rewrite_snapshot_properties, incremental_replace, lease_cas_spike) and sqe-write (write_handler committing tests) | Only `cargo test -p sqe-coordinator --features test-sqlite` compiles them. No Makefile target, script or CI job passes the feature | `make test-sqlite` (`RUST_MIN_STACK=32MiB cargo test -p sqe-coordinator -p sqe-write --features sqe-coordinator/test-sqlite`), plus a CI job with the same command |
| `crates/sqe-catalog/tests/it/mount_hms_test.rs` (5), `mount_s3tables_test.rs` (3) | `#![cfg(feature = ...)]`. CI enables `hms` but filters to `--ignored`; nothing enables `s3tables`. (`mount_glue_test` does run: sqe-server turns on `sqe-coordinator/glue`, and feature unification carries it into `cargo test --workspace`.) | Add `cargo test -p sqe-catalog --features hms,s3tables,sql-postgres --test it mount_` to the catalog backends CI job |
| `adapters/dbt-sqe/tests` (46 pytest) | No Makefile target, CI job or doc entry. They are the adapter-side guard for #771, #772, #820, #891, #908 | `make test-dbt` plus a CI job (python image, `pip install -r requirements-lock.txt`, `pytest adapters/dbt-sqe/tests`) |
| `#[ignore = "needs:aws"]` `glue_v3_live_e2e`, `needs:sqe-server` `drain_process_e2e` | Group not started by any make target | Document as manual in build-and-test.md; no change |

## Merge (later MRs, one per crate)

Families of tests with the same setup and only different inputs. Fold each into one table-driven test that keeps every input row. Issue-tagged rows keep their issue comment on the row. Counts are approximate.

| crate | families | functions -> tests |
|---|---|---|
| sqe-sql | classifier.rs `*_name` (~31), `test_X_is_Y` (~40) | ~70 -> ~6 |
| sqe-trino-functions | `*_builtin_works`, cosh/sinh/tanh, remaining trino_udf_test copies | ~20 -> ~4 |
| sqe-planner, sqe-trino-compat, sqe-trino-protocol | type-signature and rule tables | ~15 -> ~4 |
| sqe-coordinator (src) | resolve_execution_* (12), resolve_compaction_params_* (12), maintenance_log *_row mappers (13), extract_grant_statement_* (10 of 12), parse_show_tables_namespace_* (7), canonicalize_/is_strictly_under_* (8, keep #48 rows), timeout_for_session_* (5), should_emit_* (4), merge_source_sql_* (5, keep #360 row), DistributedScanExec setters (5), flight_sql batches_to_stream/like_match (5) | ~78 -> ~11 |
| sqe-coordinator (it) | flight_ingest_e2e six `*_writes_one_audit_record` (one IngestServer), attach admin-gate (4), grant/revoke gate, audit redaction pair, integration_test DataFusion-behaviour block (~25, joins/windows/CASE/functions over one fixture), sql_compat_test 01-05, timestamp_literals_e2e (5), v3_e2e (3) | ~75 -> ~15 |
| sqe-core, sqe-write, sqe-compaction | parse_memory_limit, sql_type_to_arrow, error-code HTTP status, config zero-value / MCP-static / production rejection, resolve_table_ident, parse_ingest_table_name, session expiry, ident arity, z-order, bin-pack | ~62 -> ~17 |
| sqe-policy, sqe-auth | session_udf volatility (5), session_udfs names (2), apply_mask_nullify_* (4, #84), nullify_mask_on_* (3, #84), reserved_ref_* (7) | ~25 -> ~8 |
| sqe-metrics-core | 14 inc/observe-then-read tests -> one "every metric registers and moves" test | 14 -> 1 |
| others (worker, bench, cli, mcp, quack-wire) | see area notes | ~17 -> ~6 |

## Issue coverage

- Every issue number that appears in a dropped test's comment or name keeps a named surviving test (see the evidence column; #47 and #263 survive in `sqe-write/src/write_handler.rs`, #338 in classifier `test_set_properties_*`, #361 in `day_of_week_iso`, #784 in `unknown_statistics_keeps_hash_join`, #867 in `typeof_returns_trino_type_names`, #807 in sqe-worker `compaction.rs` unit tests).
- No merge may drop an input row that carries an issue number.
- **Closed bug or audit issues with no `#NNN` reference anywhere in code or tests.** They were selected by the `bug` label or by a title saying fix, leak, panic, crash, fails or wrong. They are candidates for a follow-up mapping pass; most are probably covered by a test that does not cite the number (103 in total): #23 #32 #67 #80 #88 #97 #112 #124 #125 #128 #129 #140 #143 #144 #145 #156 #158 #164 #165 #166 #168 #172 #187 #189 #190 #191 #199 #202 #209 #218 #222 #229 #243 #247 #256 #262 #264 #265 #266 #269 #270 #273 #282 #358 #396 #398 #399 #400 #406 #413 #419 #437 #438 #440 #457 #461 #487 #491 #499 #502 #508 #509 #515 #518 #519 #522 #525 #534 #547 #548 #550 #567 #571 #597 #601 #619 #625 #629 #632 #635 #644 #663 #708 #713 #714 #722 #732 #736 #737 #745 #748 #751 #752 #753 #757 #764 #794 #795 #872 #914 #915 #944 #945

## Round 2 (2026-12-08, `refactor/test-suite-round2`)

Round 2 reversed the burden of proof: a test stayed only if no survivor could be shown to assert the same thing. It added two evidence classes to the spec's four (now in `specs/test-suite/spec.md`):

- `subsumed-by`: a surviving test runs the same code path with the same or stricter assertions (a superset, not a copy);
- `upstream-only`: the test exercises only DataFusion, arrow or iceberg-rust behaviour and no SQE code.

Every row is still `read`: the dropped test and its survivor were both opened.

**Result.** Test functions under `crates/` (counted as `#[test]` and `#[tokio::test]` attributes, feature-gated tests included) fell from 7,862 at 72caa9a3b to 5,987 (-1,875):

| step | functions |
|---|---|
| drops (`round2-drops.tsv`: 109 subsumed-by, 36 trivial, 28 duplicate-of, 10 upstream-only, 1 removed-feature) | -184 |
| sqe-auth: 117 tests folded into 28 tables | -89 |
| table merges in 24 more crates (§ Merge, tasks 3.1-3.3, 3.5-3.7) | about -1,600 |

Merge rules followed: one table test per family, each row labelled with the original function name, every `// #NNN` comment kept on its row, failures collected and asserted once. Never merged: `should_panic` tests, tests with different attributes, fixtures or flavours, and every `#[ignore = "needs:..."]` test (they need `make test-integration`, which round 2 did not run).

**Kept although planned as drops**, because the survivor did not assert the same thing or was missing: tpce `get_generator_returns_tpce`, `test_distributed_scan_exec_properties`, the hive `add_partition_on_an_existing_directory` test, integration_test `test_delete_larger_dataset`, `test_update_larger_dataset` and `test_view_with_aggregation`, v3_e2e `time_travel_on_v3_table`, the lineage `emitter_test`, the trino `concat_ws`/`date_trunc`/`split_part` tests, and ranger `non_matching_user_gets_empty_policy`.

### Deferred rows: decisions

| row | decision |
|---|---|
| `equality_delete_integration.rs::spark_harness_reads_its_own_mor_delete` | Drop (round 3). It runs only Spark SQL and asserts Spark's own counts; it is not `#[ignore]`, so it self-skips green. Real interop is `mor_spark_interop.rs` |
| `access_control_e2e.rs::control_add_column_with_no_policy_at_all`, `control_rename_column_with_no_policy_at_all` | Drop (round 3), subsumed by `distributed_schema_evolution_e2e::files_from_before_add_column_and_rename_read_correctly_on_a_worker`; masked variants live in `spark_mask_parity_e2e`. Retarget the doc comments that name them |
| `incremental_scan_e2e.rs::incremental_provider_builds_with_empty_plan` | Drop (round 3), subsumed by sqe-catalog `incremental_provider.rs::provider_schema_includes_meta_columns` |
| `engine_upgrade_hold_test.rs` element_at (3) | Keep: deliberate upgrade tripwire, map cases covered nowhere else |
| `ranger_config_defaults`, `ranger_policy_config_defaults` | Merge into one test that keeps only the `!accept_invalid_certs` assertion |
| `sqlite_rs_catalog_test.rs::a_file_written_by_the_sqlx_path_roundtrips_through_sqlite_rs` | Keep and wire: `cargo test -p sqe-catalog --features sql-sqlite,sql-sqlite-rs --test it sqlite_rs_catalog` |
| `scripts/trino-compat-test.sh` | Keep as a manual tool (needs a real Trino; documented in the book) |
| tempto harness | Keep as manual and keep `testing/tempto/exclusions.md` as the record. Of #314-#344 every issue has a Rust test except #325 (blocked upstream) and #342 (deferred); #329, #331 and #332 are cited only weakly |

### Spark-interop skip visibility (design, round 3)

`spark_stack_skip_reason()` in `crates/sqe-coordinator/tests/it/common/spark_interop.rs` returns a reason when `SQE_SKIP_SPARK_INTEROP=1`, Docker is unreachable or the Spark container is not running. Callers in 8 files print it and return, so the test reports green.

1. `SQE_REQUIRE_SPARK_INTEROP=1` makes the helper panic instead of returning a reason.
2. One `skip_or_fail(test_name)` helper in the common module replaces the print-and-return pattern.
3. When it skips, the helper appends the test name and reason to a skip log (path from an env var).
4. `make test-spark-interop` starts `scripts/start-spark-interop.sh`, sets the REQUIRE variable and runs the 8 files.
5. The target prints the skip count and fails if the log is non-empty while REQUIRE is set.
6. Every Spark test gets `#[ignore = "needs:spark"]`, so a plain `cargo test` lists it as ignored rather than passed.
7. Drop `spark_harness_reads_its_own_mor_delete` (above).
8. Document the target and variables in `docs/internal/process/build-and-test.md`.

### Issue coverage after round 2

The 103 closed bug and audit issues no test cited were mapped by fix commit and test name: 59 covered, 3 covered by integration tests only, 21 not a code issue (docs, CI, superseded or removed features), 20 missing. Round 2 added the `#NNN` comment to the covering row for #398, #413, #438, #522 and #550.

Missing, to be written in round 3 (the keyword search may have missed a test under another name for #189, #419, #499, #508, #515, #518, #519, #534, #625, #629, #644 and #872; check before writing):

| issue | proposed test |
|---|---|
| #32 | sqe-core secret store: a poisoned lock makes `list()` return `Err` |
| #67 | sqe-metrics-core: the query counter carries the error-code label |
| #168 | sqe-lineage: a failing sink yields a generic error without the upstream body |
| #189 | grants: a management API 4xx body does not reach the SHOW GRANTS error |
| #191 | sqe-write: a failed commit counts its orphan files in `write_orphan_files_total` |
| #202 | sqe-auth: the IdP error body is logged at debug level only |
| #269 | sqe-write: a writer whose `close()` fails returns `Err` and commits nothing |
| #419 | sqe-sql: view security clause parses and classifies |
| #499, #508 | sqe-worker: a scan failure reaches the coordinator as a typed Flight status |
| #515, #625 | sqe-bench / sqe-cli: one shared HTTP client |
| #518, #519, #629 | sqe-trino-compat: session-header parse errors and failure kinds map to the typed Trino error |
| #534, #644 | one test per call site that used to swallow its error |
| #737 | sqe-catalog puffin: blob offset plus length overflow returns `Err` |
| #757 | sqe-spill: segment files are created owner-only (0600) |
| #872 | sqe-catalog JDBC: concurrent first builds open one connection |
