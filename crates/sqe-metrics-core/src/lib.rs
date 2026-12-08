//! SQE metrics registry types and trace-context propagation, without the
//! exporters, the `/metrics` server or the audit pipeline (those are in
//! `sqe-metrics`, which depends on this crate and re-exports it).
//!
//! Review 803 item 2: the policy, catalog, compaction and write crates need
//! [`MetricsRegistry`] (and the catalog one propagation helper). Linking the
//! full telemetry crate for that pulled the OTLP exporters, the OpenTelemetry
//! SDK, the tracing subscriber and an axum server into each of them.
//! [`propagation`] is behind the `propagation` feature so a crate that only
//! counts things does not link the OpenTelemetry API either.

#[cfg(feature = "propagation")]
pub mod propagation;

use prometheus::{
    Counter, CounterVec, Gauge, GaugeVec, Histogram, HistogramOpts, HistogramVec, IntCounter,
    IntCounterVec, IntGauge, IntGaugeVec, Opts, Registry,
};

fn register_counter(
    registry: &Registry,
    name: &str,
    help: &str,
) -> Result<Counter, prometheus::Error> {
    let m = Counter::new(name, help)?;
    registry.register(Box::new(m.clone()))?;
    Ok(m)
}

fn register_counter_vec(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<CounterVec, prometheus::Error> {
    let m = CounterVec::new(Opts::new(name, help), labels)?;
    registry.register(Box::new(m.clone()))?;
    Ok(m)
}

fn register_gauge(registry: &Registry, name: &str, help: &str) -> Result<Gauge, prometheus::Error> {
    let m = Gauge::new(name, help)?;
    registry.register(Box::new(m.clone()))?;
    Ok(m)
}

fn register_gauge_vec(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<GaugeVec, prometheus::Error> {
    let m = GaugeVec::new(Opts::new(name, help), labels)?;
    registry.register(Box::new(m.clone()))?;
    Ok(m)
}

fn register_histogram(
    registry: &Registry,
    opts: HistogramOpts,
) -> Result<Histogram, prometheus::Error> {
    let m = Histogram::with_opts(opts)?;
    registry.register(Box::new(m.clone()))?;
    Ok(m)
}

fn register_histogram_vec(
    registry: &Registry,
    opts: HistogramOpts,
    labels: &[&str],
) -> Result<HistogramVec, prometheus::Error> {
    let m = HistogramVec::new(opts, labels)?;
    registry.register(Box::new(m.clone()))?;
    Ok(m)
}

fn register_int_counter(
    registry: &Registry,
    name: &str,
    help: &str,
) -> Result<IntCounter, prometheus::Error> {
    let m = IntCounter::new(name, help)?;
    registry.register(Box::new(m.clone()))?;
    Ok(m)
}

fn register_int_counter_vec(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<IntCounterVec, prometheus::Error> {
    let m = IntCounterVec::new(Opts::new(name, help), labels)?;
    registry.register(Box::new(m.clone()))?;
    Ok(m)
}

fn register_int_gauge(
    registry: &Registry,
    name: &str,
    help: &str,
) -> Result<IntGauge, prometheus::Error> {
    let m = IntGauge::new(name, help)?;
    registry.register(Box::new(m.clone()))?;
    Ok(m)
}

fn register_int_gauge_vec(
    registry: &Registry,
    name: &str,
    help: &str,
    labels: &[&str],
) -> Result<IntGaugeVec, prometheus::Error> {
    let m = IntGaugeVec::new(Opts::new(name, help), labels)?;
    registry.register(Box::new(m.clone()))?;
    Ok(m)
}

/// Trait for types that expose a Prometheus [`Registry`] for metrics serving.
pub trait HasRegistry: Send + Sync + 'static {
    fn prometheus_registry(&self) -> &Registry;
}

// ---------------------------------------------------------------------------
// Coordinator metrics
// ---------------------------------------------------------------------------

/// Central metrics registry for the SQE coordinator.
#[derive(Clone)]
pub struct MetricsRegistry {
    pub registry: Registry,
    pub query_count: CounterVec,
    pub query_duration: HistogramVec,
    pub rows_returned: Counter,
    pub active_queries: IntGauge,
    /// 0 while a statement runs, else seconds since the last one finished
    /// (or since start). A scale-to-zero signal (#902).
    pub idle_seconds: IntGauge,
    /// Statements waiting in the admission queue for a global slot (#902).
    pub admission_queue_length: IntGauge,
    /// Seconds a statement spent in the admission queue, by how the wait
    /// ended: `admitted`, `timeout`, `draining`, `cancelled` (#902).
    pub admission_queue_wait_seconds: HistogramVec,
    pub active_sessions: IntGauge,
    pub healthy_workers: IntGauge,
    pub cache_hits: Counter,
    pub cache_misses: Counter,
    pub cache_invalidations: Counter,
    pub cache_size_bytes: Gauge,
    pub cache_entries: Gauge,
    // Scheduler metrics
    /// `sqe_scheduler_decisions_total{decision, reason}` (finding 402). Every
    /// scan that reaches the distribution decision increments exactly one
    /// series, so `sum(decision="local") + sum(decision="distributed")` is
    /// the number of decisions taken. `reason` names the policy skip
    /// (`below_file_threshold`, `no_healthy_workers`, ...) or is
    /// `distributed`.
    pub scheduler_decisions: IntCounterVec,
    pub scheduler_task_count: Histogram,
    pub scheduler_task_size_mb: Histogram,
    pub scheduler_stragglers: IntCounter,
    /// `sqe_scan_ticket_bytes` (#809): size of each `ScanTask` ticket sent to
    /// a worker, after the oversize fallback. One sample per dispatch attempt,
    /// so retries count again.
    pub scan_ticket_bytes: Histogram,
    /// `sqe_scan_ticket_encode_seconds` (#809): coordinator time to serialize
    /// one ticket, including the predicate-stripped re-encode when the first
    /// one is over the message ceiling.
    pub scan_ticket_encode_seconds: Histogram,
    /// `sqe_scan_ticket_dynamic_filter_seconds` (#809): per-partition time to
    /// decode the ticket predicate, AND in the dynamic-filter snapshots and
    /// re-serialize it. Excludes the bounded wait for the join builds.
    pub scan_ticket_dynamic_filter_seconds: Histogram,
    /// `sqe_worker_fragment_failures_total{fault}` (finding 602): scan
    /// fragments that ended in an error, by `sqe_planner::WorkerFault` label
    /// (`principal_denied`, `worker_internal`, ...; `transport` for a dead
    /// connection, `unknown` when the error carried no fault).
    pub worker_fragment_failures_total: IntCounterVec,
    /// `sqe_worker_reported_*{worker}` (finding 609): the capacity vector a
    /// worker reports in its heartbeat hello. Zero means the worker did not
    /// report the field, not that it is full.
    pub worker_reported_memory_limit_bytes: IntGaugeVec,
    pub worker_reported_scan_budget_free_bytes: IntGaugeVec,
    pub worker_reported_spill_free_bytes: IntGaugeVec,
    pub worker_reported_inflight_scans: IntGaugeVec,
    // Footer cache metrics
    pub footer_cache_hits: Counter,
    pub footer_cache_misses: Counter,
    pub footer_cache_size_bytes: Gauge,
    // Coordinator memory pressure metrics
    pub coordinator_memory_used_bytes: Gauge,
    pub coordinator_memory_limit_bytes: Gauge,
    pub coordinator_memory_pressure: Gauge,
    /// Process resident set size. Divergence between this and the pool
    /// gauge across a query sweep is the untracked-memory/retention signal
    /// (phase 0 of scan-throughput-memory-safety).
    pub coordinator_rss_bytes: Gauge,

    // Spill metrics
    pub sort_spill_count: Counter,
    pub sort_spill_bytes: Counter,
    pub join_spill_count: Counter,
    pub join_spill_bytes: Counter,
    /// `sqe_join_fallback_total{outcome}` (#784): read queries that ran out
    /// of query memory before their first batch and were planned again with
    /// sort-merge joins. `outcome` is `replanned` for every retry and
    /// `failed` when the retry also ended in an error, so completed retries
    /// are `replanned - failed`. A query the coordinator pool refused runs
    /// its own plan again first (#788): `rerun` when it starts waiting,
    /// `rerun_timeout` when no room came before its timeout.
    pub join_fallback_total: IntCounterVec,
    /// `sqe_join_fallback_wasted_seconds_total` (#784): wall time spent in
    /// the abandoned hash-join attempt before each retry.
    pub join_fallback_wasted_seconds: Counter,

    // Late materialization metrics
    pub late_mat_bytes_predicate: Counter,
    pub late_mat_bytes_projection: Counter,
    pub late_mat_selectivity: Histogram,

    // Pruning metrics
    pub files_pruned_minmax: Counter,
    pub files_pruned_bloom: Counter,
    pub pages_pruned_index: Counter,
    pub scan_files_total: IntCounterVec,
    pub scan_bytes_total: IntCounterVec,
    pub scan_rows_total: IntCounterVec,
    pub scan_row_groups_pruned_total: IntCounter,

    // Latency
    pub time_to_first_row: Histogram,

    // S3 I/O metrics
    pub s3_requests_total: IntCounterVec,
    pub s3_bytes_read_total: IntCounter,
    pub s3_bytes_written_total: IntCounter,
    pub s3_request_duration_seconds: Histogram,

    // Auth metrics
    pub auth_attempts_total: IntCounterVec,
    pub auth_duration_seconds: Histogram,
    pub token_refresh_total: IntCounterVec,

    // Adaptive sort metrics
    pub sorts_stripped_total: IntCounterVec,

    // Post-planning physical rule failures (review 404 / #584). Labelled by
    // rule name; a non-zero rate means a plan-shape rule is silently falling
    // back to the previous plan (or, for fail-closed rules, aborting queries).
    pub plan_rule_failures_total: IntCounterVec,

    // Write path: orphan parquet files from cancelled/failed writes (COORD-06).
    // Labelled by op (ctas/insert/...) and cleanup outcome (deleted/leaked) so
    // operators can alert on `outcome="leaked"` accumulation in S3.
    pub write_orphan_files_total: IntCounterVec,

    // Write path: rewrite commits retried after losing an optimistic-concurrency
    // race, labelled by op (truncate / delete-cow / update-cow / merge-cow /
    // insert-overwrite / ctas-replace). A rising counter means concurrent
    // writers — another session's DML or the compaction scheduler — are
    // contending on the same table (architecture review 506).
    pub write_commit_retries_total: IntCounterVec,

    // Write path: Puffin NDV sidecar outcomes per commit shape (architecture
    // review 512). `op` is insert / rewrite / row_delta; `outcome` is
    // registered, skipped_* (no previous statistics, already present, no
    // snapshot), write_failed or commit_failed. Statistics that silently
    // disappear after a DELETE or a compaction used to leave only a warn log.
    pub puffin_sidecar_total: IntCounterVec,

    // Catalog (Polaris) roundtrip + circuit breaker state
    pub catalog_request_duration_seconds: HistogramVec,
    /// Wall time of one Iceberg manifest walk (manifest list + every
    /// manifest decoded into `DataFile`s) feeding table statistics and
    /// file pruning. Labelled `outcome` = `ok` | `err`; a `cache_hit`
    /// outcome records the (near-zero) cost of serving the walk from the
    /// per-snapshot cache so hit/miss ratios are readable from one series
    /// (architecture review 308).
    pub catalog_manifest_walk_seconds: HistogramVec,
    /// Labelled by catalog (`circuit` = configured endpoint), never by token.
    pub catalog_circuit_breaker_state: GaugeVec,
    /// Count of open per-session breakers per catalog; the aggregate that
    /// replaced the per-fingerprint series.
    pub catalog_circuit_breakers_open: GaugeVec,

    // Policy backend (OPA / Cedar) roundtrip + cache
    pub policy_resolve_duration_seconds: HistogramVec,
    pub policy_cache_hits_total: IntCounterVec,
    pub policy_cache_misses_total: IntCounterVec,
    pub policy_circuit_breaker_state: GaugeVec,
    /// Group-only Ranger policy items (groups set, no users/roles) observed on
    /// bundle download. These never apply unless `groups_claim` is set.
    pub ranger_group_only_items: IntCounter,

    /// `sqe_tag_projection_failures_total{op}` (#935): Ranger tag-store
    /// calls of the tag projector that failed (`op` is `write` or `read`),
    /// and tags SQE could not read on table load (`op` is `source`), which
    /// leave what Ranger holds as it is.
    pub tag_projection_failures_total: IntCounterVec,

    /// Audit events dropped because the writer queue was full or a sink write
    /// failed. Label `reason` is `queue_full`, `io`, or `writer_gone`.
    pub audit_events_dropped_total: IntCounterVec,

    // Audit export (OTLP shipper) metrics
    pub audit_export_records_total: IntCounterVec,
    pub audit_export_batch_failures_total: IntCounter,
    pub audit_export_spool_lag_bytes: Gauge,
    pub audit_export_cursor_seq: Gauge,
    pub audit_export_last_success_timestamp: Gauge,
    pub audit_export_spool_dropped_records_total: IntCounter,

    // Dashboard auth metrics
    /// Anonymous dashboard denial counter -- incremented instead of writing an
    /// audit line when no bearer token is present (Unauthorized). Prevents
    /// health-port probe flood from polluting the audit spool and SIEM.
    pub dashboard_auth_anonymous_denied_total: IntCounter,
    /// Auth-success counter for dashboard requests. Incremented on EVERY
    /// successful admin bearer check, including within-window deduplicated
    /// requests that do not write an audit line. This keeps access observable
    /// in Prometheus even when the audit-coalesce window suppresses the line.
    pub dashboard_auth_success_total: IntCounter,

    // Maintenance / advisory auto-compaction scheduler (Phase 4a, Task 5).
    // Per-table gauges are keyed by fully-qualified `ns.table`; this is a
    // deliberate high-cardinality label (one series per opted-in table).
    // Acceptable at Phase 4a's opt-in scale; revisit if the opted-in table
    // count grows into the thousands.
    /// Live data files below `target_file_size_bytes`, by table.
    pub table_small_files: GaugeVec,
    /// Live delete files (position + equality), by table.
    pub table_delete_files: GaugeVec,
    /// Live data files, by table.
    pub table_data_files: GaugeVec,
    /// Manifests in the current snapshot (data and delete), by table.
    pub table_manifests: GaugeVec,
    /// Bytes covered by the pure bin-pack eligible groups, by table.
    pub maintenance_est_rewrite_bytes: GaugeVec,
    /// Advisory tick loop failures (a whole tick erroring out, not a
    /// per-table analysis failure -- those are caught and logged, not
    /// counted here, so one bad table never inflates this counter).
    pub maintenance_tick_errors: IntCounter,
    /// Active-mode compaction jobs, by terminal status
    /// (`success`/`failed`/`skipped`). One increment per opted-in, due
    /// table the active scheduler considered in a tick (Phase 4b).
    pub maintenance_job_total: IntCounterVec,
    /// Bytes written by active-mode compaction's output files, summed
    /// across all successful jobs (Phase 4b). Never incremented for
    /// `failed`/`skipped` jobs, which write nothing.
    pub maintenance_bytes_rewritten_total: IntCounter,
    /// Active-mode jobs skipped, by specific reason (Phase 4c Task 5).
    /// Deliberately separate from `maintenance_job_total{status="skipped"}`
    /// (which fires for every skip cause, including "no eligible compaction
    /// debt"): this one is keyed by `reason` so an operator can alert on
    /// `reason="insufficient_workers"` -- `distribution.mode = "require"`
    /// with the fleet below `min_workers` -- specifically, without that
    /// signal being drowned out by routine no-debt skips.
    pub maintenance_skipped_total: IntCounterVec,
    /// Active-mode table-ticks that observed another coordinator's live
    /// `catalog` lease and skipped compacting this tick (Phase 4d Task 3).
    /// Routine under multi-coordinator deployments -- NOT a
    /// `sqe_maintenance_job_total{status="skipped"}` sample (no job was even
    /// attempted, so there is nothing to log as a job), just a signal an
    /// operator can use to confirm the lease is doing its job (avoiding
    /// redundant rewrites) rather than every coordinator racing every tick.
    pub maintenance_lease_skipped_total: IntCounter,

    // Explicit transactions (#824).
    /// Transactions open on this coordinator: ran at least one statement,
    /// not yet committed or rolled back.
    pub transactions_open: IntGauge,
    /// Transactions that ended, by `outcome`: `committed`, `rolled_back`,
    /// `conflict`, `idle_timeout`, `session_ended`, `shutdown`.
    pub transactions_ended_total: IntCounterVec,
    /// Seconds from a transaction's first statement to its end.
    pub transaction_duration_seconds: Histogram,
    /// Statements refused because their transaction id belongs to another
    /// coordinator or to this one before a restart.
    pub transaction_not_found_total: IntCounter,
    /// Transaction branches a ROLLBACK or abort could not drop. The branch
    /// holds no visible data; `DROP BRANCH` removes it.
    pub transaction_branch_drop_failures_total: IntCounter,
}

impl MetricsRegistry {
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        let query_count = register_counter_vec(
            &registry,
            "sqe_query_count_total",
            "Total queries executed",
            &["status", "statement_type", "error_code"],
        )?;

        let query_duration = register_histogram_vec(
            &registry,
            HistogramOpts::new("sqe_query_duration_seconds", "Query execution duration").buckets(
                vec![0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0],
            ),
            &["statement_type"],
        )?;

        let rows_returned = register_counter(
            &registry,
            "sqe_rows_returned_total",
            "Total rows returned across all queries",
        )?;

        let active_queries =
            register_int_gauge(&registry, "sqe_active_queries", "Number of active queries")?;
        let idle_seconds = register_int_gauge(
            &registry,
            "sqe_idle_seconds",
            "Seconds since the last statement finished; 0 while one runs",
        )?;
        let admission_queue_length = register_int_gauge(
            &registry,
            "sqe_admission_queue_length",
            "Statements waiting in the admission queue for a global slot",
        )?;
        let admission_queue_wait_seconds = register_histogram_vec(
            &registry,
            HistogramOpts::new(
                "sqe_admission_queue_wait_seconds",
                "Seconds a statement waited in the admission queue, by outcome",
            )
            .buckets(vec![
                0.01, 0.05, 0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0,
            ]),
            &["outcome"],
        )?;

        let active_sessions = register_int_gauge(
            &registry,
            "sqe_active_sessions",
            "Number of active sessions",
        )?;

        let healthy_workers = register_int_gauge(
            &registry,
            "sqe_healthy_workers",
            "Number of healthy workers",
        )?;

        let cache_hits = register_counter(&registry, "sqe_cache_hits_total", "Total cache hits")?;
        let cache_misses =
            register_counter(&registry, "sqe_cache_misses_total", "Total cache misses")?;
        let cache_invalidations = register_counter(
            &registry,
            "sqe_cache_invalidations_total",
            "Total cache invalidations",
        )?;
        let cache_size_bytes = register_gauge(
            &registry,
            "sqe_cache_size_bytes",
            "Current cache memory usage in bytes",
        )?;
        let cache_entries = register_gauge(
            &registry,
            "sqe_cache_entries",
            "Current number of cached entries",
        )?;

        let scheduler_decisions = register_int_counter_vec(
            &registry,
            "sqe_scheduler_decisions_total",
            "Scheduling decisions by type and reason (local + distributed = decisions taken)",
            &["decision", "reason"],
        )?;

        let worker_fragment_failures_total = register_int_counter_vec(
            &registry,
            "sqe_worker_fragment_failures_total",
            "Distributed scan fragments that failed, by worker fault kind",
            &["fault"],
        )?;

        let worker_reported_memory_limit_bytes = register_int_gauge_vec(
            &registry,
            "sqe_worker_reported_memory_limit_bytes",
            "Memory pool limit a worker reported in its heartbeat",
            &["worker"],
        )?;
        let worker_reported_scan_budget_free_bytes = register_int_gauge_vec(
            &registry,
            "sqe_worker_reported_scan_budget_free_bytes",
            "Scan admission budget a worker reported as free in its heartbeat",
            &["worker"],
        )?;
        let worker_reported_spill_free_bytes = register_int_gauge_vec(
            &registry,
            "sqe_worker_reported_spill_free_bytes",
            "Free spill volume bytes a worker reported in its heartbeat",
            &["worker"],
        )?;
        let worker_reported_inflight_scans = register_int_gauge_vec(
            &registry,
            "sqe_worker_reported_inflight_scans",
            "Scans a worker reported as executing in its heartbeat",
            &["worker"],
        )?;

        let scheduler_task_count = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_scheduler_task_count",
                "Number of tasks per distributed query",
            )
            // Byte-range morsels put SF10 scans well past 100 tasks (#809).
            .buckets(vec![
                1.0, 2.0, 3.0, 5.0, 10.0, 20.0, 50.0, 100.0, 200.0, 500.0, 1000.0, 2000.0, 5000.0,
                10000.0,
            ]),
        )?;

        let scheduler_task_size_mb = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_scheduler_task_size_mb",
                "Size of individual scan tasks in MB",
            )
            .buckets(vec![1.0, 10.0, 50.0, 100.0, 256.0, 512.0, 1024.0, 5120.0]),
        )?;

        let scheduler_stragglers = register_int_counter(
            &registry,
            "sqe_scheduler_stragglers_total",
            "Number of straggler fragments detected",
        )?;

        // #809: ScanTask ticket cost. The byte buckets end at the 16 MiB
        // default gRPC message ceiling the ticket must fit under.
        let scan_ticket_bytes = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_scan_ticket_bytes",
                "Size of each encoded ScanTask ticket sent to a worker, in bytes",
            )
            .buckets(vec![
                1024.0,
                4096.0,
                16384.0,
                65536.0,
                262_144.0,
                1_048_576.0,
                4_194_304.0,
                8_388_608.0,
                16_777_216.0,
            ]),
        )?;
        let ticket_seconds_buckets = vec![
            0.000_01, 0.000_05, 0.000_1, 0.000_5, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0,
        ];
        let scan_ticket_encode_seconds = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_scan_ticket_encode_seconds",
                "Coordinator time to serialize one ScanTask ticket, in seconds",
            )
            .buckets(ticket_seconds_buckets.clone()),
        )?;
        let scan_ticket_dynamic_filter_seconds = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_scan_ticket_dynamic_filter_seconds",
                "Coordinator time per partition to AND dynamic filters into the ticket \
                 predicate and re-serialize it, in seconds",
            )
            .buckets(ticket_seconds_buckets),
        )?;

        let footer_cache_hits = register_counter(
            &registry,
            "sqe_footer_cache_hits_total",
            "Total Parquet footer cache hits",
        )?;

        let footer_cache_misses = register_counter(
            &registry,
            "sqe_footer_cache_misses_total",
            "Total Parquet footer cache misses",
        )?;

        let footer_cache_size_bytes = register_gauge(
            &registry,
            "sqe_footer_cache_size_bytes",
            "Current estimated size of Parquet footer cache in bytes",
        )?;

        let coordinator_memory_used_bytes = register_gauge(
            &registry,
            "sqe_coordinator_memory_used_bytes",
            "Current coordinator DataFusion memory pool usage in bytes",
        )?;

        let coordinator_memory_limit_bytes = register_gauge(
            &registry,
            "sqe_coordinator_memory_limit_bytes",
            "Coordinator DataFusion memory pool limit in bytes",
        )?;

        let coordinator_rss_bytes = register_gauge(
            &registry,
            "sqe_coordinator_rss_bytes",
            "Coordinator process resident set size in bytes",
        )?;

        let coordinator_memory_pressure = register_gauge(
            &registry,
            "sqe_coordinator_memory_pressure",
            "Coordinator memory pressure level (0=green, 1=yellow, 2=orange, 3=red)",
        )?;

        // Spill metrics
        let sort_spill_count = register_counter(
            &registry,
            "sqe_sort_spill_count_total",
            "Number of sort spill events",
        )?;

        let sort_spill_bytes = register_counter(
            &registry,
            "sqe_sort_spill_bytes_total",
            "Bytes spilled for sorts",
        )?;

        let join_spill_count = register_counter(
            &registry,
            "sqe_join_spill_count_total",
            "Join spill events (SortMergeJoin)",
        )?;

        let join_spill_bytes = register_counter(
            &registry,
            "sqe_join_spill_bytes_total",
            "Bytes spilled for joins",
        )?;

        let join_fallback_total = register_int_counter_vec(
            &registry,
            "sqe_join_fallback_total",
            "Read queries re-planned with sort-merge joins after running out of query memory",
            &["outcome"],
        )?;

        let join_fallback_wasted_seconds = register_counter(
            &registry,
            "sqe_join_fallback_wasted_seconds_total",
            "Wall time spent in hash-join attempts abandoned for the sort-merge fallback",
        )?;

        // Late materialization metrics
        let late_mat_bytes_predicate = register_counter(
            &registry,
            "sqe_late_mat_bytes_predicate_total",
            "Bytes read for predicate evaluation",
        )?;

        let late_mat_bytes_projection = register_counter(
            &registry,
            "sqe_late_mat_bytes_projection_total",
            "Bytes read for projection",
        )?;

        let late_mat_selectivity = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_late_mat_selectivity",
                "Late materialization selectivity (rows surviving / total rows)",
            )
            .buckets(vec![0.01, 0.05, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 1.0]),
        )?;

        // Pruning metrics
        let files_pruned_minmax = register_counter(
            &registry,
            "sqe_files_pruned_minmax_total",
            "Files skipped by min/max pruning",
        )?;

        let files_pruned_bloom = register_counter(
            &registry,
            "sqe_files_pruned_bloom_total",
            "Files skipped by bloom filter",
        )?;

        let pages_pruned_index = register_counter(
            &registry,
            "sqe_pages_pruned_index_total",
            "Pages skipped by page index",
        )?;

        let scan_files_total = register_int_counter_vec(
            &registry,
            "sqe_scan_files_total",
            "Iceberg scan files by outcome",
            &["outcome"],
        )?;
        let scan_bytes_total = register_int_counter_vec(
            &registry,
            "sqe_scan_bytes_total",
            "Iceberg scan bytes by stage",
            &["stage"],
        )?;
        let scan_rows_total = register_int_counter_vec(
            &registry,
            "sqe_scan_rows_total",
            "Iceberg scan rows by stage",
            &["stage"],
        )?;
        let scan_row_groups_pruned_total = register_int_counter(
            &registry,
            "sqe_scan_row_groups_pruned_total",
            "Iceberg row groups pruned by bloom filters and shredded variant statistics",
        )?;

        // Latency
        let time_to_first_row = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_time_to_first_row_seconds",
                "Time from query submit to first result row",
            )
            .buckets(vec![0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0]),
        )?;

        // S3 I/O metrics
        let s3_requests_total = register_int_counter_vec(
            &registry,
            "sqe_s3_requests_total",
            "Total S3 requests by operation and status",
            &["operation", "status"],
        )?;

        let s3_bytes_read_total = register_int_counter(
            &registry,
            "sqe_s3_bytes_read_total",
            "Total bytes fetched from S3",
        )?;

        let s3_bytes_written_total = register_int_counter(
            &registry,
            "sqe_s3_bytes_written_total",
            "Total bytes written to S3",
        )?;

        let s3_request_duration_seconds = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_s3_request_duration_seconds",
                "S3 request latency in seconds",
            )
            .buckets(vec![
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
            ]),
        )?;

        // Auth metrics
        let auth_attempts_total = register_int_counter_vec(
            &registry,
            "sqe_auth_attempts_total",
            "Total authentication attempts by provider and status",
            &["provider", "status"],
        )?;

        let auth_duration_seconds = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_auth_duration_seconds",
                "Authentication handshake latency in seconds",
            )
            .buckets(vec![0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0]),
        )?;

        let token_refresh_total = register_int_counter_vec(
            &registry,
            "sqe_token_refresh_total",
            "Total token refresh attempts by status",
            &["status"],
        )?;

        // Adaptive sort stripping metric
        let sorts_stripped_total = register_int_counter_vec(
            &registry,
            "sqe_sorts_stripped_total",
            "Total sort operations stripped by adaptive sort rule",
            &["mode", "reason"],
        )?;

        let plan_rule_failures_total = register_int_counter_vec(
            &registry,
            "sqe_plan_rule_failures_total",
            "Post-planning physical rule failures, by rule name",
            &["rule"],
        )?;

        let catalog_request_duration_seconds = register_histogram_vec(
            &registry,
            HistogramOpts::new(
                "sqe_catalog_request_duration_seconds",
                "Catalog (Polaris REST) roundtrip latency in seconds",
            )
            .buckets(vec![
                0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
            ]),
            &["op", "status"],
        )?;

        let catalog_manifest_walk_seconds = register_histogram_vec(
            &registry,
            HistogramOpts::new(
                "sqe_catalog_manifest_walk_seconds",
                "Iceberg manifest walk (manifest list + manifests decoded to DataFiles) \
                 wall time in seconds, per table snapshot",
            )
            .buckets(vec![
                0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
            ]),
            &["outcome"],
        )?;

        // `circuit` is the configured catalog endpoint (or warehouse), one
        // value per configured catalog. It must never carry a per-token
        // breaker name: that grew a series per login (review 301).
        let catalog_circuit_breaker_state = register_gauge_vec(
            &registry,
            "sqe_catalog_circuit_breaker_state",
            "Worst catalog circuit breaker state across sessions on the catalog \
             (0=closed, 1=half_open, 2=open)",
            &["circuit"],
        )?;
        let catalog_circuit_breakers_open = register_gauge_vec(
            &registry,
            "sqe_catalog_circuit_breakers_open",
            "Number of per-session catalog circuit breakers currently open on the catalog",
            &["circuit"],
        )?;

        let policy_resolve_duration_seconds = register_histogram_vec(
            &registry,
            HistogramOpts::new(
                "sqe_policy_resolve_duration_seconds",
                "Policy backend (OPA / Cedar) resolve latency in seconds",
            )
            .buckets(vec![
                0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
            ]),
            &["backend", "status"],
        )?;

        let policy_cache_hits_total = register_int_counter_vec(
            &registry,
            "sqe_policy_cache_hits_total",
            "Policy backend cache hits by backend",
            &["backend"],
        )?;

        let policy_cache_misses_total = register_int_counter_vec(
            &registry,
            "sqe_policy_cache_misses_total",
            "Policy backend cache misses by backend",
            &["backend"],
        )?;

        let policy_circuit_breaker_state = register_gauge_vec(
            &registry,
            "sqe_policy_circuit_breaker_state",
            "Policy backend circuit breaker state (0=closed, 1=half_open, 2=open)",
            &["backend"],
        )?;

        let ranger_group_only_items = register_int_counter(
            &registry,
            "sqe_ranger_group_only_items",
            "Group-only Ranger policy items (no users/roles) seen on bundle download. \
             These never apply unless groups_claim is set on the auth provider.",
        )?;

        let tag_projection_failures_total = register_int_counter_vec(
            &registry,
            "sqe_tag_projection_failures_total",
            "Ranger tag projection failures, by op (write, read, source)",
            &["op"],
        )?;

        let write_orphan_files_total = register_int_counter_vec(
            &registry,
            "sqe_write_orphan_files_total",
            "Orphan parquet files from cancelled/failed writes, by op and cleanup outcome",
            &["op", "outcome"],
        )?;

        let write_commit_retries_total = register_int_counter_vec(
            &registry,
            "sqe_write_commit_retries_total",
            "Rewrite commits retried after an optimistic-concurrency conflict, by op",
            &["op"],
        )?;

        let puffin_sidecar_total = register_int_counter_vec(
            &registry,
            "sqe_puffin_sidecar_total",
            "Puffin NDV sidecar emissions by commit shape (insert/rewrite/row_delta) and outcome",
            &["op", "outcome"],
        )?;

        let audit_events_dropped_total = register_int_counter_vec(
            &registry,
            "sqe_audit_events_dropped_total",
            "Audit events dropped because the writer queue was full, the writer died, or a sink write failed",
            &["reason"],
        )?;

        // Audit export (OTLP shipper) metrics
        let audit_export_records_total = register_int_counter_vec(
            &registry,
            "sqe_audit_export_records_total",
            "Total audit records shipped by status (success or failure)",
            &["status"],
        )?;

        let audit_export_batch_failures_total = register_int_counter(
            &registry,
            "sqe_audit_export_batch_failures_total",
            "Total failed audit export batch attempts",
        )?;

        let audit_export_spool_lag_bytes = register_gauge(
            &registry,
            "sqe_audit_export_spool_lag_bytes",
            "Bytes in the audit spool not yet shipped (file size minus committed offset)",
        )?;

        let audit_export_cursor_seq = register_gauge(
            &registry,
            "sqe_audit_export_cursor_seq",
            "Sequence number of the last successfully acked audit export record",
        )?;

        let audit_export_last_success_timestamp = register_gauge(
            &registry,
            "sqe_audit_export_last_success_timestamp",
            "Unix timestamp (seconds) of the last successful audit export batch",
        )?;

        let audit_export_spool_dropped_records_total = register_int_counter(
            &registry,
            "sqe_audit_export_spool_dropped_records_total",
            "Unshipped audit records dropped from the export spool to hold it under max_spool_bytes (the native audit log keeps them)",
        )?;

        let dashboard_auth_anonymous_denied_total = register_int_counter(
            &registry,
            "sqe_dashboard_auth_anonymous_denied_total",
            "Anonymous dashboard access denials (no bearer token / invalid scheme). \
             These are NOT written to the audit spool.",
        )?;

        let dashboard_auth_success_total = register_int_counter(
            &registry,
            "sqe_dashboard_auth_success_total",
            "Successful admin bearer authentications for dashboard requests. \
             Incremented on every success, including within-window deduplicated \
             requests that do not write an audit line.",
        )?;

        // Maintenance / advisory auto-compaction scheduler (Phase 4a, Task 5)
        let table_small_files = register_gauge_vec(
            &registry,
            "sqe_table_small_files",
            "Live data files below the target compaction file size, by table",
            &["table"],
        )?;

        let table_delete_files = register_gauge_vec(
            &registry,
            "sqe_table_delete_files",
            "Live delete files (position + equality), by table",
            &["table"],
        )?;

        let table_data_files = register_gauge_vec(
            &registry,
            "sqe_table_data_files",
            "Live data files, by table",
            &["table"],
        )?;

        let table_manifests = register_gauge_vec(
            &registry,
            "sqe_table_manifests",
            "Manifests in the current snapshot (data and delete), by table",
            &["table"],
        )?;

        let maintenance_est_rewrite_bytes = register_gauge_vec(
            &registry,
            "sqe_maintenance_est_rewrite_bytes",
            "Bytes covered by pure bin-pack eligible compaction groups, by table",
            &["table"],
        )?;

        let maintenance_tick_errors = register_int_counter(
            &registry,
            "sqe_maintenance_tick_errors_total",
            "Advisory/active scheduler tick failures (whole-tick errors, not per-table)",
        )?;

        // Phase 4b active-mode autonomous compaction.
        let maintenance_job_total = register_int_counter_vec(
            &registry,
            "sqe_maintenance_job_total",
            "Active-mode compaction jobs, by terminal status (success/failed/skipped)",
            &["status"],
        )?;

        let maintenance_bytes_rewritten_total = register_int_counter(
            &registry,
            "sqe_maintenance_bytes_rewritten_total",
            "Bytes written by active-mode compaction's output files, summed across successful jobs",
        )?;

        // Phase 4c Task 5: `distribution.mode` routing.
        let maintenance_skipped_total = register_int_counter_vec(
            &registry,
            "sqe_maintenance_skipped_total",
            "Active-mode compaction jobs skipped, by specific reason (e.g. insufficient_workers)",
            &["reason"],
        )?;

        // Phase 4d Task 3: catalog lease wiring.
        let maintenance_lease_skipped_total = register_int_counter(
            &registry,
            "sqe_maintenance_lease_skipped_total",
            "Active-mode table-ticks skipped because another coordinator holds the catalog lease",
        )?;

        // #824: explicit transactions.
        let transactions_open = register_int_gauge(
            &registry,
            "sqe_transactions_open",
            "Explicit transactions open on this coordinator",
        )?;
        let transactions_ended_total = register_int_counter_vec(
            &registry,
            "sqe_transactions_ended_total",
            "Explicit transactions that ended, by outcome",
            &["outcome"],
        )?;
        let transaction_duration_seconds = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_transaction_duration_seconds",
                "Seconds from a transaction's first statement to its end",
            )
            .buckets(vec![
                0.1, 0.5, 1.0, 5.0, 15.0, 60.0, 300.0, 900.0, 1800.0, 3600.0,
            ]),
        )?;
        let transaction_not_found_total = register_int_counter(
            &registry,
            "sqe_transaction_not_found_total",
            "Statements refused because their transaction is not on this coordinator",
        )?;
        let transaction_branch_drop_failures_total = register_int_counter(
            &registry,
            "sqe_transaction_branch_drop_failures_total",
            "Transaction branches a rollback or abort could not drop",
        )?;

        Ok(Self {
            registry,
            query_count,
            query_duration,
            rows_returned,
            active_queries,
            idle_seconds,
            admission_queue_length,
            admission_queue_wait_seconds,
            active_sessions,
            healthy_workers,
            cache_hits,
            cache_misses,
            cache_invalidations,
            cache_size_bytes,
            cache_entries,
            scheduler_decisions,
            scheduler_task_count,
            scheduler_task_size_mb,
            scheduler_stragglers,
            scan_ticket_bytes,
            scan_ticket_encode_seconds,
            scan_ticket_dynamic_filter_seconds,
            worker_fragment_failures_total,
            worker_reported_memory_limit_bytes,
            worker_reported_scan_budget_free_bytes,
            worker_reported_spill_free_bytes,
            worker_reported_inflight_scans,
            footer_cache_hits,
            footer_cache_misses,
            footer_cache_size_bytes,
            coordinator_memory_used_bytes,
            coordinator_memory_limit_bytes,
            coordinator_memory_pressure,
            coordinator_rss_bytes,
            sort_spill_count,
            sort_spill_bytes,
            join_spill_count,
            join_spill_bytes,
            join_fallback_total,
            join_fallback_wasted_seconds,
            late_mat_bytes_predicate,
            late_mat_bytes_projection,
            late_mat_selectivity,
            files_pruned_minmax,
            files_pruned_bloom,
            pages_pruned_index,
            scan_files_total,
            scan_bytes_total,
            scan_rows_total,
            scan_row_groups_pruned_total,
            time_to_first_row,
            s3_requests_total,
            s3_bytes_read_total,
            s3_bytes_written_total,
            s3_request_duration_seconds,
            auth_attempts_total,
            auth_duration_seconds,
            token_refresh_total,
            sorts_stripped_total,
            plan_rule_failures_total,
            catalog_request_duration_seconds,
            catalog_manifest_walk_seconds,
            catalog_circuit_breaker_state,
            catalog_circuit_breakers_open,
            policy_resolve_duration_seconds,
            policy_cache_hits_total,
            policy_cache_misses_total,
            policy_circuit_breaker_state,
            ranger_group_only_items,
            tag_projection_failures_total,
            write_orphan_files_total,
            write_commit_retries_total,
            puffin_sidecar_total,
            audit_events_dropped_total,
            audit_export_records_total,
            audit_export_batch_failures_total,
            audit_export_spool_lag_bytes,
            audit_export_cursor_seq,
            audit_export_last_success_timestamp,
            audit_export_spool_dropped_records_total,
            dashboard_auth_anonymous_denied_total,
            dashboard_auth_success_total,
            table_small_files,
            table_delete_files,
            table_data_files,
            table_manifests,
            maintenance_est_rewrite_bytes,
            maintenance_tick_errors,
            maintenance_job_total,
            maintenance_bytes_rewritten_total,
            maintenance_skipped_total,
            maintenance_lease_skipped_total,
            transactions_open,
            transactions_ended_total,
            transaction_duration_seconds,
            transaction_not_found_total,
            transaction_branch_drop_failures_total,
        })
    }
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new().expect("metrics registry must initialize at startup")
    }
}

impl std::fmt::Debug for MetricsRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetricsRegistry").finish_non_exhaustive()
    }
}

impl HasRegistry for MetricsRegistry {
    fn prometheus_registry(&self) -> &Registry {
        &self.registry
    }
}

// ---------------------------------------------------------------------------
// Worker metrics
// ---------------------------------------------------------------------------

/// Metrics registry for SQE workers.
///
/// Tracks per-worker counters for fragments executed, rows scanned, bytes read,
/// fragment durations, and the Phase 0 memory-boundary gauges used by the
/// bounded-memory / spill rollout (`docs/superpowers/plans/2026-07-25-bounded-memory-spill-execution.md`).
///
/// Resident-byte gauges are ownership-based: they report bytes held *now*, not
/// cumulative bytes processed. Phase 0 instruments the existing (incorrect)
/// cumulative scan reservation so the red gates have a visible signal; Phase 1
/// rewires them to true ownership accounting via `ByteBudget`.
#[derive(Clone)]
pub struct WorkerMetricsRegistry {
    pub registry: Registry,
    /// Total number of scan fragments executed by this worker.
    pub fragments_executed: Counter,
    /// Total rows scanned across all fragments.
    pub rows_scanned: Counter,
    /// Total bytes read from storage across all fragments.
    pub bytes_read: Counter,
    /// Histogram of per-fragment execution time in seconds.
    pub fragment_duration: Histogram,

    // ── Phase 0 memory-boundary gauges / counters ─────────────────────────
    /// Compressed fetch buffers currently resident in the worker scan path.
    pub scan_fetch_resident_bytes: Gauge,
    /// Decoded Arrow batches currently charged against the scan reservation.
    pub scan_decode_resident_bytes: Gauge,
    /// Decoded batches sitting in the scan mpsc queue awaiting consumption.
    pub scan_queue_resident_bytes: Gauge,
    /// Arrow batches currently held by the Flight encoder (pre-send).
    pub flight_encode_resident_bytes: Gauge,
    /// Encoded FlightData currently in flight / awaiting gRPC release.
    pub flight_inflight_bytes: Gauge,
    /// Operator-owned temporary state currently tracked (joins/aggs/sorts).
    pub operator_resident_bytes: Gauge,
    /// Total spill bytes written by this worker (all operators/exchanges).
    pub spill_bytes_written: Counter,
    /// Total spill bytes read by this worker.
    pub spill_bytes_read: Counter,
    /// Number of live spill files/segments.
    pub spill_files: Gauge,
    /// Spill failures (quota, I/O, corruption) by this worker.
    pub spill_failures: Counter,
    /// Seconds spent blocked on memory admission / backpressure.
    pub memory_backpressure_seconds: Counter,
}

impl WorkerMetricsRegistry {
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        let fragments_executed = register_counter(
            &registry,
            "sqe_worker_fragments_executed_total",
            "Total number of scan fragments executed",
        )?;

        let rows_scanned = register_counter(
            &registry,
            "sqe_worker_rows_scanned_total",
            "Total rows scanned across all fragments",
        )?;

        let bytes_read = register_counter(
            &registry,
            "sqe_worker_bytes_read_total",
            "Total bytes read from storage",
        )?;

        let fragment_duration = register_histogram(
            &registry,
            HistogramOpts::new(
                "sqe_worker_fragment_duration_seconds",
                "Per-fragment execution time",
            )
            .buckets(vec![
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0,
            ]),
        )?;

        let scan_fetch_resident_bytes = register_gauge(
            &registry,
            "sqe_worker_scan_fetch_resident_bytes",
            "Compressed scan fetch buffers currently resident in the worker",
        )?;
        let scan_decode_resident_bytes = register_gauge(
            &registry,
            "sqe_worker_scan_decode_resident_bytes",
            "Decoded Arrow batches currently charged to the scan memory reservation",
        )?;
        let scan_queue_resident_bytes = register_gauge(
            &registry,
            "sqe_worker_scan_queue_resident_bytes",
            "Decoded batches sitting in the scan queue awaiting consumption",
        )?;
        let flight_encode_resident_bytes = register_gauge(
            &registry,
            "sqe_worker_flight_encode_resident_bytes",
            "Arrow batches currently held by the Flight encoder",
        )?;
        let flight_inflight_bytes = register_gauge(
            &registry,
            "sqe_worker_flight_inflight_bytes",
            "Encoded FlightData currently in flight awaiting gRPC release",
        )?;
        let operator_resident_bytes = register_gauge(
            &registry,
            "sqe_worker_operator_resident_bytes",
            "Operator temporary state currently tracked by the worker",
        )?;
        let spill_bytes_written = register_counter(
            &registry,
            "sqe_worker_spill_bytes_written_total",
            "Total spill bytes written by this worker",
        )?;
        let spill_bytes_read = register_counter(
            &registry,
            "sqe_worker_spill_bytes_read_total",
            "Total spill bytes read by this worker",
        )?;
        let spill_files = register_gauge(
            &registry,
            "sqe_worker_spill_files",
            "Number of live spill files or segments on this worker",
        )?;
        let spill_failures = register_counter(
            &registry,
            "sqe_worker_spill_failures_total",
            "Spill failures (quota, I/O, corruption) on this worker",
        )?;
        let memory_backpressure_seconds = register_counter(
            &registry,
            "sqe_worker_memory_backpressure_seconds_total",
            "Seconds spent blocked on memory admission or backpressure",
        )?;

        Ok(Self {
            registry,
            fragments_executed,
            rows_scanned,
            bytes_read,
            fragment_duration,
            scan_fetch_resident_bytes,
            scan_decode_resident_bytes,
            scan_queue_resident_bytes,
            flight_encode_resident_bytes,
            flight_inflight_bytes,
            operator_resident_bytes,
            spill_bytes_written,
            spill_bytes_read,
            spill_files,
            spill_failures,
            memory_backpressure_seconds,
        })
    }
}

impl Default for WorkerMetricsRegistry {
    fn default() -> Self {
        Self::new().expect("worker metrics registry must initialize at startup")
    }
}

impl HasRegistry for WorkerMetricsRegistry {
    fn prometheus_registry(&self) -> &Registry {
        &self.registry
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Coordinator MetricsRegistry tests ────────────────────────

    #[test]
    fn test_metrics_registry_creation() {
        let metrics = MetricsRegistry::new().unwrap();
        // Touch each metric so Prometheus includes it in gather()
        metrics
            .query_count
            .with_label_values(&["success", "query", ""])
            .inc_by(0.0);
        metrics
            .query_duration
            .with_label_values(&["query"])
            .observe(0.0);
        metrics.rows_returned.inc_by(0.0);
        metrics.active_sessions.set(0);
        metrics.active_queries.set(0);
        metrics.healthy_workers.set(0);
        metrics.cache_hits.inc_by(0.0);
        metrics.cache_misses.inc_by(0.0);
        metrics.cache_invalidations.inc_by(0.0);
        metrics.cache_size_bytes.set(0.0);
        metrics.cache_entries.set(0.0);
        metrics
            .scheduler_decisions
            .with_label_values(&["local", "below_file_threshold"])
            .inc_by(0);
        metrics
            .worker_fragment_failures_total
            .with_label_values(&["worker_internal"])
            .inc_by(0);
        metrics
            .worker_reported_memory_limit_bytes
            .with_label_values(&["http://w1:50052"])
            .set(0);
        metrics.scheduler_task_count.observe(0.0);
        metrics.scheduler_task_size_mb.observe(0.0);
        metrics.scheduler_stragglers.inc_by(0);
        metrics.scan_ticket_bytes.observe(0.0);
        metrics.scan_ticket_encode_seconds.observe(0.0);
        metrics.scan_ticket_dynamic_filter_seconds.observe(0.0);
        metrics.footer_cache_hits.inc_by(0.0);
        metrics.footer_cache_misses.inc_by(0.0);
        metrics.footer_cache_size_bytes.set(0.0);
        // New streaming execution metrics
        metrics.sort_spill_count.inc_by(0.0);
        metrics.sort_spill_bytes.inc_by(0.0);
        metrics.join_spill_count.inc_by(0.0);
        metrics.join_spill_bytes.inc_by(0.0);
        metrics
            .join_fallback_total
            .with_label_values(&["replanned"])
            .inc_by(0);
        metrics.join_fallback_wasted_seconds.inc_by(0.0);
        metrics.late_mat_bytes_predicate.inc_by(0.0);
        metrics.late_mat_bytes_projection.inc_by(0.0);
        metrics.late_mat_selectivity.observe(0.5);
        metrics.files_pruned_minmax.inc_by(0.0);
        metrics.files_pruned_bloom.inc_by(0.0);
        metrics.pages_pruned_index.inc_by(0.0);
        metrics
            .scan_files_total
            .with_label_values(&["planned"])
            .inc_by(0);
        metrics
            .scan_bytes_total
            .with_label_values(&["read"])
            .inc_by(0);
        metrics
            .scan_rows_total
            .with_label_values(&["output"])
            .inc_by(0);
        metrics.scan_row_groups_pruned_total.inc_by(0);
        metrics.time_to_first_row.observe(0.1);
        // S3 I/O metrics
        metrics
            .s3_requests_total
            .with_label_values(&["get", "success"])
            .inc_by(0);
        metrics.s3_bytes_read_total.inc_by(0);
        metrics.s3_bytes_written_total.inc_by(0);
        metrics.s3_request_duration_seconds.observe(0.01);
        // Auth metrics
        metrics
            .auth_attempts_total
            .with_label_values(&["oidc", "success"])
            .inc_by(0);
        metrics.auth_duration_seconds.observe(0.1);
        metrics
            .token_refresh_total
            .with_label_values(&["success"])
            .inc_by(0);
        // Adaptive sort metric
        metrics
            .sorts_stripped_total
            .with_label_values(&["adaptive", "memory_pressure"])
            .inc_by(0);
        // Write-path orphan cleanup (COORD-06)
        metrics
            .write_orphan_files_total
            .with_label_values(&["ctas", "leaked"])
            .inc_by(0);
        metrics.dashboard_auth_anonymous_denied_total.inc_by(0);
        // 17 original + 14 streaming + 7 new (S3 + auth) + 1 adaptive sort + 1 dashboard = 40 minimum
        assert!(metrics.registry.gather().len() >= 40);
    }

    #[test]
    fn test_scan_ticket_metrics_registered() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics.scan_ticket_bytes.observe(2048.0);
        metrics.scan_ticket_encode_seconds.observe(0.000_2);
        metrics.scan_ticket_dynamic_filter_seconds.observe(0.001);
        let names: Vec<String> = metrics
            .registry
            .gather()
            .iter()
            .map(|f| f.name().to_string())
            .collect();
        for name in [
            "sqe_scan_ticket_bytes",
            "sqe_scan_ticket_encode_seconds",
            "sqe_scan_ticket_dynamic_filter_seconds",
        ] {
            assert!(names.iter().any(|n| n == name), "{name} not registered");
        }
        // The byte buckets must reach the 16 MiB default message ceiling.
        let families = metrics.registry.gather();
        let bytes = families
            .iter()
            .find(|f| f.name() == "sqe_scan_ticket_bytes")
            .unwrap();
        let top = bytes.get_metric()[0]
            .get_histogram()
            .get_bucket()
            .iter()
            .map(|b| b.upper_bound())
            .fold(0.0_f64, f64::max);
        assert_eq!(top, 16_777_216.0);
    }

    #[test]
    fn test_write_commit_retries_total() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics
            .write_commit_retries_total
            .with_label_values(&["merge-cow"])
            .inc();
        metrics
            .write_commit_retries_total
            .with_label_values(&["merge-cow"])
            .inc();
        assert_eq!(
            metrics
                .write_commit_retries_total
                .with_label_values(&["merge-cow"])
                .get(),
            2
        );
        assert_eq!(
            metrics
                .write_commit_retries_total
                .with_label_values(&["truncate"])
                .get(),
            0
        );
    }

    #[test]
    fn test_puffin_sidecar_total() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics
            .puffin_sidecar_total
            .with_label_values(&["rewrite", "registered"])
            .inc();
        metrics
            .puffin_sidecar_total
            .with_label_values(&["insert", "commit_failed"])
            .inc_by(2);
        assert_eq!(
            metrics
                .puffin_sidecar_total
                .with_label_values(&["rewrite", "registered"])
                .get(),
            1
        );
        assert_eq!(
            metrics
                .puffin_sidecar_total
                .with_label_values(&["insert", "commit_failed"])
                .get(),
            2
        );
        assert_eq!(
            metrics
                .puffin_sidecar_total
                .with_label_values(&["row_delta", "registered"])
                .get(),
            0
        );
    }

    #[test]
    fn test_write_orphan_files_total() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics
            .write_orphan_files_total
            .with_label_values(&["insert", "leaked"])
            .inc_by(3);
        metrics
            .write_orphan_files_total
            .with_label_values(&["insert", "deleted"])
            .inc_by(5);
        assert_eq!(
            metrics
                .write_orphan_files_total
                .with_label_values(&["insert", "leaked"])
                .get(),
            3
        );
        assert_eq!(
            metrics
                .write_orphan_files_total
                .with_label_values(&["insert", "deleted"])
                .get(),
            5
        );
    }

    #[test]
    fn test_query_count_increment() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics
            .query_count
            .with_label_values(&["success", "query", ""])
            .inc();
        let count = metrics
            .query_count
            .with_label_values(&["success", "query", ""])
            .get();
        assert_eq!(count, 1.0);
    }

    #[test]
    fn test_query_duration_observe() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics
            .query_duration
            .with_label_values(&["query"])
            .observe(0.5);
        let count = metrics
            .query_duration
            .with_label_values(&["query"])
            .get_sample_count();
        assert_eq!(count, 1);
    }

    #[test]
    fn test_active_sessions_gauge() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics.active_sessions.inc();
        metrics.active_sessions.inc();
        assert_eq!(metrics.active_sessions.get(), 2);
        metrics.active_sessions.dec();
        assert_eq!(metrics.active_sessions.get(), 1);
    }

    #[test]
    fn test_spill_metrics() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics.sort_spill_count.inc_by(5.0);
        metrics.sort_spill_bytes.inc_by(1024.0);
        metrics.join_spill_count.inc_by(3.0);
        metrics.join_spill_bytes.inc_by(2048.0);
        assert_eq!(metrics.sort_spill_count.get(), 5.0);
        assert_eq!(metrics.sort_spill_bytes.get(), 1024.0);
        assert_eq!(metrics.join_spill_count.get(), 3.0);
        assert_eq!(metrics.join_spill_bytes.get(), 2048.0);
    }

    #[test]
    fn test_late_materialization_metrics() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics.late_mat_bytes_predicate.inc_by(500.0);
        metrics.late_mat_bytes_projection.inc_by(1500.0);
        assert_eq!(metrics.late_mat_bytes_predicate.get(), 500.0);
        assert_eq!(metrics.late_mat_bytes_projection.get(), 1500.0);

        metrics.late_mat_selectivity.observe(0.25);
        metrics.late_mat_selectivity.observe(0.75);
        assert_eq!(metrics.late_mat_selectivity.get_sample_count(), 2);
    }

    #[test]
    fn test_pruning_metrics() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics.files_pruned_minmax.inc_by(10.0);
        metrics.files_pruned_bloom.inc_by(5.0);
        metrics.pages_pruned_index.inc_by(20.0);
        assert_eq!(metrics.files_pruned_minmax.get(), 10.0);
        assert_eq!(metrics.files_pruned_bloom.get(), 5.0);
        assert_eq!(metrics.pages_pruned_index.get(), 20.0);
    }

    #[test]
    fn test_time_to_first_row_histogram() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics.time_to_first_row.observe(0.05);
        metrics.time_to_first_row.observe(0.5);
        metrics.time_to_first_row.observe(5.0);
        assert_eq!(metrics.time_to_first_row.get_sample_count(), 3);
        let sum = metrics.time_to_first_row.get_sample_sum();
        assert!((sum - 5.55).abs() < 1e-9);
    }

    #[test]
    fn test_s3_metrics() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics
            .s3_requests_total
            .with_label_values(&["get", "success"])
            .inc();
        metrics
            .s3_requests_total
            .with_label_values(&["get", "success"])
            .inc();
        metrics
            .s3_requests_total
            .with_label_values(&["put", "success"])
            .inc();
        metrics
            .s3_requests_total
            .with_label_values(&["get", "error"])
            .inc();
        assert_eq!(
            metrics
                .s3_requests_total
                .with_label_values(&["get", "success"])
                .get(),
            2
        );
        assert_eq!(
            metrics
                .s3_requests_total
                .with_label_values(&["put", "success"])
                .get(),
            1
        );
        assert_eq!(
            metrics
                .s3_requests_total
                .with_label_values(&["get", "error"])
                .get(),
            1
        );

        metrics.s3_bytes_read_total.inc_by(4096);
        metrics.s3_bytes_written_total.inc_by(2048);
        assert_eq!(metrics.s3_bytes_read_total.get(), 4096);
        assert_eq!(metrics.s3_bytes_written_total.get(), 2048);

        metrics.s3_request_duration_seconds.observe(0.05);
        metrics.s3_request_duration_seconds.observe(0.15);
        assert_eq!(metrics.s3_request_duration_seconds.get_sample_count(), 2);
    }

    #[test]
    fn test_auth_metrics() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics
            .auth_attempts_total
            .with_label_values(&["oidc", "success"])
            .inc();
        metrics
            .auth_attempts_total
            .with_label_values(&["oidc", "failed"])
            .inc();
        metrics
            .auth_attempts_total
            .with_label_values(&["bearer", "success"])
            .inc();
        assert_eq!(
            metrics
                .auth_attempts_total
                .with_label_values(&["oidc", "success"])
                .get(),
            1
        );
        assert_eq!(
            metrics
                .auth_attempts_total
                .with_label_values(&["oidc", "failed"])
                .get(),
            1
        );
        assert_eq!(
            metrics
                .auth_attempts_total
                .with_label_values(&["bearer", "success"])
                .get(),
            1
        );

        metrics.auth_duration_seconds.observe(0.25);
        metrics.auth_duration_seconds.observe(1.5);
        assert_eq!(metrics.auth_duration_seconds.get_sample_count(), 2);

        metrics
            .token_refresh_total
            .with_label_values(&["success"])
            .inc();
        metrics
            .token_refresh_total
            .with_label_values(&["failed"])
            .inc();
        assert_eq!(
            metrics
                .token_refresh_total
                .with_label_values(&["success"])
                .get(),
            1
        );
        assert_eq!(
            metrics
                .token_refresh_total
                .with_label_values(&["failed"])
                .get(),
            1
        );
    }

    #[test]
    fn test_sorts_stripped_metric() {
        let metrics = MetricsRegistry::new().unwrap();
        metrics
            .sorts_stripped_total
            .with_label_values(&["adaptive", "memory_pressure"])
            .inc();
        metrics
            .sorts_stripped_total
            .with_label_values(&["partition_only", "partition_only"])
            .inc();
        metrics
            .sorts_stripped_total
            .with_label_values(&["adaptive", "memory_pressure"])
            .inc();
        assert_eq!(
            metrics
                .sorts_stripped_total
                .with_label_values(&["adaptive", "memory_pressure"])
                .get(),
            2
        );
        assert_eq!(
            metrics
                .sorts_stripped_total
                .with_label_values(&["partition_only", "partition_only"])
                .get(),
            1
        );
    }

    // ── WorkerMetricsRegistry tests ─────────────────────────────

    #[test]
    fn test_worker_metrics_registry_creation() {
        let m = WorkerMetricsRegistry::new().unwrap();
        // Touch each metric so Prometheus includes it in gather()
        m.fragments_executed.inc_by(0.0);
        m.rows_scanned.inc_by(0.0);
        m.bytes_read.inc_by(0.0);
        m.fragment_duration.observe(0.0);
        m.scan_fetch_resident_bytes.set(0.0);
        m.scan_decode_resident_bytes.set(0.0);
        m.scan_queue_resident_bytes.set(0.0);
        m.flight_encode_resident_bytes.set(0.0);
        m.flight_inflight_bytes.set(0.0);
        m.operator_resident_bytes.set(0.0);
        m.spill_bytes_written.inc_by(0.0);
        m.spill_bytes_read.inc_by(0.0);
        m.spill_files.set(0.0);
        m.spill_failures.inc_by(0.0);
        m.memory_backpressure_seconds.inc_by(0.0);
        // Legacy 4 + 11 Phase 0 memory-boundary metrics (the shuffle gauge
        // went with the shuffle, 2026-09).
        assert!(m.registry.gather().len() >= 15);
    }

    #[test]
    fn test_worker_phase0_memory_gauges_roundtrip() {
        let m = WorkerMetricsRegistry::new().unwrap();
        m.scan_queue_resident_bytes.set(42.0 * 1024.0 * 1024.0);
        m.spill_failures.inc();
        assert_eq!(m.scan_queue_resident_bytes.get(), 42.0 * 1024.0 * 1024.0);
        assert_eq!(m.spill_failures.get(), 1.0);
    }

    #[test]
    fn worker_counters_accumulate() {
        // (label, registry, drive the counter and read it back, want)
        type Drive = fn(&WorkerMetricsRegistry) -> f64;
        let cases: Vec<(&str, WorkerMetricsRegistry, Drive, f64)> = vec![
            (
                "test_worker_fragments_executed_counter",
                WorkerMetricsRegistry::new().unwrap(),
                |m| {
                    m.fragments_executed.inc();
                    m.fragments_executed.inc();
                    m.fragments_executed.get()
                },
                2.0,
            ),
            (
                "test_worker_rows_scanned_counter",
                WorkerMetricsRegistry::new().unwrap(),
                |m| {
                    m.rows_scanned.inc_by(500.0);
                    m.rows_scanned.inc_by(300.0);
                    m.rows_scanned.get()
                },
                800.0,
            ),
            // Confirm the Default trait works.
            (
                "test_worker_metrics_default",
                WorkerMetricsRegistry::default(),
                |m| {
                    m.fragments_executed.inc();
                    m.fragments_executed.get()
                },
                1.0,
            ),
        ];
        let mut failures = Vec::new();
        for (label, m, drive, want) in cases {
            let got = drive(&m);
            if got != want {
                failures.push(format!("{label}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_worker_bytes_read_counter() {
        let m = WorkerMetricsRegistry::new().unwrap();
        m.bytes_read.inc_by(1024.0);
        m.bytes_read.inc_by(2048.0);
        assert_eq!(m.bytes_read.get(), 3072.0);
    }

    #[test]
    fn test_worker_fragment_duration_histogram() {
        let m = WorkerMetricsRegistry::new().unwrap();
        m.fragment_duration.observe(0.1);
        m.fragment_duration.observe(0.5);
        m.fragment_duration.observe(2.0);
        assert_eq!(m.fragment_duration.get_sample_count(), 3);
        let sum = m.fragment_duration.get_sample_sum();
        assert!((sum - 2.6).abs() < 1e-9);
    }
}
