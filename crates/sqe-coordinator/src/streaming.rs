//! End-to-end streaming execution path for SELECT queries.
//!
//! Wraps a DataFusion [`SendableRecordBatchStream`] in a per-query tracker
//! that finalizes metrics, the query history, audit log, and concurrency
//! permit when the stream is fully drained, errors, or is dropped by the
//! client. No [`RecordBatch`]es are buffered on the coordinator -- each
//! batch flows straight from DataFusion into the Flight encoder and onto
//! the gRPC wire.
//!
//! This is the piece that lets SQE survive very large result sets. The
//! old path accumulated every batch into a `Vec<RecordBatch>` before
//! returning, which lived outside the DataFusion memory pool and so could
//! not be spilled. For a 20M+ row result (e.g. TPC-E `trade_result` at
//! SF1) that buffer grew past `memory_limit` and the OS killed the
//! coordinator. With the streaming path the coordinator only ever holds
//! a handful of batches in flight, so the OOM risk disappears regardless
//! of result cardinality; spill-to-disk in DataFusion's operators takes
//! care of intermediate state.
//!
//! Ordering guarantees: the stream preserves DataFusion's per-partition
//! order. If the client requires a globally ordered result, the physical
//! plan must contain a `SortPreservingMergeExec` (or an `OrderBy`). This
//! module does not re-order batches.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::error::DataFusionError;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::physical_plan::{displayable, ExecutionPlan, RecordBatchStream};
use futures::Stream;
use sqe_core::ProfileMode;
use tokio::sync::OwnedSemaphorePermit;
use tokio::time::Sleep;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};
use tracing::warn;

use crate::query_handler::{
    aggregate_spill_metrics, extract_iceberg_scan_metrics, extract_plan_metrics, PlanMetrics,
};
use crate::query_tracker::QueryTracker;
use sqe_core::SqeErrorCode;

/// Hard cap on a rendered profile. Deep plans with long predicate lists can
/// blow up the tree text; 64 KiB keeps the log event and the tracker record
/// bounded.
const MAX_PROFILE_BYTES: usize = 64 * 1024;

/// Render a passive query profile: a header (total elapsed, output rows,
/// unpushed-scan flag) followed by the executed plan tree with the
/// per-operator metrics DataFusion populated during normal execution.
fn render_query_profile(plan: &Arc<dyn ExecutionPlan>, elapsed_ms: u64, rows: usize) -> String {
    let tree = DisplayableExecutionPlan::with_metrics(plan.as_ref())
        .indent(true)
        .to_string();

    let mut unpushed = 0usize;
    let mut tables: Vec<String> = Vec::new();
    collect_unpushed_scans(plan, &mut unpushed, &mut tables);
    let tables_suffix = if tables.is_empty() {
        String::new()
    } else {
        format!(" unpushed_tables=[{}]", tables.join(", "))
    };

    truncate_profile(format!(
        "elapsed_ms={elapsed_ms} output_rows={rows} unpushed_scans={unpushed}{tables_suffix}\n{tree}"
    ))
}

/// Cap a rendered profile at [`MAX_PROFILE_BYTES`], cutting on a char
/// boundary so multibyte content cannot panic the truncation.
fn truncate_profile(mut profile: String) -> String {
    if profile.len() > MAX_PROFILE_BYTES {
        let mut cut = MAX_PROFILE_BYTES;
        while !profile.is_char_boundary(cut) {
            cut -= 1;
        }
        profile.truncate(cut);
        profile.push_str("\n... [profile truncated at 64 KiB]");
    }
    profile
}

/// Count scan nodes whose display carries an empty pushed-down predicate
/// (`IcebergScanExec` renders `predicate=[]` when nothing was pushed): each
/// one is a full table scan. Table names are scraped from the same display
/// line when present (`table=<name>,`).
fn collect_unpushed_scans(
    node: &Arc<dyn ExecutionPlan>,
    count: &mut usize,
    tables: &mut Vec<String>,
) {
    let line = displayable(node.as_ref()).one_line().to_string();
    if line.contains("predicate=[]") {
        *count += 1;
        if let Some(rest) = line.split("table=").nth(1) {
            if let Some(name) = rest.split(',').next() {
                tables.push(name.trim().to_string());
            }
        }
    }
    for child in node.children() {
        collect_unpushed_scans(child, count, tables);
    }
}

/// Sum of the progress-indicating metric values across every operator in
/// the plan tree: elapsed compute, output rows, and spill activity. Two
/// equal fingerprints sampled at different times mean no operator did
/// measurable work in between. Used by the idle-timeout guard to tell a
/// blocking-but-working operator (e.g. a spilling final aggregate that
/// emits nothing until its merge completes) from a wedged pipeline or an
/// abandoned client, which advance nothing. Issue #365.
fn plan_progress_fingerprint(plan: &Arc<dyn ExecutionPlan>) -> u64 {
    let mut fp: u64 = 0;
    let mut stack: Vec<Arc<dyn ExecutionPlan>> = vec![Arc::clone(plan)];
    while let Some(node) = stack.pop() {
        if let Some(metrics) = node.metrics() {
            fp = fp
                .wrapping_add(metrics.elapsed_compute().unwrap_or(0) as u64)
                .wrapping_add(metrics.output_rows().unwrap_or(0) as u64)
                .wrapping_add(metrics.spill_count().unwrap_or(0) as u64)
                .wrapping_add(metrics.spilled_bytes().unwrap_or(0) as u64);
        }
        for child in node.children() {
            stack.push(Arc::clone(child));
        }
    }
    fp
}

/// State captured at query start that [`TrackedRecordBatchStream`] uses
/// to finalize tracker / metrics / audit exactly once when the stream
/// terminates (clean EOF, error, or client drop).
///
/// All fields are either owned values or cheap `Arc` clones so the
/// finalizer can outlive the spawning request without holding a borrow
/// on `QueryHandler`.
pub struct StreamFinalizer {
    pub tracker: Arc<QueryTracker>,
    pub metrics: Option<Arc<sqe_metrics::MetricsRegistry>>,
    pub audit: Option<Arc<sqe_metrics::audit::AuditLogger>>,
    pub query_id: uuid::Uuid,
    pub username: String,
    pub session_id: String,
    pub sql: String,
    pub kind_name: String,
    pub plan: Arc<dyn ExecutionPlan>,
    pub runtime: Arc<RuntimeEnv>,
    /// The query's own memory peak under its quota
    /// ([`crate::query_memory::query_peak`]); `None` without a quota.
    pub query_peak: Option<crate::query_memory::QueryPeak>,
    pub start: Instant,
    pub slow_query_threshold_secs: u64,
    pub sql_length: usize,
    pub tables_touched: Vec<String>,
    /// Policy-decision summary from the enforcer for this query. Copied into the
    /// audit entry on stream finalization so a masked / filtered / denied SELECT
    /// (the primary Flight SQL path) records what policy did, not a bare
    /// `status:"success"` with zero rows.
    pub policy_summary: sqe_policy::PolicySummary,
    /// Passive profiling mode (`[query] query_profile`). When a profile is
    /// due, the executed plan tree is rendered with its populated metrics,
    /// logged under the `query_profile` target, and stored on the tracker
    /// record.
    pub profile_mode: ProfileMode,
    /// Identity of the authenticated user who issued this query. Carried into
    /// the canonical `AuditEvent` actor field so the SIEM record contains
    /// the full structured identity rather than a bare username string.
    pub actor: sqe_metrics::audit::Actor,
    /// Structured resource list extracted from the logical plan before it was
    /// handed to DataFusion for optimization. Each entry names a catalog
    /// table or view the query touches. Threaded here from `open_stream` (the
    /// only place the logical plan is in scope) so the streaming finalizer
    /// can emit a complete `AuditEvent` without re-planning.
    pub resources: Vec<sqe_metrics::audit::Resource>,
    /// Source IP of the Flight SQL client that submitted this query. Threaded
    /// from the `execute_stream` parameter so every streaming audit event
    /// (success, error, cancel) carries the originating address.
    pub client_ip: Option<String>,
    /// W3C trace ID captured at query start for audit <-> trace correlation (O4).
    pub trace_id: Option<String>,
    /// The session's resolved catalog and namespace, for the audit record.
    pub scope: sqe_metrics::audit::SessionScope,
    pub query_span: tracing::Span,
}

impl StreamFinalizer {
    fn finish_query_span(&self, status: &str, rows: usize, error: Option<&str>) {
        let scan = extract_iceberg_scan_metrics(&self.plan);
        self.query_span.record("sqe.status", status);
        self.query_span.record("sqe.rows_returned", rows as u64);
        self.query_span
            .record("sqe.scan.files_total", scan.files_total);
        self.query_span
            .record("sqe.scan.files_read", scan.files_read);
        self.query_span
            .record("sqe.scan.files_pruned_minmax", scan.files_pruned_minmax);
        self.query_span
            .record("sqe.scan.files_pruned_dynamic", scan.files_pruned_dynamic);
        self.query_span
            .record("sqe.scan.files_pruned_variant", scan.files_pruned_variant);
        self.query_span
            .record("sqe.scan.bytes_read", scan.bytes_read);
        self.query_span
            .record("sqe.scan.rows_decoded", scan.rows_decoded);
        if let Some(error) = error {
            self.query_span.record("error.message", error);
            self.query_span.record("otel.status_code", "ERROR");
        } else {
            self.query_span.record("otel.status_code", "OK");
        }
    }

    fn record_scan_metrics(&self) {
        let Some(ref metrics) = self.metrics else {
            return;
        };
        let scan = extract_iceberg_scan_metrics(&self.plan);
        metrics
            .scan_files_total
            .with_label_values(&["planned"])
            .inc_by(scan.files_planned);
        metrics
            .scan_files_total
            .with_label_values(&["read"])
            .inc_by(scan.files_read);
        metrics
            .scan_files_total
            .with_label_values(&["pruned_minmax"])
            .inc_by(scan.files_pruned_minmax);
        metrics
            .scan_files_total
            .with_label_values(&["pruned_dynamic"])
            .inc_by(scan.files_pruned_dynamic);
        metrics
            .scan_files_total
            .with_label_values(&["pruned_variant"])
            .inc_by(scan.files_pruned_variant);
        metrics
            .scan_bytes_total
            .with_label_values(&["planned"])
            .inc_by(scan.bytes_planned);
        metrics
            .scan_bytes_total
            .with_label_values(&["read"])
            .inc_by(scan.bytes_read);
        metrics
            .scan_rows_total
            .with_label_values(&["prefilter"])
            .inc_by(scan.rows_prefilter);
        metrics
            .scan_rows_total
            .with_label_values(&["decoded"])
            .inc_by(scan.rows_decoded);
        metrics
            .scan_rows_total
            .with_label_values(&["output"])
            .inc_by(scan.rows_output);
        metrics
            .scan_rows_total
            .with_label_values(&["filtered_dynamic"])
            .inc_by(scan.rows_filtered_dynamic);
        metrics
            .scan_row_groups_pruned_total
            .inc_by(scan.row_groups_pruned_bloom + scan.row_groups_pruned_variant);
        metrics
            .files_pruned_minmax
            .inc_by(scan.files_pruned_minmax as f64);
        metrics.s3_bytes_read_total.inc_by(scan.bytes_read);
    }

    /// Map the policy decision summary into the canonical audit type.
    ///
    /// `PolicySummary` lives in `sqe-policy`; `PolicyAudit` lives in
    /// `sqe-metrics`. They carry the same fields but the crate boundary
    /// means we convert here rather than deriving `From` across the boundary.
    /// The one `AuditKind::Query` event a streaming query emits, whichever
    /// way it ended; success, error and cancel differ only in `outcome` and
    /// in which duration they report (review 409).
    ///
    /// Stats come from the plan's metrics whichever way the query ended: a
    /// failed or cancelled query still scanned, spilled and held memory, and
    /// the audit log is the durable query history (#812). The planning time
    /// comes from the tracker record; execution is the rest of the duration.
    fn emit_audit(
        &self,
        audit: &sqe_metrics::audit::AuditLogger,
        outcome: sqe_metrics::audit::Outcome,
        duration_ms: u64,
        rows: usize,
        pm: &PlanMetrics,
    ) {
        let (queued_ms, planning_ms) = self
            .tracker
            .get(&self.query_id)
            .map(|r| (r.queued_ms, r.planning_ms))
            .unwrap_or_default();
        audit.log_event(sqe_metrics::audit::AuditEvent {
            time: chrono::Utc::now(),
            kind: sqe_metrics::audit::AuditKind::Query,
            actor: self.actor.clone(),
            outcome,
            resources: self.resources.clone(),
            policy: Some(crate::audit_emitter::policy_audit(&self.policy_summary)),
            timing: Some(sqe_metrics::audit::Timing {
                duration_ms,
                queued_ms,
                planning_ms,
                execution_ms: duration_ms.saturating_sub(queued_ms + planning_ms),
            }),
            stats: Some(sqe_metrics::audit::QueryStats {
                rows_returned: rows,
                rows_written: None,
                bytes_scanned: pm.bytes_scanned,
                rows_scanned: pm.rows_scanned,
                spill_bytes: pm.spill_bytes,
                peak_memory_bytes: pm.peak_memory_bytes,
                // A streamed statement is a read.
                snapshot_property_keys: Vec::new(),
            }),
            query: Some(crate::audit_emitter::query_info(
                &self.sql,
                "query".to_string(),
            )),
            session_id: Some(crate::session_manager::session_log_id(&self.session_id)),
            client_ip: self.client_ip.clone(),
            trace_id: self.trace_id.clone(),
            query_id: Some(self.query_id.to_string()),
            transaction: None,
            session: Some(self.scope.clone()),
            tag_change: None,
            integrity: Default::default(),
        });
    }

    /// The plan's scan/spill counters plus the memory the query holds in the
    /// pool right now; call before `observe_query_end` releases it.
    fn audit_plan_metrics(&self) -> PlanMetrics {
        let mut pm = extract_plan_metrics(&self.plan);
        pm.peak_memory_bytes = self.query_peak.as_ref().map_or(0, |peak| peak.bytes());
        pm
    }

    /// Render, log, and store the per-operator profile for this query.
    /// Called from the success and error finalization paths once the
    /// decision to profile has been made.
    fn capture_profile(&self, elapsed_ms: u64, rows: usize) {
        let profile = render_query_profile(&self.plan, elapsed_ms, rows);
        warn!(
            target: "query_profile",
            query_id = %self.query_id,
            elapsed_ms,
            "query profile\n{profile}"
        );
        self.tracker.set_profile(&self.query_id, profile);
    }

    fn record_spill_metrics(&self) {
        let Some(ref metrics) = self.metrics else {
            return;
        };
        let (sort_spill_count, sort_spill_bytes, join_spill_count, join_spill_bytes) =
            aggregate_spill_metrics(&self.plan);
        if sort_spill_count == 0 && join_spill_count == 0 {
            return;
        }
        // O3: emit a `sqe.spill` span carrying the spill magnitudes so a trace
        // shows which queries spilled and how much. This scope is synchronous
        // (no await), so `.entered()` is safe here.
        let _spill_span = tracing::info_span!(
            "sqe.spill",
            query_id = %self.query_id,
            sort_spill_count,
            sort_spill_bytes,
            join_spill_count,
            join_spill_bytes,
        )
        .entered();
        if sort_spill_count > 0 {
            metrics.sort_spill_count.inc_by(sort_spill_count as f64);
            metrics.sort_spill_bytes.inc_by(sort_spill_bytes as f64);
        }
        if join_spill_count > 0 {
            metrics.join_spill_count.inc_by(join_spill_count as f64);
            metrics.join_spill_bytes.inc_by(join_spill_bytes as f64);
        }
    }

    fn on_success(self, rows: usize) {
        let duration = self.start.elapsed();
        let execution_ms = duration.as_millis() as u64;

        let pm = self.audit_plan_metrics();

        self.tracker.complete(
            &self.query_id,
            rows,
            execution_ms,
            self.tables_touched.clone(),
            pm.bytes_scanned,
            pm.rows_scanned,
            pm.spill_bytes,
            pm.peak_memory_bytes,
        );
        self.tracker
            .set_physical_input_bytes(&self.query_id, pm.physical_input_bytes);
        if let Some(ref metrics) = self.metrics {
            metrics
                .active_queries
                .set(self.tracker.active_count() as i64);
        }
        crate::memory::observe_query_end(&self.runtime.memory_pool, &self.query_id);

        if let Some(ref metrics) = self.metrics {
            metrics
                .query_count
                .with_label_values(&["success", &self.kind_name, ""])
                .inc();
            metrics
                .query_duration
                .with_label_values(&[&self.kind_name])
                .observe(duration.as_secs_f64());
            metrics.rows_returned.inc_by(rows as f64);
            if rows > 0 {
                // Streaming: duration still approximates total time to last
                // row, not time-to-first-row. A dedicated first-batch probe
                // can refine this later.
                metrics.time_to_first_row.observe(duration.as_secs_f64());
            }
        }
        self.record_spill_metrics();
        self.record_scan_metrics();
        self.finish_query_span("success", rows, None);

        if let Some(ref audit) = self.audit {
            self.emit_audit(
                audit,
                sqe_metrics::audit::Outcome::Success,
                execution_ms,
                rows,
                &pm,
            );
        }

        let elapsed_secs = duration.as_secs();
        if self.slow_query_threshold_secs > 0 && elapsed_secs >= self.slow_query_threshold_secs {
            warn!(
                query_id = %self.query_id,
                username = %self.username,
                elapsed_secs,
                sql_length = self.sql_length,
                rows_returned = rows,
                "Slow streaming query detected"
            );
        }

        let profile_due = match self.profile_mode {
            ProfileMode::Off => false,
            ProfileMode::All => true,
            ProfileMode::Slow => {
                self.slow_query_threshold_secs > 0 && elapsed_secs >= self.slow_query_threshold_secs
            }
        };
        if profile_due {
            self.capture_profile(execution_ms, rows);
        }
    }

    fn on_error(self, rows: usize, err: &sqe_core::SqeError) {
        let duration = self.start.elapsed();
        // Read before `observe_query_end` releases the query's pool usage.
        let pm = self.audit_plan_metrics();
        self.tracker.failed(&self.query_id, err);
        if let Some(ref metrics) = self.metrics {
            metrics
                .active_queries
                .set(self.tracker.active_count() as i64);
        }
        crate::memory::observe_query_end(&self.runtime.memory_pool, &self.query_id);

        if let Some(ref metrics) = self.metrics {
            metrics
                .query_count
                .with_label_values(&["error", &self.kind_name, err.error_code().name()])
                .inc();
            metrics
                .query_duration
                .with_label_values(&[&self.kind_name])
                .observe(duration.as_secs_f64());
        }
        self.record_spill_metrics();
        self.record_scan_metrics();
        self.finish_query_span("error", rows, Some(&err.to_string()));

        if let Some(ref audit) = self.audit {
            self.emit_audit(
                audit,
                crate::audit_emitter::outcome_of(Some(err)),
                duration.as_millis() as u64,
                rows,
                &pm,
            );
        }

        // Failures always profile when the feature is on at all: a failed
        // query is exactly the case where per-operator evidence is wanted.
        if self.profile_mode != ProfileMode::Off {
            self.capture_profile(duration.as_millis() as u64, rows);
        }
    }

    fn on_cancel(self, rows: usize) {
        let duration = self.start.elapsed();
        // Read before `observe_query_end` releases the query's pool usage.
        let pm = self.audit_plan_metrics();
        self.tracker.canceled(&self.query_id);
        if let Some(ref metrics) = self.metrics {
            metrics
                .active_queries
                .set(self.tracker.active_count() as i64);
        }
        crate::memory::observe_query_end(&self.runtime.memory_pool, &self.query_id);

        if let Some(ref metrics) = self.metrics {
            metrics
                .query_count
                .with_label_values(&["cancelled", &self.kind_name, "QUERY_CANCELLED"])
                .inc();
            metrics
                .query_duration
                .with_label_values(&[&self.kind_name])
                .observe(duration.as_secs_f64());
        }

        if let Some(ref audit) = self.audit {
            // Cancellation is a client-driven interruption, not a server
            // error. It maps to Failure with a dedicated error code so SIEM
            // tools can tell cancelled-by-client from failed-with-error. The
            // legacy path emitted status:"cancelled".
            self.emit_audit(
                audit,
                sqe_metrics::audit::Outcome::Failure {
                    error_type: None,
                    error_code: Some("QUERY_CANCELLED".to_string()),
                    message: Some("Query was cancelled by the client".to_string()),
                },
                duration.as_millis() as u64,
                rows,
                &pm,
            );
        }
        self.record_scan_metrics();
        self.finish_query_span("cancelled", rows, Some("cancelled by client"));
    }
}

/// Wraps a DataFusion record batch stream so the coordinator can observe
/// completion and release per-query resources.
///
/// The wrapper never buffers more than the one batch currently in flight.
/// When the underlying stream terminates (either cleanly, with an error,
/// or because the client dropped the Flight response) the attached
/// [`StreamFinalizer`] is consumed exactly once to record the outcome.
///
/// A held [`OwnedSemaphorePermit`] keeps the concurrency counter honest:
/// the permit is released on drop, which happens after the whole stream
/// has been consumed, so long-running streams continue to count against
/// `max_concurrent_queries` for their full lifetime.
pub struct TrackedRecordBatchStream {
    inner: SendableRecordBatchStream,
    schema: SchemaRef,
    finalizer: Option<StreamFinalizer>,
    rows_so_far: usize,
    /// Concurrency permits held for the lifetime of the stream (the
    /// per-user one on the query path); they drop with the stream.
    _permits: Vec<OwnedSemaphorePermit>,
    /// The global slot; its drop admits the next queued statement (#902).
    _global: Option<crate::query_handler::GlobalPermit>,
    /// Opaque teardown handle whose Drop runs when the stream completes
    /// (clean EOF, error, or client cancel). Used by time-travel pinned
    /// providers (#44) to deregister the session-context alias once the
    /// query finishes, so subsequent SQL in the same session sees HEAD.
    _teardown: Option<Box<dyn std::any::Any + Send>>,
    /// Per-user memory reservation released when the stream drops.
    _per_user_reservation: Option<crate::memory::PerUserReservation>,
    cancel_token: Option<CancellationToken>,
    /// `cancel_token.cancelled()` as a stored future. Polling it on every
    /// `poll_next` registers our waker on the token, so `cancel()` wakes a
    /// stream parked in `Pending` (slow worker, blocked gRPC send) instead
    /// of being noticed only at the next poll or the idle timer. Finding 403.
    cancel_wait: Option<Pin<Box<WaitForCancellationFutureOwned>>>,
    /// Set once the cancel token has fired so subsequent polls short-circuit
    /// without re-running the finalizer.
    cancelled: bool,
    /// Maximum time the plan may run without producing a batch or moving
    /// its operator metrics before the stream is aborted and its permit
    /// released, when no query deadline is installed. With a deadline it is
    /// not consulted: the client is waiting for the plan and the deadline
    /// bounds it (#884). None disables the guard. Issue #75.
    idle_timeout: Option<Duration>,
    /// Pending idle deadline. Pinned so it can be polled in place each call.
    idle_sleep: Option<Pin<Box<Sleep>>>,
    /// Operator-metrics fingerprint at the last idle-deadline check. When
    /// the idle timer fires but the fingerprint has advanced, the pipeline
    /// is working (e.g. a spilling aggregate that emits nothing until its
    /// merge completes) and the deadline is extended instead of aborting.
    /// Issue #365.
    idle_progress: Option<u64>,
    /// `query.timeout_secs` for the streaming path (which has no outer
    /// `tokio::time::timeout` wrapping consumption). When set it alone
    /// bounds a running plan; the idle guard applies only without it (#884).
    query_deadline: Option<tokio::time::Instant>,
    /// Absolute wall-clock deadline timer (`query.timeout_secs`), polled on
    /// every `Pending` independently of the idle timer. Before this existed
    /// the deadline was consulted only inside the idle branch, so a stream
    /// that produced a batch every few seconds reset the idle timer forever
    /// and never timed out. Finding 403.
    deadline_sleep: Option<Pin<Box<Sleep>>>,
    /// The duration behind `query_deadline`, kept for the abort message.
    query_timeout: Option<Duration>,
    /// `query.max_result_rows` for the streaming path. The buffered SELECT
    /// path errors once the row count passes it; before this the stream
    /// only counted rows for audit and never enforced the cap (#735).
    max_rows: Option<usize>,
    /// Set by the sort-merge retry (#784) when it replaces the plan, so the
    /// finalizer reports on the plan that produced the rows.
    replanned: Option<crate::join_fallback::ReplannedPlan>,
}

impl TrackedRecordBatchStream {
    /// Construct a new tracked stream. The schema is read from the inner
    /// stream so callers cannot accidentally supply a mismatched one.
    pub fn new(
        inner: SendableRecordBatchStream,
        finalizer: StreamFinalizer,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Self {
        let schema = inner.schema();
        Self {
            inner,
            schema,
            finalizer: Some(finalizer),
            rows_so_far: 0,
            _permits: permit.into_iter().collect(),
            _global: None,
            _teardown: None,
            _per_user_reservation: None,
            cancel_token: None,
            cancel_wait: None,
            cancelled: false,
            idle_timeout: None,
            idle_sleep: None,
            idle_progress: None,
            query_deadline: None,
            deadline_sleep: None,
            query_timeout: None,
            max_rows: None,
            replanned: None,
        }
    }

    /// Construct a tracked stream that also observes a cancellation token.
    /// When the token fires, `poll_next` returns `None` after invoking the
    /// finalizer's `on_cancel` path exactly once.
    pub fn with_cancel_token(
        inner: SendableRecordBatchStream,
        finalizer: StreamFinalizer,
        permit: Option<OwnedSemaphorePermit>,
        cancel_token: CancellationToken,
    ) -> Self {
        let schema = inner.schema();
        Self {
            inner,
            schema,
            finalizer: Some(finalizer),
            rows_so_far: 0,
            _permits: permit.into_iter().collect(),
            _global: None,
            _teardown: None,
            _per_user_reservation: None,
            cancel_wait: Some(Box::pin(cancel_token.clone().cancelled_owned())),
            cancel_token: Some(cancel_token),
            cancelled: false,
            idle_timeout: None,
            idle_sleep: None,
            idle_progress: None,
            query_deadline: None,
            deadline_sleep: None,
            query_timeout: None,
            max_rows: None,
            replanned: None,
        }
    }

    /// Variant that also carries a per-user memory reservation. The
    /// reservation is released when the stream drops, freeing the user's
    /// share of the per-user memory budget.
    pub(crate) fn with_permits_reservation_and_cancel_token(
        inner: SendableRecordBatchStream,
        finalizer: StreamFinalizer,
        permits: Vec<OwnedSemaphorePermit>,
        global: Option<crate::query_handler::GlobalPermit>,
        reservation: Option<crate::memory::PerUserReservation>,
        cancel_token: CancellationToken,
    ) -> Self {
        let schema = inner.schema();
        Self {
            inner,
            schema,
            finalizer: Some(finalizer),
            rows_so_far: 0,
            _permits: permits,
            _global: global,
            _teardown: None,
            _per_user_reservation: reservation,
            cancel_wait: Some(Box::pin(cancel_token.clone().cancelled_owned())),
            cancel_token: Some(cancel_token),
            cancelled: false,
            idle_timeout: None,
            idle_sleep: None,
            idle_progress: None,
            query_deadline: None,
            deadline_sleep: None,
            query_timeout: None,
            max_rows: None,
            replanned: None,
        }
    }

    /// Attach an opaque teardown handle. The handle's Drop runs when this
    /// stream is dropped (after EOF, error, or cancel). The handle type is
    /// erased so this module stays free of dependencies on individual
    /// cleanup guards.
    pub fn with_teardown<T: std::any::Any + Send + 'static>(mut self, t: T) -> Self {
        self._teardown = Some(Box::new(t));
        self
    }

    /// Watch for the sort-merge retry's plan (#784).
    pub(crate) fn with_replanned_plan(
        mut self,
        replanned: crate::join_fallback::ReplannedPlan,
    ) -> Self {
        self.replanned = Some(replanned);
        self
    }

    /// Point the finalizer at the retry's plan once it exists, so metrics,
    /// the profile and the idle-progress check read the running plan.
    fn adopt_replanned_plan(&mut self) {
        let Some(plan) = self.replanned.as_ref().and_then(|r| r.take()) else {
            return;
        };
        if let Some(f) = self.finalizer.as_mut() {
            f.plan = plan;
        }
    }

    /// Enable the idle-timeout guard. Without a query deadline the stream
    /// aborts (releasing its concurrency permit) when no batch is produced
    /// for `timeout` AND the plan's operator metrics stopped advancing
    /// (issue #365). With a deadline the guard never aborts a plan the
    /// client is waiting for (#884). Skips installation when `timeout` is
    /// zero. Issue #75.
    pub fn with_idle_timeout(mut self, timeout: Duration) -> Self {
        if !timeout.is_zero() {
            self.idle_timeout = Some(timeout);
            self.idle_sleep = Some(Box::pin(tokio::time::sleep(timeout)));
            // Baseline for the first progress check: whatever the operators
            // already accumulated by install time. A pipeline that is wedged
            // from the start never moves off this value and aborts at the
            // first deadline, exactly as before.
            self.idle_progress = self
                .finalizer
                .as_ref()
                .map(|f| plan_progress_fingerprint(&f.plan));
        }
        self
    }

    /// Install an absolute deadline of `total` from now. The stream aborts
    /// with a "timed out" error once it passes, whether or not batches are
    /// still flowing, so `query.timeout_secs` bounds the streaming path the
    /// same way the buffered path's `tokio::time::timeout` does (finding
    /// 403). While it is installed the idle guard does not abort a running
    /// plan (#884). Skips installation when `total` is zero.
    pub fn with_query_deadline(mut self, total: Duration) -> Self {
        if !total.is_zero() {
            let deadline = tokio::time::Instant::now() + total;
            self.query_deadline = Some(deadline);
            self.deadline_sleep = Some(Box::pin(tokio::time::sleep_until(deadline)));
            self.query_timeout = Some(total);
        }
        self
    }

    /// Enforce `query.max_result_rows` on the stream: once more rows than
    /// `max` have been handed to the client the stream ends with the same
    /// error the buffered path returns. `0` (unlimited) installs nothing.
    pub fn with_max_rows(mut self, max: usize) -> Self {
        if max > 0 {
            self.max_rows = Some(max);
        }
        self
    }

    /// Abort because `rows_so_far` passed `max_rows` (#735). Mirrors the
    /// buffered path's error text so clients see one message for both.
    fn abort_max_rows(&mut self, max: usize) -> Poll<Option<Result<RecordBatch, DataFusionError>>> {
        warn!(
            rows_so_far = self.rows_so_far,
            max_result_rows = max,
            "Stream exceeded max_result_rows, aborting query and releasing permits"
        );
        self.cancelled = true;
        let msg = format!(
            "Query result exceeds maximum allowed rows ({} > {max}). \
             Reason: configured max_result_rows={max}. Use LIMIT to reduce output \
             or raise the limit in config.",
            self.rows_so_far
        );
        if let Some(f) = self.finalizer.take() {
            f.on_error(
                self.rows_so_far,
                &sqe_core::SqeError::with_code(SqeErrorCode::ExecutionFailed, msg.clone()),
            );
        }
        Poll::Ready(Some(Err(DataFusionError::Execution(msg))))
    }

    /// Abort the stream because the absolute deadline passed: finalize as a
    /// failure and hand the client an explicit error (never a clean EOF,
    /// which would read as an empty result).
    fn abort_deadline(&mut self) -> Poll<Option<Result<RecordBatch, DataFusionError>>> {
        let secs = self.query_timeout.unwrap_or_default().as_secs();
        warn!(
            rows_so_far = self.rows_so_far,
            timeout_secs = secs,
            "Stream query deadline reached, aborting query and releasing permits"
        );
        self.cancelled = true;
        let msg = format!(
            "Query timed out after {secs}s: the total query timeout elapsed \
             while the result stream was still open."
        );
        if let Some(f) = self.finalizer.take() {
            f.on_error(
                self.rows_so_far,
                &sqe_core::SqeError::Execution(msg.clone()),
            );
        }
        Poll::Ready(Some(Err(DataFusionError::Execution(msg))))
    }

    /// Finalize as cancelled and end the stream. Idempotent via `cancelled`.
    fn abort_cancelled(&mut self) -> Poll<Option<Result<RecordBatch, DataFusionError>>> {
        self.cancelled = true;
        if let Some(f) = self.finalizer.take() {
            f.on_cancel(self.rows_so_far);
        }
        Poll::Ready(None)
    }

    fn reset_idle_timer(&mut self) {
        if let (Some(timeout), Some(ref mut sleep)) = (self.idle_timeout, self.idle_sleep.as_mut())
        {
            sleep.as_mut().reset(tokio::time::Instant::now() + timeout);
        }
    }

    /// The stream to hand to a client. With an idle timeout installed, a
    /// task pulls this stream into a one-slot channel, so a client that
    /// stops reading is noticed even though nothing polls the stream it
    /// holds: when a batch is ready and the client has not taken the one
    /// before it within the idle timeout, the query is finalized as failed
    /// and dropped, releasing its permits, memory reservation and spill
    /// files. The client then reads an error, never a clean end of stream.
    /// A client that disconnects closes the channel, which drops the query
    /// at once, as dropping the stream did before. Issue #884.
    pub fn into_client_stream(self) -> SendableRecordBatchStream {
        let Some(idle) = self.idle_timeout else {
            return Box::pin(self);
        };
        let schema = Arc::clone(&self.schema);
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<RecordBatch, DataFusionError>>(1);
        let stalled = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flag = Arc::clone(&stalled);
        let mut source = self;
        tokio::spawn(async move {
            loop {
                let item = tokio::select! {
                    item = futures::StreamExt::next(&mut source) => item,
                    () = tx.closed() => return,
                };
                let Some(item) = item else { return };
                match tx.send_timeout(item, idle).await {
                    Ok(()) => {}
                    Err(tokio::sync::mpsc::error::SendTimeoutError::Closed(_)) => return,
                    Err(tokio::sync::mpsc::error::SendTimeoutError::Timeout(_)) => {
                        source.abort_client_idle(idle);
                        flag.store(true, std::sync::atomic::Ordering::Release);
                        return;
                    }
                }
            }
        });
        let msg = client_idle_message(idle);
        let batches = futures::stream::unfold(Some(rx), move |rx| {
            let stalled = Arc::clone(&stalled);
            let msg = msg.clone();
            async move {
                let mut rx = rx?;
                match rx.recv().await {
                    Some(item) => Some((item, Some(rx))),
                    None if stalled.load(std::sync::atomic::Ordering::Acquire) => {
                        Some((Err(DataFusionError::Execution(msg)), None))
                    }
                    None => None,
                }
            }
        });
        Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, batches))
    }

    /// Finalize as failed because the client stopped reading (#884). The
    /// caller drops the stream next, which releases what it holds.
    fn abort_client_idle(&mut self, idle: Duration) {
        warn!(
            rows_so_far = self.rows_so_far,
            idle_secs = idle.as_secs(),
            "Client did not read the result stream within the idle timeout, \
             aborting query and releasing permits"
        );
        self.cancelled = true;
        if let Some(f) = self.finalizer.take() {
            f.on_error(
                self.rows_so_far,
                &sqe_core::SqeError::Execution(client_idle_message(idle)),
            );
        }
    }
}

/// Error text for a client that stopped reading its result (#884).
fn client_idle_message(idle: Duration) -> String {
    format!(
        "Query aborted: the client did not read the next result batch for {}s \
         (idle timeout, query.stream_idle_timeout_secs).",
        idle.as_secs()
    )
}

impl Stream for TrackedRecordBatchStream {
    type Item = Result<RecordBatch, DataFusionError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let query_span = self.finalizer.as_ref().map(|f| f.query_span.clone());
        let _query_guard = query_span.as_ref().map(|span| span.enter());
        if self.cancelled {
            return Poll::Ready(None);
        }
        // Poll (not just inspect) the cancel future so the token holds our
        // waker: `cancel()` then wakes this task even while the inner stream
        // is parked in `Pending`. Finding 403.
        let cancel_fired = match self.cancel_wait {
            Some(ref mut wait) => wait.as_mut().poll(cx).is_ready(),
            None => self.cancel_token.as_ref().is_some_and(|t| t.is_cancelled()),
        };
        if cancel_fired {
            return self.abort_cancelled();
        }
        let polled = self.inner.as_mut().poll_next(cx);
        // The retry may have replaced the plan during this poll.
        self.adopt_replanned_plan();
        match polled {
            Poll::Ready(Some(Ok(batch))) => {
                // An always-ready inner never reaches the `Pending` arm, so
                // check the absolute deadline here too (one Instant compare).
                if self
                    .query_deadline
                    .is_some_and(|d| tokio::time::Instant::now() >= d)
                {
                    return self.abort_deadline();
                }
                self.rows_so_far = self.rows_so_far.saturating_add(batch.num_rows());
                if let Some(max) = self.max_rows {
                    if self.rows_so_far > max {
                        return self.abort_max_rows(max);
                    }
                }
                self.reset_idle_timer();
                Poll::Ready(Some(Ok(batch)))
            }
            Poll::Ready(Some(Err(e))) => {
                if let Some(f) = self.finalizer.take() {
                    let sqe_err = crate::query_memory::execution_error(&e);
                    f.on_error(self.rows_so_far, &sqe_err);
                }
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                if let Some(f) = self.finalizer.take() {
                    f.on_success(self.rows_so_far);
                }
                Poll::Ready(None)
            }
            Poll::Pending => {
                // Idle-timeout guard. When no batch has been produced within
                // `idle_timeout` (stalled execution pipeline, or a client that
                // stopped draining), abort the stream so the held semaphore
                // permit cannot be pinned indefinitely. Issue #75.
                //
                // The abort must surface as an ERROR, not as end-of-stream:
                // ending with `Ready(None)` makes a stalled query
                // indistinguishable from a legitimately empty result. A
                // TPC-DS run recorded a stalled query as "0 rows, no error"
                // and the diff harness scored it as a row-count mismatch
                // instead of a failure (Trino reports the equivalent as
                // EXCEEDED_TIME_LIMIT).
                //
                // Absolute deadline first (finding 403): `query.timeout_secs`
                // is a wall-clock bound, independent of whether batches are
                // still trickling out and resetting the idle timer.
                let deadline_fired = match self.deadline_sleep {
                    Some(ref mut sleep) => sleep.as_mut().poll(cx).is_ready(),
                    None => false,
                };
                if deadline_fired {
                    return self.abort_deadline();
                }
                // `Pending` here means the client is waiting for the plan,
                // not idle. With a query deadline the deadline bounds the
                // plan; the idle guard below only bounds a plan that has no
                // deadline (`query.timeout_secs = 0`). Operator metrics are
                // not a reliable progress signal: a multi-level sort merge
                // reports its intermediate passes to a detached metric set,
                // and a single-row SF100 sort was cut at 600 s under load
                // while still executing. Issue #884.
                if self.query_deadline.is_some() {
                    return Poll::Pending;
                }
                let idle_fired = match self.idle_sleep {
                    Some(ref mut sleep) => sleep.as_mut().poll(cx).is_ready(),
                    None => false,
                };
                if idle_fired {
                    // A blocking operator (spilling final aggregate, large
                    // sort merge) can legitimately run past the idle window
                    // without yielding a batch. Advancing operator metrics
                    // mean the pipeline is working, not wedged, so extend
                    // the deadline instead of aborting. A stalled pipeline
                    // or an abandoned client advances nothing (operators
                    // blocked on backpressure accrue no compute), so the
                    // abort still fires for the cases the guard exists for
                    // (issue #75). Issue #365.
                    let sampled = self
                        .finalizer
                        .as_ref()
                        .map(|f| plan_progress_fingerprint(&f.plan));
                    let progressed = sampled.is_some() && sampled != self.idle_progress;
                    if progressed {
                        self.idle_progress = sampled;
                        self.reset_idle_timer();
                        // Poll the reset timer so its waker is registered;
                        // reset() alone does not schedule a wake-up.
                        if let Some(ref mut sleep) = self.idle_sleep {
                            let _ = sleep.as_mut().poll(cx);
                        }
                        return Poll::Pending;
                    }
                    warn!(
                        rows_so_far = self.rows_so_far,
                        "Stream idle-timeout reached, aborting query and releasing permits"
                    );
                    self.cancelled = true;
                    let msg = format!(
                        "Query aborted: produced no results for {}s (idle timeout) \
                         and its operators showed no progress. Set \
                         query.timeout_secs to bound queries by wall clock instead.",
                        self.idle_timeout.unwrap_or_default().as_secs()
                    );
                    if let Some(f) = self.finalizer.take() {
                        f.on_error(
                            self.rows_so_far,
                            &sqe_core::SqeError::Execution(msg.clone()),
                        );
                    }
                    return Poll::Ready(Some(Err(DataFusionError::Execution(msg))));
                }
                Poll::Pending
            }
        }
    }
}

impl RecordBatchStream for TrackedRecordBatchStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Drop for TrackedRecordBatchStream {
    fn drop(&mut self) {
        // Client dropped the response or the task panicked before the
        // stream was drained. Mark the query cancelled so the tracker
        // doesn't list it as still-running forever.
        self.adopt_replanned_plan();
        if let Some(f) = self.finalizer.take() {
            f.on_cancel(self.rows_so_far);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
    use datafusion::prelude::SessionContext;
    use futures::StreamExt;
    use sqe_core::QueryHistoryConfig;

    use crate::query_tracker::QueryState;

    fn sample_batch(n: i64) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let arr = Int64Array::from_iter_values(0..n);
        RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap()
    }

    fn test_tracker() -> Arc<QueryTracker> {
        Arc::new(QueryTracker::new(&QueryHistoryConfig {
            max_entries: 128,
            ttl_secs: 60,
            ..QueryHistoryConfig::default()
        }))
    }

    fn test_finalizer(
        tracker: Arc<QueryTracker>,
        plan: Arc<dyn ExecutionPlan>,
        runtime: Arc<RuntimeEnv>,
    ) -> StreamFinalizer {
        StreamFinalizer {
            tracker,
            metrics: None,
            audit: None,
            query_id: uuid::Uuid::now_v7(),
            username: "test-user".to_string(),
            session_id: "test-session".to_string(),
            sql: "SELECT 1".to_string(),
            kind_name: "Query".to_string(),
            plan,
            runtime,
            query_peak: None,
            start: Instant::now(),
            slow_query_threshold_secs: 0,
            sql_length: 8,
            tables_touched: Vec::new(),
            policy_summary: sqe_policy::PolicySummary::default(),
            profile_mode: ProfileMode::Off,
            actor: sqe_metrics::audit::Actor::default(),
            resources: Vec::new(),
            client_ip: None,
            trace_id: None,
            scope: sqe_metrics::audit::SessionScope {
                catalog: "iceberg".to_string(),
                namespace: Some("default".to_string()),
            },
            query_span: tracing::Span::none(),
        }
    }

    fn fixed_stream(schema: SchemaRef, batches: Vec<RecordBatch>) -> SendableRecordBatchStream {
        let s = futures::stream::iter(batches.into_iter().map(Ok));
        Box::pin(RecordBatchStreamAdapter::new(schema, s))
    }

    /// `extract_plan_metrics` walks a real execution plan tree; building
    /// one via `SessionContext` is the simplest way to get an
    /// `Arc<dyn ExecutionPlan>` without hand-crafting operators.
    async fn trivial_plan() -> (Arc<dyn ExecutionPlan>, SchemaRef, Arc<RuntimeEnv>) {
        let ctx = SessionContext::new();
        let df = ctx.sql("SELECT 1 AS x").await.unwrap();
        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
        let plan = df.create_physical_plan().await.unwrap();
        let runtime = ctx.runtime_env();
        (plan, schema, runtime)
    }

    fn find_record(
        tracker: &QueryTracker,
        qid: uuid::Uuid,
    ) -> Arc<crate::query_tracker::QueryRecord> {
        tracker
            .records()
            .into_iter()
            .find(|r| r.query_id == qid)
            .expect("query record must exist for tracked id")
    }

    #[tokio::test]
    async fn tracked_stream_counts_rows_on_success() {
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let mut fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        let metrics = Arc::new(sqe_metrics::MetricsRegistry::new().unwrap());
        fin.metrics = Some(Arc::clone(&metrics));
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );
        metrics.active_queries.set(1);

        let inner = fixed_stream(
            Arc::clone(&schema),
            vec![sample_batch(10), sample_batch(20), sample_batch(5)],
        );
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None);

        let mut total = 0;
        while let Some(batch) = stream.next().await {
            total += batch.unwrap().num_rows();
        }
        assert_eq!(total, 35);

        drop(stream);

        let record = find_record(&tracker, qid);
        assert_eq!(record.state, QueryState::Finished);
        assert_eq!(record.output_rows, 35);
        assert_eq!(metrics.active_queries.get(), 0);
    }

    /// Task 2 conversion: a masked / filtered / denied SELECT records the
    /// policy-decision fields in its canonical audit event. The streaming
    /// finalizer copies `policy_summary` into `AuditEvent.policy` on success.
    ///
    /// Converted from the legacy flat `AuditEntry` assertions (which checked
    /// top-level `row_filters_applied`, `columns_masked`, `columns_restricted`,
    /// and `policy_denied`) to canonical `AuditEvent` assertions under the
    /// nested `policy` key. The `policy_denied` field was renamed `denied` in
    /// `PolicyAudit`. No logic changed: same policy summary, same stream, same
    /// finalizer path.
    #[tokio::test]
    async fn audit_entry_records_policy_summary_on_streaming_success() {
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let audit = Arc::new(sqe_metrics::audit::AuditLogger::new(path.to_str().unwrap()).unwrap());

        let mut fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        fin.audit = Some(Arc::clone(&audit));
        fin.policy_summary = sqe_policy::PolicySummary {
            row_filters_applied: 1,
            columns_masked: vec!["ssn".to_string()],
            columns_restricted: vec!["notes".to_string()],
            denied: false,
            masked_fields: Vec::new(),
        };
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let inner = fixed_stream(Arc::clone(&schema), vec![sample_batch(3)]);
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None);
        while let Some(b) = stream.next().await {
            let _ = b.unwrap();
        }
        drop(stream);
        audit.flush();

        let content = std::fs::read_to_string(&path).unwrap();
        let v: serde_json::Value = serde_json::from_str(content.lines().next().unwrap()).unwrap();
        // canonical AuditEvent discriminant
        assert_eq!(v["kind"], "query", "got: {v}");
        // policy fields nested under "policy" key (Task 2 migration)
        assert_eq!(v["policy"]["row_filters_applied"], 1, "got: {v}");
        assert_eq!(
            v["policy"]["columns_masked"],
            serde_json::json!(["ssn"]),
            "got: {v}"
        );
        assert_eq!(
            v["policy"]["columns_restricted"],
            serde_json::json!(["notes"]),
            "got: {v}"
        );
        assert_eq!(v["policy"]["denied"], false, "got: {v}");
        // legacy top-level field must no longer exist
        assert!(
            v.get("policy_denied").is_none() || v["policy_denied"].is_null(),
            "got: {v}"
        );
        assert!(
            v.get("row_filters_applied").is_none() || v["row_filters_applied"].is_null(),
            "got: {v}"
        );
    }

    #[tokio::test]
    async fn tracked_stream_marks_cancelled_on_early_drop() {
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let inner = fixed_stream(
            Arc::clone(&schema),
            vec![sample_batch(10), sample_batch(10), sample_batch(10)],
        );
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None);

        let _first = stream.next().await.unwrap().unwrap();
        assert_eq!(tracker.active_count(), 1);
        drop(stream);

        let record = find_record(&tracker, qid);
        assert_eq!(record.state, QueryState::Canceled);
        // The drain and `sqe_idle_seconds` read `active_count()` (#902).
        assert_eq!(tracker.active_count(), 0);
    }

    #[tokio::test]
    async fn tracked_stream_marks_failed_on_error() {
        use datafusion::error::DataFusionError;

        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let s = futures::stream::iter(vec![
            Ok(sample_batch(3)),
            Err(DataFusionError::Execution("boom".to_string())),
        ]);
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), s));
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None);

        let _ok = stream.next().await.unwrap().unwrap();
        let err = stream.next().await.unwrap();
        assert!(err.is_err());
        drop(stream);

        let record = find_record(&tracker, qid);
        assert_eq!(record.state, QueryState::Failed);
    }

    #[tokio::test]
    async fn tracked_stream_enforces_max_result_rows() {
        // #735: the streaming SELECT path must stop at query.max_result_rows
        // with the buffered path's error, and finalize as Failed.
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let inner = fixed_stream(
            Arc::clone(&schema),
            vec![sample_batch(10), sample_batch(10), sample_batch(10)],
        );
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None).with_max_rows(15);

        let _first = stream.next().await.unwrap().unwrap();
        let err = stream.next().await.unwrap().unwrap_err().to_string();
        assert!(err.contains("max_result_rows=15"), "{err}");
        assert!(
            stream.next().await.is_none(),
            "stream must end after the cap error"
        );
        drop(stream);

        let record = find_record(&tracker, qid);
        assert_eq!(record.state, QueryState::Failed);
    }

    #[tokio::test]
    async fn profile_mode_all_stores_profile_on_tracker() {
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let mut fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        fin.profile_mode = ProfileMode::All;
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let inner = fixed_stream(Arc::clone(&schema), vec![sample_batch(7)]);
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None);
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }
        drop(stream);

        let record = find_record(&tracker, qid);
        assert_eq!(record.state, QueryState::Finished);
        let profile = record
            .profile
            .as_deref()
            .expect("mode All must store a profile");
        assert!(
            profile.contains("Exec"),
            "profile must contain at least one operator name: {profile}"
        );
        assert!(
            profile.contains("elapsed_ms=") && profile.contains("unpushed_scans="),
            "profile must carry the summary header: {profile}"
        );
    }

    #[tokio::test]
    async fn profile_mode_off_leaves_profile_none() {
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let inner = fixed_stream(Arc::clone(&schema), vec![sample_batch(7)]);
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None);
        while let Some(batch) = stream.next().await {
            batch.unwrap();
        }
        drop(stream);

        let record = find_record(&tracker, qid);
        assert_eq!(record.state, QueryState::Finished);
        assert!(
            record.profile.is_none(),
            "mode Off must not store a profile"
        );
    }

    #[tokio::test]
    async fn profile_captured_on_error_when_mode_slow() {
        use datafusion::error::DataFusionError;

        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let mut fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        // Slow mode with a threshold the query never reaches: the error
        // path must still profile (failures always leave evidence).
        fin.profile_mode = ProfileMode::Slow;
        fin.slow_query_threshold_secs = 3600;
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let s = futures::stream::iter(vec![
            Ok(sample_batch(3)),
            Err(DataFusionError::Execution("boom".to_string())),
        ]);
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), s));
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None);

        let _ok = stream.next().await.unwrap().unwrap();
        assert!(stream.next().await.unwrap().is_err());
        drop(stream);

        let record = find_record(&tracker, qid);
        assert_eq!(record.state, QueryState::Failed);
        assert!(
            record.profile.is_some(),
            "failed query must carry a profile when mode != Off"
        );
    }

    #[tokio::test]
    async fn render_query_profile_carries_header() {
        let (plan, _schema, _runtime) = trivial_plan().await;
        let profile = render_query_profile(&plan, 12, 34);
        assert!(profile.starts_with("elapsed_ms=12 output_rows=34 unpushed_scans="));
        assert!(
            profile.contains("Exec"),
            "tree must list operators: {profile}"
        );
    }

    #[test]
    fn truncate_profile_caps_at_64kib_on_char_boundary() {
        // Multibyte payload larger than the cap: must not panic, must not
        // exceed the cap plus the truncation marker.
        let big = "λ".repeat(MAX_PROFILE_BYTES);
        let out = truncate_profile(big);
        assert!(out.len() <= MAX_PROFILE_BYTES + 64);
        assert!(out.ends_with("[profile truncated at 64 KiB]"));

        // Small profiles pass through untouched.
        let small = "elapsed_ms=1\nProjectionExec".to_string();
        assert_eq!(truncate_profile(small.clone()), small);
    }

    /// Task 4 TDD guard: `StreamFinalizer` carries `client_ip` into the success
    /// audit event.
    ///
    /// Builds a `StreamFinalizer` with `client_ip: Some("10.9.9.9".into())`,
    /// wires it to a tempfile `AuditLogger`, drives the success finalize path,
    /// and asserts the written JSONL line has `client_ip == "10.9.9.9"`.
    ///
    /// RED before the field and emit-branch are added (emits `null`).
    /// GREEN after implementation.
    #[tokio::test]
    async fn streaming_finalizer_carries_client_ip_to_audit_event() {
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let audit = Arc::new(sqe_metrics::audit::AuditLogger::new(path.to_str().unwrap()).unwrap());

        let mut fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        fin.audit = Some(Arc::clone(&audit));
        fin.client_ip = Some("10.9.9.9".to_string());
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let inner = fixed_stream(Arc::clone(&schema), vec![sample_batch(1)]);
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None);
        while let Some(b) = stream.next().await {
            let _ = b.unwrap();
        }
        drop(stream);
        audit.flush();

        let content = std::fs::read_to_string(&path).unwrap();
        let v: serde_json::Value = serde_json::from_str(content.lines().next().unwrap()).unwrap();
        assert_eq!(
            v["client_ip"].as_str(),
            Some("10.9.9.9"),
            "streaming audit event must carry client_ip; got: {v}"
        );
    }

    /// `StreamFinalizer` carries `client_ip` into the audit event on the
    /// error finalize path (`on_error`).
    ///
    /// Builds a finalizer with `client_ip: Some("10.9.9.9".into())`, wires an
    /// `AuditLogger`, drives the error path via a stream that emits one error,
    /// and asserts the written JSONL line has `client_ip == "10.9.9.9"` and
    /// `outcome.error_code` set (indicating failure).
    #[tokio::test]
    async fn streaming_finalizer_carries_client_ip_to_audit_event_on_error() {
        use datafusion::error::DataFusionError;

        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit_error.jsonl");
        let audit = Arc::new(sqe_metrics::audit::AuditLogger::new(path.to_str().unwrap()).unwrap());

        let mut fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        fin.audit = Some(Arc::clone(&audit));
        fin.client_ip = Some("10.9.9.9".to_string());
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let s = futures::stream::iter(vec![Err(DataFusionError::Execution("boom".to_string()))]);
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&schema), s));
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None);

        let err = stream.next().await.unwrap();
        assert!(err.is_err(), "stream must yield the error");
        drop(stream);
        audit.flush();

        let content = std::fs::read_to_string(&path).unwrap();
        let v: serde_json::Value = serde_json::from_str(content.lines().next().unwrap()).unwrap();
        assert_eq!(
            v["client_ip"].as_str(),
            Some("10.9.9.9"),
            "error audit event must carry client_ip; got: {v}"
        );
        // The JSONL serializer flattens outcome: status + error_code at top level.
        assert_eq!(
            v["status"].as_str(),
            Some("failure"),
            "error audit event must have status == failure; got: {v}"
        );
        assert!(
            v["error_code"].is_string(),
            "error audit event must have a top-level error_code; got: {v}"
        );
    }

    /// `StreamFinalizer` carries `client_ip` into the audit event on the
    /// cancel finalize path (`on_cancel`).
    ///
    /// Builds a finalizer with `client_ip: Some("10.9.9.9".into())`, wires an
    /// `AuditLogger`, drives the cancel path by dropping the stream mid-flight,
    /// and asserts the written JSONL line has `client_ip == "10.9.9.9"` and
    /// `outcome.error_code == "QUERY_CANCELLED"`.
    #[tokio::test]
    async fn streaming_finalizer_carries_client_ip_to_audit_event_on_cancel() {
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit_cancel.jsonl");
        let audit = Arc::new(sqe_metrics::audit::AuditLogger::new(path.to_str().unwrap()).unwrap());

        let mut fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
        fin.audit = Some(Arc::clone(&audit));
        fin.client_ip = Some("10.9.9.9".to_string());
        let qid = fin.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        // Drop the stream after one batch to trigger the cancel path.
        let inner = fixed_stream(Arc::clone(&schema), vec![sample_batch(1), sample_batch(1)]);
        let mut stream = TrackedRecordBatchStream::new(inner, fin, None);
        let _first = stream.next().await.unwrap().unwrap();
        drop(stream);
        audit.flush();

        let content = std::fs::read_to_string(&path).unwrap();
        let v: serde_json::Value = serde_json::from_str(content.lines().next().unwrap()).unwrap();
        assert_eq!(
            v["client_ip"].as_str(),
            Some("10.9.9.9"),
            "cancel audit event must carry client_ip; got: {v}"
        );
        // The JSONL serializer flattens outcome: status + error_code at top level.
        assert_eq!(
            v["status"].as_str(),
            Some("failure"),
            "cancel audit event must have status == failure; got: {v}"
        );
        assert_eq!(
            v["error_code"].as_str(),
            Some("QUERY_CANCELLED"),
            "cancel audit event must have error_code == QUERY_CANCELLED; got: {v}"
        );
    }

    /// #812: the audit log is the durable query history, so a streaming
    /// query's event carries what it scanned and how long it planned
    /// whichever way it ended, not only `rows_returned`.
    #[tokio::test]
    async fn streaming_audit_event_carries_stats_and_timing_on_every_outcome() {
        use datafusion::error::DataFusionError;
        use datafusion::execution::memory_pool::MemoryConsumer;

        for ending in ["success", "error", "cancel"] {
            let (plan, rows) = MetricsStubExec::create();
            rows.add(7);
            let schema = plan.schema();
            // This query peaked at 300 bytes under its quota while another
            // held 5000 of the same coordinator pool: the record shows 300.
            let ctx = SessionContext::new();
            let runtime = ctx.runtime_env();
            let query = crate::query_memory::with_query_limit(ctx.clone(), 1 << 20, 0);
            let other = MemoryConsumer::new("other").register(&runtime.memory_pool);
            other.grow(5000);
            let mine = MemoryConsumer::new("mine").register(&query.runtime_env().memory_pool);
            mine.grow(300);
            mine.shrink(200);
            let tracker = test_tracker();
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("audit.jsonl");
            let audit =
                Arc::new(sqe_metrics::audit::AuditLogger::new(path.to_str().unwrap()).unwrap());

            let mut fin = test_finalizer(Arc::clone(&tracker), plan, runtime);
            fin.query_peak = crate::query_memory::query_peak(&query);
            fin.audit = Some(Arc::clone(&audit));
            fin.sql = "SELECT x FROM t WHERE x = 42".to_string();
            let qid = fin.query_id;
            tracker.start(qid, "test-user", None, &fin.sql, "s", None, vec![], None);
            tracker.running(&qid, 3);

            let items: Vec<Result<RecordBatch, DataFusionError>> = match ending {
                "success" => vec![Ok(sample_batch(2))],
                "error" => vec![Err(DataFusionError::Execution("boom".to_string()))],
                _ => vec![Ok(sample_batch(2)), Ok(sample_batch(2))],
            };
            let inner: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(
                schema,
                futures::stream::iter(items),
            ));
            let mut stream = TrackedRecordBatchStream::new(inner, fin, None);
            if ending == "success" {
                while stream.next().await.is_some() {}
            } else {
                let _first = stream.next().await.unwrap();
            }
            drop(stream);
            audit.flush();

            let content = std::fs::read_to_string(&path).unwrap();
            let v: serde_json::Value =
                serde_json::from_str(content.lines().next().unwrap()).unwrap();
            assert_eq!(v["stats"]["rows_scanned"], 7, "{ending}: {v}");
            assert_eq!(v["stats"]["peak_memory_bytes"], 300, "{ending}: {v}");
            if ending == "success" {
                assert_eq!(tracker.get(&qid).unwrap().peak_memory_bytes, 300);
            }
            assert_eq!(v["timing"]["planning_ms"], 3, "{ending}: {v}");
            let duration = v["timing"]["duration_ms"].as_u64().unwrap();
            let execution = v["timing"]["execution_ms"].as_u64().unwrap();
            assert_eq!(execution, duration.saturating_sub(3), "{ending}: {v}");
            assert_eq!(
                v["query"]["query_fingerprint"].as_str(),
                Some(sqe_metrics::audit::query_fingerprint("SELECT x FROM t WHERE x = 7").as_str()),
                "{ending}: the fingerprint ignores the literal; {v}"
            );
        }
    }

    #[tokio::test]
    async fn idle_timeout_surfaces_error_not_empty_success() {
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let finalizer = test_finalizer(tracker.clone(), plan, runtime);
        let qid = finalizer.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        // Inner stream never produces a batch: a stalled execution pipeline.
        let pending = futures::stream::pending::<Result<RecordBatch, DataFusionError>>();
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, pending));

        let mut stream = TrackedRecordBatchStream::new(inner, finalizer, None)
            .with_idle_timeout(Duration::from_millis(50));

        // The client must receive an explicit error. Ending the stream with
        // a clean EOF here would present a stalled query as a legitimately
        // empty result (observed in a TPC-DS compare run as "0 rows, no
        // error" scored as a row diff).
        let item = stream.next().await.expect("stream must yield an item");
        let err = item.expect_err("idle timeout must surface as an error");
        assert!(
            err.to_string().contains("idle timeout"),
            "unexpected error: {err}"
        );

        // After the abort the stream is terminated.
        assert!(stream.next().await.is_none());

        // And the tracker records a failure, not a cancel or success.
        let record = find_record(&tracker, qid);
        assert_eq!(record.state, QueryState::Failed);
    }

    use std::fmt;

    use datafusion::common::tree_node::TreeNodeRecursion;
    use datafusion::common::Result as DFResult;
    use datafusion::execution::TaskContext;
    use datafusion::physical_expr::EquivalenceProperties;
    use datafusion::physical_expr::PhysicalExpr;
    use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
    use datafusion::physical_plan::metrics::{
        Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
    };
    use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
    use datafusion::physical_plan::{DisplayAs, DisplayFormatType, Partitioning, PlanProperties};

    /// ExecutionPlan stub whose metrics the test advances from outside.
    /// `execute` is never called: it exists purely so the idle-timeout
    /// guard has an operator tree to fingerprint.
    #[derive(Debug)]
    struct MetricsStubExec {
        props: Arc<PlanProperties>,
        metrics: ExecutionPlanMetricsSet,
    }

    impl MetricsStubExec {
        fn create() -> (Arc<dyn ExecutionPlan>, Count) {
            let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
            let metrics = ExecutionPlanMetricsSet::new();
            let rows = MetricBuilder::new(&metrics).output_rows(0);
            let props = Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            ));
            (Arc::new(Self { props, metrics }), rows)
        }
    }

    impl DisplayAs for MetricsStubExec {
        fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "MetricsStubExec")
        }
    }

    impl ExecutionPlan for MetricsStubExec {
        /// "Scan" in the name makes `extract_plan_metrics` count its output
        /// rows as scanned rows, which the audit stats test reads.
        fn name(&self) -> &str {
            "MetricsStubScanExec"
        }

        /// SQE PATCH (DataFusion 55): metrics-only test stub, no expressions.
        fn apply_expressions(
            &self,
            _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
        ) -> DFResult<TreeNodeRecursion> {
            Ok(TreeNodeRecursion::Continue)
        }

        fn properties(&self) -> &Arc<PlanProperties> {
            &self.props
        }

        fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
            vec![]
        }

        /// DataFusion 55 deprecated this but kept it a *required* trait method, and
        /// its own migration example is exactly this shim. The real logic lives in
        /// `replace_children`; this forwards with `Recompute`, which is what
        /// `with_new_children` always meant.
        #[allow(deprecated)]
        fn with_new_children(
            self: Arc<Self>,
            children: Vec<Arc<dyn ExecutionPlan>>,
        ) -> DFResult<Arc<dyn ExecutionPlan>> {
            self.replace_children(
                children,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
        }

        fn replace_children(
            self: Arc<Self>,
            _children: Vec<Arc<dyn ExecutionPlan>>,
            // DataFusion 55 replaced with_new_children. `Keep` only *permits*
            // skipping property recomputation; these nodes rebuild and recompute
            // unconditionally, which is valid under both modes (recomputing when
            // Keep was allowed is redundant, never wrong), so it is not consulted.
            _options: ReplaceChildrenOptions,
        ) -> DFResult<Arc<dyn ExecutionPlan>> {
            Ok(self)
        }

        fn execute(
            &self,
            _partition: usize,
            _context: Arc<TaskContext>,
        ) -> DFResult<SendableRecordBatchStream> {
            Err(DataFusionError::Internal(
                "MetricsStubExec is not executable".to_string(),
            ))
        }

        fn metrics(&self) -> Option<MetricsSet> {
            Some(self.metrics.clone_inner())
        }
    }

    /// Build a tracked stream over a never-yielding inner stream whose plan
    /// is a [`MetricsStubExec`], returning the stream, the metric handle to
    /// advance, the tracker, and the query id.
    async fn idle_test_stream(
        idle: Duration,
    ) -> (
        TrackedRecordBatchStream,
        Count,
        Arc<QueryTracker>,
        uuid::Uuid,
    ) {
        let (plan, rows) = MetricsStubExec::create();
        let schema = plan.schema();
        let runtime = SessionContext::new().runtime_env();
        let tracker = test_tracker();
        let finalizer = test_finalizer(Arc::clone(&tracker), plan, runtime);
        let qid = finalizer.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let pending = futures::stream::pending::<Result<RecordBatch, DataFusionError>>();
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, pending));
        let stream = TrackedRecordBatchStream::new(inner, finalizer, None).with_idle_timeout(idle);
        (stream, rows, tracker, qid)
    }

    /// Issue #365: a stream that emits no batch but whose operator metrics
    /// keep advancing (a spilling final aggregate mid-merge) must NOT be
    /// aborted at the idle deadline — the guard extends instead.
    #[tokio::test(start_paused = true)]
    async fn idle_timeout_extends_while_operator_metrics_advance() {
        // Paused clock: time only advances when every task is idle, and then
        // to the next timer, so the 20 ms ticker always runs before the
        // 400 ms deadline. On the wall clock a starved CI runner could hold
        // the thread past the deadline, wake both timers together and let
        // the stream sample the metrics before the ticker ran (!983, and
        // again on !1361 with the 400 ms window).
        let idle = Duration::from_millis(400);
        let (mut stream, rows, _tracker, _qid) = idle_test_stream(idle).await;

        // Seed one increment before polling so the first window is never
        // empty even if the ticker task starts late.
        rows.add(1);
        let ticker = tokio::spawn(async move {
            loop {
                rows.add(1);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });

        // Three idle windows: without progress-aware extension the stream
        // aborts at ~400 ms; with it, it must still be pending at 1.2 s.
        let polled = tokio::time::timeout(idle * 3, stream.next()).await;
        ticker.abort();
        assert!(
            polled.is_err(),
            "stream must still be pending while operators advance, got: {polled:?}"
        );
    }

    /// The wedged / abandoned-client case (issue #75) is unchanged: metrics
    /// that never move past their install-time baseline abort at the first
    /// idle deadline.
    #[tokio::test]
    async fn idle_timeout_aborts_when_metrics_do_not_advance() {
        let (mut stream, _rows, tracker, qid) = idle_test_stream(Duration::from_millis(50)).await;

        let item = tokio::time::timeout(Duration::from_millis(300), stream.next())
            .await
            .expect("stream must abort at the first idle deadline");
        let err = item
            .expect("stream must yield an item")
            .expect_err("idle timeout must surface as an error");
        assert!(
            err.to_string().contains("idle timeout"),
            "unexpected error: {err}"
        );

        let record = find_record(&tracker, qid);
        assert_eq!(record.state, QueryState::Failed);
    }

    /// Issue #884: a single-row query whose plan runs longer than the idle
    /// window, with operator metrics that do not move (a merge phase that
    /// reports to a detached metric set), must not be cut while the client
    /// is waiting for it. The query deadline bounds it instead.
    #[tokio::test(start_paused = true)]
    async fn single_row_query_outlives_idle_timeout_while_client_waits() {
        let (plan, _rows) = MetricsStubExec::create();
        let schema = plan.schema();
        let runtime = SessionContext::new().runtime_env();
        let tracker = test_tracker();
        let finalizer = test_finalizer(Arc::clone(&tracker), plan, runtime);
        let qid = finalizer.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let idle = Duration::from_millis(100);
        let slow = futures::stream::once(async move {
            tokio::time::sleep(idle * 6).await;
            Ok::<RecordBatch, DataFusionError>(sample_batch(1))
        });
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, slow));
        let mut stream = TrackedRecordBatchStream::new(inner, finalizer, None)
            .with_idle_timeout(idle)
            .with_query_deadline(Duration::from_secs(10));

        let batch = stream
            .next()
            .await
            .expect("stream must yield the row")
            .expect("a query still executing must not hit the idle timeout");
        assert_eq!(batch.num_rows(), 1);
        assert!(stream.next().await.is_none());
        assert_eq!(find_record(&tracker, qid).state, QueryState::Finished);
    }

    /// Tracked stream over `inner` holding the one permit of a fresh
    /// semaphore, for the client-stream tests (#884).
    fn permit_test_stream(
        inner: SendableRecordBatchStream,
        plan: Arc<dyn ExecutionPlan>,
        runtime: Arc<RuntimeEnv>,
    ) -> (
        TrackedRecordBatchStream,
        Arc<tokio::sync::Semaphore>,
        Arc<QueryTracker>,
        uuid::Uuid,
    ) {
        let tracker = test_tracker();
        let finalizer = test_finalizer(Arc::clone(&tracker), plan, runtime);
        let qid = finalizer.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );
        let sem = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = Arc::clone(&sem).try_acquire_owned().unwrap();
        let stream = TrackedRecordBatchStream::new(inner, finalizer, Some(permit));
        (stream, sem, tracker, qid)
    }

    /// Issue #884: a client that takes one batch and then stops reading,
    /// while more batches are ready, is dropped after the idle timeout: the
    /// permit comes back without the client polling again, and when it does
    /// read it gets the buffered batch and then an error, not a clean EOF.
    #[tokio::test(start_paused = true)]
    async fn client_stream_drops_a_client_that_stops_reading() {
        let (plan, schema, runtime) = trivial_plan().await;
        let ready = futures::stream::iter((0..10).map(|i| Ok(sample_batch(i))));
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, ready));
        let (stream, sem, tracker, qid) = permit_test_stream(inner, plan, runtime);
        let mut client = stream
            .with_idle_timeout(Duration::from_millis(100))
            .with_query_deadline(Duration::from_secs(60))
            .into_client_stream();

        assert!(client.next().await.expect("first batch").is_ok());
        assert_eq!(sem.available_permits(), 0, "query holds its permit");

        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            sem.available_permits(),
            1,
            "a client that stopped reading must release the permit"
        );
        assert_eq!(find_record(&tracker, qid).state, QueryState::Failed);

        let mut tail = Vec::new();
        while let Some(item) = client.next().await {
            tail.push(item);
        }
        let err = tail
            .pop()
            .expect("an item after the buffered batch")
            .expect_err("the stream must end with an error");
        assert!(
            err.to_string().contains("idle timeout"),
            "unexpected: {err}"
        );
        assert!(tail.iter().all(Result::is_ok));
    }

    /// A client that disconnects while the plan is still running drops the
    /// query at once, as dropping the stream did before the pump (#884).
    #[tokio::test]
    async fn client_stream_disconnect_cancels_running_query() {
        let (plan, schema, runtime) = trivial_plan().await;
        let pending = futures::stream::pending::<Result<RecordBatch, DataFusionError>>();
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, pending));
        let (stream, sem, tracker, qid) = permit_test_stream(inner, plan, runtime);
        let client = stream
            .with_idle_timeout(Duration::from_secs(60))
            .with_query_deadline(Duration::from_secs(60))
            .into_client_stream();

        drop(client);
        let released = tokio::time::timeout(Duration::from_secs(2), sem.acquire())
            .await
            .expect("permit must come back once the client is gone");
        drop(released);
        assert_eq!(find_record(&tracker, qid).state, QueryState::Canceled);
    }

    /// With a query deadline, the deadline (not the idle timer) ends a
    /// plan that keeps running: the stream aborts with "timed out" even
    /// though operators still advance.
    /// Paused clock for the same reason as the test above: on the wall
    /// clock a starved runner can abort at the idle deadline before the
    /// query deadline, with the wrong error.
    #[tokio::test(start_paused = true)]
    async fn query_deadline_bounds_idle_extensions() {
        let (stream, rows, tracker, qid) = idle_test_stream(Duration::from_millis(50)).await;
        let mut stream = stream.with_query_deadline(Duration::from_millis(150));

        let ticker = tokio::spawn(async move {
            loop {
                rows.add(1);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });

        let item = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("stream must abort once the query deadline passes");
        ticker.abort();
        let err = item
            .expect("stream must yield an item")
            .expect_err("deadline expiry must surface as an error");
        assert!(
            err.to_string().contains("timed out"),
            "unexpected error: {err}"
        );

        let record = find_record(&tracker, qid);
        assert_eq!(record.state, QueryState::Failed);
    }

    /// Finding 403 (3): a stream that keeps yielding batches resets the
    /// idle timer every time and, before the absolute deadline existed,
    /// never timed out. With `with_query_deadline(500ms)` it must error at
    /// about 500ms even though a batch arrives every 100ms.
    ///
    /// Paused clock, like the idle-extension tests: on the wall clock a
    /// starved runner woke the batch timer and the deadline together and
    /// delivered no batch at all (!1407 test job).
    #[tokio::test(start_paused = true)]
    async fn query_deadline_fires_while_batches_still_flow() {
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let finalizer = test_finalizer(tracker.clone(), plan, runtime);
        let qid = finalizer.query_id;
        tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let ticking = futures::stream::unfold(0u32, |i| async move {
            tokio::time::sleep(Duration::from_millis(100)).await;
            Some((Ok::<RecordBatch, DataFusionError>(sample_batch(1)), i + 1))
        });
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, ticking));

        let mut stream = TrackedRecordBatchStream::new(inner, finalizer, None)
            .with_idle_timeout(Duration::from_secs(60))
            .with_query_deadline(Duration::from_millis(500));

        let started = tokio::time::Instant::now();
        let mut batches = 0usize;
        let err = loop {
            match tokio::time::timeout(Duration::from_secs(5), stream.next())
                .await
                .expect("stream must terminate at the deadline, not run forever")
            {
                Some(Ok(_)) => batches += 1,
                Some(Err(e)) => break e,
                None => panic!("deadline must surface as an error, not a clean EOF"),
            }
        };
        let elapsed = started.elapsed();
        assert!(
            err.to_string().contains("timed out"),
            "unexpected error: {err}"
        );
        assert!(
            (Duration::from_millis(400)..Duration::from_millis(1200)).contains(&elapsed),
            "deadline should fire at about 500ms, fired after {elapsed:?}"
        );
        // The property is that the deadline fires WHILE batches are still
        // flowing, not the exact count. Four 100 ms batches fit a 500 ms
        // deadline on an idle machine; a starved CI runner delivered two
        // (!1011 test job), which is still "batches were flowing".
        assert!(
            (1..=5).contains(&batches),
            "some 100ms batches should pass before a 500ms deadline, got {batches}"
        );
        assert!(stream.next().await.is_none());
        assert_eq!(find_record(&tracker, qid).state, QueryState::Failed);
    }

    /// Finding 403 (2): `cancel()` on a stream whose inner is `Pending`
    /// forever must wake the task and resolve the next `poll_next` at once,
    /// not at the idle timer (60s here, so a regression fails via the 2s
    /// outer timeout).
    #[tokio::test]
    async fn cancel_wakes_a_pending_stream_without_idle_timer() {
        let (plan, schema, runtime) = trivial_plan().await;
        let tracker = test_tracker();
        let finalizer = test_finalizer(tracker.clone(), plan, runtime);
        let qid = finalizer.query_id;
        let token = tracker.start(
            qid,
            "test-user",
            None,
            "SELECT 1",
            "test-session",
            None,
            vec![],
            None,
        );

        let pending = futures::stream::pending::<Result<RecordBatch, DataFusionError>>();
        let inner: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(schema, pending));
        let mut stream = TrackedRecordBatchStream::with_cancel_token(inner, finalizer, None, token)
            .with_idle_timeout(Duration::from_secs(60))
            .with_query_deadline(Duration::from_secs(60));

        let canceller = {
            let tracker = Arc::clone(&tracker);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                assert!(
                    tracker.cancel(&qid),
                    "query must be cancellable while in flight"
                );
            })
        };

        let started = Instant::now();
        let item = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("cancel must wake the parked stream");
        canceller.await.unwrap();
        assert!(
            item.is_none(),
            "cancelled stream ends without an error item"
        );
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "cancel took {:?}, should be near-immediate",
            started.elapsed()
        );
        assert_eq!(find_record(&tracker, qid).state, QueryState::Canceled);
        assert_eq!(tracker.active_count(), 0);
    }
}
