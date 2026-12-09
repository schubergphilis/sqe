use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNode;
use datafusion::common::DFSchema;
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool};
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::Expr;
use datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter;
use datafusion::physical_expr::create_physical_expr;
use datafusion::physical_plan::metrics::Count;
use datafusion::physical_plan::PhysicalExpr;
use datafusion::prelude::SessionContext;
use datafusion_proto::bytes::Serializeable;
use futures::{Stream, StreamExt, TryStreamExt};
use iceberg::arrow::RowGroupPruner;
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions};
#[allow(deprecated)]
use parquet::arrow::async_reader::ParquetObjectReader;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet::file::metadata::ParquetMetaData;
use sqe_catalog::late_materialize;
use sqe_spill::{Accounted, ByteBudget};
use tokio::sync::{mpsc, watch, Notify};
use tracing::{debug, info, warn};
use url::Url;

/// Apply `[worker] row_group_pruning` (and its env overlay) once at bootstrap.
pub fn configure_row_group_pruning(enabled: bool) {
    row_group_prune::configure(enabled);
}

use sqe_catalog::FooterCache;
use sqe_metrics::{MetricsRegistry, WorkerMetricsRegistry};
use sqe_planner::{classify_anyhow_error, ScanTask, WorkerFault};

use crate::credential_channel::RefreshableCredentials;
use crate::delete_files::DeleteFiles;
use crate::projection_fill::ProjectionFill;

/// A scan error classified while it was still typed (review finding 602).
///
/// The producer loop turns every failure into `anyhow::Error` before it
/// crosses the mpsc channel, and the Flight service used to stringify that
/// into `Status::internal`. By then a user's expired S3 token and a worker OOM
/// looked identical. `ScanFault` is attached at each emission point, where the
/// `object_store` / parquet / budget error is still a concrete type, so the
/// Flight boundary only has to read [`scan_fault`].
///
/// `Display` shows the wrapped error's own message and `source()` continues
/// its chain, so `{err:#}` on the enclosing `anyhow::Error` prints the same
/// text it did before the tag existed.
#[derive(Debug)]
pub struct ScanFault {
    fault: WorkerFault,
    source: anyhow::Error,
}

impl ScanFault {
    /// Wrap `source` with an explicit classification.
    pub fn tag(fault: WorkerFault, source: anyhow::Error) -> anyhow::Error {
        anyhow::Error::new(Self { fault, source })
    }

    /// Wrap `source` with the classification its typed chain implies. An
    /// error that already carries a tag is returned unchanged.
    pub fn classify(source: anyhow::Error) -> anyhow::Error {
        if tagged_fault(&source).is_some() {
            return source;
        }
        let fault = classify_anyhow_error(&source);
        Self::tag(fault, source)
    }

    /// The classification.
    pub fn fault(&self) -> WorkerFault {
        self.fault
    }
}

impl std::fmt::Display for ScanFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.source)
    }
}

impl std::error::Error for ScanFault {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        // `Display` already printed the wrapped error's outermost message;
        // continue from its first cause so `{:#}` does not repeat it.
        self.source.chain().nth(1)
    }
}

fn tagged_fault(err: &anyhow::Error) -> Option<WorkerFault> {
    err.chain()
        .find_map(|cause| cause.downcast_ref::<ScanFault>().map(ScanFault::fault))
}

/// The [`WorkerFault`] of a scan error: the tag the producer attached, or a
/// best-effort classification of the chain for errors that bypassed it.
pub fn scan_fault(err: &anyhow::Error) -> WorkerFault {
    tagged_fault(err).unwrap_or_else(|| classify_anyhow_error(err))
}

/// Builds the [`ObjectStore`] a scan reads through.
///
/// Called once at setup with `None` (use the ticket's own credentials) and
/// again on every credential refresh with the pushed credentials. Production
/// uses [`s3_object_store_factory`]; the protocol tests install a recording
/// stub so the refresh path is observable without S3.
pub type ObjectStoreFactory = Arc<
    dyn Fn(&ScanTask, Option<&RefreshableCredentials>) -> anyhow::Result<Arc<dyn ObjectStore>>
        + Send
        + Sync
        + 'static,
>;

/// The production factory: an `AmazonS3` store from the ticket's endpoint,
/// region and credentials (or the refreshed ones).
pub fn s3_object_store_factory() -> ObjectStoreFactory {
    Arc::new(
        |task: &ScanTask, refreshed: Option<&RefreshableCredentials>| {
            let store: Arc<dyn ObjectStore> = match refreshed {
                None => Arc::new(build_object_store_with_creds(
                    task,
                    task.credentials.access_key(),
                    task.credentials.secret_key(),
                    task.credentials.session_token(),
                )?),
                Some(creds) => Arc::new(build_object_store_with_creds(
                    task,
                    &creds.access_key_id,
                    &creds.secret_access_key,
                    &creds.session_token,
                )?),
            };
            // Same bucket the builder took; the store cannot be built
            // without one, so the lookup cannot fail here.
            let bucket = task
                .data_file_paths
                .first()
                .and_then(|path| s3_url_to_bucket(path).ok())
                .unwrap_or_default();
            Ok(sqe_catalog::store_metrics::metered(store, "s3", &bucket))
        },
    )
}

/// A decoded batch that carries its scan-budget permit until the consumer
/// (Flight encoder or test drain) drops it.
pub type AccountedBatch = Accounted<RecordBatch>;

/// Stream of accounted `RecordBatch`es produced by [`execute_scan_streaming`].
///
/// Each successful item holds a live [`sqe_spill::BytePermit`]. Dropping the
/// item (or moving the permit into the Flight encoder) releases scan budget
/// and pool reservation. Cancellation / client disconnect drops queued items
/// and returns permits immediately.
pub type ScanBatchStream =
    Pin<Box<dyn Stream<Item = anyhow::Result<AccountedBatch>> + Send + 'static>>;

/// Secondary item-count bound on the scan mpsc channel.
///
/// Byte admission is enforced by [`ByteBudget`]; this item cap is only a
/// scheduling guard so a burst of tiny batches cannot monopolise the runtime.
pub const SCAN_CHANNEL_ITEM_CAPACITY: usize = 16;

/// Rows per decoded scan batch: DataFusion's default `batch_size`, the size
/// the coordinator's operators are tuned for.
const SCAN_READER_BATCH_SIZE: usize = 8192;

/// Reader batch size for a file whose row groups hold `group_rows` rows.
///
/// The parquet reader sizes its decode buffers for the full batch size, and a
/// batch never spans row groups, so a file of 1024-row groups read at 8192
/// would allocate (and charge the scan budget) 8x what each batch holds.
/// Capping at the largest row group keeps buffers no larger than a batch can
/// fill.
fn scan_batch_size(group_rows: impl Iterator<Item = i64>) -> usize {
    let largest = group_rows.max().unwrap_or(0);
    usize::try_from(largest)
        .unwrap_or(SCAN_READER_BATCH_SIZE)
        .clamp(1, SCAN_READER_BATCH_SIZE)
}

/// Per-file batch stream returned by [`open_task_stream`].
///
/// The item error is `anyhow` rather than `ParquetError` because a Hive task
/// may be CSV or line-delimited JSON, whose readers fail with an `ArrowError`.
/// Unifying at the boundary keeps one producer loop instead of one per format.
type FileBatchStream = Pin<Box<dyn Stream<Item = anyhow::Result<RecordBatch>> + Send>>;

/// Result of opening one data file: its batch stream, schema, and byte size.
type OpenedFile = anyhow::Result<(FileBatchStream, SchemaRef, u64)>;

/// A boxed, in-flight open of one data file (#234 depth-1 prefetch).
type PendingOpen = Pin<Box<dyn std::future::Future<Output = OpenedFile> + Send>>;

/// Wraps the scan mpsc receiver so queue-resident gauges track accounted
/// batches. The permit travels with the batch; this wrapper only adjusts the
/// queue gauge (not the budget charge).
struct QueueTrackedScanStream {
    inner: tokio_stream::wrappers::ReceiverStream<anyhow::Result<AccountedBatch>>,
    queue_bytes: Arc<AtomicUsize>,
    space: Arc<Notify>,
    metrics: Option<Arc<WorkerMetricsRegistry>>,
    scan_budget: ScanBudget,
}

impl Stream for QueueTrackedScanStream {
    type Item = anyhow::Result<AccountedBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                let sz = batch.charged_bytes();
                let _ = self
                    .queue_bytes
                    .try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                        Some(cur.saturating_sub(sz))
                    });
                self.space.notify_waiters();
                if let Some(ref m) = self.metrics {
                    m.scan_queue_resident_bytes
                        .set(self.queue_bytes.load(Ordering::Relaxed) as f64);
                    // Decode residency = live decode-lane charge (ownership, not history).
                    m.scan_decode_resident_bytes
                        .set(self.scan_budget.decode().used_bytes() as f64);
                }
                Poll::Ready(Some(Ok(batch)))
            }
            other => other,
        }
    }
}

/// Share of a [`ScanBudget`] reserved for the fetch lane: one accounting unit
/// in four. The rest admits decoded batches.
const SCAN_FETCH_LANE_DEN: usize = 4;

/// The worker-wide scan byte budget, in two lanes.
///
/// `[worker.memory] scan_budget` is ONE number, but it pays for two kinds of
/// residency with different release rules. Decoded Arrow batches are released
/// as the Flight consumer drains them. The fetch charge for an open parquet
/// file (its compressed row groups in the reader) is released only when the
/// file is fully drained, which itself needs batch admissions. Charging both
/// against one budget deadlocks the moment the budget is shared across
/// scans: eight concurrent DoGets each holding a `capacity / 8` fetch permit
/// fill the budget, every one of them then waits in `acquire` for its first
/// batch, and nothing can ever release. The per-scan budget that
/// `do_get` used to derive hid that, because no two scans shared a budget
/// (issue #407).
///
/// Splitting the capacity into a fetch lane and a decode lane keeps the
/// invariant that a fetch permit can never occupy decode capacity: a scan
/// holding a fetch permit always gets its batches admitted once the
/// consumer drains, so the wait is backpressure, not a cycle.
#[derive(Clone, Debug)]
pub struct ScanBudget {
    decode: ByteBudget,
    fetch: ByteBudget,
}

impl ScanBudget {
    /// A scan budget of `capacity_bytes` with the default 64 KiB unit.
    pub fn new(capacity_bytes: usize, pool: Option<Arc<dyn MemoryPool>>) -> Self {
        Self::with_granularity(capacity_bytes, sqe_spill::DEFAULT_BUDGET_GRANULARITY, pool)
    }

    /// A scan budget split in whole accounting units so the two lanes sum
    /// to `capacity_bytes` rounded UP to one unit, never more. Below two
    /// units the fetch lane is empty and fetch charges are skipped.
    pub fn with_granularity(
        capacity_bytes: usize,
        unit_bytes: usize,
        pool: Option<Arc<dyn MemoryPool>>,
    ) -> Self {
        let unit = unit_bytes.max(1);
        let units = capacity_bytes.div_ceil(unit).max(1);
        let fetch_units = if units >= 2 {
            (units / SCAN_FETCH_LANE_DEN).max(1)
        } else {
            0
        };
        let decode_units = units - fetch_units;
        Self {
            decode: ByteBudget::with_granularity("scan", decode_units * unit, unit, pool.clone()),
            fetch: ByteBudget::with_granularity("scan-fetch", fetch_units * unit, unit, pool),
        }
    }

    /// Lane that admits decoded batches.
    pub fn decode(&self) -> &ByteBudget {
        &self.decode
    }

    /// Lane that charges an open file's compressed bytes while it streams.
    pub fn fetch(&self) -> &ByteBudget {
        &self.fetch
    }

    /// Both lanes together, aligned to whole units.
    pub fn capacity_bytes(&self) -> usize {
        self.decode.capacity_bytes() + self.fetch.capacity_bytes()
    }

    /// Bytes charged across both lanes.
    pub fn used_bytes(&self) -> usize {
        self.decode.used_bytes() + self.fetch.used_bytes()
    }

    /// Decode capacity still free: what this worker would admit for the next
    /// batch, which is the number the coordinator schedules on.
    pub fn free_bytes(&self) -> usize {
        self.decode.free_bytes()
    }

    /// Accounting unit shared by both lanes.
    pub fn unit_bytes(&self) -> usize {
        self.decode.unit_bytes()
    }

    /// Fetch charge for a file of `file_bytes`: capped at half the fetch lane
    /// so one multi-GB file cannot hold every other scan's open at the door,
    /// and at least one byte so the charge is never a no-op.
    fn fetch_charge(&self, file_bytes: u64) -> usize {
        (file_bytes as usize)
            .min(self.fetch.capacity_bytes() / 2)
            .max(1)
    }
}

/// Build a default scan budget from the session pool when the caller did not
/// supply one (standalone tests / legacy call sites).
pub(crate) fn default_scan_budget(session_ctx: &SessionContext) -> ScanBudget {
    let pool = session_ctx.runtime_env().memory_pool.clone();
    let limit = match pool.memory_limit() {
        MemoryLimit::Finite(n) => n,
        // Unbounded pool: give the scan a generous but finite budget so
        // ItemTooLarge still works and tests stay deterministic.
        _ => 512 * 1024 * 1024,
    };
    // 50% of the pool for scan so operators/Flight retain headroom when no
    // explicit [worker.memory] config is wired.
    ScanBudget::new(limit / 2, Some(pool))
}

/// Admit `batch_bytes` against the decode lane, reusing the pre-decode
/// permit when it already covers the batch. Otherwise the pre-permit is
/// dropped BEFORE the real acquire: holding it while waiting would be a
/// hold-and-wait on the same lane, which deadlocks once every scan does it.
async fn admit_decoded(
    decode: &ByteBudget,
    pre: Option<sqe_spill::BytePermit>,
    batch_bytes: usize,
) -> sqe_spill::Result<sqe_spill::BytePermit> {
    if let Some(p) = pre {
        if p.charged_bytes() >= batch_bytes {
            return Ok(p);
        }
        drop(p);
    }
    decode.acquire(batch_bytes).await
}

/// Reserve decode capacity BEFORE the next batch is decoded, sized from the
/// previous batch of the same scan (batches of one file are alike). Zero
/// means no estimate yet, so nothing is reserved and the first batch pays
/// after decode as before. Issue #407's "acquire before decode": a scan
/// whose budget lane is full stops pulling from the parquet reader instead
/// of decoding into RAM and then waiting with the batch resident.
async fn pre_admit(
    decode: &ByteBudget,
    estimate_bytes: usize,
) -> sqe_spill::Result<Option<sqe_spill::BytePermit>> {
    if estimate_bytes == 0 {
        return Ok(None);
    }
    decode.acquire(estimate_bytes).await.map(Some)
}

/// Decode the coordinator's pushed-down predicate (#233) from its serialized
/// `Expr` bytes. Returns `None` when no predicate was pushed or when decoding
/// fails. A decode failure is non-fatal: the worker simply ships every
/// projected row and the coordinator's authoritative `FilterExec` filters them.
///
/// Function calls resolve against `session_ctx`. `Expr::from_bytes` decodes
/// against an empty registry, so any call (`abs`, `ST_Intersects`) failed
/// the decode and the whole predicate was dropped (#863).
fn decode_pushed_predicate(task: &ScanTask, session_ctx: &SessionContext) -> Option<Expr> {
    let bytes = task.predicate_proto.as_ref()?;
    match Expr::from_bytes_with_ctx(bytes, &session_ctx.task_ctx()) {
        Ok(expr) => Some(expr),
        Err(e) => {
            warn!(
                fragment_id = %task.fragment_id,
                error = %e,
                "Failed to decode pushed-down predicate; ignoring it (coordinator \
                 still filters authoritatively)"
            );
            None
        }
    }
}

/// Build a `PhysicalExpr` for `predicate` against the full parquet `file_schema`
/// (before projection), so a predicate column outside the projection still
/// resolves. Returns `None` on any planning error (non-fatal: skip worker-side
/// filtering for this file).
/// Row-group pruning for a worker scan task (#369, worker half).
///
/// The coordinator's local scan path prunes row groups four ways before it
/// decodes anything: manifest bounds, row-group min/max statistics, the page
/// index, and (for sealed membership sets) parquet bloom filters. All of that
/// lives in the vendored iceberg-rust reader, which the worker does not use.
/// The worker reads parquet directly, selects row groups ONLY by the ticket's
/// morsel range, and uses the pushed predicate solely for a two-phase
/// `RowFilter`. So the same scan prunes strictly worse when it is distributed,
/// and the bounds conjuncts that already ride every ticket are ignored.
///
/// This closes the statistics half with DataFusion's own public
/// `RowGroupAccessPlanFilter::prune_by_statistics`, so the min/max semantics,
/// null-count handling and type coercions stay upstream's problem rather than
/// becoming a second implementation to keep in sync. The bloom half is not
/// here: DataFusion keeps `prune_by_bloom_filters` and `BloomFilterStatistics`
/// `pub(crate)`, so it cannot be reused, and probing needs data written with
/// bloom filters (the bench's `--bloom-filter` is opt-in and off by default).
mod row_group_prune {
    use std::sync::Arc;

    use arrow_schema::SchemaRef;
    use datafusion::datasource::physical_plan::parquet::{
        ParquetAccessPlan, ParquetFileMetrics, RowGroupAccessPlanFilter,
    };
    use datafusion::physical_expr::expressions::{BinaryExpr, InListExpr};
    use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
    use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
    use datafusion::physical_plan::PhysicalExpr;
    use parquet::file::metadata::ParquetMetaData;

    /// Kill switch for worker row-group statistics pruning.
    ///
    /// Set `SQE_WORKER_ROW_GROUP_PRUNING=0` (or `false`/`off`/`no`) to skip it.
    /// An env var rather than a config field on purpose: it exists so pruning
    /// on and pruning off can be A/B'd on ONE binary, and so an operator can
    /// disable a change that silently narrows what a worker reads without
    /// waiting for a release.
    ///
    /// Read once and cached: the value cannot change within a process, and a
    /// per-file `std::env::var` on the scan path would be a lock acquisition
    /// per file for no reason.
    static PRUNING_ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();

    pub fn configure(enabled: bool) {
        let _ = PRUNING_ENABLED.set(enabled);
    }

    pub(super) fn pruning_enabled() -> bool {
        *PRUNING_ENABLED.get_or_init(|| true)
    }

    /// The switch's parsing, split out so it is testable without touching the
    /// process environment. Tests that set env vars race every other test in
    /// the binary: an earlier version of this file did exactly that and made
    /// `statistics_pruning_keeps_only_the_matching_row_group` fail depending on
    /// thread interleaving.
    ///
    /// Unset, or any value that is not a recognised negative, leaves pruning
    /// ON, so a typo cannot silently disable a scan optimization.
    #[cfg(test)]
    pub(super) fn enabled_from_env(value: Option<&str>) -> bool {
        match value {
            Some(raw) => !matches!(
                raw.trim().to_ascii_lowercase().as_str(),
                "0" | "false" | "off" | "no"
            ),
            None => true,
        }
    }

    /// Largest `InList` a conjunct may carry and still be handed to
    /// `PruningPredicate`.
    ///
    /// Pruning rewrites `col IN (a, b, c)` into a disjunction over min/max, so
    /// cost grows with the list. A sealed hash-join runtime filter can carry
    /// tens of thousands of keys (up to `runtime_filter_inlist_max_values`,
    /// 65536 by default, and SF10 SSB partkey reaches it), and building that
    /// predicate costs more than the pruning can return. The vendored iceberg
    /// stats evaluator draws the same line at 200 literals.
    ///
    /// Conjuncts over the cap are DROPPED from the pruning predicate only.
    /// They still apply as a `RowFilter`, so the scan's result is unchanged;
    /// membership pruning for large key sets is a bloom-filter job (#369's
    /// other half), not a min/max one.
    const MAX_PRUNING_INLIST_VALUES: usize = 200;

    /// Split `expr` at top-level ANDs and keep the conjuncts worth pruning on.
    ///
    /// Only top-level ANDs split: a conjunct under an OR cannot be dropped
    /// without changing what the predicate means, and dropping half of an OR
    /// would make the pruning predicate WRONG rather than merely weaker.
    pub(super) fn stats_prunable_conjuncts(
        expr: &Arc<dyn PhysicalExpr>,
        out: &mut Vec<Arc<dyn PhysicalExpr>>,
    ) {
        if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
            if *binary.op() == datafusion::logical_expr::Operator::And {
                stats_prunable_conjuncts(binary.left(), out);
                stats_prunable_conjuncts(binary.right(), out);
                return;
            }
        }
        if !oversized_inlist(expr) {
            out.push(Arc::clone(expr));
        }
    }

    /// True when this expression tree contains an `InList` above the cap.
    fn oversized_inlist(expr: &Arc<dyn PhysicalExpr>) -> bool {
        if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
            if in_list.list().len() > MAX_PRUNING_INLIST_VALUES {
                return true;
            }
        }
        expr.children().iter().any(|child| oversized_inlist(child))
    }

    /// Row groups that survive min/max pruning, given the candidates the
    /// morsel selection already allows.
    ///
    /// Returns `None` when nothing could be pruned, so the caller leaves the
    /// existing selection untouched. Pruning is an optimization and never a
    /// correctness requirement: an unsupported predicate, a schema mismatch, or
    /// a missing statistic all keep every candidate.
    pub(super) fn prune_row_groups(
        metadata: &ParquetMetaData,
        file_schema: &SchemaRef,
        predicate: &Arc<dyn PhysicalExpr>,
        candidates: &[usize],
        file_path: &str,
    ) -> Option<Vec<usize>> {
        let n_groups = metadata.num_row_groups();
        if n_groups == 0 || candidates.is_empty() {
            return None;
        }

        let mut conjuncts = Vec::new();
        stats_prunable_conjuncts(predicate, &mut conjuncts);
        let combined = conjuncts.into_iter().reduce(|left, right| {
            Arc::new(BinaryExpr::new(
                left,
                datafusion::logical_expr::Operator::And,
                right,
            )) as Arc<dyn PhysicalExpr>
        })?;

        let pruning = PruningPredicateBuilder::new()
            .with_file_schema(Arc::clone(file_schema))
            .try_build(combined)
            .ok()?;

        // `prune_by_statistics` asserts the access plan covers every row group,
        // so start from all-scan and skip the ones the morsel already excluded.
        let mut plan = ParquetAccessPlan::new_all(n_groups);
        for idx in 0..n_groups {
            if !candidates.contains(&idx) {
                plan.skip(idx);
            }
        }

        let mut filter = RowGroupAccessPlanFilter::new(plan);
        let metrics_set = ExecutionPlanMetricsSet::new();
        let file_metrics = ParquetFileMetrics::new(0, file_path, &metrics_set);
        filter.prune_by_statistics(
            file_schema.as_ref(),
            metadata.file_metadata().schema_descr(),
            metadata.row_groups(),
            &pruning,
            &file_metrics,
        );

        let kept: Vec<usize> = filter.row_group_indexes().collect();
        if kept.len() == candidates.len() {
            None
        } else {
            Some(kept)
        }
    }
}

fn build_physical_predicate(
    predicate: &Expr,
    file_schema: &SchemaRef,
    fragment_id: &str,
) -> Option<Arc<dyn PhysicalExpr>> {
    let df_schema = match DFSchema::try_from(file_schema.as_ref().clone()) {
        Ok(s) => s,
        Err(e) => {
            warn!(fragment_id = %fragment_id, error = %e, "DFSchema build failed for predicate");
            return None;
        }
    };
    // The predicate is typed by the scanned table schema, the file by its
    // writer: an `int` since promoted to `bigint`, or a timestamptz the file
    // labels "UTC" where the plan says "+00:00". Bound as-is, the comparison
    // failed at evaluation and took the whole scan down; coerce it against the
    // file's types the way the planner coerces against the table's.
    let predicate = match predicate
        .clone()
        .rewrite(&mut TypeCoercionRewriter::new(&df_schema))
    {
        Ok(coerced) => coerced.data,
        Err(e) => {
            warn!(fragment_id = %fragment_id, error = %e, "Predicate coercion to file types failed");
            return None;
        }
    };
    let ctx = SessionContext::new();
    match create_physical_expr(
        &predicate,
        &df_schema,
        ctx.state().execution_props(),
        // DataFusion 55 added a planning context for subqueries and lambda
        // scoping. A worker-side scan predicate has neither, so the default is
        // correct.
        &PhysicalPlanningContext::default(),
    ) {
        Ok(expr) => Some(expr),
        Err(e) => {
            warn!(fragment_id = %fragment_id, error = %e, "Physical predicate build failed");
            None
        }
    }
}

/// Execute a scan task by reading Parquet files from S3 and returning Arrow RecordBatches.
///
/// The `session_ctx` parameter supplies the DataFusion [`SessionContext`] whose
/// `RuntimeEnv` carries the configured memory pool. Each batch read is
/// accounted against that pool via a [`MemoryConsumer`] reservation so the
/// worker respects its memory limit.
///
/// When `metrics` is provided, the function records:
/// - `sqe_worker_fragments_executed_total` (incremented by 1)
/// - `sqe_worker_rows_scanned_total` (incremented by total rows read)
/// - `sqe_worker_bytes_read_total` (incremented by storage bytes read)
/// - `sqe_worker_fragment_duration_seconds` (observed elapsed wall time)
///
/// When `credential_rx` is provided, the executor checks for refreshed credentials
/// before each file read. If new credentials are available, the S3 object store is
/// rebuilt with the updated credentials so that long-running scans survive credential
/// expiry.
///
/// When `footer_cache` is provided, parsed Parquet footers (metadata) are cached
/// across files and queries using an LRU cache. On cache hit the footer is not
/// re-fetched from S3, reducing latency for repeated scans of the same files.
///
/// When `filter_expr` is provided and late materialization is beneficial
/// (predicate columns are a proper subset of projected columns), builds an
/// arrow-rs `RowFilter` for two-phase Parquet scans: Phase 1 reads only
/// predicate columns and evaluates the filter; Phase 2 reads remaining
/// projection columns only for surviving rows. This can reduce S3 I/O by
/// 10-50x for selective queries on wide tables.
/// Streaming variant of [`execute_scan`]: returns the schema synchronously
/// and yields accounted `RecordBatch`es from the in-flight Parquet streams
/// without materialising the full scan in memory.
///
/// Builds an S3 [`ObjectStore`] from the task's credentials and a default
/// [`ScanBudget`] from the session pool. Prefer
/// [`execute_scan_streaming_with_store`] for local fixtures or an explicit
/// budget from `[worker.memory]`.
pub async fn execute_scan_streaming(
    task: ScanTask,
    metrics: Option<Arc<WorkerMetricsRegistry>>,
    session_ctx: SessionContext,
    credential_rx: Option<watch::Receiver<Option<RefreshableCredentials>>>,
    footer_cache: Option<Arc<FooterCache>>,
    coordinator_metrics: Option<Arc<MetricsRegistry>>,
) -> anyhow::Result<(SchemaRef, ScanBatchStream)> {
    execute_scan_streaming_with_factory(
        task,
        metrics,
        session_ctx,
        credential_rx,
        footer_cache,
        coordinator_metrics,
        s3_object_store_factory(),
        None,
    )
    .await
}

/// Like [`execute_scan_streaming`], with the [`ObjectStoreFactory`] that
/// builds the initial store and every refreshed one, and an optional
/// worker-wide [`ScanBudget`] (`None` derives one from the session pool).
///
/// This is the seam the Flight service and the protocol tests share: the
/// service passes the production S3 factory, the tests pass a stub that
/// records which credentials each `get` used.
///
/// Boxed at the definition (compile time): awaited unboxed, the whole scan
/// state machine sat inside the Flight service's `do_get` future and its
/// `Send` proof walked it, 2.8 s of this crate (`-Zself-profile`,
/// 2026-09-27). Same device as the coordinator's `QueryHandler::execute`.
#[allow(clippy::too_many_arguments)]
pub fn execute_scan_streaming_with_factory(
    task: ScanTask,
    metrics: Option<Arc<WorkerMetricsRegistry>>,
    session_ctx: SessionContext,
    credential_rx: Option<watch::Receiver<Option<RefreshableCredentials>>>,
    footer_cache: Option<Arc<FooterCache>>,
    coordinator_metrics: Option<Arc<MetricsRegistry>>,
    store_factory: ObjectStoreFactory,
    scan_budget: Option<ScanBudget>,
) -> futures::future::BoxFuture<'static, anyhow::Result<(SchemaRef, ScanBatchStream)>> {
    Box::pin(execute_scan_streaming_with_factory_inner(
        task,
        metrics,
        session_ctx,
        credential_rx,
        footer_cache,
        coordinator_metrics,
        store_factory,
        scan_budget,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn execute_scan_streaming_with_factory_inner(
    task: ScanTask,
    metrics: Option<Arc<WorkerMetricsRegistry>>,
    session_ctx: SessionContext,
    credential_rx: Option<watch::Receiver<Option<RefreshableCredentials>>>,
    footer_cache: Option<Arc<FooterCache>>,
    coordinator_metrics: Option<Arc<MetricsRegistry>>,
    store_factory: ObjectStoreFactory,
    scan_budget: Option<ScanBudget>,
) -> anyhow::Result<(SchemaRef, ScanBatchStream)> {
    if task.data_file_paths.is_empty() {
        return Err(ScanFault::tag(
            WorkerFault::TaskInvalid,
            anyhow::anyhow!("ScanTask has no data files"),
        ));
    }
    // A store that cannot even be built from the ticket (bad endpoint, no
    // region) is the coordinator's mistake, not this worker's.
    let store = store_factory(&task, None).map_err(|e| {
        ScanFault::tag(
            WorkerFault::TaskInvalid,
            e.context("building the object store from the scan ticket"),
        )
    })?;
    scan_streaming_inner(
        task,
        metrics,
        session_ctx,
        store,
        credential_rx,
        footer_cache,
        coordinator_metrics,
        Some(store_factory),
        scan_budget,
    )
    .await
}

/// Like [`execute_scan_streaming`], but uses a caller-supplied [`ObjectStore`]
/// and optional [`ScanBudget`].
///
/// When `scan_budget` is `None`, a default budget is derived from the session
/// pool (half the finite limit). When `allow_credential_refresh` is `false`,
/// the store is fixed for the lifetime of the scan; when `true`, refreshed
/// credentials rebuild it through [`s3_object_store_factory`].
#[allow(clippy::too_many_arguments)]
pub async fn execute_scan_streaming_with_store(
    task: ScanTask,
    metrics: Option<Arc<WorkerMetricsRegistry>>,
    session_ctx: SessionContext,
    initial_store: Arc<dyn ObjectStore>,
    credential_rx: Option<watch::Receiver<Option<RefreshableCredentials>>>,
    footer_cache: Option<Arc<FooterCache>>,
    coordinator_metrics: Option<Arc<MetricsRegistry>>,
    allow_credential_refresh: bool,
    scan_budget: Option<ScanBudget>,
) -> anyhow::Result<(SchemaRef, ScanBatchStream)> {
    let store_factory = allow_credential_refresh.then(s3_object_store_factory);
    scan_streaming_inner(
        task,
        metrics,
        session_ctx,
        initial_store,
        credential_rx,
        footer_cache,
        coordinator_metrics,
        store_factory,
        scan_budget,
    )
    .await
}

/// Rebuild `store` when refreshed credentials arrived since the last check.
///
/// Runs before EVERY file open after the first, including the depth-1
/// prefetch of file two. The check used to live only inside the per-file
/// loop, after that first prefetch had already been issued with the original
/// store, so credentials refreshed during file one were not applied until
/// file three (finding 611, `credential_refresh_mid_scan`).
///
/// The task's delete files follow the same credentials as the data files.
fn apply_refreshed_credentials(
    task: &ScanTask,
    credential_rx: Option<&mut watch::Receiver<Option<RefreshableCredentials>>>,
    store_factory: Option<&ObjectStoreFactory>,
    store: &mut Arc<dyn ObjectStore>,
    deletes: &mut Option<DeleteFiles>,
) {
    let (Some(rx), Some(factory)) = (credential_rx, store_factory) else {
        return;
    };
    if !rx.has_changed().unwrap_or(false) {
        return;
    }
    let Some(creds) = rx.borrow_and_update().clone() else {
        return;
    };
    info!(
        fragment_id = %task.fragment_id,
        expiry = %creds.expiry,
        "Applying refreshed credentials for next file read"
    );
    match factory(task, Some(&creds)) {
        Ok(s) => *store = s,
        Err(e) => warn!(
            fragment_id = %task.fragment_id,
            error = %e,
            "Failed to rebuild object store with refreshed credentials"
        ),
    }
    if let Some(current) = deletes.as_ref() {
        match current.with_credentials(task, &creds) {
            Ok(d) => *deletes = Some(d),
            Err(e) => warn!(
                fragment_id = %task.fragment_id,
                error = %e,
                "Failed to rebuild delete-file reader with refreshed credentials"
            ),
        }
    }
}

/// Shared body of the streaming entry points. `store_factory == None` fixes
/// the store for the life of the scan (no credential refresh).
#[allow(clippy::too_many_arguments)]
async fn scan_streaming_inner(
    task: ScanTask,
    metrics: Option<Arc<WorkerMetricsRegistry>>,
    session_ctx: SessionContext,
    initial_store: Arc<dyn ObjectStore>,
    credential_rx: Option<watch::Receiver<Option<RefreshableCredentials>>>,
    footer_cache: Option<Arc<FooterCache>>,
    coordinator_metrics: Option<Arc<MetricsRegistry>>,
    store_factory: Option<ObjectStoreFactory>,
    scan_budget: Option<ScanBudget>,
) -> anyhow::Result<(SchemaRef, ScanBatchStream)> {
    if task.data_file_paths.is_empty() {
        return Err(ScanFault::tag(
            WorkerFault::TaskInvalid,
            anyhow::anyhow!("ScanTask has no data files"),
        ));
    }

    // A Hive task's format decides which reader opens its files. All three
    // declared formats have one as of cycle 5 task 5, so this no longer refuses
    // anything -- but the match is exhaustive on purpose: a format added to
    // `HiveScanFormat` with no reader must be a compile error here rather than
    // a corrupt-footer error several layers down inside a parquet read.
    //
    // The refusal that used to live here also gated `servability`'s parquet-only
    // rule. Both had to be lifted together: leaving either in place makes the
    // new readers unreachable while every CSV table keeps falling back, which
    // looks exactly like success.
    let hive_ctx: Option<Arc<(sqe_planner::HiveScanDescriptor, SchemaRef)>> = match &task.hive {
        None => None,
        Some(d) => {
            match d.format {
                sqe_planner::HiveScanFormat::Parquet
                | sqe_planner::HiveScanFormat::Csv
                | sqe_planner::HiveScanFormat::Json => {}
            }
            let full = crate::hive_partition::full_schema_of(d)
                .map_err(|e| ScanFault::tag(WorkerFault::TaskInvalid, anyhow::anyhow!(e)))?;
            Some(Arc::new((d.clone(), full)))
        }
    };

    // The declared projection for an Iceberg task whose projected columns
    // evolved (#831). Without it the stream takes the first file's shape, and a
    // fragment mixing files from before and after an ADD COLUMN fails.
    let fill: Option<Arc<ProjectionFill>> = if hive_ctx.is_none() {
        ProjectionFill::from_task(&task).map_err(|e| ScanFault::tag(WorkerFault::TaskInvalid, e))?
    } else {
        None
    };

    // Position deletes and deletion vectors of the task's data files, read
    // before each file opens (`ScanTask::delete_tasks`).
    let deletes =
        DeleteFiles::from_task(&task).map_err(|e| ScanFault::tag(WorkerFault::TaskInvalid, e))?;

    let start = std::time::Instant::now();
    let scan_budget = scan_budget.unwrap_or_else(|| default_scan_budget(&session_ctx));

    // Decode the coordinator's pushed-down predicate once (#233).
    let predicate = decode_pushed_predicate(&task, &session_ctx);
    let row_limit = task.limit;

    let first_path = task.data_file_paths[0].clone();

    let (mut first_stream, first_schema, first_bytes) = open_task_stream(
        &task,
        &first_path,
        initial_store.clone(),
        footer_cache.as_deref(),
        predicate.as_ref(),
        task.file_sizes_bytes.first().copied(),
        coordinator_metrics.as_deref(),
        hive_ctx.as_ref(),
        deletes.as_ref(),
    )
    .await
    .map_err(ScanFault::classify)?;

    // A Hive scan's output carries the partition columns too, so the schema
    // reported to the caller is the full one, not the data file's. Taken here,
    // before `hive_ctx` moves into the producer task.
    let out_schema: SchemaRef = match (&hive_ctx, &fill) {
        (Some(ctx), _) => Arc::clone(&ctx.1),
        (None, Some(fill)) => Arc::clone(fill.schema()),
        // `emit_batch` unshreds a shredded variant, so the stream declares
        // the unshredded storage.
        (None, None) => sqe_core::variant::unshred_schema(&first_schema),
    };

    let (tx, rx) = mpsc::channel::<anyhow::Result<AccountedBatch>>(SCAN_CHANNEL_ITEM_CAPACITY);
    let queue_bytes = Arc::new(AtomicUsize::new(0));
    let queue_space = Arc::new(Notify::new());

    let task = Arc::new(task);
    let task_for_producer = task.clone();
    let metrics_clone = metrics.clone();
    let coord_metrics_clone = coordinator_metrics.clone();
    let footer_cache_clone = footer_cache.clone();
    let predicate_clone = predicate.clone();
    let credential_rx_clone = credential_rx.clone();
    let queue_bytes_producer = queue_bytes.clone();
    let queue_space_producer = queue_space.clone();
    let scan_budget_producer = scan_budget.clone();

    tokio::spawn(async move {
        let task = task_for_producer;
        let metrics = metrics_clone;
        let coordinator_metrics = coord_metrics_clone;
        let footer_cache = footer_cache_clone;
        let predicate = predicate_clone;
        let credential_rx = credential_rx_clone;
        let queue_bytes = queue_bytes_producer;
        let queue_space = queue_space_producer;
        let scan_budget = scan_budget_producer;

        let initial_store: Arc<dyn ObjectStore> = initial_store;
        let mut total_rows: usize = 0;
        let mut total_bytes: u64 = first_bytes;
        // Charged decode bytes of the last batch this scan emitted: the
        // pre-decode estimate for the next one. Zero until the first batch.
        let mut estimate: usize = 0;

        /// Send a budget refusal. This worker's memory, not the user's data;
        /// another worker may have room.
        async fn send_exhausted(
            tx: &mpsc::Sender<anyhow::Result<AccountedBatch>>,
            e: sqe_spill::BudgetError,
        ) {
            let _ = tx
                .send(Err(ScanFault::tag(
                    WorkerFault::WorkerResourceExhausted,
                    anyhow::anyhow!(e),
                )))
                .await;
        }

        /// Charge an open file's compressed bytes against the fetch lane
        /// while it streams. Waits for lane capacity (issue #407: a try_acquire
        /// that skipped the charge let parquet decode run unbounded), which is
        /// safe because the lane is never occupied by batch permits. An empty
        /// lane (budget below two units) skips the charge. `Err` is fatal.
        async fn acquire_fetch(
            scan_budget: &ScanBudget,
            file_bytes: u64,
            metrics: &Option<Arc<WorkerMetricsRegistry>>,
        ) -> sqe_spill::Result<Option<sqe_spill::BytePermit>> {
            let permit = if scan_budget.fetch().capacity_bytes() == 0 {
                None
            } else {
                Some(
                    scan_budget
                        .fetch()
                        .acquire(scan_budget.fetch_charge(file_bytes))
                        .await?,
                )
            };
            if let Some(m) = metrics {
                m.scan_fetch_resident_bytes
                    .set(permit.as_ref().map(|p| p.charged_bytes()).unwrap_or(0) as f64);
            }
            Ok(permit)
        }

        /// Wait until the outbound queue is at or below `watermark`, or the
        /// Flight consumer is gone. Registers on `space` before the load so
        /// a decrement's `notify_waiters` cannot be lost. Returns `false`
        /// when `tx` is closed so a detached producer cannot spin forever
        /// holding a fetch permit (issue #407 hold).
        async fn wait_queue_below(
            queue_bytes: &AtomicUsize,
            space: &Notify,
            watermark: usize,
            tx: &mpsc::Sender<anyhow::Result<AccountedBatch>>,
        ) -> bool {
            let future = space.notified();
            tokio::pin!(future);
            loop {
                if tx.is_closed() {
                    return false;
                }
                future.as_mut().enable();
                if queue_bytes.load(Ordering::Relaxed) <= watermark {
                    return true;
                }
                tokio::select! {
                    _ = future.as_mut() => {}
                    _ = tx.closed() => return false,
                }
                future.set(space.notified());
            }
        }

        /// Admit one decoded batch against the decode lane (reusing `pre`
        /// when it covers the batch, waiting for capacity otherwise), wrap it
        /// in [`Accounted`], and send it. Returns the charged bytes, or `None`
        /// on fatal error or consumer disconnect.
        #[allow(clippy::too_many_arguments)]
        async fn emit_batch(
            tx: &mpsc::Sender<anyhow::Result<AccountedBatch>>,
            scan_budget: &ScanBudget,
            queue_bytes: &AtomicUsize,
            queue_space: &Notify,
            metrics: &Option<Arc<WorkerMetricsRegistry>>,
            pre: Option<sqe_spill::BytePermit>,
            batch: RecordBatch,
            hive: Option<&Arc<(sqe_planner::HiveScanDescriptor, SchemaRef)>>,
            fill: Option<&Arc<ProjectionFill>>,
        ) -> Option<usize> {
            // A V3 variant a shredding writer produced decodes with a
            // `typed_value` group; fold it back into the unshredded storage
            // the coordinator plans against, before the fill casts by type.
            let batch = match sqe_core::variant::unshred_batch(&batch) {
                Ok(b) => b,
                Err(e) => {
                    let _ = tx.send(Err(ScanFault::classify(anyhow::anyhow!(e)))).await;
                    return None;
                }
            };
            // Reshape to the declared projection (#831) before sizing, for the
            // same reason as the Hive columns below: a filled column allocates.
            let batch = match fill {
                None => batch,
                Some(fill) => match fill.conform(&batch) {
                    Ok(b) => b,
                    Err(e) => {
                        let _ = tx.send(Err(ScanFault::classify(e))).await;
                        return None;
                    }
                },
            };
            // Materialize Hive partition columns BEFORE sizing. Doing it after
            // the permit is acquired would leave the worker holding more memory
            // than it reserved: a partition column allocates one value per row,
            // and `Accounted::get_mut` would not complain. See design.md.
            let batch = match hive {
                None => batch,
                Some(ctx) => {
                    let (desc, full) = ctx.as_ref();
                    match crate::hive_partition::append_partition_columns(&batch, desc, full) {
                        Ok(b) => b,
                        Err(e) => {
                            let _ = tx.send(Err(ScanFault::classify(anyhow::anyhow!(e)))).await;
                            return None;
                        }
                    }
                }
            };
            let batch_bytes = batch.get_array_memory_size();
            let permit = match admit_decoded(scan_budget.decode(), pre, batch_bytes).await {
                Ok(p) => p,
                Err(e) => {
                    send_exhausted(tx, e).await;
                    return None;
                }
            };
            if let Some(m) = metrics {
                m.scan_decode_resident_bytes
                    .set(scan_budget.decode().used_bytes() as f64);
            }
            let charged = permit.charged_bytes();
            queue_bytes.fetch_add(charged, Ordering::Relaxed);
            if let Some(m) = metrics {
                m.scan_queue_resident_bytes
                    .set(queue_bytes.load(Ordering::Relaxed) as f64);
            }
            let accounted = Accounted::new(batch, permit, batch_bytes);
            if tx.send(Ok(accounted)).await.is_err() {
                // Consumer dropped: Accounted is dropped by send error path
                // (value not moved), so the permit releases. Reverse queue gauge.
                let _ = queue_bytes.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                    Some(cur.saturating_sub(charged))
                });
                queue_space.notify_waiters();
                if let Some(m) = metrics {
                    m.scan_queue_resident_bytes
                        .set(queue_bytes.load(Ordering::Relaxed) as f64);
                    m.scan_decode_resident_bytes
                        .set(scan_budget.decode().used_bytes() as f64);
                }
                return None;
            }
            Some(charged)
        }

        /// Outcome of draining one file's batch stream.
        enum Drained {
            /// Every batch was emitted.
            All,
            /// The per-fragment row limit was reached mid-file.
            LimitReached,
            /// Fatal error or consumer disconnect; the error (if any) was sent.
            Stop,
        }

        /// Decode and emit every batch of one file. Before each decode the
        /// previous batch's charge is reserved on the decode lane, so a full
        /// lane stops the parquet reader instead of the batch landing in RAM
        /// first and waiting afterwards.
        #[allow(clippy::too_many_arguments)]
        async fn drain_file(
            file_stream: &mut FileBatchStream,
            tx: &mpsc::Sender<anyhow::Result<AccountedBatch>>,
            scan_budget: &ScanBudget,
            queue_bytes: &AtomicUsize,
            queue_space: &Notify,
            metrics: &Option<Arc<WorkerMetricsRegistry>>,
            hive: Option<&Arc<(sqe_planner::HiveScanDescriptor, SchemaRef)>>,
            fill: Option<&Arc<ProjectionFill>>,
            estimate: &mut usize,
            total_rows: &mut usize,
            row_limit: Option<usize>,
            fragment_id: &str,
        ) -> Drained {
            loop {
                let pre = match pre_admit(scan_budget.decode(), *estimate).await {
                    Ok(p) => p,
                    Err(e) => {
                        send_exhausted(tx, e).await;
                        return Drained::Stop;
                    }
                };
                let Some(batch_res) = file_stream.next().await else {
                    return Drained::All;
                };
                match batch_res {
                    Ok(batch) => {
                        *total_rows += batch.num_rows();
                        match emit_batch(
                            tx,
                            scan_budget,
                            queue_bytes,
                            queue_space,
                            metrics,
                            pre,
                            batch,
                            hive,
                            fill,
                        )
                        .await
                        {
                            Some(charged) => *estimate = charged,
                            None => return Drained::Stop,
                        }
                    }
                    Err(e) => {
                        let _ = tx.send(Err(ScanFault::classify(e))).await;
                        return Drained::Stop;
                    }
                }
                if let Some(limit) = row_limit {
                    if *total_rows >= limit {
                        debug!(
                            fragment_id = %fragment_id,
                            total_rows = *total_rows,
                            limit,
                            "Per-fragment limit reached; stopping scan early"
                        );
                        return Drained::LimitReached;
                    }
                }
            }
        }

        // Fetch-resident: charge the open file's compressed size against the
        // fetch lane while it streams. Taken here, inside the producer, so
        // `do_get` returns its stream at once and a full lane holds the scan
        // BEFORE its first decode rather than timing out the setup.
        let mut fetch_permit = match acquire_fetch(&scan_budget, first_bytes, &metrics).await {
            Ok(p) => p,
            Err(e) => {
                send_exhausted(&tx, e).await;
                return;
            }
        };

        // Drain the first file's batches.
        match drain_file(
            &mut first_stream,
            &tx,
            &scan_budget,
            &queue_bytes,
            &queue_space,
            &metrics,
            hive_ctx.as_ref(),
            fill.as_ref(),
            &mut estimate,
            &mut total_rows,
            row_limit,
            &task.fragment_id,
        )
        .await
        {
            Drained::All => {}
            Drained::LimitReached | Drained::Stop => return,
        }
        // File fully drained: release fetch charge.
        drop(fetch_permit.take());
        if let Some(ref m) = metrics {
            m.scan_fetch_resident_bytes.set(0.0);
        }
        debug!(file = %first_path, rows = total_rows, "first-file batches drained");

        let mut store: Arc<dyn ObjectStore> = initial_store;
        let mut credential_rx = if store_factory.is_some() {
            credential_rx
        } else {
            None
        };
        let mut idx = 1usize;
        let mut deletes = deletes;

        // Kept alongside `hive_ctx` (which the batch loop still needs) so the
        // prefetch closure has its own handle to clone per open.
        let hive_for_prefetch = hive_ctx.clone();

        let start_next_open = |idx: usize,
                               store: Arc<dyn ObjectStore>,
                               deletes: Option<DeleteFiles>|
         -> PendingOpen {
            let task = task.clone();
            let footer_cache = footer_cache.clone();
            let predicate = predicate.clone();
            let coordinator_metrics = coordinator_metrics.clone();
            // Cloned into the prefetch, not read from the outer binding: the
            // prefetch must dispatch on the SAME format as the first open, or a
            // multi-file CSV task reads file 1 as CSV and file 2 as parquet.
            let hive_for_open = hive_for_prefetch.clone();
            Box::pin(async move {
                let path = task.data_file_paths[idx].clone();
                let size = task.file_sizes_bytes.get(idx).copied();
                open_task_stream(
                    &task,
                    &path,
                    store,
                    footer_cache.as_deref(),
                    predicate.as_ref(),
                    size,
                    coordinator_metrics.as_deref(),
                    hive_for_open.as_ref(),
                    deletes.as_ref(),
                )
                .await
            })
        };

        let mut pending = if idx < task.data_file_paths.len() {
            // After the first file is decoded, the queue may still be full.
            // Wait for the consumer before opening the next parquet file.
            let watermark = scan_budget.decode().capacity_bytes().saturating_div(2);
            if !wait_queue_below(&queue_bytes, &queue_space, watermark, &tx).await {
                return;
            }
            apply_refreshed_credentials(
                &task,
                credential_rx.as_mut(),
                store_factory.as_ref(),
                &mut store,
                &mut deletes,
            );
            let fut = start_next_open(idx, store.clone(), deletes.clone());
            idx += 1;
            Some(fut)
        } else {
            None
        };

        'files: while let Some(open_fut) = pending.take() {
            let (mut file_stream, _schema, bytes) = match open_fut.await {
                Ok(t) => t,
                Err(e) => {
                    let _ = tx.send(Err(ScanFault::classify(e))).await;
                    return;
                }
            };
            total_bytes += bytes;

            // Drop the previous permit before acquire so the file boundary
            // never holds two fetch charges against the lane.
            drop(fetch_permit.take());
            fetch_permit = match acquire_fetch(&scan_budget, bytes, &metrics).await {
                Ok(p) => p,
                Err(e) => {
                    send_exhausted(&tx, e).await;
                    return;
                }
            };

            let drained = drain_file(
                &mut file_stream,
                &tx,
                &scan_budget,
                &queue_bytes,
                &queue_space,
                &metrics,
                hive_ctx.as_ref(),
                fill.as_ref(),
                &mut estimate,
                &mut total_rows,
                row_limit,
                &task.fragment_id,
            )
            .await;

            drop(fetch_permit.take());
            if let Some(ref m) = metrics {
                m.scan_fetch_resident_bytes.set(0.0);
            }

            match drained {
                Drained::All => {}
                Drained::LimitReached => break 'files,
                Drained::Stop => return,
            }

            // Issue #407: open the next file only after this one is drained
            // and the Flight consumer has pulled the queue below half the
            // scan budget. Prefetching the next parquet decode while the
            // outbound channel is full is what OOM'd SF10 inventory queries.
            if idx < task.data_file_paths.len() {
                let watermark = scan_budget.decode().capacity_bytes().saturating_div(2);
                if !wait_queue_below(&queue_bytes, &queue_space, watermark, &tx).await {
                    return;
                }
                apply_refreshed_credentials(
                    &task,
                    credential_rx.as_mut(),
                    store_factory.as_ref(),
                    &mut store,
                    &mut deletes,
                );
                pending = Some(start_next_open(idx, store.clone(), deletes.clone()));
                idx += 1;
            }
        }

        let elapsed = start.elapsed();
        info!(
            fragment_id = %task.fragment_id,
            total_rows = total_rows,
            total_bytes = total_bytes,
            elapsed_ms = elapsed.as_millis() as u64,
            "Streaming scan complete"
        );
        if let Some(ref m) = metrics {
            m.fragments_executed.inc();
            m.rows_scanned.inc_by(total_rows as f64);
            m.bytes_read.inc_by(total_bytes as f64);
            m.fragment_duration.observe(elapsed.as_secs_f64());
            m.scan_fetch_resident_bytes.set(0.0);
        }
    });

    let out_stream: ScanBatchStream = Box::pin(QueueTrackedScanStream {
        inner: tokio_stream::wrappers::ReceiverStream::new(rx),
        queue_bytes,
        space: queue_space,
        metrics,
        scan_budget,
    });
    Ok((out_schema, out_stream))
}

/// Open a single Parquet file and return its batch stream plus its byte size.
///
/// When `known_size` is `Some` (the ScanTask carried the file size from
/// manifest metadata, #234), the per-file `store.head()` request is skipped
/// entirely: the size is fed straight to `ParquetObjectReader::with_file_size`.
/// When it is `None` (size missing for this file), the function falls back to a
/// single `head()` to learn the size.
/// Open one data file for a scan task, dispatching on the task's format.
///
/// An Iceberg task, and a Hive task whose format is parquet, go through
/// [`open_parquet_stream`] exactly as before. A CSV or line-delimited JSON Hive
/// task goes through [`crate::hive_reader`].
///
/// ## Why the dispatch is here and not at the call sites
///
/// There are two production opens -- the first file, and the depth-1 prefetch
/// of the next one -- and they must agree. A dispatch duplicated at both is a
/// scan that reads file 1 as CSV and file 2 as parquet, which fails on file 2
/// with a corrupt-footer error that says nothing about formats.
///
/// The projection is deliberately NOT applied for CSV and JSON. A Hive task's
/// `projected_columns` is the FULL schema including partition columns, and
/// `resolve_scan_projection` narrows it against the parquet file's own schema.
/// The CSV and JSON readers bind by ordinal against the declared file schema
/// instead, so they read every file column and let the plan above the scan
/// discard what it does not need. Narrowing here would shift ordinals and bind
/// the wrong column.
// Nine arguments: seven of the eight `open_parquet_stream` takes, plus the Hive
// descriptor that decides which reader opens the file and the delete files
// whose loaded vector becomes the eighth. Grouping them into a
// struct would only move the same list somewhere else, and the same `#[allow]`
// is what `execute_scan_streaming_with_store` uses one layer up.
#[allow(clippy::too_many_arguments)]
async fn open_task_stream(
    task: &ScanTask,
    file_path: &str,
    store: Arc<dyn ObjectStore>,
    footer_cache: Option<&FooterCache>,
    predicate: Option<&Expr>,
    known_size: Option<u64>,
    coordinator_metrics: Option<&MetricsRegistry>,
    hive: Option<&Arc<(sqe_planner::HiveScanDescriptor, SchemaRef)>>,
    deletes: Option<&DeleteFiles>,
) -> OpenedFile {
    let hive = match hive {
        None => {
            let deleted = match deletes {
                Some(d) => d.load(file_path).await?,
                None => None,
            };
            return open_parquet_stream(
                task,
                file_path,
                store,
                footer_cache,
                predicate,
                known_size,
                coordinator_metrics,
                deleted.as_ref(),
            )
            .await;
        }
        Some(h) => h,
    };
    let (desc, full_schema) = hive.as_ref();
    if matches!(desc.format, sqe_planner::HiveScanFormat::Parquet) {
        return open_parquet_stream(
            task,
            file_path,
            store,
            footer_cache,
            predicate,
            known_size,
            coordinator_metrics,
            None,
        )
        .await;
    }

    let object_key = s3_url_to_key(file_path)?;
    let path = ObjectPath::from(object_key.as_str());
    let file_schema =
        crate::hive_partition::file_schema_of(desc, full_schema).map_err(|e| anyhow::anyhow!(e))?;

    match desc.format {
        sqe_planner::HiveScanFormat::Csv => {
            debug!(file = %file_path, "Reading Hive CSV file");
            crate::hive_reader::open_csv_stream(
                &store,
                &path,
                file_schema,
                desc.delimiter,
                desc.quote,
                desc.escape,
                desc.has_header,
            )
            .await
        }
        sqe_planner::HiveScanFormat::Json => {
            debug!(file = %file_path, "Reading Hive JSON file");
            crate::hive_reader::open_json_stream(&store, &path, file_schema).await
        }
        sqe_planner::HiveScanFormat::Parquet => unreachable!("handled above"),
    }
}

#[allow(clippy::too_many_arguments)]
#[allow(deprecated)] // parquet 59.2.0 deprecated ParquetObjectReader in favour of a
                     // hand-written AsyncFileReader / SpawnedReader. Unlike the DataFusion 55
                     // statistics deprecation, this one is behaviour-identical if left alone: the
                     // struct is unchanged, only marked. The replacement moves scan-path I/O onto a
                     // dedicated runtime, which is a performance change that belongs in its own
                     // benchmarked MR rather than riding along with a version bump.
                     // See https://github.com/apache/arrow-rs/issues/10308
async fn open_parquet_stream(
    task: &ScanTask,
    file_path: &str,
    store: Arc<dyn ObjectStore>,
    footer_cache: Option<&FooterCache>,
    predicate: Option<&Expr>,
    known_size: Option<u64>,
    coordinator_metrics: Option<&MetricsRegistry>,
    deleted: Option<&iceberg::delete_vector::DeleteVector>,
) -> OpenedFile {
    debug!(file = %file_path, "Reading Parquet file");
    let object_key = s3_url_to_key(file_path)?;
    let path = ObjectPath::from(object_key.as_str());

    let s3_start = std::time::Instant::now();
    // Skip the per-file HEAD when the coordinator already supplied the size
    // (#234). Only HEAD when the size is unknown for this specific file.
    let bytes_total: u64 = match known_size {
        Some(size) => size,
        None => {
            let meta = store.head(&path).await?;
            if let Some(cm) = coordinator_metrics {
                cm.s3_requests_total
                    .with_label_values(&["head", "success"])
                    .inc();
            }
            meta.size as u64
        }
    };
    let reader = ParquetObjectReader::new(store.clone(), path.clone()).with_file_size(bytes_total);

    let mut builder: ParquetRecordBatchStreamBuilder<ParquetObjectReader> = if let Some(cache) =
        footer_cache
    {
        let cache_key = file_path.to_string();
        let store_for_fetch = store.clone();
        let path_for_fetch = path.clone();
        let fetch_size = bytes_total;
        let cached_meta = cache
            .get_or_fetch(&cache_key, || {
                let s = store_for_fetch;
                let p = path_for_fetch;
                async move {
                    let fetch_reader = ParquetObjectReader::new(s, p).with_file_size(fetch_size);
                    let tmp_builder = ParquetRecordBatchStreamBuilder::new(fetch_reader).await?;
                    Ok::<ParquetMetaData, parquet::errors::ParquetError>(
                        tmp_builder.metadata().as_ref().clone(),
                    )
                }
            })
            .await
            .map_err(|e| anyhow::anyhow!("Footer cache error: {e}"))?;
        // Optional, not Required: Snowflake writes files with no offset index
        // on VARIANT and nested columns, and Required fails the whole file.
        let reader_opts = ArrowReaderOptions::new()
            .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Optional);
        let arrow_meta = ArrowReaderMetadata::try_new(cached_meta, reader_opts)?;
        ParquetRecordBatchStreamBuilder::new_with_metadata(reader, arrow_meta)
    } else {
        // Optional, not Required: Snowflake writes files with no offset index
        // on VARIANT and nested columns, and Required fails the whole file.
        let reader_opts = ArrowReaderOptions::new()
            .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Optional);
        ParquetRecordBatchStreamBuilder::new_with_options(reader, reader_opts).await?
    };

    if !task.projected_columns.is_empty() {
        let parquet_schema = builder.schema().clone();
        // Prefer field-ID projection (#43, #420). Name matching runs only
        // when the coordinator sent no IDs or the file has no field-id
        // metadata; see `resolve_scan_projection`.
        let indices = resolve_scan_projection(
            &parquet_schema,
            &task.projected_field_ids,
            &task.projected_columns,
        );
        if !indices.is_empty() {
            let mut mask = parquet::arrow::ProjectionMask::roots(builder.parquet_schema(), indices);
            // Shredded variant fields (sqe#870): read `metadata` plus the
            // named `typed_value` fields instead of the whole variant. The
            // helper reads the column whole in any file that does not shred
            // every named field, so a missing or unreadable hint only costs I/O.
            if let Some(bytes) = task.variant_fields.as_deref() {
                match serde_json::from_slice::<iceberg::arrow::variant_projection::VariantFieldHints>(
                    bytes,
                ) {
                    Ok(hints) => {
                        if let Some(narrowed) =
                            iceberg::arrow::variant_projection::narrow_variant_projection(
                                &mask,
                                builder.parquet_schema(),
                                &hints,
                            )
                        {
                            mask = narrowed;
                        }
                    }
                    Err(e) => warn!(
                        fragment_id = %task.fragment_id,
                        error = %e,
                        "Ignoring undecodable variant fields"
                    ),
                }
            }
            builder = builder.with_projection(mask);
        }
    }

    // Pushed-down predicate (#233): build a PhysicalExpr against the full file
    // schema (so a predicate column outside the projection still resolves) and,
    // when late materialization is beneficial, install a two-phase RowFilter so
    // the worker decodes predicate columns first and skips non-matching rows.
    // Skipping this is always safe: the coordinator keeps the authoritative
    // FilterExec above the distributed scan.
    // Columns are matched by field id first; see `predicate_in_file_names`.
    let in_file_names = predicate.and_then(|predicate| {
        predicate_in_file_names(
            predicate,
            builder.schema(),
            &task.projected_columns,
            &task.projected_field_ids,
        )
    });
    if predicate.is_some() && in_file_names.is_none() {
        debug!(
            fragment_id = %task.fragment_id,
            file = %file_path,
            "Pushed predicate names a column this file lacks; reading without it"
        );
    }
    let (predicate, projection) = match &in_file_names {
        Some((predicate, projection)) => (Some(predicate), projection.as_slice()),
        None => (None, task.projected_columns.as_slice()),
    };
    let pruning_predicate: Option<Arc<dyn PhysicalExpr>> = if let Some(predicate) = predicate {
        let file_schema = builder.schema().clone();
        let built = build_physical_predicate(predicate, &file_schema, &task.fragment_id);
        if let Some(ref filter) = built {
            if late_materialize::is_late_materialization_beneficial(
                Some(filter.as_ref()),
                projection,
            ) {
                let classification =
                    late_materialize::classify_columns(filter.as_ref(), projection);
                let predicate_schema =
                    late_materialize::build_predicate_schema(&classification, &file_schema);
                match late_materialize::remap_predicate_columns(filter, &predicate_schema) {
                    Ok(remapped_predicate) => {
                        let row_filter = late_materialize::build_row_filter(
                            remapped_predicate,
                            &predicate_schema,
                            builder.parquet_schema(),
                        );
                        builder = builder.with_row_filter(row_filter);
                    }
                    Err(e) => warn!(
                        fragment_id = %task.fragment_id,
                        error = %e,
                        "Failed to remap predicate columns for late materialization"
                    ),
                }
            }
        }
        // Kept for row-group pruning below, whether or not late materialization
        // wanted a RowFilter: the two are independent uses of one predicate.
        built
    } else {
        None
    };

    // Phase 2 morsel: restrict row groups when the ticket carries an explicit
    // row-group range and/or a compressed byte range. Byte ranges are resolved
    // against footer metadata (no data-page reads), matching the vendored
    // iceberg-rust `filter_row_groups_by_byte_range` approach.
    {
        let meta = builder.metadata();
        let n_groups = meta.num_row_groups();
        let mut selected: Option<Vec<usize>> = None;

        if task.row_group_start.is_some() || task.row_group_end.is_some() {
            let start = task.row_group_start.unwrap_or(0) as usize;
            let end = task
                .row_group_end
                .map(|e| e as usize)
                .unwrap_or(n_groups)
                .min(n_groups);
            if start < end {
                selected = Some((start..end).collect());
            } else {
                warn!(
                    fragment_id = %task.fragment_id,
                    start,
                    end,
                    n_groups,
                    "Invalid morsel row-group range; ignoring"
                );
            }
        }

        if let (Some(range_start), Some(range_end)) = (task.start_byte, task.end_byte) {
            if range_start < range_end {
                let mut by_byte = Vec::new();
                // Prefer column-chunk file offsets; fall back to cumulative
                // compressed size when offsets are absent.
                let mut cursor = 0u64;
                for i in 0..n_groups {
                    let rg = meta.row_group(i);
                    let compressed = rg.compressed_size() as u64;
                    let rg_start = rg
                        .columns()
                        .first()
                        .map(|c| c.file_offset() as u64)
                        .filter(|&off| off > 0)
                        .unwrap_or(cursor);
                    // Assign each row group to exactly ONE morsel: the byte
                    // range that contains its start offset. The coordinator
                    // emits contiguous, non-overlapping ranges that tile
                    // [0, file_size), so start-offset containment selects
                    // every row group exactly once. An overlap test
                    // (`rg_start < range_end && rg_end > range_start`) would
                    // assign a row group straddling a morsel boundary to BOTH
                    // adjacent morsels; the two morsels run as independent
                    // fragments with no dedup, so its rows would be read twice
                    // and duplicated in the query result.
                    if rg_start >= range_start && rg_start < range_end {
                        by_byte.push(i);
                    }
                    cursor = cursor.saturating_add(compressed);
                }
                if by_byte.is_empty() {
                    // A byte-range morsel whose range contains no row-group
                    // start owns no row groups: each overlapping row group
                    // begins inside an adjacent morsel and is read there.
                    // Select nothing. Falling through to a whole-file read
                    // (the old behaviour) would read those row groups a second
                    // time, and since morsels run as independent fragments with
                    // no dedup, duplicate every one of the file's rows in the
                    // result. Common for the tail sliver when the coordinator
                    // tiles a file at fixed byte offsets, so log at debug.
                    debug!(
                        fragment_id = %task.fragment_id,
                        range_start,
                        range_end,
                        n_groups,
                        "Byte-range morsel matched no row groups; selecting none"
                    );
                    if let Some(ref mut explicit) = selected {
                        explicit.clear();
                    } else {
                        selected = Some(Vec::new());
                    }
                } else if let Some(ref mut explicit) = selected {
                    // Intersect explicit row-group range with byte selection.
                    explicit.retain(|g| by_byte.contains(g));
                } else {
                    selected = Some(by_byte);
                }
            }
        }

        // Row-group statistics pruning (#369, worker half). Runs AFTER the
        // morsel selection so it only ever narrows what this fragment owns,
        // and never widens it: `candidates` is the morsel's own set, or the
        // whole file when the ticket carries no morsel restriction.
        //
        // The coordinator's local path prunes here via the vendored iceberg
        // reader; the worker did not, so every distributed fragment decoded
        // every row group its morsel covered and leaned entirely on the
        // RowFilter. The bounds conjuncts that ride each ticket (a hash join's
        // sealed min/max) are exactly what min/max pruning can use.
        if let (Some(predicate), true) = (
            pruning_predicate.as_ref(),
            row_group_prune::pruning_enabled(),
        ) {
            let candidates: Vec<usize> = match selected {
                Some(ref groups) => groups.clone(),
                None => (0..n_groups).collect(),
            };
            if let Some(kept) = row_group_prune::prune_row_groups(
                meta,
                &builder.schema().clone(),
                predicate,
                &candidates,
                file_path,
            ) {
                debug!(
                    fragment_id = %task.fragment_id,
                    file = %file_path,
                    candidates = candidates.len(),
                    kept = kept.len(),
                    pruned = candidates.len().saturating_sub(kept.len()),
                    "Row-group statistics pruning applied"
                );
                selected = Some(kept);
            }
        }

        // Shredded variant prunes (sqe#870): the coordinator's row-group
        // filter on `variant_get(..) <op> literal`, sent as plain data since
        // the worker has no variant functions. Narrows like #369 above.
        if let (Some(bytes), true) = (
            task.variant_prunes.as_deref(),
            row_group_prune::pruning_enabled(),
        ) {
            match sqe_catalog::variant_prune::decode_prunes(bytes) {
                Ok(prunes) => {
                    let candidates: Vec<usize> = match selected {
                        Some(ref groups) => groups.clone(),
                        None => (0..n_groups).collect(),
                    };
                    let before = candidates.len();
                    let pruner = sqe_catalog::variant_prune::VariantRowGroupPruner::new(
                        Arc::from(prunes),
                        Count::new(),
                    );
                    let kept = pruner.select(meta, candidates);
                    debug!(
                        fragment_id = %task.fragment_id,
                        file = %file_path,
                        candidates = before,
                        kept = kept.len(),
                        "Shredded variant row-group pruning applied"
                    );
                    selected = Some(kept);
                }
                // Pruning is an optimisation; a ticket it cannot read scans
                // every row group and the coordinator's filter still applies.
                Err(e) => warn!(
                    fragment_id = %task.fragment_id,
                    error = %e,
                    "Ignoring undecodable variant prunes"
                ),
            }
        }

        // Geometry bounding-box prunes (sqe#863): row groups whose
        // geospatial statistics miss an ST_* predicate. Narrows like above.
        if let (Some(bytes), true) = (
            task.geo_prunes.as_deref(),
            row_group_prune::pruning_enabled(),
        ) {
            match sqe_catalog::geo_prune::decode_prunes(bytes) {
                Ok(prunes) => {
                    let candidates: Vec<usize> = match selected {
                        Some(ref groups) => groups.clone(),
                        None => (0..n_groups).collect(),
                    };
                    let before = candidates.len();
                    let pruner = sqe_catalog::geo_prune::GeoRowGroupPruner::new(
                        Arc::from(prunes),
                        Count::new(),
                    );
                    let kept = pruner.select(meta, candidates);
                    debug!(
                        fragment_id = %task.fragment_id,
                        file = %file_path,
                        candidates = before,
                        kept = kept.len(),
                        "Geometry bounding-box row-group pruning applied"
                    );
                    selected = Some(kept);
                }
                Err(e) => warn!(
                    fragment_id = %task.fragment_id,
                    error = %e,
                    "Ignoring undecodable geometry prunes"
                ),
            }
        }

        // `Some(groups)` is an explicit selection and is applied verbatim, even
        // when empty: an empty selection means "this morsel owns no row groups"
        // and must read nothing. `None` means no morsel restriction was given,
        // so the whole file is read.
        //
        // Deleted rows are skipped with a row selection over the groups that
        // remain, so it is computed after every narrowing above.
        let selection = deleted.map(|dv| {
            let group_rows: Vec<i64> = meta.row_groups().iter().map(|rg| rg.num_rows()).collect();
            let groups: Vec<usize> = match selected {
                Some(ref groups) => groups.clone(),
                None => (0..n_groups).collect(),
            };
            crate::delete_files::row_selection(dv, &group_rows, &groups)
        });
        if let Some(groups) = selected {
            debug!(
                fragment_id = %task.fragment_id,
                group_count = groups.len(),
                first = groups.first(),
                last = groups.last(),
                "Applying morsel row-group selection"
            );
            builder = builder.with_row_groups(groups);
        }
        if let Some(selection) = selection {
            debug!(
                fragment_id = %task.fragment_id,
                file = %file_path,
                deleted = deleted.map_or(0, |dv| dv.len()),
                "Skipping deleted rows"
            );
            builder = builder.with_row_selection(selection);
        }
    }

    // Take the schema from the BUILT stream, not the builder:
    // `builder.schema()` is always the full parquet file schema, while the
    // stream's schema reflects the applied ProjectionMask. The caller hands
    // this schema to the Flight encoder; advertising the full schema while
    // shipping projected batches made every projected distributed scan fail
    // on the coordinator with "number of columns(N) must match number of
    // fields(M)" during Flight decode (the !327 regression, introduced when
    // the streaming path replaced the buffering path that took the schema
    // from `batches[0].schema()`).
    //
    // Decode DataFusion-sized batches. Unset, the parquet reader emits its
    // 1024-row default: 8x the batches, each paying per-batch overhead in
    // the Flight encoder and in every coordinator operator above the scan.
    let batch_size = scan_batch_size(
        builder
            .metadata()
            .row_groups()
            .iter()
            .map(|rg| rg.num_rows()),
    );
    let stream = builder.with_batch_size(batch_size).build()?;
    let schema = stream.schema().clone();

    if let Some(cm) = coordinator_metrics {
        let s3_elapsed = s3_start.elapsed();
        cm.s3_requests_total
            .with_label_values(&["get", "success"])
            .inc();
        cm.s3_bytes_read_total.inc_by(bytes_total);
        cm.s3_request_duration_seconds
            .observe(s3_elapsed.as_secs_f64());
    }

    // Lift ParquetError into anyhow here rather than in the producer loop, so
    // every format's stream is the same type by the time it is consumed.
    Ok((
        Box::pin(stream.map_err(anyhow::Error::new)),
        schema,
        bytes_total,
    ))
}

/// Build an S3 ObjectStore from ScanTask config with explicit credentials.
///
/// This is separated from `build_object_store` so that the executor can rebuild
/// the store when refreshed credentials arrive without re-reading the ScanTask's
/// original (possibly expired) credentials.
fn build_object_store_with_creds(
    task: &ScanTask,
    access_key: &str,
    secret_key: &str,
    session_token: &str,
) -> anyhow::Result<impl ObjectStore> {
    // Finding 401: a ticket without key material means "use this worker's
    // own credential chain" (IRSA, instance profile, env), never the
    // engine's static pair.
    let mut builder = if task.credentials.carries_keys() || !access_key.is_empty() {
        AmazonS3Builder::new()
    } else {
        AmazonS3Builder::from_env()
    };

    if !task.s3_endpoint.is_empty() {
        builder = builder.with_endpoint(&task.s3_endpoint);
    }
    if !task.s3_region.is_empty() {
        builder = builder.with_region(&task.s3_region);
    }
    if !access_key.is_empty() {
        builder = builder.with_access_key_id(access_key);
    }
    if !secret_key.is_empty() {
        builder = builder.with_secret_access_key(secret_key);
    }
    if !session_token.is_empty() {
        builder = builder.with_token(session_token);
    }
    if task.s3_path_style {
        builder = builder.with_virtual_hosted_style_request(false);
    }

    // Allow HTTP only when explicitly configured (dev/test with S3-compatible endpoints like MinIO).
    // Defaults to false (HTTPS required) to prevent plaintext S3 traffic in production.
    builder = builder.with_allow_http(task.s3_allow_http);

    // Extract bucket from the first file path
    let bucket = s3_url_to_bucket(
        task.data_file_paths
            .first()
            .ok_or_else(|| anyhow::anyhow!("ScanTask has no data files"))?,
    )?;
    builder = builder.with_bucket_name(&bucket);

    Ok(builder.build()?)
}

/// Extract the bucket name from an S3 URL like `s3://bucket/key/path`.
fn s3_url_to_bucket(url: &str) -> anyhow::Result<String> {
    let parsed = Url::parse(url)?;
    parsed
        .host_str()
        .map(|h| h.to_string())
        .ok_or_else(|| anyhow::anyhow!("No bucket in S3 URL: {url}"))
}

/// Extract the object key from an S3 URL like `s3://bucket/key/path`.
fn s3_url_to_key(url: &str) -> anyhow::Result<String> {
    let parsed = Url::parse(url)?;
    let path = parsed.path();
    Ok(path.trim_start_matches('/').to_string())
}

/// Iceberg writes a `PARQUET:field_id` metadata entry on every parquet column.
/// The reader resolves a projection by ID when the parquet file actually
/// stamped IDs on every projected field and the coordinator supplied IDs.
const PARQUET_FIELD_ID_META_KEY: &str = "PARQUET:field_id";

/// Build a parquet-column-index list for `projected_field_ids` by reading the
/// `PARQUET:field_id` metadata key on each parquet field (#43, #420).
///
/// Returns `Some(indices)` when the coordinator supplied IDs and every parquet
/// field carries a parseable `PARQUET:field_id`. Projected IDs absent from this
/// file (ADD COLUMN against a pre-evolution file) are omitted from the mask;
/// the reader fills those columns with null/default. A partial match is still
/// `Some` — returning `None` would send the caller down name matching, which
/// can bind a different column after RENAME + ADD COLUMN (#420).
///
/// Returns `None` only when field-ID projection cannot be used at all:
/// - `projected_field_ids` is empty (old sender)
/// - the file has no field-ID metadata (Hive-written), including partial
///   stamping or an unparseable ID
///
/// The caller may fall back to name matching only in those `None` cases.
///
/// Top-level only: matches the existing name-based projection's
/// `parquet_schema.fields().position(...)` granularity. Nested field-id
/// projection is iceberg-rust's job (see arrow/reader.rs).
fn project_by_field_id(
    parquet_schema: &arrow_schema::Schema,
    projected_field_ids: &[i32],
) -> Option<Vec<usize>> {
    if projected_field_ids.is_empty() {
        return None;
    }

    let mut id_to_index: std::collections::HashMap<i32, usize> =
        std::collections::HashMap::with_capacity(parquet_schema.fields().len());
    for (idx, field) in parquet_schema.fields().iter().enumerate() {
        let Some(id_str) = field.metadata().get(PARQUET_FIELD_ID_META_KEY) else {
            // At least one parquet field lacks an ID. Treat the file as
            // pre-Iceberg-stamp and abandon field-ID projection.
            return None;
        };
        let Ok(id) = id_str.parse::<i32>() else {
            return None;
        };
        id_to_index.insert(id, idx);
    }

    let mut indices = Vec::with_capacity(projected_field_ids.len());
    for fid in projected_field_ids {
        if let Some(&idx) = id_to_index.get(fid) {
            indices.push(idx);
        }
        // Absent id: ADD COLUMN vs an old file. Omit it from the parquet
        // projection. Do not return None — name matching can attach a
        // different column (#420).
    }
    Some(indices)
}

/// Resolve parquet column indices for a scan projection (#43, #420).
///
/// Uses field IDs whenever [`project_by_field_id`] succeeds. Name matching
/// runs only when that returns `None`: empty `projected_field_ids` (old
/// sender) or a file with no `PARQUET:field_id` metadata (Hive-written).
fn resolve_scan_projection(
    parquet_schema: &arrow_schema::Schema,
    projected_field_ids: &[i32],
    projected_columns: &[String],
) -> Vec<usize> {
    match project_by_field_id(parquet_schema, projected_field_ids) {
        Some(indices) => indices,
        None => projected_columns
            .iter()
            .filter_map(|name| {
                parquet_schema
                    .fields()
                    .iter()
                    .position(|f| f.name() == name)
            })
            .collect(),
    }
}

/// The pushed predicate and the projection in this file's column names.
///
/// The coordinator names columns as the scanned schema does; a file keeps the
/// names it was written with (Databricks writes `col-1`, `col-2`, ...). Bound
/// by name, the predicate failed on such files, and after `RENAME COLUMN name
/// TO label` + `ADD COLUMN name` it bound the old column: the RowFilter then
/// dropped rows before the coordinator's filter saw them. Each predicate
/// column is renamed to the file column carrying its field id.
///
/// `None` when a predicate column has no match in this file (added after it
/// was written, or not projected): the worker reads without the predicate and
/// the coordinator's filter decides. A file or sender without field ids keeps
/// the names unchanged, as [`resolve_scan_projection`] does.
fn predicate_in_file_names(
    predicate: &Expr,
    file_schema: &arrow_schema::Schema,
    projected_columns: &[String],
    projected_field_ids: &[i32],
) -> Option<(Expr, Vec<String>)> {
    use datafusion::common::tree_node::{Transformed, TreeNode};

    let unchanged = || Some((predicate.clone(), projected_columns.to_vec()));
    if projected_field_ids.is_empty() || projected_field_ids.len() != projected_columns.len() {
        return unchanged();
    }
    let mut id_to_name = std::collections::HashMap::with_capacity(file_schema.fields().len());
    for field in file_schema.fields() {
        let Some(id) = field
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .and_then(|id| id.parse::<i32>().ok())
        else {
            return unchanged();
        };
        id_to_name.insert(id, field.name().clone());
    }
    if id_to_name.is_empty() {
        return unchanged();
    }
    let in_file: std::collections::HashMap<&str, Option<&String>> = projected_columns
        .iter()
        .zip(projected_field_ids)
        .map(|(name, id)| (name.as_str(), id_to_name.get(id)))
        .collect();

    let renamed = predicate
        .clone()
        .transform_up(|expr| match expr {
            Expr::Column(mut column) => match in_file.get(column.name.as_str()) {
                Some(Some(file_name)) => {
                    column.name = (*file_name).clone();
                    Ok(Transformed::yes(Expr::Column(column)))
                }
                _ => datafusion::common::plan_err!("{} is not in this file", column.name),
            },
            other => Ok(Transformed::no(other)),
        })
        .ok()?
        .data;
    let projection = projected_columns
        .iter()
        .filter_map(|name| in_file.get(name.as_str()).copied().flatten().cloned())
        .collect();
    Some((renamed, projection))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Small row groups shrink the batch to the largest group; large ones and
    /// odd metadata (no groups, negative counts) keep the full batch size.
    #[test]
    fn scan_batch_size_caps_at_the_largest_row_group() {
        assert_eq!(scan_batch_size([1024, 1024].into_iter()), 1024);
        assert_eq!(scan_batch_size([100, 3000, 7].into_iter()), 3000);
        assert_eq!(scan_batch_size([1_000_000].into_iter()), 8192);
        assert_eq!(scan_batch_size(std::iter::empty()), 1);
        assert_eq!(scan_batch_size([-5].into_iter()), 8192);
    }

    /// The two lanes sum to the capacity rounded up to whole units, and the
    /// fetch lane is a quarter of the units, at least one once there are two.
    #[test]
    fn scan_budget_splits_in_whole_units() {
        let b = ScanBudget::with_granularity(8 * 1024, 1024, None);
        assert_eq!(b.fetch().capacity_bytes(), 2 * 1024);
        assert_eq!(b.decode().capacity_bytes(), 6 * 1024);
        assert_eq!(b.capacity_bytes(), 8 * 1024);

        // Five units: one for fetch, four for decode; never six units total.
        let five = ScanBudget::with_granularity(5 * 1024, 1024, None);
        assert_eq!(five.fetch().capacity_bytes(), 1024);
        assert_eq!(five.decode().capacity_bytes(), 4 * 1024);

        // Two units is the smallest split that leaves both lanes usable.
        let two = ScanBudget::with_granularity(2 * 1024, 1024, None);
        assert_eq!(two.fetch().capacity_bytes(), 1024);
        assert_eq!(two.decode().capacity_bytes(), 1024);

        // Below that the fetch lane is empty and fetch charges are skipped.
        let one = ScanBudget::with_granularity(100, 1024, None);
        assert_eq!(one.fetch().capacity_bytes(), 0);
        assert_eq!(one.decode().capacity_bytes(), 1024);
    }

    /// One multi-GB file cannot hold the whole fetch lane: the charge is
    /// capped at half of it so a second scan can always open a file.
    #[test]
    fn scan_budget_fetch_charge_is_capped_at_half_the_lane() {
        let b = ScanBudget::with_granularity(8 * 1024, 1024, None);
        assert_eq!(b.fetch_charge(100), 100);
        assert_eq!(b.fetch_charge(u64::MAX), 1024);
        assert_eq!(b.fetch_charge(0), 1);
    }

    /// A pre-decode permit that already covers the batch IS the batch's
    /// permit: no second acquire, no double charge.
    #[tokio::test]
    async fn admit_decoded_reuses_a_covering_pre_permit() {
        let b = ScanBudget::with_granularity(8 * 1024, 1024, None);
        let pre = pre_admit(b.decode(), 2048).await.unwrap();
        assert_eq!(b.decode().used_bytes(), 2048);
        let permit = admit_decoded(b.decode(), pre, 1500).await.unwrap();
        assert_eq!(permit.charged_bytes(), 2048);
        assert_eq!(b.decode().used_bytes(), 2048);
        drop(permit);
        assert_eq!(b.decode().used_bytes(), 0);
    }

    /// A batch larger than its estimate releases the estimate BEFORE the real
    /// acquire, so peak charge is the batch, never estimate plus batch.
    #[tokio::test]
    async fn admit_decoded_releases_a_short_pre_permit_before_acquiring() {
        // Decode lane: 3 units of 1 KiB. Estimate 1 KiB, batch 3 KiB: holding
        // the estimate while acquiring 3 KiB would wait forever.
        let b = ScanBudget::with_granularity(4 * 1024, 1024, None);
        let pre = pre_admit(b.decode(), 1024).await.unwrap();
        let permit = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            admit_decoded(b.decode(), pre, 3 * 1024),
        )
        .await
        .expect("must not hold-and-wait on its own lane")
        .unwrap();
        assert_eq!(permit.charged_bytes(), 3 * 1024);
        assert_eq!(b.decode().used_bytes(), 3 * 1024);
    }

    /// No estimate, no reservation: the first batch of a scan pays after
    /// decode exactly as before.
    #[tokio::test]
    async fn pre_admit_skips_without_an_estimate() {
        let b = ScanBudget::with_granularity(4 * 1024, 1024, None);
        assert!(pre_admit(b.decode(), 0).await.unwrap().is_none());
        assert_eq!(b.used_bytes(), 0);
    }

    #[test]
    fn s3_url_parse_table() {
        // (label, got, expected)
        let cases: [(&str, String, &str); 3] = [
            (
                "test_s3_url_to_bucket",
                s3_url_to_bucket("s3://my-bucket/path/to/file.parquet")
                    .unwrap()
                    .to_string(),
                "my-bucket",
            ),
            (
                "test_s3_url_to_key",
                s3_url_to_key("s3://my-bucket/path/to/file.parquet")
                    .unwrap()
                    .to_string(),
                "path/to/file.parquet",
            ),
            (
                "test_s3_url_to_key_nested",
                s3_url_to_key("s3://bucket/warehouse/db/table/data/00001.parquet")
                    .unwrap()
                    .to_string(),
                "warehouse/db/table/data/00001.parquet",
            ),
        ];
        let mut failures = Vec::new();
        for (label, got, want) in cases {
            if got != want {
                failures.push(format!("{label}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // -------------------------------------------------------------------------
    // Field-ID projection (#43) — covers the RENAME / ADD COLUMN survival paths.
    // -------------------------------------------------------------------------

    use arrow_schema::{DataType, Field, Schema};
    use std::collections::HashMap;

    fn stamped(name: &str, id: i32) -> Field {
        let mut md = HashMap::new();
        md.insert(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string());
        Field::new(name, DataType::Int64, false).with_metadata(md)
    }

    #[test]
    fn project_by_field_id_table() {
        // (label, projected indices, expected)
        type Case<'a> = (&'a str, Option<Vec<usize>>, Option<Vec<usize>>);
        let cases: Vec<Case> = vec![
            // Parquet was written when the column was called "b". The Iceberg
            // catalog has since renamed it to "c". The worker is asked to
            // project [field_id = 2] and must resolve to parquet position 1
            // even though the file's column name is "b". #43 #420
            (
                "project_by_field_id_rename_survives",
                project_by_field_id(
                    &Schema::new(vec![stamped("id", 1), stamped("b", 2)]),
                    &[1, 2],
                ),
                Some(vec![0, 1]),
            ),
            // ADD COLUMN: the catalog now projects field 99, which this old
            // file does not have. Resolve the ids that exist; do not return
            // None (that would send the caller down name matching). #420
            (
                "project_by_field_id_omits_absent_id_add_column",
                project_by_field_id(
                    &Schema::new(vec![stamped("id", 1), stamped("c", 2)]),
                    &[1, 99],
                ),
                Some(vec![0]),
            ),
            // Hive-written file with no PARQUET:field_id metadata. #43
            (
                "project_by_field_id_returns_none_when_file_lacks_field_ids",
                project_by_field_id(
                    &Schema::new(vec![
                        Field::new("id", DataType::Int64, false),
                        Field::new("b", DataType::Int64, false),
                    ]),
                    &[1, 2],
                ),
                None,
            ),
            (
                "project_by_field_id_empty_caller_returns_none",
                project_by_field_id(&Schema::new(vec![stamped("id", 1)]), &[]),
                None,
            ),
            // Caller asks for [b, id] (ids [2, 1]). The mask must follow the
            // caller's order, not the parquet schema's order.
            (
                "project_by_field_id_reorders_to_match_caller_order",
                project_by_field_id(
                    &Schema::new(vec![stamped("id", 1), stamped("b", 2)]),
                    &[2, 1],
                ),
                Some(vec![1, 0]),
            ),
            // File written as (id=1, email=2). Catalog later renamed email ->
            // old_email and ADD COLUMN email (id=3). Projecting [id, email] by
            // ids [1, 3] must omit the new column, not pick parquet "email"
            // (field 2) via name matching. #420
            (
                "project_by_field_id_scan_builder_does_not_name_fallback_when_ids_supplied",
                Some(resolve_scan_projection(
                    &Schema::new(vec![stamped("id", 1), stamped("email", 2)]),
                    &[1, 3],
                    &["id".to_string(), "email".to_string()],
                )),
                Some(vec![0]),
            ),
        ];
        let mut failures = Vec::new();
        for (label, got, want) in cases {
            if got != want {
                failures.push(format!("{label}: got {got:?}, want {want:?}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// The file stores field 2 as `name`; the table renamed it to `label` and
    /// added a new `name` (field 4). Databricks names the columns `col-N`.
    #[test]
    fn predicate_columns_bind_by_field_id() {
        let projected = ["id".to_string(), "label".to_string(), "name".to_string()];
        let ids = [1, 2, 4];
        let file = Schema::new(vec![stamped("id", 1), stamped("name", 2)]);

        let (expr, projection) =
            predicate_in_file_names(&col("label").eq(lit("a")), &file, &projected, &ids).unwrap();
        assert_eq!(expr, col("name").eq(lit("a")));
        assert_eq!(projection, ["id", "name"]);
        // The new `name` is not in this file, and the file's `name` is another
        // field: no predicate rather than the wrong column.
        assert!(predicate_in_file_names(&col("name").is_null(), &file, &projected, &ids).is_none());

        let dbx = Schema::new(vec![stamped("col-1", 1), stamped("col-2", 2)]);
        let (expr, _) =
            predicate_in_file_names(&col("label").eq(lit("a")), &dbx, &projected, &ids).unwrap();
        assert_eq!(expr, col("col-2").eq(lit("a")));
    }

    /// Without field ids on either side, names stay as they are.
    #[test]
    fn predicate_names_unchanged_without_field_ids() {
        let projected = ["a".to_string()];
        let plain = Schema::new(vec![Field::new("a", DataType::Int64, false)]);
        let pred = col("a").gt(lit(5i64));
        let (expr, projection) = predicate_in_file_names(&pred, &plain, &projected, &[1]).unwrap();
        assert_eq!((expr, projection), (pred.clone(), vec!["a".to_string()]));
        let file = Schema::new(vec![stamped("b", 1)]);
        let (expr, _) = predicate_in_file_names(&pred, &file, &projected, &[]).unwrap();
        assert_eq!(expr, pred);
    }

    // -------------------------------------------------------------------------
    // Pushed-down predicate (#233) — decode + physical-expr build.
    // -------------------------------------------------------------------------

    use datafusion::logical_expr::{col, lit};
    use datafusion_proto::bytes::Serializeable;

    fn task_with_predicate(predicate_proto: Option<Vec<u8>>, limit: Option<usize>) -> ScanTask {
        ScanTask {
            hive: None,
            projection_fill: None,
            variant_prunes: None,
            delete_tasks: None,
            geo_prunes: None,
            variant_fields: None,
            version: 1,
            morsel_id: None,
            row_group_start: None,
            row_group_end: None,
            start_byte: None,
            end_byte: None,
            fragment_id: "frag-pred".to_string(),
            data_file_paths: vec!["s3://bucket/f.parquet".to_string()],
            file_sizes_bytes: vec![1024],
            projected_columns: vec!["a".to_string(), "b".to_string()],
            projected_field_ids: vec![],
            s3_endpoint: String::new(),
            s3_region: String::new(),
            credentials: sqe_planner::ScanCredentials::default(),
            audience: String::new(),
            expires_at: 0,
            s3_path_style: false,
            s3_allow_http: false,
            predicate_proto,
            limit,
        }
    }

    // -------------------------------------------------------------------------
    // Row-group statistics pruning (#369, worker half).
    // -------------------------------------------------------------------------

    /// Build a 3-row-group Parquet file with disjoint value ranges per group
    /// (0..9, 100..109, 200..209) and return its metadata plus arrow schema.
    fn three_row_group_metadata() -> (Arc<ParquetMetaData>, SchemaRef) {
        use arrow_array::Int64Array;
        use bytes::Bytes;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        use parquet::arrow::ArrowWriter;
        use parquet::file::properties::WriterProperties;

        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        // One row group per write: max_row_group_size 10 with 10-row batches.
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(10))
            .build();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema.clone(), Some(props)).unwrap();
            for base in [0i64, 100, 200] {
                let values: Vec<i64> = (base..base + 10).collect();
                let batch =
                    RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(values))])
                        .unwrap();
                writer.write(&batch).unwrap();
                writer.flush().unwrap();
            }
            writer.close().unwrap();
        }
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(buf)).unwrap();
        let metadata = reader.metadata().clone();
        assert_eq!(
            metadata.num_row_groups(),
            3,
            "fixture must have 3 row groups"
        );
        (metadata, schema)
    }

    fn physical(expr: datafusion::logical_expr::Expr, schema: &SchemaRef) -> Arc<dyn PhysicalExpr> {
        build_physical_predicate(&expr, schema, "test").expect("physical predicate")
    }

    /// What `prune_row_groups` must return for one row.
    enum PruneWant {
        /// `Some(groups)` with exactly these groups.
        Exactly(Vec<usize>),
        /// `None`: nothing pruned, leave the morsel selection alone.
        Nothing,
        /// `None`, or `Some` holding only this group.
        NoneOrOnly(usize),
    }

    #[test]
    fn statistics_pruning_table() {
        let (metadata, schema) = three_row_group_metadata();
        // (label, predicate, owned row groups, expected)
        let cases: Vec<(&str, datafusion::logical_expr::Expr, Vec<usize>, PruneWant)> = vec![
            // The whole point: a predicate that only the last row group can
            // satisfy must leave exactly that row group. Before this, a worker
            // fragment decoded all three. #369
            (
                "statistics_pruning_keeps_only_the_matching_row_group",
                col("a").gt(lit(150i64)),
                vec![0, 1, 2],
                PruneWant::Exactly(vec![2]),
            ),
            // Pruning must never widen a morsel. A fragment that owns row
            // group 1 must not gain row group 2 just because 2 also matches
            // the predicate: the two morsels run as independent fragments with
            // no dedup, so widening would duplicate rows in the result. #369
            (
                "statistics_pruning_never_widens_the_morsel_selection",
                col("a").gt(lit(50i64)),
                vec![1],
                PruneWant::NoneOrOnly(1),
            ),
            // A predicate no row group can satisfy prunes the fragment to
            // nothing, which is the case that saves the most I/O. #369
            (
                "statistics_pruning_can_eliminate_every_row_group",
                col("a").gt(lit(10_000i64)),
                vec![0, 1, 2],
                PruneWant::Exactly(vec![]),
            ),
            // A predicate every row group satisfies changes nothing, and
            // returning `None` is what tells the caller to leave the morsel
            // selection alone. #369
            (
                "statistics_pruning_returns_none_when_nothing_is_pruned",
                col("a").gt_eq(lit(0i64)),
                vec![0, 1, 2],
                PruneWant::Nothing,
            ),
        ];
        let mut failures = Vec::new();
        for (label, expr, owned, want) in cases {
            let predicate = physical(expr, &schema);
            let kept = row_group_prune::prune_row_groups(
                &metadata,
                &schema,
                &predicate,
                &owned,
                "s3://b/f.parquet",
            );
            let ok = match (&want, &kept) {
                (PruneWant::Exactly(w), Some(k)) => w == k,
                (PruneWant::Exactly(_), None) => false,
                (PruneWant::Nothing, k) => k.is_none(),
                (PruneWant::NoneOrOnly(_), None) => true,
                (PruneWant::NoneOrOnly(g), Some(k)) => k.iter().all(|x| x == g),
            };
            if !ok {
                let expected = match &want {
                    PruneWant::Exactly(w) => format!("Some({w:?})"),
                    PruneWant::Nothing => "None".to_string(),
                    PruneWant::NoneOrOnly(g) => format!("None or only group {g}"),
                };
                failures.push(format!("{label}: got {kept:?}, want {expected}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// The switch's parsing, tested without touching the process environment
    /// (a test that sets env vars races every other test in this binary).
    #[test]
    fn kill_switch_recognises_negatives_and_defaults_on() {
        use row_group_prune::enabled_from_env;
        assert!(enabled_from_env(None), "unset leaves pruning on");
        for off in ["0", "false", "OFF", "no", " off "] {
            assert!(!enabled_from_env(Some(off)), "'{off}' must disable pruning");
        }
        // A typo must NOT silently disable a scan optimization.
        for on in ["1", "true", "yes", "", "flase"] {
            assert!(enabled_from_env(Some(on)), "'{on}' must leave pruning on");
        }
    }

    /// A sealed hash-join membership set can carry tens of thousands of keys.
    /// Handing that to `PruningPredicate` costs more than it returns, so the
    /// conjunct is dropped from the PRUNING predicate only. It still applies as
    /// a RowFilter, so results are unchanged.
    #[test]
    fn oversized_inlist_is_excluded_from_the_pruning_predicate() {
        let (metadata, schema) = three_row_group_metadata();
        let big: Vec<datafusion::logical_expr::Expr> = (0..1_000i64).map(lit).collect();
        let predicate = physical(col("a").in_list(big, false), &schema);

        // Assert on conjunct SELECTION, not just on the outcome: DataFusion
        // declines to prune a large InList usefully anyway, so an
        // outcome-only assertion passes with the cap removed and pins nothing.
        let mut conjuncts = Vec::new();
        row_group_prune::stats_prunable_conjuncts(&predicate, &mut conjuncts);
        assert!(
            conjuncts.is_empty(),
            "a 1000-value InList must be excluded from the pruning predicate"
        );

        assert!(
            row_group_prune::prune_row_groups(
                &metadata,
                &schema,
                &predicate,
                &[0, 1, 2],
                "s3://b/f.parquet",
            )
            .is_none(),
            "and it must not drive min/max pruning"
        );
    }

    /// The mixed shape every distributed ticket actually carries: sealed bounds
    /// ANDed with a large membership set. The bounds must still prune even
    /// though the membership half is dropped.
    #[test]
    fn bounds_still_prune_when_anded_with_an_oversized_inlist() {
        let (metadata, schema) = three_row_group_metadata();
        let big: Vec<datafusion::logical_expr::Expr> = (0..1_000i64).map(|v| lit(v * 3)).collect();
        let expr = col("a").gt(lit(150i64)).and(col("a").in_list(big, false));
        let predicate = physical(expr, &schema);
        let kept = row_group_prune::prune_row_groups(
            &metadata,
            &schema,
            &predicate,
            &[0, 1, 2],
            "s3://b/f.parquet",
        )
        .expect("the bounds conjunct should still prune");
        assert_eq!(kept, vec![2]);
    }

    /// Conjunct selection splits only at top-level ANDs. An oversized InList
    /// under an OR must NOT be dropped: dropping one side of a disjunction
    /// makes the pruning predicate wrong, not merely weaker.
    #[test]
    fn oversized_inlist_under_an_or_disables_pruning_rather_than_being_dropped() {
        let (_metadata, schema) = three_row_group_metadata();
        let big: Vec<datafusion::logical_expr::Expr> = (0..1_000i64).map(lit).collect();
        let expr = col("a").gt(lit(150i64)).or(col("a").in_list(big, false));
        let predicate = physical(expr, &schema);
        let mut conjuncts = Vec::new();
        row_group_prune::stats_prunable_conjuncts(&predicate, &mut conjuncts);
        assert!(
            conjuncts.is_empty(),
            "the whole OR must be discarded, not half of it"
        );
    }

    #[test]
    fn decode_pushed_predicate_none_table() {
        // (label, predicate bytes)
        let cases: Vec<(&str, Option<Vec<u8>>)> = vec![
            ("decode_pushed_predicate_none_when_absent", None),
            // A corrupt predicate must not abort the scan: decode returns None
            // and the worker ships every row (coordinator filters
            // authoritatively). #233
            (
                "decode_pushed_predicate_ignores_garbage",
                Some(vec![0xde, 0xad, 0xbe, 0xef]),
            ),
        ];
        let mut failures = Vec::new();
        for (label, bytes) in cases {
            let task = task_with_predicate(bytes, None);
            if let Some(got) = decode_pushed_predicate(&task, &SessionContext::new()) {
                failures.push(format!("{label}: got Some({got:?}), want None"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn decode_pushed_predicate_roundtrips() {
        let expr = col("a").gt(lit(5i64));
        let bytes = expr.to_bytes().unwrap().to_vec();
        let task = task_with_predicate(Some(bytes), None);
        let decoded = decode_pushed_predicate(&task, &SessionContext::new()).expect("decode");
        assert_eq!(decoded, expr);
    }

    /// A predicate that calls a function decodes against the worker's
    /// session: a built-in and an `ST_*` function. Before #863 the decode
    /// used an empty registry and dropped the whole predicate.
    #[test]
    fn decode_pushed_predicate_resolves_function_calls() {
        use datafusion::execution::FunctionRegistry;
        let config = sqe_core::config::WorkerConfig {
            spill_to_disk: false,
            ..Default::default()
        };
        let (ctx, _pool) = crate::runtime::build_session_context(&config).expect("session");
        let st = ctx
            .udf("st_intersects")
            .expect("ST_Intersects registered on the worker");
        let abs = ctx.udf("abs").expect("built-in");
        let expr = abs
            .call(vec![col("a")])
            .gt(lit(5i64))
            .and(st.call(vec![col("g"), col("g")]));
        let bytes = expr.to_bytes().unwrap().to_vec();
        assert!(
            Expr::from_bytes(&bytes).is_err(),
            "the empty registry fails"
        );
        let task = task_with_predicate(Some(bytes), None);
        let decoded = decode_pushed_predicate(&task, &ctx).expect("decode");
        assert_eq!(decoded, expr);
    }

    /// A Databricks file stores `id` as `int` after the table promoted it to
    /// `bigint`, and its timestamptz as "UTC" where the plan says "+00:00".
    /// The predicate must evaluate against those file types, not fail.
    #[test]
    fn build_physical_predicate_coerces_to_file_types() {
        use arrow_array::{Int32Array, TimestampMicrosecondArray};
        use datafusion::scalar::ScalarValue;

        let file_schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, true),
            Field::new(
                "ts",
                DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
                true,
            ),
        ]));
        let batch = RecordBatch::try_new(
            Arc::clone(&file_schema),
            vec![
                Arc::new(Int32Array::from(vec![1, 3])),
                Arc::new(TimestampMicrosecondArray::from(vec![0, 2_000_000]).with_timezone("UTC")),
            ],
        )
        .unwrap();
        let ts_lit = lit(ScalarValue::TimestampMicrosecond(
            Some(1_000_000),
            Some("+00:00".into()),
        ));
        for expr in [col("id").gt(lit(2i64)), col("ts").gt(ts_lit)] {
            let physical = build_physical_predicate(&expr, &file_schema, "frag-test")
                .unwrap_or_else(|| panic!("{expr} should bind to the file schema"));
            let mask = physical
                .evaluate(&batch)
                .and_then(|v| v.into_array(batch.num_rows()))
                .unwrap_or_else(|e| panic!("{expr} should evaluate: {e}"));
            let mask = mask
                .as_any()
                .downcast_ref::<arrow_array::BooleanArray>()
                .unwrap();
            assert_eq!(
                mask.iter().collect::<Vec<_>>(),
                [Some(false), Some(true)],
                "{expr}"
            );
        }
    }

    #[test]
    fn build_physical_predicate_fails_for_unknown_column() {
        // A column absent from the file schema cannot bind; build returns None
        // (non-fatal: scan proceeds unfiltered, coordinator still filters).
        let expr = col("does_not_exist").gt(lit(5i64));
        let file_schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        assert!(build_physical_predicate(&expr, &file_schema, "frag-test").is_none());
    }

    // -------------------------------------------------------------------------
    // HEAD-skip (#234) — open_parquet_stream must not call store.head() when
    // the ScanTask supplied the file size, and must fall back to head() once
    // when the size is unknown.
    // -------------------------------------------------------------------------

    use futures::stream::BoxStream;
    use object_store::memory::InMemory;
    use object_store::path::Path as OsPath;
    use object_store::{
        CopyOptions, GetOptions, GetResult, ListResult, ObjectMeta, PutMultipartOptions,
        PutOptions, PutPayload, PutResult,
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// ObjectStore wrapper that counts HEAD-style metadata fetches, delegating
    /// everything else to an inner store. In object_store 0.13 `head()` is an
    /// extension method that lowers to `get_opts` with `options.head == true`,
    /// so that is what we count to assert the HEAD-skip path (#234).
    #[derive(Debug)]
    struct CountingStore {
        inner: Arc<dyn ObjectStore>,
        head_calls: Arc<AtomicUsize>,
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "CountingStore({:?})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &OsPath,
            payload: PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &OsPath,
            opts: PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &OsPath,
            options: GetOptions,
        ) -> object_store::Result<GetResult> {
            if options.head {
                self.head_calls.fetch_add(1, Ordering::SeqCst);
            }
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: BoxStream<'static, object_store::Result<OsPath>>,
        ) -> BoxStream<'static, object_store::Result<OsPath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&OsPath>,
        ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&OsPath>,
        ) -> object_store::Result<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &OsPath,
            to: &OsPath,
            opts: CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, opts).await
        }
    }

    /// Write a tiny single-column Parquet blob to a fresh InMemory store and
    /// return the counting store plus its byte size.
    async fn write_parquet_blob() -> (Arc<CountingStore>, Arc<AtomicUsize>, u64) {
        use arrow_array::Int64Array;
        use parquet::arrow::ArrowWriter;

        let schema: SchemaRef =
            Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(vec![1i64, 2, 3]))],
        )
        .unwrap();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let size = buf.len() as u64;

        let inner = Arc::new(InMemory::new());
        let path = OsPath::from("data/f.parquet");
        inner.put(&path, PutPayload::from(buf)).await.unwrap();

        let head_calls = Arc::new(AtomicUsize::new(0));
        let store = Arc::new(CountingStore {
            inner,
            head_calls: head_calls.clone(),
        });
        (store, head_calls, size)
    }

    fn scan_task_for_blob() -> ScanTask {
        // The bucket/path machinery uses s3:// URLs; the object key resolves to
        // "data/f.parquet" matching the blob written above.
        ScanTask {
            hive: None,
            projection_fill: None,
            variant_prunes: None,
            delete_tasks: None,
            geo_prunes: None,
            variant_fields: None,
            version: 1,
            morsel_id: None,
            row_group_start: None,
            row_group_end: None,
            start_byte: None,
            end_byte: None,
            fragment_id: "frag-head".to_string(),
            data_file_paths: vec!["s3://bucket/data/f.parquet".to_string()],
            file_sizes_bytes: vec![],
            projected_columns: vec![],
            projected_field_ids: vec![],
            s3_endpoint: String::new(),
            s3_region: String::new(),
            credentials: sqe_planner::ScanCredentials::default(),
            audience: String::new(),
            expires_at: 0,
            s3_path_style: true,
            s3_allow_http: false,
            predicate_proto: None,
            limit: None,
        }
    }

    #[tokio::test]
    async fn open_parquet_stream_head_count_table() {
        // (label, size passed to the opener, expected HEAD calls, bytes
        // reported must equal the blob size)
        let cases: [(&str, bool, usize, bool); 2] = [
            // No HEAD must be issued when the size is known. #234
            (
                "open_parquet_stream_skips_head_when_size_known",
                true,
                0,
                true,
            ),
            // Size unknown -> fall back to head() exactly once. #234
            (
                "open_parquet_stream_heads_once_when_size_unknown",
                false,
                1,
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, size_known, want_heads, check_bytes) in cases {
            let (store, head_calls, size) = write_parquet_blob().await;
            let task = scan_task_for_blob();
            let (stream, _schema, bytes) = open_parquet_stream(
                &task,
                &task.data_file_paths[0],
                store.clone(),
                None,
                None,
                size_known.then_some(size),
                None,
                None,
            )
            .await
            .expect("open should succeed");
            // Drain to be sure no lazy head fires during reads.
            let _: Vec<_> = stream.collect().await;
            let heads = head_calls.load(Ordering::SeqCst);
            if heads != want_heads {
                failures.push(format!("{label}: {heads} HEAD calls, want {want_heads}"));
            }
            if check_bytes && bytes != size {
                failures.push(format!("{label}: bytes {bytes}, want {size}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Byte-range morsels. #381: a morsel whose range contains no row-group
    /// start offset must read ZERO rows. The single row group starts at/near
    /// the file header, so a window at the very end of the file owns no row
    /// group. Before the fix, an empty byte selection fell through to a
    /// whole-file read, and because tiling morsels run as independent fragments
    /// with no dedup, every row of the file was duplicated at SF10+. The
    /// covering row is the companion: a range that DOES contain the row
    /// group's start still reads all of its rows, proving the empty-selection
    /// fix did not break the normal morsel path.
    #[tokio::test]
    async fn open_parquet_stream_byte_range_table() {
        // (label, byte window from the file size, expected rows)
        type Case<'a> = (&'a str, fn(u64) -> (u64, u64), usize);
        let cases: [Case; 2] = [
            (
                "open_parquet_stream_byte_range_without_row_group_start_reads_nothing",
                |size| (size - 1, size),
                0,
            ),
            (
                "open_parquet_stream_byte_range_covering_row_group_reads_all_rows",
                |size| (0, size),
                3,
            ),
        ];
        let mut failures = Vec::new();
        for (label, window, want_rows) in cases {
            let (store, _head, size) = write_parquet_blob().await;
            let mut task = scan_task_for_blob();
            let (start, end) = window(size);
            task.start_byte = Some(start);
            task.end_byte = Some(end);
            let (stream, _schema, _bytes) = open_parquet_stream(
                &task,
                &task.data_file_paths[0],
                store,
                None,
                None,
                Some(size),
                None,
                None,
            )
            .await
            .expect("open should succeed");
            let batches: Vec<_> = stream.collect().await;
            let rows: usize = batches
                .into_iter()
                .map(|r| r.expect("batch ok").num_rows())
                .sum();
            if rows != want_rows {
                failures.push(format!("{label}: read {rows} rows, want {want_rows}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// End-to-end (#233): a pushed-down predicate installs a late-materialization
    /// RowFilter and the file emits only matching rows. The projection includes a
    /// column NOT in the predicate (b), so `is_late_materialization_beneficial`
    /// is true and the RowFilter actually runs. Exact-count assertion proves the
    /// filter ran rather than the file simply being short.
    #[tokio::test]
    async fn open_parquet_stream_predicate_reduces_rows() {
        use arrow_array::Int64Array;
        use datafusion::logical_expr::{col, lit};
        use parquet::arrow::ArrowWriter;

        // Two columns: a (predicate column) and b (projection-only). a = 1..=10.
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let a: Vec<i64> = (1..=10).collect();
        let b: Vec<i64> = a.iter().map(|v| v * 100).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from(a)), Arc::new(Int64Array::from(b))],
        )
        .unwrap();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let size = buf.len() as u64;
        let inner = Arc::new(InMemory::new());
        inner
            .put(&OsPath::from("data/f.parquet"), PutPayload::from(buf))
            .await
            .unwrap();
        let store: Arc<dyn ObjectStore> = inner;

        let mut task = scan_task_for_blob();
        task.projected_columns = vec!["a".to_string(), "b".to_string()];

        // Predicate a > 5 -> rows a=6..=10 survive -> exactly 5 rows.
        let predicate = col("a").gt(lit(5i64));

        let (stream, _schema, _bytes) = open_parquet_stream(
            &task,
            &task.data_file_paths[0],
            store,
            None,
            Some(&predicate),
            Some(size),
            None,
            None,
        )
        .await
        .expect("open should succeed");

        let batches: Vec<_> = stream.collect().await;
        let rows: usize = batches
            .into_iter()
            .map(|r| r.expect("batch ok").num_rows())
            .sum();
        assert_eq!(rows, 5, "RowFilter should keep only rows where a > 5");
    }

    /// A struct column before the predicate column: `a` is parquet leaf 2 but
    /// root 1. The RowFilter took the leaf position as a root index, read `b`
    /// (100..=1000) as `a`, and kept every row.
    #[tokio::test]
    async fn open_parquet_stream_predicate_after_a_struct_column() {
        use arrow_array::{Int64Array, StructArray};
        use arrow_schema::Fields;
        use datafusion::logical_expr::{col, lit};
        use parquet::arrow::ArrowWriter;

        let members = Fields::from(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Int64, false),
        ]);
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Struct(members.clone()), false),
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let a: Vec<i64> = (1..=10).collect();
        let b: Vec<i64> = a.iter().map(|v| v * 100).collect();
        let s = StructArray::new(
            members,
            vec![
                Arc::new(Int64Array::from(a.clone())),
                Arc::new(Int64Array::from(b.clone())),
            ],
            None,
        );
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(s),
                Arc::new(Int64Array::from(a)),
                Arc::new(Int64Array::from(b)),
            ],
        )
        .unwrap();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let size = buf.len() as u64;
        let inner = Arc::new(InMemory::new());
        inner
            .put(&OsPath::from("data/f.parquet"), PutPayload::from(buf))
            .await
            .unwrap();
        let store: Arc<dyn ObjectStore> = inner;

        let mut task = scan_task_for_blob();
        task.projected_columns = vec!["a".to_string(), "b".to_string()];
        let predicate = col("a").gt(lit(5i64));
        let (stream, _schema, _bytes) = open_parquet_stream(
            &task,
            &task.data_file_paths[0],
            store,
            None,
            Some(&predicate),
            Some(size),
            None,
            None,
        )
        .await
        .expect("open should succeed");

        let batches: Vec<_> = stream.collect().await;
        let rows: usize = batches
            .into_iter()
            .map(|r| r.expect("batch ok").num_rows())
            .sum();
        assert_eq!(rows, 5, "RowFilter should keep only rows where a > 5");
    }

    /// Regression test for the projected-distributed-scan failure (!327):
    /// `open_parquet_stream` must return the PROJECTED schema -- the schema of
    /// the batches it actually emits -- not the full parquet file schema.
    /// Before the fix it returned `builder.schema()` (full file width), the
    /// Flight encoder advertised that full schema, and the coordinator's
    /// Flight decode failed with "number of columns(N) must match number of
    /// fields(M)" on every projected distributed scan.
    #[tokio::test]
    async fn open_parquet_stream_returns_projected_schema_matching_batches() {
        use arrow_array::Int64Array;
        use parquet::arrow::ArrowWriter;

        // Three columns in the file; the task projects two of them.
        let schema: SchemaRef = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("c", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1i64, 2])),
                Arc::new(Int64Array::from(vec![10i64, 20])),
                Arc::new(Int64Array::from(vec![100i64, 200])),
            ],
        )
        .unwrap();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
            writer.write(&batch).unwrap();
            writer.close().unwrap();
        }
        let size = buf.len() as u64;
        let inner = Arc::new(InMemory::new());
        inner
            .put(&OsPath::from("data/f.parquet"), PutPayload::from(buf))
            .await
            .unwrap();
        let store: Arc<dyn ObjectStore> = inner;

        let mut task = scan_task_for_blob();
        task.projected_columns = vec!["c".to_string(), "a".to_string()];

        let (stream, advertised_schema, _bytes) = open_parquet_stream(
            &task,
            &task.data_file_paths[0],
            store,
            None,
            None,
            Some(size),
            None,
            None,
        )
        .await
        .expect("open should succeed");

        let batches: Vec<RecordBatch> = stream
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.expect("batch ok"))
            .collect();
        assert!(!batches.is_empty(), "projected scan yields batches");

        // The advertised schema must be exactly what the batches carry.
        assert_eq!(
            advertised_schema.fields().len(),
            2,
            "advertised schema must be projected (2 of 3 columns)"
        );
        for b in &batches {
            assert_eq!(
                b.schema().fields(),
                advertised_schema.fields(),
                "every emitted batch must match the advertised schema"
            );
        }
        // ProjectionMask is a mask: output follows FILE order, not request order.
        let names: Vec<&str> = advertised_schema
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        assert_eq!(
            names,
            vec!["a", "c"],
            "projected columns come back in file order"
        );
    }
}
