//! Per-execution admission layered over the coordinator's shared memory pool.
//!
//! This bounds DataFusion's fallible operator reservations, including hash
//! builds whose input statistics are absent. Untracked allocations and the
//! MemoryPool contract's infallible `grow` are not a process RSS limit.

use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use crate::memory_headroom::HeadroomBudget;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::SessionContext;

/// The cap one execution runs under, and the setting a refusal names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QueryQuota {
    pub bytes: usize,
    /// Admitted while the coordinator pool was red: `bytes` is
    /// `query.pressure_admission_memory`, not `query.max_query_memory`.
    pub under_pressure: bool,
}

impl QueryQuota {
    /// `query.max_query_memory`: the cap every admitted query runs under.
    pub(crate) fn normal(bytes: usize) -> Self {
        Self {
            bytes,
            under_pressure: false,
        }
    }

    /// `query.pressure_admission_memory`: the smaller cap of a read query
    /// admitted while the coordinator pool was red.
    pub(crate) fn under_pressure(bytes: usize) -> Self {
        Self {
            bytes,
            under_pressure: true,
        }
    }

    /// The setting a refusal names, so one under pressure reads as "the node
    /// was full", not "your query is too big".
    pub(crate) fn name(&self) -> &'static str {
        if self.under_pressure {
            "query.pressure_admission_memory (server memory is red)"
        } else {
            sqe_core::QUERY_MEMORY_LIMIT_SETTING
        }
    }
}

/// The most bytes one execution held under its quota at any moment: its
/// own peak, where the coordinator pool's `reserved()` sums every running
/// query. A join-fallback retry shares the first attempt's counter, so the
/// peak covers every attempt. `pub` because [`crate::streaming::StreamFinalizer`]
/// carries one in a public field.
#[derive(Debug, Clone, Default)]
pub struct QueryPeak(Arc<AtomicUsize>);

impl QueryPeak {
    fn observe(&self, charged: usize) {
        self.0.fetch_max(charged, Ordering::Relaxed);
    }

    pub fn bytes(&self) -> u64 {
        self.0.load(Ordering::Relaxed) as u64
    }
}

/// The peak of the query whose quota `ctx` runs under, or `None` when it
/// has none (`query.max_query_memory = 0`).
pub(crate) fn query_peak(ctx: &SessionContext) -> Option<QueryPeak> {
    peak_of(&ctx.runtime_env().memory_pool)
}

fn peak_of(pool: &Arc<dyn MemoryPool>) -> Option<QueryPeak> {
    pool.downcast_ref::<QueryMemoryPool>()
        .map(|query| query.peak.clone())
}

#[derive(Debug)]
struct QueryMemoryPool {
    shared: Arc<dyn MemoryPool>,
    limit: usize,
    /// The setting named when `limit` refuses a reservation.
    limit_name: &'static str,
    /// `limit`, with the share only non-spillable consumers may use
    /// (`coordinator.unspillable_headroom_percent`).
    budget: HeadroomBudget,
    peak: QueryPeak,
}

impl fmt::Display for QueryMemoryPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "query memory ({}/{} bytes)", self.reserved(), self.limit)
    }
}

impl MemoryPool for QueryMemoryPool {
    fn name(&self) -> &str {
        "QueryMemoryPool"
    }

    fn register(&self, consumer: &MemoryConsumer) {
        self.budget.register(consumer);
        self.shared.register(consumer);
    }

    fn unregister(&self, consumer: &MemoryConsumer) {
        self.shared.unregister(consumer);
        self.budget.unregister(consumer);
    }

    fn grow(&self, reservation: &MemoryReservation, additional: usize) {
        // DataFusion requires this method to succeed; operators requiring
        // admission must use try_grow. Still account these bytes in both pools.
        self.budget.charge(reservation.consumer(), additional);
        self.shared.grow(reservation, additional);
        self.peak.observe(self.budget.charged());
    }

    fn shrink(&self, reservation: &MemoryReservation, shrink: usize) {
        self.shared.shrink(reservation, shrink);
        self.budget.release(reservation.consumer(), shrink);
    }

    fn try_grow(&self, reservation: &MemoryReservation, additional: usize) -> Result<()> {
        self.budget.try_charge(
            reservation.consumer(),
            reservation.size(),
            additional,
            self.limit_name,
        )?;
        if let Err(error) = self.shared.try_grow(reservation, additional) {
            self.budget.release(reservation.consumer(), additional);
            return Err(error);
        }
        self.peak.observe(self.budget.charged());
        Ok(())
    }

    fn reserved(&self) -> usize {
        self.budget.charged()
    }

    fn memory_limit(&self) -> MemoryLimit {
        MemoryLimit::Finite(match self.shared.memory_limit() {
            MemoryLimit::Finite(shared) => shared.min(self.limit),
            _ => self.limit,
        })
    }
}

/// Whether `error` is a memory refusal. `find_root` stops at an
/// `External` error it cannot downcast, so the source chain is walked too:
/// an Iceberg scan refused at decode admission carries the DataFusion
/// refusal as the source of an `iceberg::Error` (`sqe-catalog`
/// `scan_memory`).
pub(crate) fn is_resources_exhausted(error: &DataFusionError) -> bool {
    let mut next: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = next {
        if let Some(DataFusionError::ResourcesExhausted(_)) = current
            .downcast_ref::<DataFusionError>()
            .map(DataFusionError::find_root)
        {
            return true;
        }
        next = current.source();
    }
    false
}

/// Whether `error` is a refusal by the query's own quota rather than by the
/// coordinator pool. Every quota refusal starts with the setting it names
/// ([`QueryQuota::name`], passed as `what` to [`HeadroomBudget::try_charge`]);
/// a refusal by the pool names `coordinator.unspillable_headroom_percent` or
/// is DataFusion's own. The source chain is walked as in
/// [`is_resources_exhausted`].
pub(crate) fn is_quota_refusal(error: &DataFusionError) -> bool {
    let mut next: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = next {
        if let Some(DataFusionError::ResourcesExhausted(message)) = current
            .downcast_ref::<DataFusionError>()
            .map(DataFusionError::find_root)
        {
            return message.starts_with(QueryQuota::normal(0).name())
                || message.starts_with(QueryQuota::under_pressure(0).name());
        }
        next = current.source();
    }
    false
}

/// Whether `error` is a refusal by the statement's own cap,
/// `query.max_query_memory`: a retry fails the same way (#933). The pressure
/// quota, the coordinator pool and DataFusion's own refusals are load and
/// stay `ResourceExhausted`.
pub(crate) fn is_query_memory_limit(error: &DataFusionError) -> bool {
    let mut next: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(current) = next {
        if let Some(DataFusionError::ResourcesExhausted(message)) = current
            .downcast_ref::<DataFusionError>()
            .map(DataFusionError::find_root)
        {
            return message.starts_with(QueryQuota::normal(0).name());
        }
        next = current.source();
    }
    false
}

/// The DataFusion setting a spill past the disk manager's cap names. SQE
/// sets that cap from `coordinator.spill_max_bytes`, which is the knob an
/// operator can turn.
const DATAFUSION_SPILL_CAP: &str = "datafusion.runtime.max_temp_directory_size";

/// Preserve resource refusal through buffered, streaming and Flight paths.
/// A spill refused by `coordinator.spill_max_bytes` arrives as an I/O error
/// naming DataFusion's setting; it is a resource refusal too, and names
/// SQE's.
pub(crate) fn execution_error(error: &DataFusionError) -> sqe_core::SqeError {
    let message = error.to_string();
    if message.contains(DATAFUSION_SPILL_CAP) {
        return sqe_core::SqeError::with_code(
            sqe_core::SqeErrorCode::ResourceExhausted,
            format!(
                "Query execution failed: {}",
                message.replace(DATAFUSION_SPILL_CAP, "coordinator.spill_max_bytes")
            ),
        );
    }
    let code = if is_query_memory_limit(error) {
        sqe_core::SqeErrorCode::ExceededQueryMemoryLimit
    } else if is_resources_exhausted(error) {
        sqe_core::SqeErrorCode::ResourceExhausted
    } else {
        // The error's own code: division by zero, a bad cast or a typed
        // worker error is not an engine failure (ExecutionFailed, gRPC
        // Internal) just because it surfaced while streaming.
        sqe_core::SqeErrorCode::of_datafusion(error)
    };
    sqe_core::SqeError::with_code(code, format!("Query execution failed: {message}"))
}

/// Clone session state for one execution, preserving catalogs, object stores,
/// caches and the disk manager. Cached sessions must never share query quotas.
/// `headroom_percent` of `limit` is kept for non-spillable consumers
/// ([`crate::memory_headroom`]).
#[cfg(test)]
pub(crate) fn with_query_limit(
    ctx: SessionContext,
    limit: usize,
    headroom_percent: u8,
) -> SessionContext {
    let shared = Arc::clone(&ctx.runtime_env().memory_pool);
    StatementMemory::new(shared, QueryQuota::normal(limit), headroom_percent).bind(ctx)
}

/// One statement's memory (#788): the quota admission granted and the one
/// query pool every context the statement builds reserves from. A statement
/// that builds several contexts (a MERGE's source and target, a CTAS's
/// SELECT and its load, an EXPLAIN ANALYZE) or none at all (a Flight
/// `DoPut` ingest) holds one quota between them, and its peak covers all of
/// them. Admission creates it; cloning shares the pool.
#[derive(Clone)]
pub(crate) struct StatementMemory {
    quota: QueryQuota,
    /// The coordinator pool itself when the quota is 0 (no cap).
    pool: Arc<dyn MemoryPool>,
}

/// The quota only: tracing spans record it, and the pool tree is noise.
impl fmt::Debug for StatementMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.quota.fmt(f)
    }
}

impl StatementMemory {
    /// `quota` over `shared`, with `headroom_percent` of it kept for
    /// non-spillable consumers and the sorts sharing the spillable rest.
    pub(crate) fn new(shared: Arc<dyn MemoryPool>, quota: QueryQuota, headroom_percent: u8) -> Self {
        Self {
            quota,
            pool: query_pool(shared, quota, headroom_percent),
        }
    }

    pub(crate) fn quota(&self) -> QueryQuota {
        self.quota
    }

    /// The pool a buffer with no `SessionContext` reserves from.
    pub(crate) fn pool(&self) -> Arc<dyn MemoryPool> {
        Arc::clone(&self.pool)
    }

    /// A copy of `ctx` (catalogs, object stores, caches and disk manager
    /// kept) whose operators reserve from this statement's pool. Cached
    /// sessions never share a quota: each statement brings its own.
    pub(crate) fn bind(&self, ctx: SessionContext) -> SessionContext {
        if self.quota.bytes == 0 {
            return ctx;
        }
        let mut runtime = (*ctx.runtime_env()).clone();
        runtime.memory_pool = Arc::clone(&self.pool);
        let state = SessionStateBuilder::from(ctx.state())
            .with_runtime_env(Arc::new(runtime))
            .build();
        SessionContext::new_with_state(state)
    }
}

/// [`with_query_limit`] with the shared pool given explicitly, for a context
/// whose own pool is already a query pool. The join fallback (#784) uses it
/// to give the retry a fresh quota instead of nesting it inside the first
/// attempt's, with `fair_share` set so every spilling operator, not only the
/// sorts ([`HeadroomBudget::with_sort_share`]), shares the quota
/// ([`HeadroomBudget::with_fair_share`]).
pub(crate) fn with_query_limit_over(
    ctx: SessionContext,
    shared: Arc<dyn MemoryPool>,
    limit: usize,
    headroom_percent: u8,
    fair_share: bool,
) -> SessionContext {
    with_quota_over(
        ctx,
        shared,
        QueryQuota::normal(limit),
        headroom_percent,
        fair_share,
    )
}

/// The query pool for `quota` over `shared`; no quota returns `shared`
/// itself. [`StatementMemory`] holds one per statement.
fn query_pool(
    shared: Arc<dyn MemoryPool>,
    quota: QueryQuota,
    headroom_percent: u8,
) -> Arc<dyn MemoryPool> {
    if quota.bytes == 0 {
        return shared;
    }
    Arc::new(QueryMemoryPool {
        shared,
        limit: quota.bytes,
        limit_name: quota.name(),
        budget: HeadroomBudget::new(quota.bytes, headroom_percent, true).with_sort_share(),
        peak: QueryPeak::default(),
    })
}

fn with_quota_over(
    ctx: SessionContext,
    shared: Arc<dyn MemoryPool>,
    quota: QueryQuota,
    headroom_percent: u8,
    fair_share: bool,
) -> SessionContext {
    let limit = quota.bytes;
    if limit == 0 {
        return ctx;
    }
    // Every query's sorts share its spillable bytes (#788); the retry's
    // fair share caps the other spilling consumers as well.
    let budget = HeadroomBudget::new(limit, headroom_percent, true).with_sort_share();
    let mut runtime = (*ctx.runtime_env()).clone();
    // A retry built from the first attempt's context keeps its peak.
    let peak = peak_of(&runtime.memory_pool).unwrap_or_default();
    runtime.memory_pool = Arc::new(QueryMemoryPool {
        shared,
        limit,
        limit_name: quota.name(),
        budget: if fair_share {
            budget.with_fair_share()
        } else {
            budget
        },
        peak,
    });
    let state = SessionStateBuilder::from(ctx.state())
        .with_runtime_env(Arc::new(runtime))
        .build();
    SessionContext::new_with_state(state)
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn pool(shared: Arc<dyn MemoryPool>, limit: usize) -> Arc<dyn MemoryPool> {
        Arc::new(QueryMemoryPool {
            shared,
            limit,
            limit_name: QueryQuota::normal(limit).name(),
            budget: HeadroomBudget::new(limit, 0, true),
            peak: QueryPeak::default(),
        })
    }

    #[test]
    fn independent_query_limits_still_share_global_admission() {
        let shared: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let first = pool(shared.clone(), 60);
        let second = pool(shared.clone(), 60);
        let a = MemoryConsumer::new("a").register(&first);
        let b = MemoryConsumer::new("b").register(&second);
        a.try_grow(60).unwrap();
        assert!(a.try_grow(1).is_err());
        assert!(b.try_grow(60).is_err());
        assert_eq!(
            second.reserved(),
            0,
            "global rejection must roll back query charge"
        );
        b.try_grow(40).unwrap();
        assert_eq!(shared.reserved(), 100);
        drop(a);
        b.try_grow(20).unwrap();
        assert_eq!(second.reserved(), 60);
        drop(b);
        assert_eq!(shared.reserved(), 0);
        assert_eq!(first.reserved(), 0);
        assert_eq!(second.reserved(), 0);
    }

    #[test]
    fn parallel_consumers_cannot_oversubscribe_one_query() {
        let shared: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let query = pool(shared.clone(), 64);
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let admitted = Arc::new(AtomicUsize::new(0));
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let (query, barrier, admitted) = (query.clone(), barrier.clone(), admitted.clone());
                scope.spawn(move || {
                    let reservation = MemoryConsumer::new("parallel").register(&query);
                    barrier.wait();
                    if reservation.try_grow(32).is_ok() {
                        admitted.fetch_add(1, Ordering::Relaxed);
                    }
                    barrier.wait();
                    assert!(query.reserved() <= 64);
                });
            }
        });
        assert_eq!(admitted.load(Ordering::Relaxed), 2);
        assert_eq!(query.reserved(), 0);
        assert_eq!(shared.reserved(), 0);
    }

    /// Every context a statement binds, and a buffer on its bare pool,
    /// reserve from one quota: what the first holds, the second cannot take.
    /// A second statement has its own. No quota leaves the shared pool.
    #[test]
    fn a_statement_holds_one_quota_across_its_contexts() {
        let shared: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let base = SessionContext::new_with_state(
            SessionStateBuilder::new()
                .with_runtime_env(Arc::new(
                    datafusion::execution::runtime_env::RuntimeEnvBuilder::new()
                        .with_memory_pool(shared.clone())
                        .build()
                        .unwrap(),
                ))
                .build(),
        );
        let statement = StatementMemory::new(shared.clone(), QueryQuota::normal(64), 0);
        let source = statement.bind(base.clone());
        let target = statement.bind(base.clone());
        let held = MemoryConsumer::new("source").register(&source.runtime_env().memory_pool);
        held.try_grow(40).unwrap();
        let rewrite = MemoryConsumer::new("target").register(&target.runtime_env().memory_pool);
        let err = rewrite.try_grow(40).expect_err("one quota for both contexts");
        assert!(err.to_string().contains("query.max_query_memory"), "{err}");
        let ingest = MemoryConsumer::new("ingest").register(&statement.pool());
        ingest.try_grow(24).unwrap();
        assert_eq!(shared.reserved(), 64);
        assert_eq!(query_peak(&target).unwrap().bytes(), 64, "one peak too");

        let other = StatementMemory::new(shared.clone(), QueryQuota::normal(64), 0);
        let own = MemoryConsumer::new("other").register(&other.pool());
        own.try_grow(40).expect("another statement has its own quota");
        drop((held, ingest, own));
        assert_eq!(shared.reserved(), 0);

        let uncapped = StatementMemory::new(shared.clone(), QueryQuota::normal(0), 0);
        assert!(Arc::ptr_eq(&uncapped.pool(), &shared));
        assert!(Arc::ptr_eq(&uncapped.bind(base).runtime_env().memory_pool, &shared));
    }

    #[tokio::test]
    async fn hash_build_refusal_releases_global_memory_and_next_query_runs() {
        use arrow_array::{Int64Array, RecordBatch};
        use arrow_schema::{DataType, Field, Schema};
        use datafusion::datasource::MemTable;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        use datafusion::prelude::SessionConfig;
        let shared: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(8 * 1024 * 1024));
        let runtime = Arc::new(
            RuntimeEnvBuilder::new()
                .with_memory_pool(shared.clone())
                .build()
                .unwrap(),
        );
        let ctx = SessionContext::new_with_config_rt(
            SessionConfig::new().with_target_partitions(2),
            runtime,
        );
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values(0..32768))],
        )
        .unwrap();
        ctx.register_table(
            "build_side",
            Arc::new(MemTable::try_new(schema, vec![vec![batch]]).unwrap()),
        )
        .unwrap();
        let query = with_query_limit(ctx.clone(), 64 * 1024, 0);
        let frame = query
            .sql("SELECT a.id FROM build_side a JOIN build_side b ON a.id = b.id")
            .await
            .unwrap();
        let plan = frame.create_physical_plan().await.unwrap();
        let display = datafusion::physical_plan::displayable(plan.as_ref())
            .indent(false)
            .to_string();
        assert!(
            display.contains("HashJoinExec"),
            "exercise hash-build admission: {display}"
        );
        let error = frame.collect().await.unwrap_err().to_string();
        assert!(
            error.contains("query.max_query_memory"),
            "unexpected error: {error}"
        );
        drop(plan);
        drop(query);
        assert_eq!(
            shared.reserved(),
            0,
            "failed build must release its global reservation"
        );
        let light = with_query_limit(ctx, 64 * 1024, 0)
            .sql("SELECT 1")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(light[0].num_rows(), 1);
        assert_eq!(shared.reserved(), 0);
    }

    #[test]
    fn a_spill_past_the_disk_cap_names_spill_max_bytes() {
        // The text DataFusion 55's disk manager returns, wrapped as the
        // spill writer wraps it.
        let refused = DataFusionError::IoError(std::io::Error::other(
            "The used disk space during the spilling process has exceeded the allowable \
             limit of 1.0 MB. Please try increasing the config: \
             `datafusion.runtime.max_temp_directory_size`.",
        ));
        let err = execution_error(&refused.context("ExternalSorter"));
        assert_eq!(err.error_code(), sqe_core::SqeErrorCode::ResourceExhausted);
        let text = err.to_string();
        assert!(text.contains("`coordinator.spill_max_bytes`"), "{text}");
        assert!(!text.contains("max_temp_directory_size"), "{text}");
    }

    #[test]
    fn a_scan_decode_refusal_behind_an_iceberg_error_is_resources_exhausted() {
        let refused = || {
            iceberg::Error::new(
                iceberg::ErrorKind::Unexpected,
                "scan decode admission refused",
            )
            .with_source(DataFusionError::ResourcesExhausted("decode".into()))
        };
        let scan = DataFusionError::External(Box::new(refused()));
        assert!(is_resources_exhausted(&scan));
        assert!(is_resources_exhausted(&scan.context("q14")));
        assert_eq!(
            execution_error(&DataFusionError::External(Box::new(refused()))).error_code(),
            sqe_core::SqeErrorCode::ResourceExhausted
        );
        let other = DataFusionError::External(Box::new(iceberg::Error::new(
            iceberg::ErrorKind::Unexpected,
            "Resources exhausted, but only as text",
        )));
        assert!(!is_resources_exhausted(&other));
        let plain = DataFusionError::Execution("x".into());
        assert!(!is_resources_exhausted(&plain));
    }

    /// The memory rerun (#788) tells a query's own cap from a full pool.
    #[test]
    fn a_refusal_names_whether_the_quota_or_the_pool_refused() {
        let shared: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let query = pool(shared.clone(), 60);
        let other = pool(shared.clone(), 60);
        let a = MemoryConsumer::new("a").register(&query);
        let quota = a.try_grow(61).unwrap_err();
        assert!(is_quota_refusal(&quota), "{quota}");
        assert!(is_quota_refusal(&quota.context("sort")), "wrapped");
        let b = MemoryConsumer::new("b").register(&other);
        b.try_grow(60).unwrap();
        let full = a.try_grow(41).unwrap_err();
        assert!(is_resources_exhausted(&full));
        assert!(!is_quota_refusal(&full), "{full}");
        assert!(!is_quota_refusal(&DataFusionError::Execution("x".into())));
    }

    /// #933: only the statement's own cap gets the distinct name.
    #[test]
    fn execution_error_names_the_query_memory_limit_apart_from_load() {
        use sqe_core::SqeErrorCode;
        let shared: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(100));
        let query = pool(shared.clone(), 60);
        let a = MemoryConsumer::new("a").register(&query);
        let own = a.try_grow(61).unwrap_err();
        assert!(is_query_memory_limit(&own), "{own}");
        assert_eq!(
            execution_error(&own).error_code(),
            SqeErrorCode::ExceededQueryMemoryLimit
        );
        let wrapped = own.context("sort");
        assert!(is_query_memory_limit(&wrapped));
        assert_eq!(
            execution_error(&wrapped).error_code(),
            SqeErrorCode::ExceededQueryMemoryLimit
        );

        // A pool full of other statements' memory is load.
        let other = pool(shared.clone(), 60);
        let b = MemoryConsumer::new("b").register(&other);
        b.try_grow(60).unwrap();
        let full = a.try_grow(41).unwrap_err();
        assert!(!is_query_memory_limit(&full), "{full}");
        assert_eq!(
            execution_error(&full).error_code(),
            SqeErrorCode::ResourceExhausted
        );

        // The pressure quota is load too.
        let pressure = DataFusionError::ResourcesExhausted(format!(
            "{} refused 10 bytes",
            QueryQuota::under_pressure(0).name()
        ));
        assert!(!is_query_memory_limit(&pressure));
        assert_eq!(
            execution_error(&pressure).error_code(),
            SqeErrorCode::ResourceExhausted
        );
        assert!(!is_query_memory_limit(&DataFusionError::Execution(
            "x".into()
        )));
    }

    #[test]
    fn a_fair_query_pool_counts_its_registered_consumers() {
        let shared: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1024));
        let query = with_query_limit_over(SessionContext::new(), shared.clone(), 1000, 0, true);
        let pool = &query.runtime_env().memory_pool;
        let a = MemoryConsumer::new("a").with_can_spill(true).register(pool);
        let b = MemoryConsumer::new("b").with_can_spill(true).register(pool);
        a.try_grow(100).unwrap();
        a.try_grow(400).unwrap();
        assert!(a.try_grow(1).is_err(), "two consumers share 1000 bytes");
        b.try_grow(500).unwrap();
        drop(b);
        a.try_grow(500).unwrap();
        drop(a);
        assert_eq!(shared.reserved(), 0);
    }

    #[tokio::test]
    async fn execution_contexts_preserve_runtime_resources_and_have_fresh_quotas() {
        let ctx = SessionContext::new();
        ctx.register_table(
            "fixture",
            Arc::new(
                datafusion::datasource::MemTable::try_new(
                    Arc::new(arrow_schema::Schema::empty()),
                    vec![vec![]],
                )
                .unwrap(),
            ),
        )
        .unwrap();
        let first = with_query_limit(ctx.clone(), 64, 0);
        let second = with_query_limit(ctx.clone(), 64, 0);
        assert!(Arc::ptr_eq(
            &ctx.runtime_env().disk_manager,
            &first.runtime_env().disk_manager
        ));
        assert!(Arc::ptr_eq(
            &ctx.runtime_env().object_store_registry,
            &first.runtime_env().object_store_registry
        ));
        assert!(!Arc::ptr_eq(
            &first.runtime_env().memory_pool,
            &second.runtime_env().memory_pool
        ));
        assert!(first.table_exist("fixture").unwrap());
        let a = MemoryConsumer::new("a").register(&first.runtime_env().memory_pool);
        let b = MemoryConsumer::new("b").register(&second.runtime_env().memory_pool);
        a.try_grow(64).unwrap();
        b.try_grow(64).unwrap();
        assert!(a.try_grow(1).is_err());
        drop(a);
        drop(b);
        assert_eq!(ctx.runtime_env().memory_pool.reserved(), 0);
    }

    /// The peak is this query's high watermark: another query on the same
    /// coordinator pool does not count, a shrink does not lower it, and a
    /// retry built from the query's context (join fallback, #784) raises
    /// the same peak. A context without a quota has none.
    #[test]
    fn query_peak_is_this_querys_high_watermark_across_retries() {
        let ctx = SessionContext::new();
        let shared = Arc::clone(&ctx.runtime_env().memory_pool);
        let query = with_query_limit(ctx.clone(), 1024, 0);
        let other = with_query_limit(ctx.clone(), 1024, 0);
        assert!(query_peak(&ctx).is_none());
        let peak = query_peak(&query).expect("a query with a quota has a peak");

        let theirs = MemoryConsumer::new("theirs").register(&other.runtime_env().memory_pool);
        theirs.try_grow(600).unwrap();
        let mine = MemoryConsumer::new("mine").register(&query.runtime_env().memory_pool);
        mine.try_grow(100).unwrap();
        mine.grow(50);
        mine.shrink(120);
        assert_eq!(peak.bytes(), 150, "own bytes only, highest point kept");
        drop(mine);

        let retry = with_query_limit_over(query.clone(), shared, 1024, 0, true);
        let again = MemoryConsumer::new("again").register(&retry.runtime_env().memory_pool);
        again.try_grow(100).unwrap();
        assert_eq!(peak.bytes(), 150, "a smaller retry keeps the first peak");
        again.try_grow(100).unwrap();
        assert_eq!(peak.bytes(), 200, "the retry raises the same peak");
        assert_eq!(query_peak(&retry).unwrap().bytes(), 200);
        assert_eq!(query_peak(&other).unwrap().bytes(), 600);
    }
}
