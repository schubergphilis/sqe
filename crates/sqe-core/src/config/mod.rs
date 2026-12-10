use std::collections::HashMap;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::SecretString;

mod auth;
mod catalog_scope;
mod catalog_token_exchange;
mod discovery_engine;
mod engine_credentials;
mod env_overlay;
mod hive;
mod hive_data;
mod mcp;
pub mod production;
mod storage;
mod tags;
mod tvf_policy;

pub use auth::{AuthConfig, AuthProviderConfig, ExternalAuthConfig};
pub use catalog_scope::{CatalogScopeConfig, CatalogScopeMode, DEFAULT_CATALOG_SCOPE_HEADER};
pub use catalog_token_exchange::CatalogTokenExchangeConfig;
pub use discovery_engine::{warehouse_pattern_matches, DiscoveryEngineRead};
pub use hive::{HiveConfig, HiveRootConfig, HiveRootKind};
pub use hive_data::{
    configured_hive_prefixes, hive_tvf_overlaps, prefixes_overlap, protect_hive_data_prefixes,
    HiveDataPolicy, ProtectedLocations,
};
pub use mcp::{McpAnonymousConfig, McpAuthConfig, McpAuthMode, McpConfig, McpPrincipalConfig};
pub use storage::StorageConfig;
pub use tags::{TagAuthority, TagNames, TagPrivilege, TagRemoval};
pub use tvf_policy::{TvfCaller, TvfPolicy};

#[cfg(test)]
use auth::{default_admin_roles, default_roles_claim};
use mcp::valid_oauth_scope;
use tvf_policy::{
    canonicalize_object_url, is_object_store_url, object_prefix_matches, substitute_placeholders,
    validate_tvf_prefix,
};

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct SqeConfig {
    pub coordinator: CoordinatorConfig,
    /// Model Context Protocol endpoint. Disabled by default (`port = 0`).
    #[serde(default)]
    pub mcp: McpConfig,
    #[serde(default)]
    pub worker: WorkerConfig,
    pub auth: AuthConfig,
    /// Legacy single-catalog block. Always present for backwards
    /// compatibility. Operators starting fresh should usually use
    /// `[catalogs.NAME]` blocks instead and leave `[catalog]` minimal
    /// (a placeholder REST URL satisfies the deserializer; flatten
    /// drops it when `catalogs` is non-empty and the operator hasn't
    /// named the legacy block via `default_catalog`).
    pub catalog: CatalogConfig,
    /// Named catalog map. Each entry is a full `CatalogConfig`,
    /// including its own `[catalogs.<name>.backend]` block, so you
    /// can attach Polaris alongside Nessie, AWS Glue, S3 Tables, HMS,
    /// JDBC, or Hadoop in the same coordinator. The map is keyed
    /// by the SQL identifier the catalog is exposed as. Empty
    /// (the default) means "use the legacy `[catalog]` block only".
    #[serde(default)]
    pub catalogs: HashMap<String, CatalogConfig>,
    #[serde(default)]
    pub storage: StorageConfig,
    #[serde(default)]
    pub policy: PolicyConfig,
    #[serde(default)]
    pub access_control: AccessControlConfig,
    #[serde(default)]
    pub metrics: MetricsConfig,
    #[serde(default)]
    pub rate_limit: RateLimitConfig,
    #[serde(default)]
    pub security: SecurityConfig,
    #[serde(default)]
    pub session: SessionConfig,
    #[serde(default)]
    pub query: QueryConfig,
    #[serde(default)]
    pub query_cache: QueryCacheConfig,
    #[serde(default)]
    pub query_history: QueryHistoryConfig,
    /// Advisory / active auto-compaction maintenance subsystem (Phase 4a+).
    /// Defaults to `mode = "off"`: the maintenance service principal is
    /// never constructed and no scheduler task is spawned unless the
    /// operator opts in. See [`MaintenanceConfig`].
    #[serde(default)]
    pub maintenance: MaintenanceConfig,
    /// Hive-style external-table warehouse roots to attach at startup, plus
    /// the manifest size/shape caps every root enforces. See [`HiveConfig`].
    /// Empty `roots` (the default) attaches nothing; `ATTACH ... TYPE
    /// hive_external` remains the per-session alternative once wired.
    #[serde(default)]
    pub hive: HiveConfig,
    /// Outbound `quack_query()` table function. Off by default: it turns SQL
    /// into HTTP POSTs from the coordinator's network position (finding 604).
    #[serde(default)]
    pub quack_client: QuackClientConfig,
}

/// `[quack_client]`: the outbound `quack_query(uri, sql)` table function.
///
/// Disabled unless `enabled = true`. When enabled, the function is registered
/// only for sessions holding a role in `allowed_roles`, may only reach the
/// exact `host:port` entries in `allowed_hosts` (loopback, link-local and
/// private addresses included only when listed explicitly), never follows
/// redirects, forwards the session's own bearer token instead of a token
/// literal in SQL, and fails the query once the decoded result exceeds
/// `max_result_bytes`.
#[derive(Debug, Deserialize, Clone, PartialEq, Eq)]
pub struct QuackClientConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Roles that may call `quack_query`. Empty with `enabled = true` is a
    /// validation error: fail closed rather than open.
    #[serde(default)]
    pub allowed_roles: Vec<String>,
    /// Exact `host:port` destinations. Empty with `enabled = true` is a
    /// validation error.
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    /// Cap on decoded Arrow bytes per call.
    #[serde(default = "default_quack_client_max_result_bytes")]
    pub max_result_bytes: usize,
}

fn default_quack_client_max_result_bytes() -> usize {
    64 * 1024 * 1024
}

impl Default for QuackClientConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            allowed_roles: Vec::new(),
            allowed_hosts: Vec::new(),
            max_result_bytes: default_quack_client_max_result_bytes(),
        }
    }
}

impl SqeConfig {
    /// Finding 601: a configured ticket-signing key file (coordinator) or
    /// pinned public key (worker) must load at boot, not at first query.
    fn validate_ticket_keys(&self, errors: &mut Vec<String>) {
        let path = self.coordinator.ticket_signing_key_file.trim();
        if !path.is_empty() {
            match std::fs::read(path) {
                Err(e) => errors.push(format!("coordinator.ticket_signing_key_file {path}: {e}")),
                Ok(der) => {
                    if let Err(e) = crate::ticket_signing::TicketSigner::from_pkcs8(&der) {
                        errors.push(format!("coordinator.ticket_signing_key_file {path}: {e}"));
                    }
                }
            }
        }
        if self.coordinator.ticket_ttl_secs == 0 {
            errors.push("coordinator.ticket_ttl_secs must be greater than zero".to_string());
        }
        let key = self.worker.ticket_public_key.trim();
        if !key.is_empty() {
            if let Err(e) = crate::ticket_signing::TicketVerifier::from_b64(key) {
                errors.push(format!("worker.ticket_public_key: {e}"));
            }
        }
    }
}

impl QuackClientConfig {
    /// Whether `quack_query` should be registered for a session with `roles`.
    pub fn permits(&self, roles: &[String]) -> bool {
        self.enabled
            && !self.allowed_roles.is_empty()
            && roles
                .iter()
                .any(|r| self.allowed_roles.iter().any(|a| a == r))
    }

    fn validate(&self, errors: &mut Vec<String>) {
        if !self.enabled {
            return;
        }
        if self.allowed_roles.is_empty() {
            errors.push("quack_client.allowed_roles must name at least one role when quack_client.enabled = true".to_string());
        }
        if self.allowed_hosts.is_empty() {
            errors.push("quack_client.allowed_hosts must list at least one host:port when quack_client.enabled = true".to_string());
        }
        for host in &self.allowed_hosts {
            let ok = host
                .rsplit_once(':')
                .is_some_and(|(h, p)| !h.is_empty() && p.parse::<u16>().is_ok());
            if !ok {
                errors.push(format!(
                    "quack_client.allowed_hosts entry {host:?} must be host:port"
                ));
            }
        }
        if self.max_result_bytes == 0 {
            errors.push("quack_client.max_result_bytes must be greater than zero".to_string());
        }
    }
}

/// What the coordinator does when distributing a scan FAILS (finding 402 /
/// #582): the manifest listing errored, the scheduler found no worker in the
/// race window, the plan could not be rebuilt around the distributed scan.
///
/// Policy skips (below threshold, single-node, no Iceberg scan) are not
/// failures and always run locally; this only governs infrastructure errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DistributionFallback {
    /// Fail the query. A cluster whose workers cannot be reached says so
    /// instead of silently running an N-worker scan on the coordinator.
    #[default]
    Error,
    /// Log a warning, count it in `sqe_scheduler_decisions_total
    /// {decision="local",reason="infrastructure_error"}` and run the scan on
    /// the coordinator. The pre-402 behaviour, now opt-in.
    Local,
}

/// Controls adaptive sort stripping behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortMode {
    /// Always sort. Spill to disk if needed.
    Strict,
    /// Only sort when keys match Iceberg partition columns.
    #[serde(alias = "partition-only")]
    PartitionOnly,
    /// Sort when memory allows; strip non-partition sorts under pressure.
    /// Default: tries to sort in memory, falls back to partition-only under
    /// pressure. Never crashes from unbounded sorts.
    #[default]
    Adaptive,
}

impl FromStr for SortMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "strict" => Ok(Self::Strict),
            "partition_only" | "partition-only" => Ok(Self::PartitionOnly),
            "adaptive" => Ok(Self::Adaptive),
            other => Err(format!(
                "unknown sort_mode {other:?}; expected strict | partition_only | adaptive"
            )),
        }
    }
}

/// Controls passive per-query profiling: after a streaming query finishes
/// (or fails), the coordinator renders the executed physical plan with the
/// per-operator metrics DataFusion populated during normal execution. No
/// re-run under EXPLAIN ANALYZE is needed to see where the time went.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProfileMode {
    /// No profiles are captured.
    #[default]
    Off,
    /// Profile queries that cross `slow_query_threshold_secs`, and every
    /// failed query (failures are exactly when evidence is wanted).
    Slow,
    /// Profile every query.
    All,
}

impl FromStr for ProfileMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "off" => Ok(Self::Off),
            "slow" => Ok(Self::Slow),
            "all" => Ok(Self::All),
            other => Err(format!(
                "unknown query_profile {other:?}; expected off | slow | all"
            )),
        }
    }
}

/// How the coordinator resolves a catalog name that is not statically
/// declared in `[catalogs.*]`. `Static` (default) errors on an unknown
/// 3-part identifier. `PolarisAuto` lazily probes Polaris for a warehouse
/// of that name using the caller's bearer (see the catalog-discovery design).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum CatalogDiscovery {
    #[default]
    Static,
    PolarisAuto,
}

impl FromStr for CatalogDiscovery {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "static" => Ok(Self::Static),
            "polaris-auto" | "polaris_auto" => Ok(Self::PolarisAuto),
            other => Err(format!(
                "unknown catalog_discovery {other:?}; expected static | polaris-auto"
            )),
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct QueryConfig {
    /// Default catalog for unqualified SQL identifiers. When unset
    /// (the common case), SQE picks `iceberg` if the legacy
    /// `[catalog]` block is the sole catalog, otherwise the first
    /// alphabetically-sorted name from `[catalogs.*]`. Set this
    /// when you've named the legacy `[catalog]` block via the
    /// flattened name (see `SqeConfig::flattened_catalogs`) and want
    /// it to be the default rather than the alphabetic winner.
    #[serde(default)]
    pub default_catalog: Option<String>,
    /// How catalogs not declared in `[catalogs.*]` resolve. `"static"`
    /// (default) errors on an unknown 3-part identifier; `"polaris-auto"`
    /// lazily probes Polaris for a warehouse of that name with the caller's
    /// bearer. See `docs/superpowers/specs/2026-05-29-polaris-catalog-discovery-design.md`.
    #[serde(default)]
    pub catalog_discovery: CatalogDiscovery,
    /// Discovered warehouses read with the template's engine credentials
    /// (`"template"`) or the person's keys (`"off"`, default).
    #[serde(default)]
    pub discovery_engine_read: DiscoveryEngineRead,
    /// Warehouses (exact names or `*` globs) that may use the engine read.
    #[serde(default)]
    pub discovery_engine_warehouses: Vec<String>,
    /// Maximum query execution time in seconds. Default: 300 (5 minutes).
    #[serde(default = "default_query_timeout")]
    pub timeout_secs: u64,
    /// Per-role timeout overrides. Keys are role names, values are timeout in
    /// seconds. When a user has multiple matching roles the highest value wins.
    #[serde(default)]
    pub role_overrides: std::collections::HashMap<String, u64>,
    /// Maximum number of rows returned per query. Default: 1_000_000. Set to 0 for unlimited.
    #[serde(default = "default_max_result_rows")]
    pub max_result_rows: usize,
    /// Maximum SQL statement size in bytes, checked before parse (issue #403).
    /// Default: 1_048_576 (1 MiB). Set to 0 for unlimited; `production_mode`
    /// refuses 0 so a production coordinator cannot be configured to accept
    /// arbitrarily large statements.
    #[serde(default = "default_max_sql_bytes")]
    pub max_sql_bytes: usize,
    /// Maximum concurrent queries. Default: 100. Set to 0 for unlimited.
    #[serde(default = "default_max_concurrent_queries")]
    pub max_concurrent_queries: usize,
    /// Maximum concurrent queries from a single authenticated user. Defaults to
    /// the global `max_concurrent_queries` value (no per-user differentiation).
    /// Set to a smaller positive number to prevent one tenant from holding
    /// every global permit; set to 0 to disable per-user accounting entirely.
    #[serde(default = "default_max_concurrent_per_user")]
    pub max_concurrent_per_user: usize,
    /// Statements that may wait for a global slot when all
    /// `max_concurrent_queries` are taken (#902). Waiters are served round
    /// robin per user, so one user's backlog does not starve another's
    /// single statement. Default 0: refuse at once with reason `queue_full`
    /// (the pre-#902 behaviour). A user at `max_concurrent_per_user` is
    /// refused, not queued.
    #[serde(default)]
    pub queue_max: usize,
    /// Seconds a queued statement waits for a slot before it is refused
    /// with reason `queue_timeout`. Default 30.
    #[serde(default = "default_queue_timeout_secs")]
    pub queue_timeout_secs: u64,
    /// Cap on concurrent CTAS / INSERT statements that include `ORDER BY`.
    /// Greedy pools let several sorted writes starve `ExternalSorterMerge`
    /// reservations and crash the process (issue #408). Default 2. Set to 0
    /// for unlimited (the pre-#408 behaviour).
    #[serde(default = "default_max_concurrent_sorted_writes")]
    pub max_concurrent_sorted_writes: usize,
    /// Maximum reserved memory per authenticated user, summed across all of
    /// their in-flight queries. When a new query would push the user above
    /// this limit, it is rejected with a per-user pressure error even if
    /// the global pool is below the red-band. Supports "B", "KB", "MB",
    /// "GB" suffixes. Default: "1GB". Set to "0" to disable per-user
    /// memory accounting (admission falls back to the global FairSpillPool
    /// pressure check alone). Metadata statements (`SHOW`, `DESCRIBE`,
    /// `EXPLAIN` without `ANALYZE`) reserve nothing against this budget:
    /// they never execute a scan, and a catalog crawler describing many
    /// tables concurrently must not be refused while the pool is idle.
    #[serde(default = "default_per_user_memory_budget")]
    pub per_user_memory_budget: String,
    /// Queries taking longer than this are logged at WARN level. Default: 30. Set to 0 to disable.
    #[serde(default = "default_slow_query_threshold")]
    pub slow_query_threshold_secs: u64,
    /// Passive per-query profiling: log the executed physical plan with the
    /// per-operator metrics DataFusion populated during normal execution.
    ///
    /// - `"off"`: no profiles (default).
    /// - `"slow"`: log a profile for queries crossing `slow_query_threshold_secs`,
    ///   and for every failed query.
    /// - `"all"`: log every query's profile.
    ///
    #[serde(default)]
    pub query_profile: ProfileMode,
    /// Maximum memory per query, including retained buffered SELECT results.
    /// Default: "256MB". Supports: B, KB, MB, GB. Set to "0" for unlimited.
    /// Buffered results also reserve their actual Arrow bytes in the shared pool
    /// until their buffers (including cached copies) are released.
    #[serde(default = "default_max_query_memory")]
    pub max_query_memory: String,
    /// Memory cap for a read query admitted while the coordinator pool is
    /// red (>95% used). A light query (a lookup, a small aggregate) still
    /// runs; a heavy one fails with `RESOURCE_EXHAUSTED` at its first large
    /// reservation instead of being refused up front. Writes and DDL are
    /// still refused at red; metadata statements (SHOW, DESCRIBE, EXPLAIN)
    /// are always admitted. Default: "64MB". Set to "0" to refuse every
    /// non-metadata statement at red.
    #[serde(default = "default_pressure_admission_memory")]
    pub pressure_admission_memory: String,
    /// Minimum total scan size to distribute across workers. Below this, execute on coordinator.
    /// Default: "128MB". Set to "0" to always distribute.
    #[serde(default = "default_distribution_threshold")]
    pub distribution_threshold: String,
    /// Minimum number of data files to distribute. Below this, execute locally on coordinator.
    /// Default: 4. Used as a fast check when file sizes are not yet available.
    #[serde(default = "default_distribution_file_threshold")]
    pub distribution_file_threshold: usize,
    /// Target size per scan task for bin-packing. Default: "256MB".
    #[serde(default = "default_target_task_size")]
    pub target_task_size: String,
    /// What happens when distributing a scan fails for an infrastructure
    /// reason (finding 402): `"error"` (default) fails the query, `"local"`
    /// logs, counts and runs the scan on the coordinator. Irrelevant when no
    /// worker registry is configured; policy skips always run locally.
    #[serde(default)]
    pub distribution_fallback: DistributionFallback,
    /// Retry a read query once with sort-merge joins when it runs out of
    /// `max_query_memory` before producing its first batch (#784). A hash
    /// join's build side cannot spill and its size is unknown until it is
    /// built; the sort-merge plan spills. The retry is coordinator-local and
    /// slower: small broadcasts and hash-join dynamic filters are gone.
    /// Needs `coordinator.spill_to_disk`. Default: true.
    #[serde(default = "default_true")]
    pub join_fallback: bool,
    /// Run a read query once more when the coordinator pool, not its own
    /// `max_query_memory`, refused it before its first batch (#788): other
    /// queries held the memory. The failed attempt is dropped, the query
    /// waits until the pool has room for a full `max_query_memory` (at most
    /// half the pool) and runs the same plan again on the coordinator. One
    /// rerun waits or starts at a time per coordinator; the wait ends at
    /// `timeout_secs`. A rerun refused again falls back as `join_fallback`
    /// describes. Default: true.
    #[serde(default = "default_true")]
    pub memory_rerun: bool,
    /// Dispatch Hive external table scans to workers (cycle 5).
    ///
    /// Defaults to FALSE. Hive scans have run coordinator-local since cycle 1,
    /// and turning distribution on changes which process reads the data, so it
    /// is opt-in until it has been measured on a real multi-worker rig. Turning
    /// it off is the rollback: no ticket changes, no plan changes, the scan
    /// simply runs where it always did.
    ///
    /// With it on, a table the worker path cannot serve still runs
    /// coordinator-local and says so in EXPLAIN, rather than failing.
    #[serde(default)]
    pub distributed_hive_scans: bool,
    /// Controls when ORDER BY clauses are preserved vs stripped to save memory.
    ///
    /// - `"strict"`: Always sort. Spill to disk if needed.
    /// - `"partition_only"`: Only sort when keys match Iceberg partition columns.
    ///   Safest for TB-scale data from mixed writers (Spark, Trino, SQE).
    /// - `"adaptive"`: Sort when memory is available (Green); strip non-partition
    ///   sorts under memory pressure. Best default: correct for small data,
    ///   safe for large data.
    ///
    #[serde(default)]
    pub sort_mode: SortMode,
    /// Enable star-schema join reordering. When enabled, chains of inner
    /// equi-joins are reordered so small dimension tables are joined first
    /// (building small hash tables) and the large fact table is probed last.
    ///
    /// Default: true.
    #[serde(default = "default_true")]
    pub star_schema_reorder: bool,
    /// Minimum ratio between the largest and smallest table row counts
    /// required to trigger star-schema join reordering. Only applies when
    /// `star_schema_reorder` is enabled.
    ///
    /// Default: 10 (fact table must be at least 10x larger than the smallest dimension).
    #[serde(default = "default_star_schema_min_ratio")]
    pub star_schema_min_ratio: usize,
    /// Refuse a read whose cross join or nested-loop join (a join with no
    /// equal-key condition) would evaluate more row pairs than this, judged
    /// from the inputs' row-count statistics before the query runs (#755).
    /// Joins run on the coordinator, so one such query holds coordinator
    /// CPU for every tenant until `timeout_secs`. A join input without
    /// statistics is admitted. `0` disables the gate.
    ///
    /// Default: 10,000,000,000.
    #[serde(default = "default_max_cartesian_rows")]
    pub max_cartesian_rows: u64,
    /// Parallelize the probe-side Iceberg scan of `CollectLeft` (broadcast)
    /// hash joins so the fact-table decode runs across cores while the build
    /// side stays single-partition (issue #235, follow-up to #131). Build-side
    /// scans are never touched, so the q72 regression cannot recur.
    ///
    /// Default: true (since 2026-07-08). Validated on the clean SF10 rig with
    /// split-level scan partitioning in place: SSB 20.0s vs Trino 21.4s, TPC-H
    /// neutral, TPC-DS 99/99 correct at +6% total (the residual is the real
    /// cost of parallel window/rollup plans on q67/q47/q57, not skew). The
    /// 2026-06 "perf-neutral" verdict predated the dynamic-filter and
    /// dim-build-swap fixes and was measured on a contended box. Set to false
    /// to restore fully serial CollectLeft probes.
    #[serde(default = "default_true")]
    pub parallel_probe_scan: bool,
    /// Parallelize single-node Iceberg scans across cores by giving each scan
    /// N output partitions, then re-running `EnforceDistribution` and
    /// `EnforceSorting` so the plan re-erects the exchanges and orderings it
    /// needs (issue #131 follow-up). Only join build sides taint: a
    /// `CollectLeft` build stays serial (the q72 dimension guard), and the
    /// probe/`Partitioned`-join fact scans this exists for get parallel decode.
    /// N comes from `datafusion.execution.target_partitions`; only scans whose
    /// cached manifest byte size reaches `distribution_threshold` are
    /// parallelized, so small dimension scans stay serial.
    ///
    /// Default: true (since 2026-07-08). Validated on the clean SF10 rig
    /// together with `parallel_probe_scan`: the Partitioned-join fact scans it
    /// unlocks take tpcds q72 52s -> 41s, tpch q18 12.4s -> 7.1s and
    /// q21 12.3s -> 9.0s; suite totals vs Trino improve to tpch 63.0s vs
    /// 109.3s and tpcds 212.5s vs 313.7s with SSB at parity, 22/22 + 13/13 +
    /// 99/99 rows matched. The only measured cost is ~1.5s on tpcds q39
    /// (still ahead of Trino). This rule covers scans under `Partitioned`-mode
    /// joins and join-free plans above the size gate, but it OVERLAPS
    /// `parallel_probe_scan` rather than complementing it: that rule runs first
    /// and bumps most scans past the `partition_count() == 1` precondition, so
    /// with both flags on this one fires twice on a three-suite SF1 sweep
    /// instead of 26 times (measured 2026-08-18, issue #414). Set to false to
    /// restore serial scans outside CollectLeft probes.
    #[serde(default = "default_true")]
    pub parallel_scan: bool,
    /// Swap the dimension scan onto the build side of star-tail CollectLeft
    /// joins when the join-output side has no byte statistics but the dim
    /// scan has a known size under the broadcast threshold. Fixes the
    /// SSB q4.x class where cascaded cardinality underestimates keep the
    /// fact stream as the build and the dim's semijoin filter never reaches
    /// the fact scan. Default true; bounded downside by construction (a
    /// wrong swap collects at most broadcast-threshold bytes).
    #[serde(default = "default_true")]
    pub dim_build_swap: bool,
    /// Idle-timeout (seconds) for an active result stream whose query has
    /// no `timeout_secs` deadline: the coordinator aborts the stream and
    /// releases its concurrency permit when the plan produces no batch and
    /// its operator metrics stop advancing for this long. With a deadline
    /// the deadline alone bounds a query the client is waiting for, so a
    /// long single-row query is not cut here (#884). Set to 0 to disable.
    /// Default: 300 (5 minutes). Issue #75.
    #[serde(default = "default_stream_idle_timeout")]
    pub stream_idle_timeout_secs: u64,
    /// Push the scan's filter predicate and (where safe) the query LIMIT into
    /// each distributed `ScanTask` so workers prune rows before shipping them
    /// over Flight (#233). The coordinator always keeps the authoritative
    /// `FilterExec` / `GlobalLimitExec` above `DistributedScanExec`, so this is
    /// a pure optimization: workers double-filtering or over-counting a limit
    /// cannot change results. Set to `false` to ship every projected row and
    /// rely solely on coordinator-side filtering.
    ///
    /// Default: true.
    #[serde(default = "default_true")]
    pub distributed_scan_pushdown: bool,
    /// Maximum distinct build-side join keys materialized as an IN-list
    /// dynamic filter (DataFusion's
    /// `optimizer.hash_join_inlist_pushdown_max_distinct_values`).
    ///
    /// **Raising this is not free in distributed mode.** A `ScanTask` ticket
    /// crosses in one gRPC message and SQE sets no `max_decoding_message_size`,
    /// so tonic's 4 MiB default applies. Measured 2026-08-18 on SF10 SSB with
    /// this at 1000000 and `runtime_filter_inlist_max_size = "64MB"`: workers
    /// refused 9.1 MB messages with "decoded message length too large" and
    /// fragments failed instead of running slower. The default keeps every
    /// measured SSB build well clear of that ceiling. Above
    /// this the filter degrades to an opaque hash-table probe that cannot
    /// be pushed into Iceberg scans or shipped to workers, so only min/max
    /// bounds prune -- which is worthless on uniformly distributed join
    /// keys (every SSB star query). DataFusion's default is 150; SSB-scale
    /// dimension filters carry 160-6500 keys.
    ///
    /// Default: 65536. Set to 0 to keep DataFusion's default.
    #[serde(default = "default_runtime_filter_inlist_max_values")]
    pub runtime_filter_inlist_max_values: usize,
    /// Companion byte cap for the IN-list dynamic filter (DataFusion's
    /// `optimizer.hash_join_inlist_pushdown_max_size`, default 128KB).
    /// Sized so `runtime_filter_inlist_max_values` keys of any fixed-width
    /// type fit. Default: "4MB". Set to "0" to keep DataFusion's default.
    #[serde(default = "default_runtime_filter_inlist_max_size")]
    pub runtime_filter_inlist_max_size: String,
    /// Experimental use of snapshot-scoped Puffin NDV statistics during
    /// planning. When enabled, SQE requests distinct counts from Iceberg table
    /// providers (`PuffinStatisticsRequestRule`) and the scan reports them as
    /// inexact column statistics. Default false until plan and benchmark
    /// gates pass. Pair with `statistics_registry` to also route them through
    /// DataFusion's pluggable statistics registry.
    #[serde(default)]
    pub puffin_statistics: bool,
    /// Ignored since DataFusion 56, which deprecated
    /// `datafusion.optimizer.use_statistics_registry` and always consults the
    /// session's statistics registry. SQE registers no providers there, so
    /// every operator reports its own statistics. Setting it logs a warning;
    /// the field stays so existing config files still load. In the 2026-09-04
    /// SF1 A/B it flipped TPC-H build sides onto the fact table (q17 +40%).
    #[serde(default)]
    pub statistics_registry: bool,
    /// Cap on concurrently open partition writers per partitioned write (the
    /// bounded fanout writer). When a batch arrives for a new partition and
    /// the map is full, the least-recently-written writer is closed and
    /// flushed first, then the new one opens. Default 0 = auto (derived from
    /// the pool size, floored at 8 and capped at 1024). Small deployments with
    /// few partitions never reach it. Cutover trades bounded memory for
    /// small-file debt, repaired by `system.rewrite_data_files`.
    #[serde(default)]
    pub fanout_max_open_writers: usize,
    /// Byte budget for total buffered fanout memory across open partition
    /// writers, same string format as `max_query_memory` ("512MB"). When the
    /// tracked estimate exceeds the budget, writers flush in
    /// least-recently-written order until under budget. Default "0" = auto
    /// (a fraction of the node pool, bounded below so one writer at full
    /// row-group size always fits).
    #[serde(default = "default_fanout_buffer_budget")]
    pub fanout_buffer_budget: String,
    /// Whether Layer A write-buffer pool reservations are active. Default
    /// true. Escape hatch: set false to disable the write-side memory
    /// accounting (never the streaming paths) if a deployment hits an
    /// accounting false positive. Documented as a diagnostic, not a tuning
    /// knob.
    #[serde(default = "default_true")]
    pub write_buffer_tracking: bool,
    /// Whether a copy-on-write MERGE streams its target from the pinned data
    /// files instead of materialising the whole target into a MemTable
    /// (write-path memory safety, Layer B phase B2). Default false: the
    /// buffered path (bounded by the Layer A `merge-target-buffer`) is used.
    /// When true, the target flows through the merge join as governed operator
    /// memory. Opt-in until validated against a live catalog. Requires
    /// `write_buffer_tracking` (ignored when tracking is off).
    #[serde(default)]
    pub merge_target_streaming: bool,
    /// Whether a MERGE aborts when a single target row is matched by more than
    /// one source row (a cardinality violation). Default true, matching
    /// Spark / Trino / Athena, which error rather than silently duplicating
    /// the target row. Set false only to opt out of the extra count pass over
    /// the join when the source join key is known unique.
    #[serde(default = "default_true")]
    pub merge_cardinality_check: bool,
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self {
            default_catalog: None,
            catalog_discovery: CatalogDiscovery::default(),
            discovery_engine_read: DiscoveryEngineRead::default(),
            discovery_engine_warehouses: Vec::new(),
            timeout_secs: default_query_timeout(),
            role_overrides: std::collections::HashMap::new(),
            max_result_rows: default_max_result_rows(),
            max_sql_bytes: default_max_sql_bytes(),
            max_concurrent_queries: default_max_concurrent_queries(),
            max_concurrent_per_user: default_max_concurrent_per_user(),
            queue_max: 0,
            queue_timeout_secs: default_queue_timeout_secs(),
            max_concurrent_sorted_writes: default_max_concurrent_sorted_writes(),
            per_user_memory_budget: default_per_user_memory_budget(),
            slow_query_threshold_secs: default_slow_query_threshold(),
            query_profile: ProfileMode::Off,
            max_query_memory: default_max_query_memory(),
            pressure_admission_memory: default_pressure_admission_memory(),
            distribution_threshold: default_distribution_threshold(),
            distribution_file_threshold: default_distribution_file_threshold(),
            target_task_size: default_target_task_size(),
            distribution_fallback: DistributionFallback::Error,
            join_fallback: true,
            memory_rerun: true,
            distributed_hive_scans: false,
            sort_mode: SortMode::Adaptive,
            star_schema_reorder: default_true(),
            star_schema_min_ratio: default_star_schema_min_ratio(),
            max_cartesian_rows: default_max_cartesian_rows(),
            parallel_probe_scan: true,
            parallel_scan: true,
            dim_build_swap: true,
            stream_idle_timeout_secs: default_stream_idle_timeout(),
            distributed_scan_pushdown: default_true(),
            runtime_filter_inlist_max_values: default_runtime_filter_inlist_max_values(),
            runtime_filter_inlist_max_size: default_runtime_filter_inlist_max_size(),
            puffin_statistics: false,
            statistics_registry: false,
            fanout_max_open_writers: 0,
            fanout_buffer_budget: default_fanout_buffer_budget(),
            write_buffer_tracking: default_true(),
            merge_target_streaming: false,
            merge_cardinality_check: default_true(),
        }
    }
}

impl QueryConfig {
    /// Reject `sql` when it exceeds [`Self::max_sql_bytes`].
    ///
    /// A limit of 0 is unlimited (forbidden in `production_mode`). Callers
    /// must run this before parse so a client cannot burn coordinator
    /// memory or CPU on an arbitrarily large statement (issue #403).
    pub fn check_sql_bytes(&self, sql: &str) -> crate::error::Result<()> {
        let limit = self.max_sql_bytes;
        if limit > 0 && sql.len() > limit {
            return Err(crate::error::SqeError::sourced(
                crate::error::SqeErrorCode::InvalidArguments,
                format!(
                    "SQL statement is {} bytes, exceeds query.max_sql_bytes ({limit})",
                    sql.len()
                ),
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "SQL exceeds max_sql_bytes",
                ),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct QueryCacheConfig {
    #[serde(default = "default_cache_enabled")]
    pub enabled: bool,
    #[serde(default = "default_cache_max_memory_mb")]
    pub max_memory_mb: u64,
    #[serde(default = "default_cache_max_entry_mb")]
    pub max_entry_mb: u64,
    #[serde(default = "default_cache_ttl_secs")]
    pub ttl_secs: u64,
}

impl Default for QueryCacheConfig {
    fn default() -> Self {
        Self {
            enabled: default_cache_enabled(),
            max_memory_mb: default_cache_max_memory_mb(),
            max_entry_mb: default_cache_max_entry_mb(),
            ttl_secs: default_cache_ttl_secs(),
        }
    }
}

fn default_cache_enabled() -> bool {
    true
}
fn default_cache_max_memory_mb() -> u64 {
    256
}
fn default_cache_max_entry_mb() -> u64 {
    5
}
fn default_cache_ttl_secs() -> u64 {
    300
}

#[derive(Debug, Deserialize, Clone)]
pub struct QueryHistoryConfig {
    #[serde(default = "default_history_max_entries")]
    pub max_entries: u64,
    #[serde(default = "default_history_ttl_secs")]
    pub ttl_secs: u64,
    /// How far back `system.runtime.query_history` reads the audit log when
    /// the query has no time bound on `end` or `created` (#812).
    #[serde(default = "default_history_lookback_secs")]
    pub lookback_secs: u64,
}

impl Default for QueryHistoryConfig {
    fn default() -> Self {
        Self {
            max_entries: default_history_max_entries(),
            ttl_secs: default_history_ttl_secs(),
            lookback_secs: default_history_lookback_secs(),
        }
    }
}

fn default_history_lookback_secs() -> u64 {
    86_400
}

fn default_history_max_entries() -> u64 {
    10000
}
fn default_history_ttl_secs() -> u64 {
    1800
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct CoordinatorConfig {
    #[serde(default = "default_flight_port")]
    pub flight_sql_port: u16,
    #[serde(default = "default_trino_port")]
    pub trino_http_port: u16,
    /// Port of an additional TLS listener for the Trino HTTP protocol, serving
    /// the same endpoints as `trino_http_port` with `[coordinator.trino_tls]`.
    /// `0` (default) disables it. In-cluster clients that refuse to send
    /// credentials over plain HTTP (trino-python-client, dbt-trino) can then
    /// call the service directly instead of going through the public
    /// ingress. The plain listener keeps serving probes and plain clients.
    #[serde(default)]
    pub trino_https_port: u16,
    /// Certificate for `trino_https_port`: PEM `cert_file` / `key_file`,
    /// optional `ca_file` to require client certificates. Rotated in place
    /// (polled every 60 s), so a cert-manager renewal needs no restart.
    #[serde(default)]
    pub trino_tls: TlsConfig,
    /// Public base URL of the Trino HTTP listener behind a TLS-terminating
    /// ingress, e.g. `"https://sql.example.org"`. Used for `nextUri` /
    /// `infoUri` only on requests whose `Host` (or a trusted proxy's
    /// `X-Forwarded-Host`) matches its host, so in-cluster clients calling
    /// the service directly keep URIs that point back at the service. A
    /// fallback for ingresses whose IPs cannot be listed in
    /// `[security] trusted_proxies`. Must be `http(s)://host[:port]` with no
    /// path.
    #[serde(default)]
    pub public_base_url: Option<String>,
    /// Port the DuckDB Quack RPC server listens on. Zero disables the Quack
    /// endpoint entirely. DuckDB's documented default for `quack:host` URIs
    /// is 9494, so enabling this with `quack_port = 9494` lets a DuckDB CLI
    /// attach without specifying a port.
    #[serde(default)]
    pub quack_port: u16,
    #[serde(default = "default_mode")]
    pub mode: ServerMode,
    /// List of worker Flight server URLs for distributed execution.
    /// Empty = single-node mode (all queries execute locally).
    #[serde(default)]
    pub worker_urls: Vec<String>,
    /// When `true`, error responses include the full error chain (dev only).
    /// When `false` (default / production), only sanitised messages are returned.
    #[serde(default)]
    pub debug: bool,
    /// Optional TLS configuration for the Flight SQL listener.
    #[serde(default)]
    pub tls: TlsConfig,
    /// Shared secret that workers must supply in the `x-sqe-worker-secret`
    /// metadata header when sending heartbeats. Must be non-empty whenever
    /// `worker_urls` is non-empty unless `allow_unauthenticated_workers` is
    /// explicitly set. Validation rejects the empty case at startup —
    /// configuring distributed mode without a secret used to be a logged
    /// warning, but that let any client on the cluster network register as
    /// a worker and exfiltrate user bearers along with query plans.
    #[serde(default)]
    pub worker_secret: SecretString,
    /// Opt-in escape hatch for the `worker_secret` requirement. Leaving this
    /// `false` (the default) makes the coordinator refuse to start when
    /// distributed mode is configured without a secret. Setting it `true`
    /// is visible in config diffs and acknowledges that any TCP-reachable
    /// client may register as a worker.
    #[serde(default)]
    pub allow_unauthenticated_workers: bool,
    /// PKCS#8 v2 Ed25519 private key (DER) used to sign scan tickets
    /// (finding 601). Empty: the coordinator generates an ephemeral key at
    /// boot and workers pin its public half from the heartbeat response.
    /// Set it when several coordinators must sign tickets for the same
    /// workers; generate with `sqe-server keygen ticket-signing`.
    #[serde(default)]
    pub ticket_signing_key_file: String,
    /// Seconds a signed scan ticket stays valid (finding 601). Workers refuse
    /// tickets past this age, bounding replay. Default 300.
    #[serde(default = "default_ticket_ttl_secs")]
    pub ticket_ttl_secs: u64,
    /// Accept heartbeats whose advertised URL host does not resolve to the
    /// TCP peer that sent them (finding 601). Off by default: a secret
    /// holder can otherwise register an attacker URL and receive every
    /// user's scan tickets. Turn on only behind a NAT/proxy where peer
    /// addresses genuinely differ from the advertised ones.
    #[serde(default)]
    pub allow_unverified_advertise: bool,
    /// Which storage credentials distributed scan tickets carry (finding
    /// 401). `auto` (default) uses catalog-vended credentials when the table
    /// has them and otherwise the engine's static `[storage]` key pair;
    /// `vended` refuses to distribute without vended credentials; `static`
    /// always ships the engine key pair (single-tenant opt-in);
    /// `worker_default` ships none and lets each worker resolve its own
    /// (IRSA, instance profile, env). `production_mode` rejects `auto`.
    #[serde(default)]
    pub distributed_credentials: DistributedCredentialMode,
    /// Memory limit for the coordinator's DataFusion runtime.
    /// Accepts human-readable sizes: "8GB", "512MB", "4096MB", or `"auto"`.
    /// `"auto"` sizes the pool from the container at startup: the enforced
    /// cgroup limit x `memory_limit_auto_fraction`, minus `process_headroom`.
    /// With no enforced limit (macOS, an unlimited cgroup) it falls back to
    /// the 8GB default. The resolved value is logged.
    /// Default: "8GB". Applies to all query operator memory (sorts, joins, aggregates).
    #[serde(default = "default_coordinator_memory")]
    pub memory_limit: String,
    /// Share of the enforced cgroup limit that `memory_limit = "auto"` starts
    /// from, before `process_headroom` is taken off. Default 0.7, valid
    /// (0, 1].
    #[serde(default = "default_memory_limit_auto_fraction")]
    pub memory_limit_auto_fraction: f64,
    /// Memory kept outside the DataFusion pool for the Rust runtime,
    /// allocator fragmentation, Flight and HTTP buffers and caches. The
    /// coordinator refuses to start when `memory_limit + process_headroom`
    /// exceeds an enforced cgroup limit, as the worker does. Default "2GB".
    #[serde(default = "default_process_headroom")]
    pub process_headroom: String,
    /// Memory pool strategy for the shared DataFusion runtime.
    ///
    /// - `"greedy"` (default): first-come first-served up to `memory_limit`;
    ///   spillable operators spill when the pool is genuinely full. A single
    ///   large consumer (a wide hash aggregate) may use the whole pool.
    /// - `"fair"`: the previous behavior (`FairSpillPool`). Divides the pool
    ///   evenly across every REGISTERED spillable consumer; wide plans
    ///   (many partitions x many operators) shrink each consumer's cap to
    ///   pool/N even when most consumers allocate nothing. TPC-DS q39 at
    ///   SF10 registers ~90 spillable consumers, capping each at ~95 MB of
    ///   an 8 GB pool, and DataFusion 53's partial aggregate cannot emit
    ///   early under a constant GROUP BY ordering key -- the raw
    ///   ResourcesExhausted error surfaces instead of spilling.
    ///   Cross-query fairness is enforced separately by
    ///   `query.per_user_memory_budget`.
    #[serde(default)]
    pub memory_pool: MemoryPoolKind,
    /// Percent of `memory_limit`, and of each query's
    /// `query.max_query_memory`, that spillable operators (hash aggregates,
    /// sorts, repartition buffers, nested-loop joins) may not use. Only
    /// non-spillable consumers (scan decode, sort merges, hash-join builds)
    /// can draw on it. A spillable operator that reaches the line is refused
    /// and spills, so a scan's next decode or a sort's merge finds room
    /// instead of failing the query (#788). The cost: at a tight cap a lone
    /// spillable operator spills at `100 - n` percent where it would have
    /// fit. `0` turns it off. Greedy pool only; `fair` divides the pool
    /// itself. Default 20, valid 0..=50.
    #[serde(default = "default_unspillable_headroom_percent")]
    pub unspillable_headroom_percent: u8,
    /// Enable spill-to-disk when memory limit is reached. Default: true.
    #[serde(default = "default_true")]
    pub spill_to_disk: bool,
    /// Directory for spill files. Must be on fast local storage (SSD recommended).
    /// Default: "/tmp/sqe-coordinator-spill".
    #[serde(default = "default_coordinator_spill_dir")]
    pub spill_dir: String,
    /// Compression for spill files: `lz4`, `zstd` or `none`. Default: lz4.
    /// Sets DataFusion's `datafusion.execution.spill_compression` on every
    /// coordinator session (#788); before, the setting was logged but
    /// spills were written uncompressed.
    #[serde(default = "default_spill_compression")]
    pub spill_compression: FlightCompression,
    /// Most bytes all spill files in `spill_dir` may hold at once, across
    /// every query. A spill past it fails its query with a
    /// `ResourceExhausted` error naming this setting, instead of filling the
    /// disk. Default `100GB` (DataFusion's own default, which applied before
    /// the setting existed).
    #[serde(default = "default_coordinator_spill_max_bytes")]
    pub spill_max_bytes: String,
    /// Arrow Flight IPC compression for client-facing DoGet responses.
    /// Default: lz4.
    #[serde(default = "default_flight_compression")]
    pub flight_compression: FlightCompression,
    /// Arrow Flight IPC compression for scan results workers stream back to
    /// the coordinator (worker DoGet). Internal traffic, so the better ratio
    /// wins. Default: zstd. `shuffle_compression` is the pre-2026-09 name
    /// (from the deleted DoExchange shuffle) and still parses.
    #[serde(default = "default_worker_flight_compression", alias = "shuffle_compression")]
    pub worker_flight_compression: FlightCompression,
    /// Tokio worker-thread stack size in MiB for sqe-server and sqe-worker.
    /// Default: 8. Shared so the three entry points cannot drift.
    #[serde(default = "default_runtime_stack_mib")]
    pub runtime_stack_mib: usize,
    /// Maximum number of workers the registry will track. Heartbeats from
    /// previously-unknown URLs are rejected once this cap is reached. Bounds
    /// the memory footprint of the registry when workers cycle through pod
    /// IPs in Kubernetes or report unstable URLs.
    #[serde(default = "default_max_workers")]
    pub max_workers: usize,
    /// HTTP/2 / gRPC transport tuning. Lifts the receiver windows off
    /// tonic's 64 KB default so Flight SQL DoGet streams are not forced
    /// to send a WINDOW_UPDATE every ~64 KB on a multi-GB result set.
    #[serde(default)]
    pub transport: GrpcTransportConfig,
    /// gRPC connect timeout (seconds) used when dispatching scan tasks to
    /// workers. Caps the time the coordinator will wait for TCP+TLS+HTTP/2
    /// handshake before failing the worker over. Issue #29.
    #[serde(default = "default_worker_connect_timeout")]
    pub worker_connect_timeout_secs: u64,
    /// gRPC request timeout (seconds) applied to each `do_get` from coordinator
    /// to worker. Must exceed `worker.scan_timeout_secs` (default 600s) so the
    /// worker's own abort path fires first and the coordinator sees a clean
    /// `DeadlineExceeded` instead of an unbounded await. Issue #29.
    #[serde(default = "default_worker_rpc_timeout")]
    pub worker_rpc_timeout_secs: u64,
    /// Maximum time the Flight SQL handshake will block waiting for the
    /// auth provider. Default: 30 s. Increase for slow OIDC providers.
    #[serde(default = "default_auth_handshake_timeout_secs")]
    pub auth_handshake_timeout_secs: u64,
    /// Interval between worker health checks. Default: 5 s.
    #[serde(default = "default_health_check_interval_secs")]
    pub health_check_interval_secs: u64,
    /// Consecutive failed health checks before a worker is marked unhealthy. Default: 3.
    #[serde(default = "default_health_check_max_failures")]
    pub health_check_max_failures: u32,
    /// How often the credential-refresh background loop runs. Default: 60 s.
    #[serde(default = "default_credential_refresh_interval_secs")]
    pub credential_refresh_interval_secs: u64,
    /// Connect timeout used when pushing refreshed credentials to a worker. Default: 5 s.
    #[serde(default = "default_credential_push_connect_timeout_secs")]
    pub credential_push_connect_timeout_secs: u64,
    /// Per-request timeout used when pushing refreshed credentials to a worker. Default: 10 s.
    #[serde(default = "default_credential_push_request_timeout_secs")]
    pub credential_push_request_timeout_secs: u64,
    /// Upper bound (seconds) on the shutdown drain after SIGTERM. The readiness
    /// probe flips to NOT-ready so the Kubernetes Service stops routing new
    /// work, new and queued statements are refused with reason `draining`
    /// (a worker refuses new fragments with `Unavailable`), and the process
    /// waits until no statement (worker: no scan) runs or this bound passes,
    /// whichever comes first, before the tonic graceful boundary cuts
    /// remaining streams. `0` skips the wait. Keep this shorter than the pod's
    /// `terminationGracePeriodSeconds` so the process exits cleanly before
    /// SIGKILL. Default: 25 s. Issues #250, #902.
    #[serde(default = "default_shutdown_drain_secs")]
    pub shutdown_drain_secs: u64,
    /// When `true`, refuse to start if dev-only auth providers, disabled rate
    /// limiting, cleartext transport waivers, or unauthenticated workers are
    /// configured. Default: `false` (warnings only). Set via TOML or env
    /// `SQE_PRODUCTION_MODE` / `SQE_COORDINATOR__PRODUCTION_MODE`.
    #[serde(default)]
    pub production_mode: bool,
    /// TTL (seconds) for the per-user `SessionContext` cache. Doubles as the
    /// passive backstop for catalog-set discovery: a newly created/rebound
    /// Polaris catalog is only seen once a session rebuild re-enumerates
    /// catalogs, so this bounds worst-case staleness when the
    /// `POST /api/v1/catalogs/refresh` admin endpoint (the instant path) is not
    /// called. Lower = fresher catalogs, higher session-rebuild churn under
    /// concurrency. Default: 60 s. Env `SQE_COORDINATOR__SESSION_CONTEXT_CACHE_TTL_SECS`.
    #[serde(default = "default_session_context_cache_ttl_secs")]
    pub session_context_cache_ttl_secs: u64,
}

/// HTTP/2 + TCP knobs applied to every tonic Server / Client this
/// binary opens.
///
/// Defaults: 8 MB stream window, 16 MB connection window, 1 MB frame,
/// 30 s HTTP/2 keepalive interval (10 s timeout), 60 s TCP keepalive.
/// They lift Flight throughput on SF10+ workloads and keep long-running
/// connections alive across NAT / load-balancer idle timeouts.
#[derive(Debug, Deserialize, Clone, Copy)]
pub struct GrpcTransportConfig {
    /// Per-stream receive window in bytes.
    #[serde(default = "default_initial_stream_window_size")]
    pub initial_stream_window_size: u32,
    /// Connection-level receive window in bytes.
    #[serde(default = "default_initial_connection_window_size")]
    pub initial_connection_window_size: u32,
    /// Maximum HTTP/2 frame size in bytes.
    #[serde(default = "default_max_frame_size")]
    pub max_frame_size: u32,
    /// HTTP/2 keepalive ping interval in seconds.
    #[serde(default = "default_http2_keepalive_interval_secs")]
    pub http2_keepalive_interval_secs: u64,
    /// HTTP/2 keepalive ping timeout in seconds.
    #[serde(default = "default_http2_keepalive_timeout_secs")]
    pub http2_keepalive_timeout_secs: u64,
    /// TCP keepalive in seconds. 0 disables.
    #[serde(default = "default_tcp_keepalive_secs")]
    pub tcp_keepalive_secs: u64,
    /// Maximum inbound gRPC message size in bytes, applied to the worker's
    /// Flight server and to the coordinator's clients for workers (#432).
    ///
    /// tonic defaults this to 4 MiB on the receive side and leaves the send
    /// side unbounded, so an oversized scan ticket is encoded happily and then
    /// refused by the worker with `decoded message length too large`. Workers
    /// read this from the same `[coordinator.transport]` section the
    /// coordinator does, so one value covers both ends of the link.
    ///
    /// Raising a decode ceiling widens what an unauthenticated peer could make
    /// a process buffer. That is acceptable here and only here: the
    /// coordinator/worker link requires `worker_secret` and a per-ticket HMAC
    /// (#206), and the Flight SQL port that faces users is unaffected. Keep it
    /// finite; do not set it to `usize::MAX`.
    #[serde(default = "default_max_decoding_message_bytes")]
    pub max_decoding_message_bytes: usize,
}

impl Default for GrpcTransportConfig {
    fn default() -> Self {
        Self {
            initial_stream_window_size: default_initial_stream_window_size(),
            initial_connection_window_size: default_initial_connection_window_size(),
            max_frame_size: default_max_frame_size(),
            http2_keepalive_interval_secs: default_http2_keepalive_interval_secs(),
            http2_keepalive_timeout_secs: default_http2_keepalive_timeout_secs(),
            tcp_keepalive_secs: default_tcp_keepalive_secs(),
            max_decoding_message_bytes: default_max_decoding_message_bytes(),
        }
    }
}

fn default_initial_stream_window_size() -> u32 {
    8 * 1024 * 1024
}
fn default_initial_connection_window_size() -> u32 {
    16 * 1024 * 1024
}
fn default_max_frame_size() -> u32 {
    1024 * 1024
}
fn default_http2_keepalive_interval_secs() -> u64 {
    30
}
fn default_http2_keepalive_timeout_secs() -> u64 {
    10
}
fn default_tcp_keepalive_secs() -> u64 {
    60
}
fn default_max_decoding_message_bytes() -> usize {
    16 * 1024 * 1024
}

fn default_ticket_ttl_secs() -> u64 {
    300
}

/// Which storage credentials a distributed scan ticket carries. See
/// `CoordinatorConfig::distributed_credentials`.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum DistributedCredentialMode {
    /// Vended when the table has them, otherwise the engine's static pair.
    #[default]
    Auto,
    /// Only catalog-vended, per-user, short-lived credentials.
    Vended,
    /// Always the engine's static `[storage]` key pair (single tenant).
    Static,
    /// No credentials in the ticket; the worker resolves its own chain.
    WorkerDefault,
}

impl std::fmt::Debug for CoordinatorConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoordinatorConfig")
            .field("flight_sql_port", &self.flight_sql_port)
            .field("trino_http_port", &self.trino_http_port)
            .field("trino_https_port", &self.trino_https_port)
            .field("trino_tls", &self.trino_tls)
            .field("public_base_url", &self.public_base_url)
            .field("quack_port", &self.quack_port)
            .field("mode", &self.mode)
            .field("worker_urls", &self.worker_urls)
            .field("debug", &self.debug)
            .field("tls", &self.tls)
            .field("worker_secret", &self.worker_secret)
            .field(
                "allow_unauthenticated_workers",
                &self.allow_unauthenticated_workers,
            )
            .field("memory_limit", &self.memory_limit)
            .field(
                "memory_limit_auto_fraction",
                &self.memory_limit_auto_fraction,
            )
            .field("process_headroom", &self.process_headroom)
            .field("spill_to_disk", &self.spill_to_disk)
            .field("spill_dir", &self.spill_dir)
            .field("spill_compression", &self.spill_compression)
            .field("spill_max_bytes", &self.spill_max_bytes)
            .field("flight_compression", &self.flight_compression)
            .field("worker_flight_compression", &self.worker_flight_compression)
            .field("max_workers", &self.max_workers)
            .field("transport", &self.transport)
            .field(
                "worker_connect_timeout_secs",
                &self.worker_connect_timeout_secs,
            )
            .field("worker_rpc_timeout_secs", &self.worker_rpc_timeout_secs)
            .field(
                "auth_handshake_timeout_secs",
                &self.auth_handshake_timeout_secs,
            )
            .field(
                "health_check_interval_secs",
                &self.health_check_interval_secs,
            )
            .field("health_check_max_failures", &self.health_check_max_failures)
            .field(
                "credential_refresh_interval_secs",
                &self.credential_refresh_interval_secs,
            )
            .field(
                "credential_push_connect_timeout_secs",
                &self.credential_push_connect_timeout_secs,
            )
            .field(
                "credential_push_request_timeout_secs",
                &self.credential_push_request_timeout_secs,
            )
            .field("shutdown_drain_secs", &self.shutdown_drain_secs)
            .field("production_mode", &self.production_mode)
            .finish()
    }
}

/// IPC body compression codec for Arrow Flight transfers.
///
/// Maps directly to `arrow_ipc::CompressionType` values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FlightCompression {
    /// No compression.
    None,
    /// LZ4 Frame -- fast decompression, good for client-facing responses.
    Lz4,
    /// Zstandard -- better compression ratio, good for internal worker traffic.
    Zstd,
}

impl FlightCompression {
    /// Parse a config string into a `FlightCompression`.
    ///
    /// Accepted values (case-insensitive): `"lz4"`, `"zstd"`, `"none"`.
    pub fn from_config(s: &str) -> crate::error::Result<Self> {
        s.parse().map_err(crate::error::SqeError::Config)
    }
}

impl FromStr for FlightCompression {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "lz4" | "lz4_frame" => Ok(Self::Lz4),
            "zstd" | "zstandard" => Ok(Self::Zstd),
            "none" | "" => Ok(Self::None),
            other => Err(format!(
                "unknown Flight compression codec {other:?}; expected lz4, zstd, or none"
            )),
        }
    }
}

impl FlightCompression {
    /// The value of DataFusion's `datafusion.execution.spill_compression`
    /// for this codec.
    pub fn spill_codec(self) -> &'static str {
        match self {
            Self::None => "uncompressed",
            Self::Lz4 => "lz4_frame",
            Self::Zstd => "zstd",
        }
    }
}

impl std::fmt::Display for FlightCompression {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::None => "none",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        })
    }
}

/// Memory pool strategy for the shared DataFusion runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryPoolKind {
    /// First-come first-served up to `memory_limit`.
    #[default]
    Greedy,
    /// Divide the pool evenly across registered spillable consumers.
    Fair,
}

impl FromStr for MemoryPoolKind {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "greedy" => Ok(Self::Greedy),
            "fair" => Ok(Self::Fair),
            other => Err(format!(
                "unknown memory_pool {other:?}; expected greedy | fair"
            )),
        }
    }
}

impl std::fmt::Display for MemoryPoolKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Greedy => "greedy",
            Self::Fair => "fair",
        })
    }
}

/// Process role selected by `coordinator.mode` / `SQE_MODE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ServerMode {
    #[default]
    Coordinator,
    Worker,
    /// Legacy alias: treated as coordinator.
    Hybrid,
    /// Legacy alias: treated as coordinator.
    Local,
    /// Legacy alias: treated as coordinator.
    Distributed,
}

impl ServerMode {
    pub fn as_role(self) -> Self {
        match self {
            Self::Worker => Self::Worker,
            Self::Coordinator | Self::Hybrid | Self::Local | Self::Distributed => Self::Coordinator,
        }
    }
}

impl FromStr for ServerMode {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "coordinator" => Ok(Self::Coordinator),
            "worker" => Ok(Self::Worker),
            "hybrid" => Ok(Self::Hybrid),
            "local" => Ok(Self::Local),
            "distributed" => Ok(Self::Distributed),
            other => Err(format!(
                "unknown coordinator.mode {other:?}; expected coordinator | worker"
            )),
        }
    }
}

impl std::fmt::Display for ServerMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Coordinator => "coordinator",
            Self::Worker => "worker",
            Self::Hybrid => "hybrid",
            Self::Local => "local",
            Self::Distributed => "distributed",
        })
    }
}

/// TLS configuration for gRPC (Flight SQL) and worker listeners.
///
/// When `cert_file` and `key_file` are both set, the server enables TLS.
/// If omitted, the server runs in plaintext (suitable for development).
///
/// The same block is also the *client* configuration for in-cluster hops
/// (coordinator to worker, worker heartbeat to coordinator): `ca_file` is the
/// trust root, and cert/key are presented as the client certificate when the
/// peer asks for one. See [`crate::tls`].
#[derive(Debug, Deserialize, Clone, Default)]
pub struct TlsConfig {
    /// Path to PEM-encoded server certificate.
    ///
    /// **Rotation.** The axum listeners (MCP, Quack) poll this file's mtime
    /// every 60 s and hot-swap the certificate in place, so a cert-manager
    /// renewal is picked up without a restart. The tonic (Flight) listener
    /// does **not**: tonic 0.14 builds its acceptor once at
    /// `Server::tls_config` and exposes no way to swap it, so the Flight port
    /// keeps serving the certificate it started with until the process
    /// restarts. In Kubernetes, cover that with a reloader sidecar
    /// (`stakater/Reloader`, annotation
    /// `reloader.stakater.com/auto: "true"` on the Deployment) so a rotated
    /// TLS secret triggers a rolling restart. See
    /// `docs/site/book/src/deployment/configuration.md#tls`.
    #[serde(default)]
    pub cert_file: String,
    /// Path to PEM-encoded private key.
    #[serde(default)]
    pub key_file: String,
    /// Path to PEM-encoded CA certificate for client verification (mTLS).
    /// When set, the server requires clients to present a valid certificate
    /// signed by this CA -- on every listener, gRPC and HTTP alike.
    ///
    /// On the client side of an in-cluster hop this is the trust root used to
    /// verify the peer. A private cluster CA must be named here; the platform
    /// trust store will not contain it.
    #[serde(default)]
    pub ca_file: String,
    /// Allow a bare-IP `worker.advertise_url` while TLS is on.
    ///
    /// Off by default. A certificate issued for the coordinator cannot
    /// validate for `https://10.1.2.3:50052` unless it carries every worker IP
    /// in its SAN list, so a worker that derives an IP advertise URL under TLS
    /// normally fails at boot rather than at first dispatch (finding 603). Set
    /// this only when the certificate really does carry the IP SANs.
    #[serde(default)]
    pub allow_ip_advertise: bool,
}

impl TlsConfig {
    /// Returns `true` when both cert and key are configured.
    pub fn is_enabled(&self) -> bool {
        !self.cert_file.is_empty() && !self.key_file.is_empty()
    }
}

/// Sub-budget configuration for worker memory admission (bounded-memory plan).
///
/// All sizes are human-readable (`"2GB"`, `"512MB"`). Empty / default values
/// are resolved as fractions of [`WorkerConfig::memory_limit`] at startup so
/// existing configs keep working. Sub-budget sum must not exceed the tracked
/// worker limit (validated in `SqeConfig::validate`).
#[derive(Debug, Deserialize, Clone, Default)]
pub struct WorkerMemoryConfig {
    /// Reserved for the Rust runtime, allocator fragmentation, gRPC, and
    /// control-plane traffic. Not charged to DataFusion; used for cgroup /
    /// process headroom validation. Default: `"2GB"`.
    #[serde(default = "default_process_headroom")]
    pub process_headroom: String,
    /// Byte budget for decoded scan batches in the worker pipeline. Default:
    /// 20% of `worker.memory_limit`.
    #[serde(default)]
    pub scan_budget: String,
    /// Byte budget for encoded Flight frames awaiting shipment to the
    /// coordinator. Default: 10% of `worker.memory_limit`. Charged per frame,
    /// worker-wide, so it bounds the SUM across concurrent DoGet streams
    /// (issue #407).
    #[serde(default)]
    pub flight_budget: String,
    /// Byte budget for blocking operator state (joins/aggs/sorts). Default:
    /// 40% of `worker.memory_limit`.
    #[serde(default)]
    pub operator_budget: String,
    /// Deprecated and ignored: sized the DoExchange shuffle buffers, which
    /// were deleted in 2026-09 (workers only scan). Still parsed so existing
    /// configs keep loading under `deny_unknown_fields`; setting it logs a
    /// warning. Its 20% default went back to `spill_io_budget`'s remainder.
    #[serde(default)]
    pub shuffle_memory_budget: String,
    /// Byte budget for spill I/O read/write buffers. Default: remainder, at
    /// least 64 MiB when the limit allows.
    #[serde(default)]
    pub spill_io_budget: String,
    /// Accounting unit for [`sqe_spill::ByteBudget`]. Default: `"64KB"`.
    #[serde(default = "default_budget_granularity")]
    pub budget_granularity: String,
}

fn default_process_headroom() -> String {
    "2GB".to_string()
}

fn default_budget_granularity() -> String {
    "64KB".to_string()
}

#[derive(Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct WorkerConfig {
    #[serde(default)]
    pub coordinator_url: String,
    #[serde(default = "default_worker_flight_port")]
    pub flight_port: u16,
    /// URL the coordinator should use to reach this worker's Flight service,
    /// sent verbatim in every heartbeat. When empty (the default) the worker
    /// derives a routable address at startup: the `POD_IP` / `HOSTNAME` env
    /// var (set on Kubernetes via the downward API), else the first
    /// non-loopback local interface address. Set this explicitly when the
    /// auto-derived address is wrong (NAT, multi-homed hosts, overlay
    /// networks). Never advertise 0.0.0.0: the coordinator rejects it because
    /// every worker would collide on one bogus loopback registry entry.
    #[serde(default)]
    pub advertise_url: String,
    #[serde(default = "default_heartbeat")]
    pub heartbeat_interval_secs: u64,
    #[serde(default = "default_memory")]
    pub memory_limit: String,
    /// Sub-budgets for scan / Flight / operators / spill I/O.
    /// See [`WorkerMemoryConfig`].
    #[serde(default)]
    pub memory: WorkerMemoryConfig,
    #[serde(default = "default_true")]
    pub spill_to_disk: bool,
    /// Directory for DataFusion spill files (sort, hash join, aggregate).
    #[serde(default = "default_spill_dir")]
    pub spill_dir: String,
    /// Retired `[worker.spill]` table. It configured a spill segment store
    /// that no query path ever wrote to; it is still accepted, so existing
    /// configs keep loading, and ignored. The worker logs a warning when it
    /// is present. DataFusion spill uses `spill_to_disk` and `spill_dir`.
    #[serde(default)]
    pub spill: Option<serde::de::IgnoredAny>,
    /// Maximum duration in seconds for a single scan task. Default: 600 (10 minutes).
    /// Set to 0 to disable the timeout.
    #[serde(default = "default_scan_timeout")]
    pub scan_timeout_secs: u64,
    /// Maximum wall-clock duration in seconds for one
    /// `do_action("compact_file_group")` rewrite. Default: 3600 (1 hour).
    /// Set to 0 to disable the deadline.
    ///
    /// Review finding 608: without this the rewrite had no worker-side
    /// ceiling at all. `scan_timeout_secs` covers only `do_get`, so a group
    /// that stalled on object storage kept reading, sorting and uploading
    /// long after the coordinator's `group_heartbeat_timeout` had given up
    /// and retried the group on another worker -- two workers burning CPU,
    /// memory pool and S3 bandwidth on the same group. On expiry the worker
    /// cancels the rewrite, best-effort deletes the objects it had already
    /// uploaded, and fails the action with `DeadlineExceeded`.
    ///
    /// Size it above the coordinator's
    /// `distributed_compaction.group_heartbeat_timeout_secs` times its retry
    /// budget: a worker deadline that fires *before* the coordinator's is a
    /// self-inflicted failure on a group that was merely slow.
    #[serde(default = "default_compaction_timeout")]
    pub compaction_timeout_secs: u64,
    /// Shared secret that the coordinator must supply in the
    /// `x-sqe-worker-secret` metadata header on every `do_get` and
    /// `do_action("refresh_credentials")` call. Must match
    /// `coordinator.worker_secret`. When empty the worker refuses to start
    /// unless `allow_unauthenticated = true` is set: a worker that accepts
    /// unauthenticated scan tickets leaks user S3 credentials to anyone with
    /// network reach to the Flight port.
    #[serde(default)]
    pub worker_secret: String,
    /// Opt-in escape hatch for the `worker_secret` requirement. Leaving
    /// `false` (the default) makes the worker refuse to start with an empty
    /// secret. Setting `true` accepts the documented risk: any TCP-reachable
    /// client may push scan tasks or swap S3 credentials.
    #[serde(default)]
    pub allow_unauthenticated: bool,
    /// Kill switch for worker row-group statistics pruning. Default true.
    /// `SQE_WORKER__ROW_GROUP_PRUNING=0` (or the legacy un-namespaced
    /// `SQE_WORKER_ROW_GROUP_PRUNING`) turns it off.
    #[serde(default = "default_true")]
    pub row_group_pruning: bool,
    /// Base64 Ed25519 public key of the coordinator's ticket-signing key
    /// (finding 601). Empty (default): the worker pins the key delivered in
    /// the secret-authenticated heartbeat response. Set it when the worker
    /// does not heartbeat (static `coordinator.worker_urls` only) or to
    /// forbid re-pinning.
    #[serde(default)]
    pub ticket_public_key: String,
    /// Accept legacy HMAC scan-ticket and `compact_file_group` tags keyed by
    /// `worker_secret` (finding 601). Off by default: the HMAC key is the same secret every
    /// worker holds, so it proves nothing about who authored the ticket.
    /// Turn on only while rolling a fleet that still has pre-Ed25519
    /// coordinators.
    #[serde(default)]
    pub accept_hmac_tickets: bool,
    /// TLS identity for *this worker's* Flight listener, and the client
    /// material it uses to reach the coordinator.
    ///
    /// Absent (the default) means "inherit `[coordinator.tls]`", which is the
    /// single-cert dev setup that shipped before. Set it when the worker needs
    /// its own certificate: one certificate carrying the coordinator's SAN
    /// cannot validate for `https://worker-3.svc:50052` (finding 603).
    ///
    /// A `[worker.tls]` block with no `cert_file`/`key_file` still contributes
    /// `allow_ip_advertise`, so the escape hatch can be set without cloning
    /// the whole block.
    #[serde(default)]
    pub tls: Option<TlsConfig>,
}

impl WorkerConfig {
    /// Worker-role boot guard: an empty `worker_secret` is refused unless
    /// `allow_unauthenticated` waives it, whatever the topology. `validate()`
    /// cannot run this because it does not know the process role (the CLI
    /// `--mode` wins over the config), and a static-`worker_urls` worker has
    /// no `coordinator_url` for it to key off. Without a secret the Flight
    /// service accepts scan tickets and credential refreshes from anyone.
    pub fn require_secret(&self) -> Result<(), String> {
        if self.worker_secret.is_empty() && !self.allow_unauthenticated {
            return Err("worker.worker_secret is empty. Any TCP-reachable client could \
                 send scan tickets or refresh credentials on this worker, leaking user \
                 S3 credentials. Set worker.worker_secret to match \
                 coordinator.worker_secret (recommended), or explicitly set \
                 worker.allow_unauthenticated = true to opt out."
                .to_string());
        }
        Ok(())
    }

    /// The TLS block that governs this worker's Flight listener and the
    /// identity it presents to the coordinator: `[worker.tls]` when it carries
    /// a cert and key, otherwise the inherited `[coordinator.tls]`.
    pub fn effective_tls<'a>(&'a self, coordinator_tls: &'a TlsConfig) -> &'a TlsConfig {
        match self.tls.as_ref() {
            Some(tls) if tls.is_enabled() => tls,
            _ => coordinator_tls,
        }
    }

    /// Whether a bare-IP `advertise_url` is permitted while TLS is on.
    /// `[worker.tls]` wins when present (it is the worker-scoped knob); the
    /// inherited block is the fallback.
    pub fn allow_ip_advertise(&self, coordinator_tls: &TlsConfig) -> bool {
        if let Some(tls) = self.tls.as_ref() {
            if tls.allow_ip_advertise {
                return true;
            }
        }
        self.effective_tls(coordinator_tls).allow_ip_advertise
    }
}

impl Default for WorkerConfig {
    fn default() -> Self {
        Self {
            coordinator_url: String::new(),
            flight_port: default_worker_flight_port(),
            advertise_url: String::new(),
            heartbeat_interval_secs: default_heartbeat(),
            memory_limit: default_memory(),
            memory: WorkerMemoryConfig::default(),
            spill_to_disk: true,
            spill_dir: default_spill_dir(),
            spill: None,
            scan_timeout_secs: default_scan_timeout(),
            compaction_timeout_secs: default_compaction_timeout(),
            worker_secret: String::new(),
            allow_unauthenticated: false,
            row_group_pruning: true,
            ticket_public_key: String::new(),
            accept_hmac_tickets: false,
            tls: None,
        }
    }
}

impl WorkerMemoryConfig {
    /// Resolve sub-budgets into absolute byte sizes given the worker tracked
    /// limit. Empty fields fall back to fractions of `memory_limit_bytes`.
    pub fn resolve_bytes(
        &self,
        memory_limit_bytes: usize,
    ) -> crate::error::Result<ResolvedWorkerMemory> {
        let parse_or = |raw: &str, fallback: usize| -> crate::error::Result<usize> {
            if raw.is_empty() {
                Ok(fallback)
            } else {
                parse_memory_limit(raw)
            }
        };

        // Fractions of the tracked limit. Defaults sum to 100% so an empty
        // [worker.memory] table always validates.
        // scan 20% + flight 10% + operator 40% + spill_io remainder (30%).
        let scan = parse_or(&self.scan_budget, memory_limit_bytes / 5)?;
        let flight = parse_or(&self.flight_budget, memory_limit_bytes / 10)?;
        let operator = parse_or(&self.operator_budget, (memory_limit_bytes * 2) / 5)?;
        let spill_fallback = memory_limit_bytes
            .saturating_sub(scan + flight + operator)
            .max(memory_limit_bytes / 10);
        let spill_io = parse_or(&self.spill_io_budget, spill_fallback)?;
        let headroom = parse_or(
            &self.process_headroom,
            parse_memory_limit("2GB").unwrap_or(2 * 1024 * 1024 * 1024),
        )?;
        let granularity = parse_or(
            &self.budget_granularity,
            parse_memory_limit("64KB").unwrap_or(64 * 1024),
        )?;

        Ok(ResolvedWorkerMemory {
            process_headroom: headroom,
            scan_budget: scan,
            flight_budget: flight,
            operator_budget: operator,
            spill_io_budget: spill_io,
            budget_granularity: granularity.max(1),
        })
    }
}

/// Absolute byte sizes resolved from [`WorkerMemoryConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResolvedWorkerMemory {
    pub process_headroom: usize,
    pub scan_budget: usize,
    pub flight_budget: usize,
    pub operator_budget: usize,
    pub spill_io_budget: usize,
    pub budget_granularity: usize,
}

impl ResolvedWorkerMemory {
    /// Sum of chargeable sub-budgets (excludes process headroom).
    pub fn chargeable_sum(&self) -> usize {
        self.scan_budget
            + self.flight_budget
            + self.operator_budget
            + self.spill_io_budget
    }
}

// Hand-written Debug so `worker_secret` (a live shared credential) is never
// printed by `{:?}`, an anyhow chain, or a panic message (CORE-01). A bool
// presence sentinel is enough for operators to tell whether it is set.
impl std::fmt::Debug for WorkerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerConfig")
            .field("coordinator_url", &self.coordinator_url)
            .field("flight_port", &self.flight_port)
            .field("advertise_url", &self.advertise_url)
            .field("heartbeat_interval_secs", &self.heartbeat_interval_secs)
            .field("memory_limit", &self.memory_limit)
            .field("memory", &self.memory)
            .field("spill_to_disk", &self.spill_to_disk)
            .field("spill_dir", &self.spill_dir)
            .field("spill", &self.spill)
            .field("scan_timeout_secs", &self.scan_timeout_secs)
            .field(
                "worker_secret",
                if self.worker_secret.is_empty() {
                    &"<empty>"
                } else {
                    &"[REDACTED]"
                },
            )
            .field("allow_unauthenticated", &self.allow_unauthenticated)
            .finish()
    }
}

/// Parse a human-readable memory size string (e.g. "1GB", "512MB", "1024") into bytes.
///
/// Supported suffixes (case-insensitive): `B`, `KB`/`K`, `MB`/`M`, `GB`/`G`, `TB`/`T`.
/// A bare number without a suffix is interpreted as bytes.
pub fn parse_memory_limit(s: &str) -> crate::error::Result<usize> {
    let s = s.trim();
    if s.is_empty() {
        return Err(crate::error::SqeError::Config(
            "Empty memory limit string".to_string(),
        ));
    }

    // Find where the numeric part ends and the suffix begins
    let (num_str, suffix) = match s.find(|c: char| !c.is_ascii_digit() && c != '.') {
        Some(idx) => (&s[..idx], s[idx..].trim().to_uppercase()),
        None => (s, String::new()),
    };

    let num: f64 = num_str.parse().map_err(|e| {
        crate::error::SqeError::Config(format!("Invalid memory limit number '{num_str}': {e}"))
    })?;

    let multiplier: f64 = match suffix.as_str() {
        "" | "B" => 1.0,
        "K" | "KB" => 1024.0,
        "M" | "MB" => 1024.0 * 1024.0,
        "G" | "GB" => 1024.0 * 1024.0 * 1024.0,
        "T" | "TB" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        other => {
            return Err(crate::error::SqeError::Config(format!(
                "Unknown memory limit suffix '{other}' in '{s}'"
            )))
        }
    };

    // Bound the product before the `as usize` cast. A bare `as usize` on an
    // oversized value (e.g. "99999999TB") saturates to `usize::MAX` rather than
    // erroring, and that value feeds task sizing and pool budgets downstream.
    // Reject non-finite, negative, or out-of-range results instead (CORE-02).
    // The f64 parse is kept so fractional sizes ("1.5GB") still work.
    let product = num * multiplier;
    if !product.is_finite() || product < 0.0 || product > usize::MAX as f64 {
        return Err(crate::error::SqeError::Config(format!(
            "Memory limit '{s}' is out of range"
        )));
    }

    Ok(product as usize)
}

/// Selectable catalog backend. Defaults to `Rest` so existing TOML
/// configurations keep working unchanged.
///
/// The non-REST variants point at the per-backend constructors in
/// `crates/sqe-catalog/src/backends/`; selecting one routes the
/// engine session manager through that backend's iceberg::Catalog
/// implementation instead of through the REST client. REST-specific
/// SessionCatalog methods (view DDL through raw REST) error out under
/// non-REST backends; `commit_schema_update` falls back to the trait's
/// `update_table`.
#[derive(Debug, Deserialize, Clone, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase", tag = "type")]
pub enum CatalogBackend {
    /// Iceberg REST (Polaris, Nessie, Unity OSS, AWS Glue REST,
    /// AWS S3 Tables). Configured via `catalog_url` + `warehouse` on
    /// CatalogConfig. AWS endpoints engage SigV4 automatically when
    /// the server's /v1/config response advertises
    /// `rest.sigv4-enabled=true`.
    #[default]
    Rest,
    /// Hive Metastore over Thrift. Requires the `hms` cargo feature
    /// on sqe-catalog. `uri` is `host:port` of the metastore.
    Hms {
        uri: String,
        #[serde(default)]
        warehouse: String,
    },
    /// AWS Glue Data Catalog over the AWS SDK. Requires the `glue`
    /// cargo feature. `region` mandatory; `endpoint` optional for
    /// LocalStack.
    Glue {
        region: String,
        #[serde(default)]
        warehouse: String,
        #[serde(default)]
        endpoint: Option<String>,
    },
    /// JDBC catalog (Postgres, MySQL, SQLite) via iceberg-catalog-sql.
    /// Requires the `sql-postgres` cargo feature. `url` is the JDBC
    /// connection string; `warehouse` is the on-disk path used for
    /// new tables when the DB doesn't carry one.
    Jdbc {
        url: String,
        #[serde(default)]
        warehouse: String,
    },
    /// AWS S3 Tables (managed Iceberg). Requires the `s3tables`
    /// cargo feature on sqe-catalog. `table_bucket_arn` is the
    /// fully-qualified ARN of the S3 Tables bucket
    /// (`arn:aws:s3tables:REGION:ACCOUNT:bucket/NAME`).
    /// `endpoint_url` is optional and only needed when targeting a
    /// non-default S3 Tables endpoint (LocalStack, custom region
    /// override).
    S3tables {
        table_bucket_arn: String,
        #[serde(default)]
        endpoint_url: Option<String>,
    },
}

/// Per-catalog auth strategy. When present on a `CatalogConfig`,
/// overrides the session bearer token for that catalog only. Used
/// for federation where one catalog speaks to Polaris (session
/// token) and a sibling speaks to a partner Iceberg REST endpoint
/// behind its own OAuth client.
#[derive(Debug, Deserialize, Clone, Default)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CatalogAuthConfig {
    /// Use the user's session bearer token from the top-level
    /// `[auth]` block. This is the default and matches V6
    /// behaviour. Configured explicitly only when the operator
    /// wants the intent visible in the TOML.
    #[default]
    SessionBearer,
    /// A pre-issued static bearer token. Read from a separate
    /// secrets file or env override at deploy time. Useful for
    /// internal gateways and integration tests.
    Static { token: SecretString },
    /// No `Authorization` header at all. Used for public Nessie
    /// read-only access and other anonymous endpoints.
    Anonymous,
    /// OAuth2 `client_credentials` grant against a per-catalog
    /// token endpoint. Tokens are cached until shortly before
    /// expiry. Exactly one of `client_secret` and
    /// `client_secret_file` is set (startup check).
    ClientCredentials {
        /// Full URL of the token endpoint (e.g.
        /// `https://partner.com/oauth/tokens`).
        token_endpoint: String,
        client_id: String,
        #[serde(default)]
        client_secret: SecretString,
        /// File holding the secret, read on every token resolve, so a
        /// rotated file takes effect without a restart (#937).
        #[serde(default)]
        client_secret_file: Option<String>,
        /// Optional scope passed in the form body. Defaults to
        /// `PRINCIPAL_ROLE:ALL` for Polaris compatibility.
        #[serde(default)]
        scope: Option<String>,
    },
    /// Rely on the AWS SDK provider chain. Used by `glue` and
    /// `s3tables` backends and by AWS REST endpoints that engage
    /// SigV4 based on `/v1/config`. No token is fetched at the
    /// SQE level; the AWS SDK handles credentials.
    ///
    /// AWS's own REST endpoints advertise `rest.sigv4-enabled` in their
    /// `/v1/config`, so the two fields below stay unset for Glue and S3
    /// Tables. A self-hosted catalog that requires SigV4 but does not
    /// advertise it (RustFS S3 Tables signs with service name `s3` and
    /// answers `/v1/config` with no `rest.*` keys) needs `signing_name`
    /// set; SQE then turns SigV4 on client-side with that name and
    /// `signing_region` (default: `[storage] s3_region`).
    Aws {
        #[serde(default)]
        signing_name: Option<String>,
        #[serde(default)]
        signing_region: Option<String>,
    },
}

#[derive(Debug, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
pub struct CatalogConfig {
    /// REST catalog endpoint URL. Used by `CatalogBackend::Rest`
    /// (the default) for Polaris, Nessie, Unity OSS, AWS Glue REST,
    /// and AWS S3 Tables. Other backends (`Hms`, `Glue`, `Jdbc`,
    /// `S3tables`) carry their own connection details on the enum
    /// variant and ignore this field.
    ///
    /// Old configs that used `polaris_url` continue to deserialize
    /// thanks to the serde alias.
    #[serde(default, alias = "polaris_url")]
    pub catalog_url: String,
    #[serde(default)]
    pub warehouse: String,
    /// Backend selector. When omitted from TOML, deserialises to
    /// `CatalogBackend::Rest` so the existing `catalog_url` field
    /// keeps driving the engine. Non-REST variants source their own
    /// connection details from the enum.
    #[serde(default)]
    pub backend: CatalogBackend,
    #[serde(default = "default_cache_ttl")]
    pub metadata_cache_ttl_secs: u64,
    /// Which catalog failures count toward opening a per-(token, catalog)
    /// circuit breaker. Classes: `server_error` (5xx, catalog unavailable,
    /// and anything unrecognised), `timeout`, `connection`, `rate_limited`
    /// (429), `client_error` (other 4xx), `not_found` (404), `auth` (401/403).
    /// Default counts upstream faults only: a client probing for objects that
    /// do not exist, or that it may not see, gets normal answers, and those
    /// must not lock its token out (dbt `information_schema` checks,
    /// `read_parquet` name lookups).
    #[serde(default = "default_breaker_failure_classes")]
    pub circuit_breaker_failure_classes: Vec<String>,
    /// Object-store prefixes that file TVFs (`read_parquet`, `read_csv`,
    /// `read_json`) may read with the engine's storage credentials, in
    /// sessions scoped to THIS catalog only. Added to the global
    /// `[storage.tvf] allowed_object_store_prefixes`, never replacing it.
    /// A session is scoped to the catalog it resolves as its default: the
    /// one it names (`X-Trino-Catalog`, `USE`, the Flight catalog), or the
    /// config default when it names none. The name alone does not open
    /// them: the catalog must also have answered the caller's own bearer
    /// (per-user REST auth) while the session was built, so engine-held
    /// catalog auth never opens them. Same matching and `{user}` /
    /// `{catalog}` placeholders as the global list. Lets one coordinator serve several
    /// workspaces, each reading only its own staging buckets:
    ///
    /// ```toml
    /// [catalogs.ws_energy]
    /// tvf_prefixes = ["s3://ws-energy-landing/"]
    /// ```
    #[serde(default)]
    pub tvf_prefixes: Vec<String>,
    /// Whole-request deadline (seconds) for every HTTP call to the catalog,
    /// both SQE's raw HEAD/GET path and iceberg-rust's own requests. A
    /// catalog that accepts TCP and then goes silent used to stall planning
    /// for every table lookup with nothing for the circuit breaker to record
    /// (architecture review 300). Timeouts surface as `CatalogUnavailable`.
    /// The shared client is process-wide, so the first catalog's value wins.
    #[serde(default = "default_catalog_request_timeout_secs")]
    pub request_timeout_secs: u64,
    /// TCP connect deadline (seconds) for catalog HTTP calls.
    #[serde(default = "default_catalog_connect_timeout_secs")]
    pub connect_timeout_secs: u64,
    /// How long (seconds) a successful `HEAD loadTable` authorization check
    /// is reused for the same `(bearer token, table)` before Polaris is asked
    /// again. A fresh metadata-cache hit used to cost one HEAD round trip per
    /// table per query; within this window a burst of lookups (one query, one
    /// dbt step) pays a single HEAD (architecture review 307).
    ///
    /// Security window: a Ranger or Polaris REVOKE is observed at most
    /// `authorization_recheck_secs` seconds after it is issued for a principal
    /// that already held a fresh authorization; a new bearer token is always
    /// re-checked. Set to `0` to re-check on every lookup. Default: 10.
    #[serde(default = "default_authorization_recheck_secs")]
    pub authorization_recheck_secs: u64,
    /// Check each table a statement loads against the catalog once per
    /// statement (a conditional `GET loadTable`, 304 when unchanged), even
    /// inside `metadata_cache_ttl_secs`. Tags (`sqe.column-tags`) another
    /// engine commits then mask the next query instead of after the TTL
    /// (#903). Unset: on whenever `policy.engine` is not `passthrough`.
    /// Cost: one round trip per table per statement, which also stands in
    /// for the `authorization_recheck_secs` HEAD. Read from `[catalog]`
    /// only, like the TTL: the metadata cache is process-wide.
    #[serde(default)]
    pub revalidate_each_statement: Option<bool>,
    /// Default Iceberg table format version for new tables (2 or 3).
    /// Default: 3.
    #[serde(default = "default_table_format_version")]
    pub default_table_format_version: u8,
    /// Trust Iceberg sort order metadata for ALL columns, not just partition keys.
    /// When true, DataFusion may skip redundant sorts based on Iceberg metadata.
    /// Default false: safer for mixed-writer environments (Spark, Trino, SQE).
    /// Only enable when you know all data files are physically sorted.
    #[serde(default)]
    pub trust_sort_order: bool,
    /// Hide namespace NAMES the caller holds no grants in from metadata
    /// listings (`SHOW SCHEMAS`, `information_schema.schemata`, Flight SQL
    /// `GetDbSchemas`). REST/Polaris backend only: each listed namespace is
    /// probed once per session-catalog build with the caller's bearer
    /// (Polaris `LOAD_NAMESPACE_METADATA`); a 403 drops the name. Any other
    /// probe failure fails OPEN and keeps the name — namespace contents stay
    /// protected by the per-operation checks regardless. Single-identity
    /// backends (Glue/HMS/JDBC/Hadoop) skip the filter: there is no
    /// per-caller identity to scope the list to. Default: true.
    #[serde(default = "default_true")]
    pub namespace_visibility_filter: bool,
    /// Maximum file size in MB for the direct-read fast path.
    ///
    /// When all data files in a scan are smaller than this threshold, SQE reads
    /// each file entirely in a single S3 GET and parses Parquet from memory,
    /// bypassing iceberg-rust's `scan.to_arrow()` pipeline (which issues
    /// additional HEAD, footer, and manifest requests). For ClickBench-style
    /// queries this reduces per-query S3 overhead from 5–7 requests to 1.
    ///
    /// Set to 0 to disable the fast path and always use iceberg-rust's pipeline.
    /// Default: 3 MB.
    #[serde(default = "default_small_file_threshold_mb")]
    pub small_file_threshold_mb: u64,
    /// Parquet compression codec for writes (CTAS, INSERT, etc.).
    ///
    /// Supported values: `"zstd"` (default), `"lz4"`, `"snappy"`, `"none"`.
    /// ZSTD level 3 is used when `"zstd"` is selected — a good balance of
    /// compression ratio vs. speed for S3.
    #[serde(default = "default_parquet_compression")]
    pub parquet_compression: String,
    /// Concurrency for loading Iceberg manifests during query-time column
    /// statistics pruning and CoW write paths.
    ///
    /// Each manifest is a separate S3 GET. On wide snapshots the sequential
    /// walk dominates cold-cache plan latency; loading manifests in parallel
    /// collapses that to roughly one round trip. Warm-cache reads are served
    /// from the iceberg-rust `ObjectCache` and ignore this knob.
    ///
    /// Default: 64.
    #[serde(default = "default_manifest_concurrency")]
    pub manifest_concurrency: usize,
    /// Fetch/decode pipelining depth for Iceberg scans (sqe#scan-fetch-pipeline): how many
    /// scan subtasks may sit in their I/O-latency-bound fetch stage
    /// (metadata load + row-group column-chunk fetch + row-filter
    /// evaluation) concurrently, scan-wide. The CPU-bound decode stage
    /// stays bounded by `num_cpus` decode permits, and fetched bytes are
    /// reserved against the query memory pool, so raising this trades a
    /// bounded amount of buffered compressed data for object-store
    /// request-pipeline depth.
    ///
    /// Unset (default): 3x the CPU count. `0`: disable staging entirely
    /// (single admission across fetch + decode + emit, the pre-sqe#scan-fetch-pipeline
    /// behavior; A/B escape hatch). Any other value: absolute depth.
    #[serde(default)]
    pub scan_fetch_ahead: Option<usize>,
    /// How long (ms) an Iceberg scan's decode admission waits for memory
    /// when the node pool refuses it but the query's own quota still has
    /// room (#788): the bytes are held by other queries, and their
    /// reservations are transient. A refusal by the query's own quota
    /// stays immediate, so the join fallback can retry it. Past the wait
    /// the scan fails typed, as before. `0`: never wait.
    ///
    /// Default: 30000.
    #[serde(default = "default_scan_memory_wait_ms")]
    pub scan_memory_wait_ms: u64,
    /// Declare and decode Iceberg string columns as Arrow `Utf8View`
    /// instead of `Utf8`. Filters, joins, aggregates and sorts on strings
    /// skip a copy of every value; the Flight SQL wire still carries `Utf8`.
    /// `false` restores the classic layout (A/B escape hatch).
    ///
    /// Default: true.
    #[serde(default = "default_true")]
    pub string_view: bool,
    /// Also evaluate a scan's own `WHERE` predicate as a per-row parquet
    /// `RowFilter` inside each surviving row group. Off by default, like
    /// DataFusion's `pushdown_filters`: the predicate still prunes files, row
    /// groups and pages, and the filter above the scan drops the rest. On a
    /// 150M-row Polaris table the `RowFilter` raised peak memory by 55-110%
    /// whether the predicate kept 92% or 8% of the rows, and no query got
    /// faster. Equality deletes and join runtime filters are applied per row
    /// either way.
    ///
    /// Default: false.
    #[serde(default)]
    pub scan_static_row_filter: bool,
    /// Two-tier dynamic runtime-filter pushdown tuning (issue #132).
    #[serde(default)]
    pub runtime_filters: RuntimeFiltersConfig,
    /// Per-catalog auth override. When unset (the common case),
    /// SQE uses the user's session bearer token from the top-level
    /// `[auth]` block, matching V6 behaviour. Set this on
    /// `[catalogs.<name>.auth]` blocks when one catalog needs a
    /// different token source: a partner Polaris with its own
    /// OAuth client, an anonymous Nessie read-only endpoint, an
    /// AWS-SDK-provider-chain Glue endpoint, etc.
    #[serde(default)]
    pub auth: Option<CatalogAuthConfig>,
    /// Per-catalog storage override. When unset, the global
    /// `[storage]` block applies. Set this on
    /// `[catalogs.<name>.storage]` to point a single catalog at a
    /// different S3 endpoint, region, or credential pair (e.g.
    /// one Ceph cluster + one AWS S3, or a partner bucket with
    /// its own access key). Iceberg credential vending from REST
    /// catalogs still wins per-table over both this and the
    /// global block.
    #[serde(default)]
    pub storage: Option<StorageConfig>,
    /// When true, never inject the configured `[storage]` access/secret
    /// keys into Iceberg FileIO. Reads then require catalog-vended STS
    /// credentials. Implies `access_delegation = "vended-credentials"`.
    /// Default false for single-tenant / local stacks. `production_mode`
    /// requires this to be true (issue #395).
    #[serde(default)]
    pub require_vended_credentials: bool,
    /// Ask the REST catalog to vend table-scoped storage credentials: sends
    /// `X-Iceberg-Access-Delegation: vended-credentials` on every catalog
    /// request. Vended keys then win over the `[storage]` static pair for
    /// that table, and the static pair stays the fallback for tables the
    /// catalog vends nothing for. `"none"` (default) sends no header.
    /// `require_vended_credentials = true` turns this on and also removes
    /// the static fallback. REST backend only.
    #[serde(default)]
    pub access_delegation: AccessDelegation,
    /// Engine credential identity (`[catalogs.<name>.credentials]`, #934).
    /// When set, a person's table load carries no delegation header, and
    /// SQE fetches read-only storage keys from the catalog's `/credentials`
    /// endpoint with THIS identity after the policy engine allows the
    /// person `select`. People then need only metadata privileges in the
    /// catalog. Writes keep the person's delegated credentials. Only
    /// `type = "client_credentials"` is accepted, and startup requires
    /// `require_vended_credentials = true`, `policy.engine = "ranger"` and
    /// `[policy.ranger] catalog_scoped = true`. Off by default.
    #[serde(default)]
    pub credentials: Option<CatalogAuthConfig>,
    /// Let the engine identity (`credentials`) also write (`engine_write`,
    /// env `SQE_CATALOGS__<NAME>__ENGINE_WRITE`). Off by default. When on, a
    /// write loads the table as the person without the delegation header,
    /// passes the policy engine's `update` gate (plus deny-only tag access
    /// policies), and only then fetches storage keys with the engine
    /// identity. Commits and creates go as the person. The engine principal
    /// then needs table-data-write in the catalog where writes are allowed,
    /// and the maintenance principal needs `update` on the catalog. Startup
    /// refuses it without `credentials`, `policy.engine = "ranger"`,
    /// `[policy.ranger] catalog_scoped = true` and the engine-read checks.
    #[serde(default)]
    pub engine_write: bool,
    /// How unquoted identifiers that name this catalog's objects fold.
    /// `"lower"` (default) is SQE's own rule (#337). `"upper"` is Snowflake's:
    /// a table Snowflake created as `t (id INT)` is `T` with a column `ID`,
    /// and `SELECT id FROM sf.s.t` then reads it without quotes. Columns fold
    /// only in a statement whose tables all live in upper-case catalogs; a
    /// join with another catalog folds the table names and leaves columns to
    /// be quoted. A quoted name is used as written in either mode.
    #[serde(default)]
    pub identifier_case: IdentifierCase,
}

/// How a catalog folds unquoted identifiers (`[catalogs.<name>]
/// identifier_case`).
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum IdentifierCase {
    /// Fold to lower case (SQE, DataFusion, Polaris, Unity Catalog).
    #[default]
    Lower,
    /// Fold to upper case (Snowflake Horizon).
    Upper,
}

/// Value of the Iceberg REST `X-Iceberg-Access-Delegation` header SQE asks
/// for. `remote-signing` is not supported.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum AccessDelegation {
    /// Send no delegation header (static `[storage]` keys).
    #[default]
    None,
    /// Ask for vended, table-scoped credentials.
    VendedCredentials,
}

impl AccessDelegation {
    /// The header value, or `None` when no header is sent.
    pub fn header_value(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::VendedCredentials => Some("vended-credentials"),
        }
    }
}

impl CatalogConfig {
    /// The delegation SQE asks the catalog for: `require_vended_credentials`
    /// implies vended credentials whatever `access_delegation` says.
    pub fn effective_access_delegation(&self) -> AccessDelegation {
        if self.require_vended_credentials {
            AccessDelegation::VendedCredentials
        } else {
            self.access_delegation
        }
    }
}

/// Tuning for the two-tier dynamic runtime-filter pushdown (MR #220, issue #132).
///
/// Tier 1 feeds runtime filters into iceberg-rust's manifest / row-group /
/// page-index pruning at file open; Tier 2 re-applies them per batch. Tier 1 is
/// a large win on fact tables clustered on the filter column (tight per-file
/// min/max) and pure overhead on uniformly-distributed tables, where bounds
/// pruning cannot skip anything. The clustering gate below inspects the
/// already-loaded manifest bounds and skips Tier-1 registration when every
/// filter column is effectively uniform.
#[derive(Debug, Deserialize, Clone)]
pub struct RuntimeFiltersConfig {
    /// When true, skip Tier-1 registration on scans whose planned files are
    /// effectively uniform on every filter column. Tier-2 still applies.
    ///
    /// Default `false`: always register Tier-1 (the MR #220 behavior). The gate
    /// is additive and benchmark-tuned per workload before being enabled; a
    /// wrong answer only falls back to the current behavior.
    #[serde(default)]
    pub clustering_skip_enabled: bool,
    /// A file whose per-column `[lower, upper]` covers more than this fraction
    /// of the snapshot-wide range is "uniform" on that column. A scan is gated
    /// out of Tier-1 only when every decidable filter column's median per-file
    /// spread is at or above this threshold. Default `0.8`.
    #[serde(default = "default_runtime_filter_uniform_threshold")]
    pub uniform_threshold: f64,
    /// Bounded wait (milliseconds) at scan-stream open for pending hash-join
    /// dynamic filters to seal, mirroring the distributed dispatch wait and
    /// Trino's split-generation wait. Dimension build sides typically seal
    /// within ~100ms; waiting lets the scan apply their key sets BEFORE
    /// decoding instead of filtering decoded batches afterwards. Set to 0
    /// to open scans immediately (the pre-existing behavior).
    ///
    /// Default: 100.
    #[serde(default = "default_runtime_filter_wait_ms")]
    pub wait_ms: u64,
    /// Probe parquet bloom filters (SBBF) with sealed runtime-filter key
    /// sets during row-group pruning (issue #369). Stats-based pruning
    /// gives up on IN sets above 200 literals, so join key sets get no
    /// row-group pruning without this. Only fires on columns that carry
    /// bloom filters (`write.parquet.bloom-filter-columns`); a row group
    /// is pruned only when every key tests bloom-negative.
    ///
    /// Default: true. Disable for A/B runs without reloading data.
    #[serde(default = "default_runtime_filter_bloom_probe")]
    pub bloom_probe: bool,
    /// Cap on the number of keys a membership conjunct may carry and
    /// still be bloom-probed. Probe cost is O(keys) per row group in the
    /// all-negative (prune) case. Matches the runtime-filter InList
    /// emission cap so every sealed filter that reaches the reader is
    /// probeable by default.
    ///
    /// Default: 65536.
    #[serde(default = "default_runtime_filter_bloom_max_values")]
    pub bloom_max_values: usize,
}

impl Default for RuntimeFiltersConfig {
    fn default() -> Self {
        Self {
            clustering_skip_enabled: false,
            uniform_threshold: default_runtime_filter_uniform_threshold(),
            wait_ms: default_runtime_filter_wait_ms(),
            bloom_probe: default_runtime_filter_bloom_probe(),
            bloom_max_values: default_runtime_filter_bloom_max_values(),
        }
    }
}

fn default_runtime_filter_bloom_probe() -> bool {
    true
}

fn default_runtime_filter_bloom_max_values() -> usize {
    65536
}

fn default_runtime_filter_uniform_threshold() -> f64 {
    0.8
}

fn default_runtime_filter_wait_ms() -> u64 {
    100
}

/// Access control backend for GRANT/REVOKE/SHOW GRANTS SQL.
///
/// Supports multiple backends:
/// - `"chameleon"` -- Chameleon platform API (GROUP/USER grantees)
/// - `"polaris"` -- Apache Polaris 1.3 native (PRINCIPAL/PRINCIPAL_ROLE/CATALOG_ROLE)
/// - `"none"` -- disabled (default)
///
/// ```toml
/// [access_control]
/// backend = "chameleon"
/// url = "http://backend:8080/api/platform/v1/access"
/// ```
/// Access control backend selected for GRANT/REVOKE/SHOW GRANTS dispatch.
///
/// Deserialized from TOML strings. Unknown values fail at config-load
/// rather than silently disabling access control at the dispatch site.
#[derive(Debug, Deserialize, Serialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum AccessControlBackend {
    /// No access control. GRANT/REVOKE statements are accepted by the
    /// parser but rejected at execution. Default.
    #[default]
    None,
    /// Chameleon platform API (`GROUP` / `USER` grantees).
    Chameleon,
    /// Apache Polaris 1.3 native (`PRINCIPAL` / `PRINCIPAL_ROLE` / `CATALOG_ROLE`).
    Polaris,
    /// Apache Ranger via the Polaris embedded authorizer. SQE writes grants to
    /// Ranger Admin; Polaris enforces. Requires `[access_control.ranger]`.
    Ranger,
}

impl std::str::FromStr for AccessControlBackend {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "none" | "" => Ok(Self::None),
            "chameleon" => Ok(Self::Chameleon),
            "polaris" => Ok(Self::Polaris),
            "ranger" => Ok(Self::Ranger),
            other => Err(format!(
                "unknown access_control.backend {other:?}; expected one of none, chameleon, polaris, ranger"
            )),
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct AccessControlConfig {
    /// Backend type: `chameleon`, `polaris`, or `none` (disabled).
    #[serde(default)]
    pub backend: AccessControlBackend,
    /// Backend API URL.
    /// Chameleon: http://backend:port/api/platform/v1/access
    /// Polaris: http://polaris:8181/api/management/v1 (Polaris management API)
    #[serde(default)]
    pub url: String,
    /// Request timeout in seconds.
    #[serde(default = "default_access_control_timeout")]
    pub timeout_secs: u64,
    /// Optional: Polaris service account client_id for management API.
    /// When absent, the user's passthrough OIDC token is used.
    #[serde(default)]
    pub client_id: Option<String>,
    /// Optional: Polaris service account client_secret for management API.
    /// When absent, the user's passthrough OIDC token is used.
    #[serde(default)]
    pub client_secret: Option<String>,
    /// Who may issue `GRANT` and `REVOKE`. See [`GrantAuthority`].
    #[serde(default, alias = "grant-authority")]
    pub grant_authority: GrantAuthority,
    /// Who may write column tags. See [`TagAuthority`].
    #[serde(default, alias = "tag-authority")]
    pub tag_authority: TagAuthority,
    /// Which Ranger access type authorises a tag write under
    /// `tag_authority = "ranger-delegate"`. See [`TagPrivilege`].
    #[serde(default, alias = "tag-privilege")]
    pub tag_privilege: TagPrivilege,
    /// What removing a tag needs under `ranger-delegate`. See [`TagRemoval`].
    #[serde(default, alias = "tag-removal")]
    pub tag_removal: TagRemoval,
    /// Which tag names a non-admin may write. See [`TagNames`].
    #[serde(default, alias = "tag-names")]
    pub tag_names: TagNames,
    /// Apache Ranger backend tuning. Used only when `backend = "ranger"`.
    #[serde(default)]
    pub ranger: RangerConfig,
}

impl Default for AccessControlConfig {
    fn default() -> Self {
        Self {
            backend: AccessControlBackend::default(),
            url: String::new(),
            timeout_secs: 30,
            client_id: None,
            client_secret: None,
            grant_authority: GrantAuthority::default(),
            tag_authority: TagAuthority::default(),
            tag_privilege: TagPrivilege::default(),
            tag_removal: TagRemoval::default(),
            tag_names: TagNames::default(),
            ranger: RangerConfig::default(),
        }
    }
}

/// Where the authority to issue `GRANT` / `REVOKE` comes from.
///
/// Two different questions, and SQE can ask either one:
///
/// - `admin-role` (default) checks `[auth] admin_roles` before the statement
///   reaches the backend. Coarse: it asks "may this session issue grant
///   statements at all", not "on this table".
/// - `ranger-delegate` skips that check and lets the backend's own per-resource
///   check decide, which for the `ranger` backend means Ranger's `delegateAdmin`
///   on the named resource. That is what makes `WITH GRANT OPTION` usable: a
///   table owner can hand on access to their own table without holding an
///   engine-wide admin role.
///
/// Default is `admin-role` so an upgrade changes nobody's deployment. Turning
/// `ranger-delegate` on widens who may issue grants to everyone holding
/// `delegateAdmin` in Ranger, which is not always a small set: a wildcard
/// discovery policy (`catalog = *`) written with `delegateAdmin: true` hands its
/// roles the authority to grant those access types anywhere in the service.
/// Read the Ranger policies before flipping it.
///
/// `DENY` ignores this setting and always requires an admin role. Ranger's policy
/// API (the only way to write a deny item) authorizes the REST user SQE connects
/// with and takes no grantor, so there is no per-resource check to fall back on.
#[derive(Debug, Deserialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum GrantAuthority {
    #[default]
    AdminRole,
    RangerDelegate,
}

fn default_access_control_timeout() -> u64 {
    30
}

/// Apache Ranger backend configuration (Polaris embedded authorizer,
/// validated against 1.7).
///
/// The Ranger Admin base URL is taken from `access_control.url`
/// (e.g. `http://ranger-admin:6080`), consistent with the Polaris backend.
#[derive(Debug, Deserialize, Clone)]
#[serde(rename_all = "kebab-case")]
pub struct RangerConfig {
    /// Ranger service instance name. Must match the Polaris
    /// `polaris.authorization.ranger.service-name` setting.
    #[serde(default = "default_ranger_service_name", alias = "service_name")]
    pub service_name: String,
    /// Ranger Admin user for HTTP basic auth.
    #[serde(default = "default_ranger_admin_user", alias = "admin_user")]
    pub admin_user: String,
    /// Ranger Admin password. Set via `SQE_ACCESS_CONTROL__RANGER__ADMIN_PASSWORD`.
    #[serde(default, alias = "admin_password")]
    pub admin_password: SecretString,
    /// Value for the top-level `root` resource (the Polaris realm/context the
    /// embedded authorizer prefixes onto resource paths). When empty, the
    /// `root` level is omitted from written policies. See Task 14 for how to
    /// determine the correct value for a deployment.
    #[serde(default)]
    pub realm: String,
    /// HTTP timeout for a single Ranger Admin call, in seconds.
    #[serde(default = "default_ranger_timeout_secs", alias = "timeout_secs")]
    pub timeout_secs: u64,
    /// Accept self-signed TLS certs on the Ranger Admin endpoint.
    #[serde(default, alias = "accept_invalid_certs")]
    pub accept_invalid_certs: bool,
}

impl Default for RangerConfig {
    fn default() -> Self {
        Self {
            service_name: default_ranger_service_name(),
            admin_user: default_ranger_admin_user(),
            admin_password: SecretString::default(),
            realm: String::new(),
            timeout_secs: default_ranger_timeout_secs(),
            accept_invalid_certs: false,
        }
    }
}

fn default_ranger_service_name() -> String {
    "polaris".to_string()
}
fn default_ranger_admin_user() -> String {
    "admin".to_string()
}
fn default_ranger_timeout_secs() -> u64 {
    30
}

/// Policy engine backend used to compute row filters and column masks.
///
/// Deserialized from TOML strings. Unknown values fail at config-load.
#[derive(Debug, Deserialize, Serialize, Clone, Copy, Default, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum PolicyEngine {
    /// No policy enforcement: every plan passes through unmodified.
    /// Default for the open-source distribution.
    #[default]
    Passthrough,
    /// In-memory `PolicyStore` for tests and local dev.
    InMemory,
    /// Apache Ranger fine-grained policies (hive service-def). Requires
    /// `[policy.ranger]`. Reads row-filter + data-mask policies and feeds the
    /// PlanRewriter. Separate from `access_control.backend = "ranger"`.
    Ranger,
}

impl std::str::FromStr for PolicyEngine {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "passthrough" | "" => Ok(Self::Passthrough),
            "in-memory" | "inmemory" | "in_memory" => Ok(Self::InMemory),
            "ranger" => Ok(Self::Ranger),
            other => Err(format!(
                "unknown policy.engine {other:?}; expected one of passthrough, in-memory, ranger"
            )),
        }
    }
}

#[derive(Debug, Deserialize, Clone, Default)]
pub struct PolicyConfig {
    #[serde(default)]
    pub engine: PolicyEngine,
    /// Per-deployment secret keyed into the HASH column mask.
    ///
    /// When set, HASH masks run as HMAC-SHA256 with this key, blocking the
    /// offline rainbow-table attack against low-entropy columns (SSN,
    /// phone, employee ID). The mask uses an internal function that user
    /// SQL cannot call; on the coordinator the user-callable `sha256()` is
    /// plain, unkeyed SHA-256 and never sees this key. When empty, the mask falls
    /// back to plain SHA-256 and emits a startup warning. Rotating the key
    /// changes every masked digest, so the same key must persist across
    /// coordinator restarts and across all coordinators in an HA setup.
    ///
    /// This applies to Ranger `MASK_HASH` column masks.
    /// Outside production we warn rather than reject on `engine = ranger` +
    /// empty key (issue #37): default-denying Hash without a key is the
    /// stronger control but is breaking for deployments already relying on
    /// the unkeyed behaviour. `production_mode` refuses the empty key
    /// unless `security.allow_unkeyed_hash_masks = true` (issue #402).
    /// Setting this key is the recommended hardening step.
    ///
    /// Can be set via the `SQE_POLICY__MASK_KEY` environment variable.
    #[serde(default)]
    pub mask_key: String,
    /// Ranger fine-grained backend tuning. Used only when `engine = "ranger"`.
    #[serde(default)]
    pub ranger: RangerPolicyConfig,
    /// Which mask wins when a column carries both a resource mask and a tag mask.
    ///
    /// Defaults to `tag`, matching the standard Ranger plugin order that
    /// Hive and Spark/Kyuubi implement, so the same policy set renders the same
    /// values in SQE and Spark. Set `resource` for the narrower
    /// most-specific-rule-wins reading SQE shipped before.
    #[serde(default)]
    pub mask_precedence: MaskPrecedence,
    /// A schema's tags (`ALTER SCHEMA ... SET TAGS`) apply to every column of
    /// its tables, like a table's tags do. Off by default: SQE then reads no
    /// schema property when it plans a query. Turn it on once the tools that
    /// manage schema tags know that a schema tag now masks data. With it on,
    /// a schema whose tags cannot be read (403, error, malformed) refuses
    /// every read of its tables.
    ///
    /// Can be set via the `SQE_POLICY__INHERIT_SCHEMA_TAGS` environment variable.
    #[serde(default)]
    pub inherit_schema_tags: bool,
    /// A catalog's tags (`ALTER CATALOG ... SET TAGS`) apply to every column
    /// of every table in it, after the table's and the schema's. Off by
    /// default: SQE then reads no catalog property when it plans a query. It
    /// is independent of `inherit_schema_tags`. With it on, a catalog whose
    /// tags cannot be read (403, error, malformed) refuses every read of its
    /// tables. Catalog tags are enforced by SQE only; they are not projected
    /// to Ranger.
    ///
    /// Can be set via the `SQE_POLICY__INHERIT_CATALOG_TAGS` environment variable.
    #[serde(default)]
    pub inherit_catalog_tags: bool,
}

/// Resolution order for a column that a resource mask and a tag mask both cover.
///
/// This is a genuine fork in the Ranger data model rather than a bug on either
/// side. A resource policy names the column outright, so "most specific rule
/// wins" argues for `Resource`. Ranger's own plugin evaluates tag policies first
/// and stops at the first mask it finds, so "same policy, same answer in every
/// engine" argues for `Tag`. Either choice masks the column; only the rendering
/// differs, which is why this is configurable rather than fixed.
///
/// Under every precedence, several tag masks on one column join to the most
/// restrictive one, and tag masks that cannot be joined are a conflict.
#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum MaskPrecedence {
    /// Tag mask wins. Matches Hive and Spark/Kyuubi.
    #[default]
    Tag,
    /// Resource mask wins. The most-specific-rule reading.
    Resource,
    /// No winner: a column for which two different masks resolve, or a
    /// table for which tag row filters and a different filter resolve, fails
    /// the statement with a named conflict error before any row is read
    /// (#918). The same mask or filter from two sources is not a conflict.
    /// Matches Unity Catalog's one-mask-per-column, one-filter-per-table rule.
    Refuse,
}

/// Fine-grained policy engine backed by a `hive`-type Apache Ranger service.
///
/// The Ranger Admin base URL is taken from `policy.ranger.url`. This is the
/// ENFORCEMENT path (row filters + column masks), distinct from
/// `access_control.ranger` (the GRANT/REVOKE write path on the `polaris`
/// service). `service_name` defaults to `hive` so policies are shared with
/// Apache Spark / Kyuubi.
#[derive(Debug, Deserialize, Clone)]
#[serde(rename_all = "kebab-case")]
pub struct RangerPolicyConfig {
    /// Ranger Admin base URL, e.g. `http://ranger-admin:6080`.
    #[serde(default)]
    pub url: String,
    /// The `hive` Ranger service instance to read. Shared with Spark/Kyuubi.
    #[serde(default = "default_ranger_policy_service_name", alias = "service_name")]
    pub service_name: String,
    /// Ranger Admin user for HTTP basic auth.
    #[serde(default = "default_ranger_admin_user", alias = "admin_user")]
    pub admin_user: String,
    /// Ranger Admin password. Set via `SQE_POLICY__RANGER__ADMIN_PASSWORD`.
    #[serde(default, alias = "admin_password")]
    pub admin_password: SecretString,
    /// HTTP timeout for a single Ranger download call, in seconds.
    #[serde(default = "default_ranger_policy_timeout_secs", alias = "timeout_secs")]
    pub timeout_secs: u64,
    /// Maximum cached `ResolvedPolicy` entries.
    #[serde(
        default = "default_ranger_policy_cache_max_entries",
        alias = "cache_max_entries"
    )]
    pub cache_max_entries: u64,
    /// Cache TTL in seconds for resolved row-filter / data-mask policies.
    ///
    /// Masks and filters edited directly in Ranger Admin (the normal authoring
    /// path) are not honored until this TTL elapses, leaving a bounded
    /// over-permissive window of up to `cache_ttl_secs`. This is asymmetric with
    /// the tag path, which re-fetches the column->tags map every call. A future
    /// improvement is `lastKnownVersion` / HTTP-304 polling so external edits
    /// are picked up promptly without a short TTL; until then, lower this value
    /// if prompt propagation of Admin-side edits matters more than fetch load.
    #[serde(
        default = "default_ranger_policy_cache_ttl_secs",
        alias = "cache_ttl_secs"
    )]
    pub cache_ttl_secs: u64,
    /// Consecutive failures before the circuit breaker opens.
    #[serde(
        default = "default_policy_breaker_failure_threshold",
        alias = "breaker_failure_threshold"
    )]
    pub breaker_failure_threshold: u32,
    /// How long to keep the breaker open before probing again, in seconds.
    #[serde(
        default = "default_policy_breaker_recovery_secs",
        alias = "breaker_recovery_secs"
    )]
    pub breaker_recovery_secs: u64,
    /// Accept self-signed TLS certs on the Ranger Admin endpoint.
    #[serde(default, alias = "accept_invalid_certs")]
    pub accept_invalid_certs: bool,
    /// Also write column-tag associations into Ranger's TAG STORE, so engines
    /// other than SQE can see them.
    ///
    /// Tag associations live in the Iceberg property `sqe.column-tags`, which only
    /// SQE reads. Spark's Kyuubi plugin reads Ranger's tag store, so without this
    /// a tag-masked column is protected in SQE and returned RAW by Spark.
    ///
    /// OFF by default, deliberately. A Ranger-only SQE deploy that never talks
    /// to Spark gains nothing from projecting and would acquire a hard
    /// dependency on the Ranger tag API in its `SET TAG` path. Mixed SQE+Spark
    /// deployments MUST set this true so Spark sees the same tags SQE masks.
    /// `production_mode` refuses Ranger with this off unless
    /// `security.allow_unprojected_tags = true` (issue #397).
    #[serde(default, alias = "project_tags")]
    pub project_tags: bool,
    /// Enforce Ranger ACCESS policies (`policyType` 0) on Hive-root tables:
    /// a Hive table is readable only when an enabled access policy grants
    /// `select` (or `all`) on it to the user, one of their roles or one of
    /// their groups, and no matching deny item takes it away. A table with
    /// no grant at all reads as "table not found", the same wording an absent
    /// table has, and is omitted from listings.
    ///
    /// ON by default, deliberately. An Iceberg table has Polaris deciding
    /// object-level access against the caller's own token before SQE plans
    /// anything; a Hive root (a Glue catalog, a sidecar warehouse) is read
    /// with the engine's credentials, so SQE is the only place a table-level
    /// decision can be made. With this off, every table that appears in the
    /// root is open to every authenticated user until someone writes a
    /// mask or filter for it, and a new Glue table is exposed the moment
    /// it is created. Grant first, deny by default, is the safer shape.
    ///
    /// Iceberg tables are never gated by this: their access policies stay
    /// with the catalog. Set `false` to restore the previous behaviour, where
    /// the Ranger `hive` service supplied masks and row filters only.
    #[serde(default = "default_true", alias = "hive_access_policies")]
    pub hive_access_policies: bool,
    /// Key Ranger policies on the catalog as well as the namespace: the Ranger
    /// `database` of an Iceberg table becomes `{catalog}.{namespace}` (the full
    /// dotted namespace), e.g. `ws_sales.finance.orders` is matched by a policy
    /// with `database = "ws_sales.finance"` and `table = "orders"`.
    ///
    /// OFF by default, which keeps the Hive/Kyuubi convention where `database`
    /// is the namespace alone and the catalog is dropped. That convention lets a
    /// policy written for `finance.orders` fire in EVERY catalog holding a
    /// `finance.orders`, so a deployment that runs several Iceberg catalogs with
    /// the same namespace and table names (one per workspace) must turn this on,
    /// or a mask authored for one catalog leaks to, or is missing from, the
    /// others. When on, the last-namespace-component migration fallback is off
    /// too, so a policy can never match across catalogs. Hive-root tables are
    /// keyed `{root}.{database}` either way.
    ///
    /// The serde alias accepts the snake spelling, which is what the
    /// `SQE_POLICY__RANGER__CATALOG_SCOPED` environment override produces.
    #[serde(default, alias = "catalog_scoped")]
    pub catalog_scoped: bool,
}

/// Circuit-breaker defaults shared by the policy backends. 5 consecutive
/// failures opens the breaker; it probes again after 30 s.
fn default_policy_breaker_failure_threshold() -> u32 {
    5
}
fn default_policy_breaker_recovery_secs() -> u64 {
    30
}

impl Default for RangerPolicyConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            service_name: default_ranger_policy_service_name(),
            admin_user: default_ranger_admin_user(),
            admin_password: SecretString::default(),
            timeout_secs: default_ranger_policy_timeout_secs(),
            cache_max_entries: default_ranger_policy_cache_max_entries(),
            cache_ttl_secs: default_ranger_policy_cache_ttl_secs(),
            breaker_failure_threshold: default_policy_breaker_failure_threshold(),
            breaker_recovery_secs: default_policy_breaker_recovery_secs(),
            accept_invalid_certs: false,
            project_tags: false,
            hive_access_policies: true,
            catalog_scoped: false,
        }
    }
}

fn default_ranger_policy_service_name() -> String {
    "hive".to_string()
}

fn default_ranger_policy_timeout_secs() -> u64 {
    5
}

fn default_ranger_policy_cache_max_entries() -> u64 {
    10_000
}

fn default_ranger_policy_cache_ttl_secs() -> u64 {
    30
}

/// Audit-log output configuration. Nested under `[metrics.audit]` in config files
/// and via `SQE_METRICS__AUDIT__*` env overrides.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AuditConfig {
    /// Output format: "native" (canonical AuditEvent JSON), "ocsf", or "both".
    #[serde(default = "default_audit_format")]
    pub format: String,
    /// Tag names that mark a column as GDPR-sensitive. Any column in a queried
    /// Iceberg table whose tag set intersects this list has its identifier and
    /// adjacent literal values removed from the logged SQL text. Empty list
    /// disables GDPR column masking. Consumed at startup by the coordinator to
    /// configure GDPR masking on the audit writer thread.
    #[serde(default)]
    pub gdpr_tags: Vec<String>,
    /// How tagged column identifiers appear after masking: "tokenize" | "drop" | "keep".
    /// "tokenize" replaces the identifier with a stable per-column token so log
    /// lines remain correlatable without leaking the column name. Consumed at
    /// startup alongside `gdpr_tags`.
    #[serde(default = "default_gdpr_identifier_mode")]
    pub gdpr_identifier_mode: String,
    /// Log full result sets for debugging. NEVER enable in production.
    #[serde(default)]
    pub superdebug_log_results: bool,
    /// Coalesce dashboard auth-SUCCESS audit events per principal.
    ///
    /// Within each window, at most ONE audit line is written per principal;
    /// subsequent hits increment the `sqe_dashboard_auth_success_total` counter
    /// but do NOT write a second audit line.  Set to 0 to disable dedup and
    /// audit every request (restores pre-coalesce behavior).
    ///
    /// Default: 300 seconds.
    #[serde(default = "default_dashboard_access_audit_window_secs")]
    pub dashboard_access_audit_window_secs: u64,
    /// Bound on the in-process audit writer queue. Default: 10_000. When the
    /// queue is full, events are dropped and `sqe_audit_events_dropped_total`
    /// is incremented rather than growing unbounded.
    #[serde(default = "default_audit_queue_capacity")]
    pub queue_capacity: usize,
    /// `"open"` (default): drop events when the writer cannot keep up.
    /// `"closed"`: `AuditLogger::is_writable()` becomes false and QueryHandler
    /// refuses new statements until a subsequent enqueue succeeds.
    #[serde(default = "default_audit_fail_mode")]
    pub fail_mode: String,
    /// Rotate the audit file once it reaches this many bytes. It is renamed
    /// to `<audit_log_path>.<generation>` (the OCSF file rotates with it)
    /// and the hash chain continues into the new file. Default: 256 MiB.
    /// 0 never rotates.
    #[serde(default = "default_audit_max_file_bytes")]
    pub max_file_bytes: u64,
    /// Rotated files to keep; the oldest past this count are deleted.
    /// 0 (default) keeps every rotated file.
    #[serde(default)]
    pub max_files: usize,
    /// Free space to keep on the audit volume. Below it, the oldest rotated
    /// files are deleted (never the newest), and the deletion is written
    /// into the chain. Default: 1 GiB. 0 never deletes for space.
    #[serde(default = "default_audit_min_free_bytes")]
    pub min_free_bytes: u64,
    /// Leave the SQL text out of every audit record. The query hash, the
    /// statement type and the text's byte length (`text_len`) stay, so the
    /// log still correlates repeated statements. Default: false.
    #[serde(default)]
    pub omit_query_text: bool,
    /// Leave the actor's email and roles out of every audit record. The
    /// username and OIDC subject stay. Default: false.
    #[serde(default)]
    pub omit_actor_identity: bool,
}

fn default_audit_format() -> String {
    "native".to_string()
}

fn default_gdpr_identifier_mode() -> String {
    "tokenize".to_string()
}

fn default_dashboard_access_audit_window_secs() -> u64 {
    300
}

fn default_audit_queue_capacity() -> usize {
    10_000
}

fn default_audit_fail_mode() -> String {
    "open".to_string()
}

fn default_audit_max_file_bytes() -> u64 {
    256 * 1024 * 1024
}

fn default_audit_min_free_bytes() -> u64 {
    1024 * 1024 * 1024
}

impl Default for AuditConfig {
    fn default() -> Self {
        Self {
            format: default_audit_format(),
            gdpr_tags: Vec::new(),
            gdpr_identifier_mode: default_gdpr_identifier_mode(),
            superdebug_log_results: false,
            dashboard_access_audit_window_secs: default_dashboard_access_audit_window_secs(),
            queue_capacity: default_audit_queue_capacity(),
            fail_mode: default_audit_fail_mode(),
            max_file_bytes: default_audit_max_file_bytes(),
            max_files: 0,
            min_free_bytes: default_audit_min_free_bytes(),
            omit_query_text: false,
            omit_actor_identity: false,
        }
    }
}

/// OTLP audit export configuration. Nested under `[metrics.audit_export]` in
/// config files and via `SQE_METRICS__AUDIT_EXPORT__*` env overrides.
///
/// Disabled by default (`enabled = false`) to preserve existing behavior.
/// When enabled, audit events are spooled to `spool_path` and flushed to the
/// configured OTLP endpoint in batches.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AuditExportConfig {
    /// Enable the OTLP audit exporter. Default: false.
    #[serde(default)]
    pub enabled: bool,
    /// Export target. Currently only "otlp" is supported. Default: "otlp".
    #[serde(default = "default_export_target")]
    pub target: String,
    /// OTLP endpoint URL for audit log export (e.g. "http://collector:4317").
    #[serde(default)]
    pub otlp_endpoint: String,
    /// Path for the on-disk spool used to buffer events before export.
    #[serde(default)]
    pub spool_path: String,
    /// Maximum number of events per export batch. Default: 512.
    #[serde(default = "default_export_batch_max")]
    pub batch_max: usize,
    /// Flush interval in milliseconds. Default: 2000.
    #[serde(default = "default_export_flush_ms")]
    pub flush_interval_ms: u64,
    /// Hard cap on the export spool in bytes. Past it the shipper drops
    /// shipped records, then the oldest unshipped ones, down to half the cap.
    /// Queries are never blocked. Default: 1 GiB.
    #[serde(default = "default_export_max_spool")]
    pub max_spool_bytes: u64,
    /// Where to start replaying the spool on restart: "now" skips historical
    /// events; "beginning" replays from the oldest spooled event. Default: "now".
    #[serde(default = "default_export_start_at")]
    pub start_at: String,
}

fn default_export_target() -> String {
    "otlp".into()
}
fn default_export_batch_max() -> usize {
    512
}
fn default_export_flush_ms() -> u64 {
    2000
}
fn default_export_max_spool() -> u64 {
    1_073_741_824
}
fn default_export_start_at() -> String {
    "now".into()
}

impl Default for AuditExportConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            target: default_export_target(),
            otlp_endpoint: String::new(),
            spool_path: String::new(),
            batch_max: default_export_batch_max(),
            flush_interval_ms: default_export_flush_ms(),
            max_spool_bytes: default_export_max_spool(),
            start_at: default_export_start_at(),
        }
    }
}

#[derive(Debug, Deserialize, Clone)]
pub struct MetricsConfig {
    #[serde(default = "default_prometheus_port")]
    pub prometheus_port: u16,
    #[serde(default)]
    pub otlp_endpoint: String,
    /// Trace-only OTLP/gRPC endpoint. `otlp_endpoint` remains the legacy
    /// all-signals option for deployments with trace, metric, and log pipelines.
    #[serde(default)]
    pub traces_otlp_endpoint: String,
    #[serde(default)]
    pub audit_log_path: String,
    /// OTel trace sampling rate (0.0 to 1.0). Default: 0.01 (1%).
    /// Set to 1.0 to trace all queries (expensive). Set to 0.0 to disable tracing.
    #[serde(default = "default_trace_sample_rate")]
    pub trace_sample_rate: f64,
    #[serde(default)]
    pub openlineage: OpenLineageConfig,
    /// Serve the read-only web UI (HTML dashboard + /api/v1/queries* endpoints)
    /// on the internal health port (metrics_port + 1). Default OFF (WEB-01):
    /// the server binds `0.0.0.0` and the UI has NO authentication, so it must
    /// not be enabled implicitly. When `true`, the coordinator emits a startup
    /// WARN. Leave off to keep only /healthz, /readyz, /api/v1/status.
    #[serde(default)]
    pub web_ui: bool,
    /// Audit-log format and GDPR knobs. See `AuditConfig` for field docs.
    #[serde(default)]
    pub audit: AuditConfig,
    /// OTLP audit export configuration. See `AuditExportConfig` for field docs.
    #[serde(default)]
    pub audit_export: AuditExportConfig,
}

fn default_trace_sample_rate() -> f64 {
    0.01
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            prometheus_port: 9090,
            otlp_endpoint: String::new(),
            traces_otlp_endpoint: String::new(),
            audit_log_path: String::new(),
            trace_sample_rate: default_trace_sample_rate(),
            openlineage: OpenLineageConfig::default(),
            web_ui: false,
            audit: AuditConfig::default(),
            audit_export: AuditExportConfig::default(),
        }
    }
}

/// OpenLineage emitter configuration.
///
/// Controls whether SQE emits OpenLineage events for executed statements
/// and where those events are delivered (file sink, HTTP endpoint, or both).
#[derive(Clone, Deserialize, Serialize)]
pub struct OpenLineageConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_ol_job_namespace")]
    pub job_namespace: String,
    #[serde(default)]
    pub producer: String,
    #[serde(default)]
    pub emit_selects: bool,
    #[serde(default)]
    pub file_path: String,
    #[serde(default)]
    pub http_endpoint: String,
    #[serde(default = "default_ol_auth_mode")]
    pub auth_mode: String,
    #[serde(default)]
    pub api_key: String,
    #[serde(default = "default_ol_http_timeout")]
    pub http_timeout_ms: u64,
    #[serde(default = "default_ol_http_retry")]
    pub http_retry_attempts: u32,
    #[serde(default)]
    pub spool_path: String,
    #[serde(default = "default_ol_spool_cap")]
    pub spool_max_bytes: u64,
    #[serde(default = "default_ol_replay_secs")]
    pub replay_interval_secs: u64,
    #[serde(default = "default_ol_channel_cap")]
    pub channel_capacity: usize,
}

impl Default for OpenLineageConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            job_namespace: default_ol_job_namespace(),
            producer: String::new(),
            emit_selects: false,
            file_path: String::new(),
            http_endpoint: String::new(),
            auth_mode: default_ol_auth_mode(),
            api_key: String::new(),
            http_timeout_ms: default_ol_http_timeout(),
            http_retry_attempts: default_ol_http_retry(),
            spool_path: String::new(),
            spool_max_bytes: default_ol_spool_cap(),
            replay_interval_secs: default_ol_replay_secs(),
            channel_capacity: default_ol_channel_cap(),
        }
    }
}

// Hand-written Debug so `api_key` (an OpenLineage HTTP-sink bearer credential,
// reachable via `MetricsConfig`'s derived Debug) is never printed by `{:?}`
// (CORE-01). `Serialize` is retained for config round-tripping.
impl std::fmt::Debug for OpenLineageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OpenLineageConfig")
            .field("enabled", &self.enabled)
            .field("job_namespace", &self.job_namespace)
            .field("producer", &self.producer)
            .field("emit_selects", &self.emit_selects)
            .field("file_path", &self.file_path)
            .field("http_endpoint", &self.http_endpoint)
            .field("auth_mode", &self.auth_mode)
            .field(
                "api_key",
                if self.api_key.is_empty() {
                    &"<empty>"
                } else {
                    &"[REDACTED]"
                },
            )
            .field("http_timeout_ms", &self.http_timeout_ms)
            .field("http_retry_attempts", &self.http_retry_attempts)
            .field("spool_path", &self.spool_path)
            .field("spool_max_bytes", &self.spool_max_bytes)
            .field("replay_interval_secs", &self.replay_interval_secs)
            .field("channel_capacity", &self.channel_capacity)
            .finish()
    }
}

impl OpenLineageConfig {
    /// Validate that the OpenLineage configuration is internally consistent.
    ///
    /// Rules:
    /// - When enabled, at least one sink (file_path or http_endpoint) must be set.
    /// - Only `none` and `bearer` are supported; `bearer` requires `api_key`.
    /// - `spool_path` only makes sense when `http_endpoint` is set (the spool
    ///   buffers events that fail to deliver over HTTP).
    /// - When enabled, `spool_max_bytes` must be at least 1 MiB so the spool
    ///   has room for at least a few events.
    pub fn validate(&self) -> Result<(), String> {
        if self.enabled && self.file_path.is_empty() && self.http_endpoint.is_empty() {
            return Err(
                "openlineage.enabled requires at least one of file_path or http_endpoint".into(),
            );
        }
        match self.auth_mode.as_str() {
            "none" | "bearer" => {}
            "user_token" => return Err("openlineage.auth_mode = \"user_token\" is unsupported: user session tokens must not be forwarded to lineage collectors; use none or bearer with a dedicated collector api_key".into()),
            _ => return Err("openlineage.auth_mode must be none or bearer".into()),
        }
        if self.auth_mode == "bearer" && self.api_key.trim().is_empty() {
            return Err("openlineage.auth_mode = \"bearer\" requires api_key to be set".into());
        }
        if !self.spool_path.is_empty() && self.http_endpoint.is_empty() {
            return Err("openlineage.spool_path requires http_endpoint to be set".into());
        }
        if self.enabled && self.spool_max_bytes < 1024 * 1024 {
            return Err("openlineage.spool_max_bytes must be at least 1 MiB".into());
        }
        Ok(())
    }
}

fn default_ol_job_namespace() -> String {
    "sqe".into()
}
fn default_ol_auth_mode() -> String {
    "none".into()
}
fn default_ol_http_timeout() -> u64 {
    5000
}
fn default_ol_http_retry() -> u32 {
    1
}
fn default_ol_spool_cap() -> u64 {
    100 * 1024 * 1024
}
fn default_ol_replay_secs() -> u64 {
    30
}
fn default_ol_channel_cap() -> usize {
    10_000
}

#[derive(Debug, Deserialize, Clone)]
pub struct RateLimitConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_per_user_rpm")]
    pub per_user_queries_per_minute: u32,
    #[serde(default = "default_global_rpm")]
    pub global_queries_per_minute: u32,
    /// Pre-auth rate limit on handshake attempts, keyed by (peer-ip,
    /// username). Defaults to 10 attempts per minute, enough for a
    /// human to fat-finger a password a few times, low enough to make
    /// credential stuffing impractical against the upstream IdP.
    #[serde(default = "default_auth_rpm")]
    pub auth_attempts_per_minute: u32,
    /// How many credential presentations one (peer-ip, principal) may make
    /// at once before the per-minute rate applies. An MCP client fans a
    /// dozen metadata calls out in one second, each carrying the same
    /// bearer; a burst below that denies a legitimate agent on its first
    /// question. Defaults to 20. The sustained rate is unchanged.
    #[serde(default = "default_auth_burst")]
    pub auth_burst: u32,
    /// Pre-auth rate limit on metadata browse paths (Flight catalog,
    /// schemas, tables, prepared-statement schema lookup). Each call
    /// triggers a Polaris fan-out and was previously uncapped.
    /// Defaults to 120 per minute per user.
    #[serde(default = "default_metadata_rpm")]
    pub metadata_per_user_per_minute: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            per_user_queries_per_minute: default_per_user_rpm(),
            global_queries_per_minute: default_global_rpm(),
            auth_attempts_per_minute: default_auth_rpm(),
            auth_burst: default_auth_burst(),
            metadata_per_user_per_minute: default_metadata_rpm(),
        }
    }
}

/// Security policy applied to wire-protocol surfaces.
///
/// Currently covers the trusted-proxy allowlist used when extracting
/// the client IP for audit logs and pre-auth rate limiting. Issue #74.
#[derive(Debug, Deserialize, Clone, Default)]
pub struct SecurityConfig {
    /// IP literals of upstream proxies that are allowed to set
    /// `x-forwarded-for`. When the request's peer address is in this
    /// list, the rightmost untrusted hop from `x-forwarded-for` is
    /// recorded as the client IP. Otherwise the peer address is used
    /// directly and `x-forwarded-for` is ignored. Empty (the default)
    /// means no proxy is trusted, audit IPs always come from the peer.
    ///
    /// Each entry is an IPv4/IPv6 address or a CIDR range
    /// (`"10.42.0.0/16"`, `"fd00::/8"`), so an ingress whose pod IPs change
    /// can be trusted by its range. Hostnames are not resolved; an entry
    /// that is neither an address nor a range fails config validation.
    ///
    /// Trusting a range lets every peer in it set `x-forwarded-for` (the
    /// audited client IP) and, on the Trino HTTP listener,
    /// `x-forwarded-proto` / `-host` / `-port`. Keep it as narrow as the
    /// ingress allows.
    #[serde(default)]
    pub trusted_proxies: Vec<String>,
    /// Opt-in escape hatch for the TLS-on-the-wire requirement. Leaving this
    /// `false` (the default) makes the engine refuse to start when distributed
    /// mode targets a non-loopback peer without TLS configured. Setting it
    /// `true` is visible in config diffs and acknowledges that user bearer
    /// tokens, the worker secret, and vended S3 credentials travel in
    /// cleartext and can be captured and replayed by an on-path observer.
    #[serde(default)]
    pub allow_insecure_transport: bool,
    /// Opt-in escape hatch for the client-facing plaintext listeners (Trino
    /// HTTP, Quack without `[coordinator.tls]`, MCP without TLS or on the web
    /// port). Leaving this `false` (the default) makes `production_mode`
    /// refuse to start with any of them enabled on a non-loopback address,
    /// because user passwords and bearer tokens would cross it in cleartext.
    /// Set `true` only when a TLS-terminating proxy or ingress is the sole
    /// route to those ports; the choice is then visible in config diffs.
    #[serde(default)]
    pub allow_plaintext_behind_tls_proxy: bool,
    /// Opt-in escape hatch for the shared-service-identity auth mode (SEC-03).
    /// The config-held `client_credentials` auth provider obtains one bearer
    /// token from server-baked credentials and hands the SAME token to every
    /// connection, so Polaris/S3 see one identity for all users and per-user
    /// authorization at the data layer is lost. Leaving this `false` (the
    /// default) makes `production_mode` refuse to start with such a provider,
    /// steering multi-tenant deployments toward `oidc_password` (per-user) or
    /// `client_credentials_passthrough` (per-connection service principal).
    /// Set `true` only for a deliberate single-service deployment where every
    /// caller legitimately shares one identity; the choice is then visible in
    /// config diffs.
    #[serde(default)]
    pub allow_shared_service_identity: bool,
    /// Opt-in escape hatch for Ranger `MASK_HASH` without `policy.mask_key`
    /// (issue #402). Leaving this `false` (the default) makes
    /// `production_mode` refuse to start when `policy.engine = ranger` and
    /// `policy.mask_key` is empty, because Hash then falls back to unsalted
    /// SHA-256 (rainbow-tableable on SSN/phone/small enums). Set `true` only
    /// to acknowledge unsalted hashes; the choice is then visible in config
    /// diffs. Dev (non-production) still WARNs and starts.
    #[serde(default)]
    pub allow_unkeyed_hash_masks: bool,
    /// Opt-in escape hatch for `policy.engine = passthrough` (or the
    /// empty, non-persistent `in_memory` test store) under
    /// `production_mode` (architecture review 212, issue #565). Passthrough
    /// enforces nothing: every user sees every row and column the catalog
    /// lets them read, with no row filters, masks or column restrictions.
    /// Leaving this `false` (the default) makes `production_mode` refuse to
    /// start without a real policy engine (`ranger`). Set `true` only for a deployment that deliberately relies on
    /// catalog-level authorization alone; the choice is then visible in
    /// config diffs, and startup still logs the disabled enforcement.
    #[serde(default)]
    pub allow_no_policy_engine: bool,
    /// Opt-in escape hatch for `access_control.backend = none` under
    /// `production_mode` (architecture review 212, issue #565). Without a
    /// grant backend `GRANT` / `REVOKE` are rejected at execution and
    /// privileges can only be managed outside SQE. Set `true` when that is
    /// the intended operating model; the choice is then visible in config
    /// diffs.
    #[serde(default)]
    pub allow_no_grant_backend: bool,
    /// Opt-in escape hatch for Ranger without `policy.ranger.project-tags`
    /// (issue #397). Leaving this `false` (the default) makes
    /// `production_mode` refuse to start when `policy.engine = ranger` and
    /// `project-tags` is off: `SET TAG` would write Iceberg properties that
    /// Spark/Kyuubi cannot see, so Spark returns raw columns SQE masks.
    /// Mixed SQE+Spark must set `policy.ranger.project-tags = true`. Set
    /// this true only for SQE-only Ranger deploys that never talk to Spark.
    #[serde(default)]
    pub allow_unprojected_tags: bool,
    /// Opt-in escape hatch for Ranger without a group claim (issue #899).
    /// Ranger policies grant and mask by group; a session with no groups
    /// matches no group item, so every group grant is silently dead and the
    /// user sees only what user-level items give them. `production_mode`
    /// therefore refuses `policy.engine = ranger` when an OIDC password or
    /// bearer-token provider has an empty `groups_claim`, or when
    /// `auth.providers` is empty (the legacy `[auth]` block never reads
    /// groups). Set this true only when every Ranger item names users.
    #[serde(default)]
    pub allow_tokens_without_groups: bool,
}

impl SecurityConfig {
    /// Choose the client IP given the directly-observed peer address
    /// and the `x-forwarded-for` header value (if any). When `peer` is
    /// in `trusted_proxies`, the rightmost untrusted hop from the
    /// header chain is returned; otherwise `peer` itself is returned.
    ///
    /// The "rightmost untrusted hop" rule walks the chain right-to-left
    /// and skips IPs that are themselves in the trusted_proxies list,
    /// stopping at the first untrusted address. This survives chains of
    /// known proxies that prepend to one another.
    pub fn resolve_client_ip(&self, peer: Option<&str>, forwarded_for: Option<&str>) -> String {
        let peer = peer.unwrap_or("unknown");
        if !self.is_trusted_proxy(peer) {
            return peer.to_string();
        }
        let chain = match forwarded_for {
            Some(v) if !v.trim().is_empty() => v,
            _ => return peer.to_string(),
        };
        // Walk right to left, skipping known trusted proxies.
        let hops: Vec<&str> = chain.split(',').map(str::trim).collect();
        for hop in hops.iter().rev() {
            if strip_port(hop).is_empty() {
                continue;
            }
            if !self.is_trusted_proxy(hop) {
                return hop.to_string();
            }
        }
        peer.to_string()
    }
}

impl SecurityConfig {
    /// Is `addr` (an IP, optionally `ip:port` or `[ipv6]:port`) one of
    /// `trusted_proxies`, as an exact address or inside a CIDR range? The
    /// single matcher behind every surface that honours forwarded headers:
    /// Flight SQL, the web/health router, the Quack server and the Trino HTTP
    /// listener. Entries that do not parse never match (config validation
    /// rejects them at load).
    pub fn is_trusted_proxy(&self, addr: &str) -> bool {
        if self.trusted_proxies.is_empty() {
            return false;
        }
        let Ok(ip) = strip_port(addr).parse::<std::net::IpAddr>() else {
            return false;
        };
        self.trusted_proxies
            .iter()
            .any(|entry| TrustedProxy::parse(entry).is_ok_and(|proxy| proxy.contains(ip)))
    }
}

/// Split a `public_base_url` into `(scheme, authority)`, normalised: lower
/// case, no trailing slash. Only `http` / `https` with a host and no path,
/// query or credentials are accepted.
pub fn parse_public_base_url(url: &str) -> Result<(String, String), String> {
    let url = url.trim().trim_end_matches('/');
    let (scheme, authority) = url
        .split_once("://")
        .ok_or_else(|| format!("`{url}` is not an absolute URL"))?;
    let scheme = scheme.to_ascii_lowercase();
    if scheme != "http" && scheme != "https" {
        return Err(format!("`{url}`: scheme must be http or https"));
    }
    if authority.is_empty() || authority.contains(['/', '?', '#', '@']) {
        return Err(format!("`{url}`: expected scheme://host[:port] with no path"));
    }
    Ok((scheme, authority.to_ascii_lowercase()))
}

/// One `[security] trusted_proxies` entry: an address (a /32 or /128) or a
/// CIDR range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrustedProxy {
    network: std::net::IpAddr,
    prefix_len: u8,
}

impl TrustedProxy {
    /// Parse `"10.0.0.1"`, `"10.42.0.0/16"`, `"::1"`, `"[fd00::1]"` or
    /// `"fd00::/8"`. Host bits below the prefix are ignored.
    pub fn parse(entry: &str) -> Result<Self, String> {
        let entry = entry.trim();
        let (addr, prefix) = match entry.split_once('/') {
            Some((addr, prefix)) => (addr, Some(prefix)),
            None => (entry, None),
        };
        let addr = addr.trim();
        let addr = addr
            .strip_prefix('[')
            .and_then(|a| a.strip_suffix(']'))
            .unwrap_or(addr);
        let network: std::net::IpAddr = addr
            .parse()
            .map_err(|_| format!("`{entry}` is not an IP address or CIDR range"))?;
        let max = if network.is_ipv4() { 32 } else { 128 };
        let prefix_len = match prefix {
            None => max,
            Some(p) => p
                .trim()
                .parse::<u8>()
                .ok()
                .filter(|len| *len <= max)
                .ok_or_else(|| format!("`{entry}`: prefix length must be 0-{max}"))?,
        };
        Ok(Self { network, prefix_len })
    }

    /// Does the range contain `ip`? An IPv4-mapped IPv6 peer
    /// (`::ffff:10.0.0.1`, what a dual-stack listener reports) matches IPv4
    /// entries.
    pub fn contains(&self, ip: std::net::IpAddr) -> bool {
        use std::net::IpAddr;
        let ip = match ip {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
            v4 => v4,
        };
        match (self.network, ip) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let mask = u32::MAX.checked_shl(32 - u32::from(self.prefix_len)).unwrap_or(0);
                u32::from(net) & mask == u32::from(ip) & mask
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let mask = u128::MAX.checked_shl(128 - u32::from(self.prefix_len)).unwrap_or(0);
                u128::from(net) & mask == u128::from(ip) & mask
            }
            _ => false,
        }
    }
}

/// Strip the `:port` suffix from a peer-address-like string for
/// allowlist comparison. IPv4 is `host:port`; IPv6 is `[host]:port`.
///
/// Public so wire-protocol surfaces can derive a port-stable rate-limit
/// key from a resolved client IP: the source port is ephemeral, so a key
/// that kept it would hand every new TCP connection a fresh bucket and
/// defeat per-IP limiting entirely.
pub fn strip_port(s: &str) -> &str {
    let s = s.trim();
    if let Some(rest) = s.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return &rest[..end];
        }
    }
    match s.rfind(':') {
        // IPv6 without brackets contains multiple colons; treat the
        // whole thing as the host.
        Some(idx) if !s[..idx].contains(':') => &s[..idx],
        _ => s,
    }
}

/// Returns `true` when `host` is a loopback address or the `localhost`
/// hostname. Used to decide whether distributed peers stay on the local
/// machine (plaintext is fine) or reach over a network (TLS required).
///
/// A bare IP literal is parsed and checked with `IpAddr::is_loopback`
/// (covers 127.0.0.0/8 and `::1`). Anything that is not a parseable IP is
/// compared case-insensitively against `localhost`; all other hostnames are
/// treated as non-loopback because we cannot resolve them safely at config
/// time.
fn host_is_loopback(host: &str) -> bool {
    let host = host.trim();
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    // Strip IPv6 brackets if present (e.g. "[::1]").
    let bare = host
        .strip_prefix('[')
        .and_then(|r| r.strip_suffix(']'))
        .unwrap_or(host);
    matches!(bare.parse::<std::net::IpAddr>(), Ok(ip) if ip.is_loopback())
}

/// Parse a URL-shaped string and return `true` when its host is a loopback
/// address or `localhost`. A URL that does not parse, or has no host, is
/// treated as NON-loopback (fail safe: assume it reaches the network).
fn url_host_is_loopback(url: &str) -> bool {
    match url::Url::parse(url) {
        Ok(parsed) => match parsed.host_str() {
            Some(h) => host_is_loopback(h),
            None => false,
        },
        Err(_) => false,
    }
}

/// Returns `true` when distributed mode reaches at least one NON-loopback
/// peer. Used by transport validation: a coordinator with non-loopback
/// `worker_urls`, or a worker with a non-loopback `coordinator_url`, is
/// talking over a network and must use TLS unless the operator opts out.
fn distributed_reaches_network(config: &SqeConfig) -> bool {
    let worker_to_coordinator = !config.worker.coordinator_url.is_empty()
        && !url_host_is_loopback(&config.worker.coordinator_url);
    let coordinator_to_workers = config
        .coordinator
        .worker_urls
        .iter()
        .any(|u| !url_host_is_loopback(u));
    worker_to_coordinator || coordinator_to_workers
}

#[derive(Debug, Deserialize, Clone)]
pub struct SessionConfig {
    /// Idle timeout in seconds. Sessions with no activity for this duration are expired.
    #[serde(default = "default_idle_timeout")]
    pub idle_timeout_secs: u64,
    /// Absolute timeout in seconds. Sessions older than this are expired regardless of activity.
    #[serde(default = "default_absolute_timeout")]
    pub absolute_timeout_secs: u64,
    /// Session persistence backend. Options: "memory" (default), "file".
    /// "memory" = in-process only (lost on restart).
    /// "file" = periodic snapshot to disk (survives restart, best-effort).
    #[serde(default = "default_session_persistence")]
    pub persistence: String,
    /// Path for file-based session persistence. Default: "/tmp/sqe-sessions.json"
    #[serde(default = "default_session_persistence_path")]
    pub persistence_path: String,
    /// Optional path for a CREATE SECRET snapshot (plaintext JSON, mode 0600).
    /// Empty (default) keeps the store memory-only. Issue #409.
    #[serde(default)]
    pub secrets_path: String,
    /// How often to snapshot sessions to disk (seconds). Default: 60.
    #[serde(default = "default_session_snapshot_interval")]
    pub snapshot_interval_secs: u64,
    /// How often the session-expiry sweeper runs (seconds). Default: 60.
    #[serde(default = "default_session_expiry_sweep_interval")]
    pub expiry_sweep_interval_secs: u64,
    /// Signed catalog scope for one OAuth client (#908). Off when absent.
    #[serde(default)]
    pub catalog_scope: Option<CatalogScopeConfig>,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            idle_timeout_secs: default_idle_timeout(),
            absolute_timeout_secs: default_absolute_timeout(),
            persistence: default_session_persistence(),
            persistence_path: default_session_persistence_path(),
            secrets_path: String::new(),
            snapshot_interval_secs: default_session_snapshot_interval(),
            expiry_sweep_interval_secs: default_session_expiry_sweep_interval(),
            catalog_scope: None,
        }
    }
}

/// Advisory / active auto-compaction maintenance subsystem config
/// (Phase 4a: `[maintenance]`). Gates the entire subsystem: `mode = "off"`
/// (the default) means the maintenance service principal is never
/// constructed and no scheduler task is spawned. `mode` beyond `"off"`
/// requires a `[maintenance.principal]` block (enforced in `validate()`);
/// the maintenance principal is structurally never added to the
/// interactive auth chain (`AuthConfig::providers`), only ever constructed
/// from this dedicated block.
#[derive(Debug, Clone, Deserialize)]
pub struct MaintenanceConfig {
    #[serde(default)]
    pub mode: MaintenanceMode,
    /// Floor for `CALL system.remove_orphan_files(older_than => ...)`, in
    /// seconds: a cutoff newer than `now - orphan_min_age_secs` is refused,
    /// so a wrong timestamp from a client cannot delete the files of a
    /// commit still in flight. Default: one day. Applies to every caller,
    /// admins included; a dry run is not subject to it.
    #[serde(default = "default_orphan_min_age_secs")]
    pub orphan_min_age_secs: u64,
    /// Dedicated service-principal credentials for the maintenance
    /// scheduler. `None` (the default) means advisory/active mode cannot
    /// run; see `validate()`. Never read by the interactive auth chain.
    #[serde(default)]
    pub principal: Option<MaintenancePrincipalConfig>,
    #[serde(default)]
    pub scheduler: MaintenanceSchedulerConfig,
    #[serde(default)]
    pub compaction: MaintenanceCompactionConfig,
    #[serde(default)]
    pub distribution: MaintenanceDistributionConfig,
}

fn default_orphan_min_age_secs() -> u64 {
    24 * 60 * 60
}

impl Default for MaintenanceConfig {
    fn default() -> Self {
        Self {
            mode: MaintenanceMode::default(),
            orphan_min_age_secs: default_orphan_min_age_secs(),
            principal: None,
            scheduler: MaintenanceSchedulerConfig::default(),
            compaction: MaintenanceCompactionConfig::default(),
            distribution: MaintenanceDistributionConfig::default(),
        }
    }
}

/// Gate for the maintenance subsystem. `Off` (default) constructs no
/// principal and spawns no scheduler task. `Advisory` reports compaction
/// debt without mutating any table. `Active` runs real compaction jobs
/// (Phase 4b+).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MaintenanceMode {
    #[default]
    Off,
    Advisory,
    Active,
}

/// Dedicated OAuth2/OIDC client_credentials (M2M) principal used solely by
/// the maintenance scheduler. Modeled separately from `AuthProviderConfig`
/// on purpose: this block is never consulted by `build_auth_chain`, so the
/// interactive query path cannot accidentally authenticate as this
/// principal.
#[derive(Debug, Clone, Deserialize)]
pub struct MaintenancePrincipalConfig {
    /// OAuth2 token endpoint for the client_credentials grant.
    #[serde(default)]
    pub token_endpoint: String,
    #[serde(default)]
    pub client_id: String,
    /// OAuth2 client_secret. `SecretString` renders `<set>`/`<unset>` in
    /// `Debug`, has no `Serialize` impl (so a config-dump path cannot
    /// round-trip the raw value even by accident), and zeroizes on drop.
    /// This principal authenticates a write-capable service identity, so
    /// it gets the same treatment as every other credential in the config
    /// (`auth.client_secret`, `coordinator.worker_secret`), not the lighter
    /// `String`-plus-hand-redacted-Debug treatment used for HTTP-sink keys
    /// like `OpenLineageConfig::api_key`.
    #[serde(default)]
    pub client_secret: SecretString,
    /// Optional OAuth `scope` sent with the client_credentials grant
    /// (e.g. a Polaris `PRINCIPAL_ROLE:...` scope).
    #[serde(default)]
    pub scope: Option<String>,
    /// Audit display identity for events emitted by this principal.
    #[serde(default)]
    pub user_id: String,
    #[serde(default)]
    pub roles: Vec<String>,
    /// Pre-emptively refresh the M2M token this many seconds before
    /// expiry. Default: 60.
    #[serde(default = "default_maintenance_refresh_skew_secs")]
    pub refresh_skew_secs: u64,
}

impl Default for MaintenancePrincipalConfig {
    fn default() -> Self {
        Self {
            token_endpoint: String::new(),
            client_id: String::new(),
            client_secret: SecretString::default(),
            scope: None,
            user_id: String::new(),
            roles: Vec::new(),
            refresh_skew_secs: default_maintenance_refresh_skew_secs(),
        }
    }
}

/// How the in-process maintenance scheduler loop is driven.
#[derive(Debug, Clone, Deserialize)]
pub struct MaintenanceSchedulerConfig {
    /// Run the scheduler tick loop in-process. `false` (default) suits
    /// external-trigger deployments (e.g. a Kubernetes CronJob calling a
    /// maintenance RPC/procedure instead).
    #[serde(default)]
    pub enabled: bool,
    /// How often the scheduler loop wakes up to evaluate due tables
    /// (seconds). Feeds `tokio::time::interval`, which panics on zero;
    /// `validate()` rejects zero.
    #[serde(default = "default_maintenance_tick_secs")]
    pub tick_secs: u64,
    /// Global default cron-style schedule for per-table jobs. Per-table
    /// `sqe.maintenance.compaction.schedule` overrides this. Evaluated in
    /// UTC, not the host's local timezone.
    #[serde(default = "default_maintenance_schedule")]
    pub schedule: String,
    /// Deterministic per-table jitter window (seconds) so many tables due
    /// at once do not all fire in the same tick.
    #[serde(default = "default_maintenance_jitter_secs")]
    pub jitter_secs: u64,
    /// How many per-table maintenance jobs one coordinator runs at the same
    /// time. The scheduler tick hands every due table to a bounded
    /// `JoinSet` and returns immediately, so this is the only thing keeping
    /// a slow rewrite from being run alongside every other due table's.
    /// Default `1` = the historical behaviour (one table's job at a time,
    /// the rest queued), just without a long job blocking the tick loop.
    #[serde(default = "default_maintenance_max_concurrent_jobs")]
    pub max_concurrent_jobs: usize,
    /// How many ticks a discovered table's properties stay cached before the
    /// scheduler re-reads them with `load_table`. Discovery lists every
    /// namespace/table every tick (that is the change signal: a newly listed
    /// table is loaded immediately, a table that disappears is evicted), but
    /// only tables whose cache entry is this many ticks old are re-loaded.
    /// Default `5`; `0` is treated as `1` (re-load every tick, the pre-cache
    /// behaviour).
    #[serde(default = "default_maintenance_discovery_cache_ticks")]
    pub discovery_cache_ticks: u64,
    /// Double-fire guard for multi-coordinator deployments. `catalog`
    /// (default) claims a lease in the Iceberg state table; `none` runs
    /// with no lease and requires `single_scheduler_acknowledged = true`;
    /// `kubernetes` uses a K8s Lease object (later phase).
    #[serde(default)]
    pub lease: LeaseMode,
    /// Lease TTL in seconds. Feeds `tokio::time::interval`-driven renewal;
    /// `validate()` rejects zero.
    #[serde(default = "default_maintenance_lease_ttl_secs")]
    pub lease_ttl_secs: u64,
    /// Fully-qualified Iceberg table (`ns.table`) that stores job history,
    /// last-run state, and (later) the lease. Operator-created; the
    /// scheduler degrades to warn-and-skip if it is absent.
    #[serde(default = "default_maintenance_state_table")]
    pub state_table: String,
    /// Explicit operator opt-out of the lease when `enabled = true` and
    /// `lease = "none"`. Required `true` in that combination; otherwise
    /// `validate()` rejects the config (running an unleased scheduler
    /// against more than one coordinator can double-fire compaction jobs).
    #[serde(default)]
    pub single_scheduler_acknowledged: bool,
}

impl Default for MaintenanceSchedulerConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            tick_secs: default_maintenance_tick_secs(),
            schedule: default_maintenance_schedule(),
            jitter_secs: default_maintenance_jitter_secs(),
            max_concurrent_jobs: default_maintenance_max_concurrent_jobs(),
            discovery_cache_ticks: default_maintenance_discovery_cache_ticks(),
            lease: LeaseMode::default(),
            lease_ttl_secs: default_maintenance_lease_ttl_secs(),
            state_table: default_maintenance_state_table(),
            single_scheduler_acknowledged: false,
        }
    }
}

/// Double-fire guard backend for the maintenance scheduler.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LeaseMode {
    /// No lease. Requires `single_scheduler_acknowledged = true`.
    None,
    /// Claim a lease row in the `sqe_system.maintenance_log` Iceberg table
    /// (default).
    #[default]
    Catalog,
    /// Use a Kubernetes `Lease` object (later phase).
    Kubernetes,
}

/// Compaction sizing/eligibility knobs shared by the advisory analyzer and
/// (later) the active rewrite planner.
#[derive(Debug, Clone, Deserialize)]
pub struct MaintenanceCompactionConfig {
    /// Target output file size in bytes. Default: 512 MiB.
    #[serde(default = "default_maintenance_target_file_size_bytes")]
    pub target_file_size_bytes: u64,
    #[serde(default = "default_maintenance_min_input_files")]
    pub min_input_files: usize,
    /// A file with at least this many associated position/equality delete
    /// files is "delete-heavy" and eligible for rewrite even if its data
    /// size alone would not warrant one.
    #[serde(default = "default_maintenance_delete_file_threshold")]
    pub delete_file_threshold: usize,
    /// A file whose deleted rows are at least this share of its rows (0 < r
    /// <= 1) is also delete-heavy. This is the trigger that works on V3
    /// tables: a data file there carries at most one deletion vector, so the
    /// delete-file count above never passes 1 however many rows are gone.
    /// Counted from position deletes scoped to the one file (every deletion
    /// vector, and V2 position delete files written for a single data file).
    /// `0.0`, the default, turns it off.
    #[serde(default)]
    pub delete_ratio_threshold: f64,
    /// Rewrite strategy: `"binpack"` (default), `"sort"`, or `"zorder"`.
    #[serde(default = "default_maintenance_strategy")]
    pub strategy: String,
}

impl Default for MaintenanceCompactionConfig {
    fn default() -> Self {
        Self {
            target_file_size_bytes: default_maintenance_target_file_size_bytes(),
            min_input_files: default_maintenance_min_input_files(),
            delete_file_threshold: default_maintenance_delete_file_threshold(),
            delete_ratio_threshold: 0.0,
            strategy: default_maintenance_strategy(),
        }
    }
}

/// Adaptive execution knobs: run local when alone, fan out to the worker
/// fleet when present.
#[derive(Debug, Clone, Deserialize)]
pub struct MaintenanceDistributionConfig {
    /// `"auto"` (default): coordinator-local when no fleet is present,
    /// fans out to workers when one is. `"local"` forces coordinator-only
    /// execution. `"require"` fails a job rather than run it locally.
    #[serde(default)]
    pub mode: DistributionMode,
    #[serde(default = "default_maintenance_min_workers")]
    pub min_workers: usize,
    #[serde(default = "default_maintenance_max_inflight_groups_per_worker")]
    pub max_inflight_groups_per_worker: usize,
    #[serde(default = "default_maintenance_group_attempts")]
    pub group_attempts: usize,
    /// Wall-clock bound on ONE `compact_file_group` dispatch attempt, from
    /// the moment the coordinator calls `do_action` to the moment it
    /// receives that group's terminal `Done` frame. This is the real
    /// end-to-end bound on a group: the worker computes the whole rewrite
    /// (read, delete-apply, re-encode) before it emits ANY frame, so nothing
    /// about a hung or slow-but-silent worker is visible until either this
    /// timeout fires or the worker finally responds. Size it for the
    /// slowest group you expect to dispatch, not for "how often should I
    /// expect a heartbeat" -- see `group_heartbeat_timeout_secs` below for
    /// why that is a different, narrower question.
    #[serde(default = "default_maintenance_group_timeout_secs")]
    pub group_timeout_secs: u64,
    /// Wall-clock bound between frames ONCE a worker has started responding
    /// to a dispatched group (i.e. after its first `Progress` heartbeat).
    /// Incremental progress reporting IS implemented: the worker's
    /// `compact_file_group` action streams a `Progress` frame every
    /// `PROGRESS_INTERVAL_BATCHES` record batches during the delete-applying
    /// read + rolling write (`sqe_worker::compaction`), so this field now
    /// bounds a mid-compute stall too, not just post-first-frame silence --
    /// a worker that goes quiet mid-scan produces no further frames and is
    /// caught here, on the same timer, rather than only at the coarser
    /// `group_timeout_secs` end-to-end bound above.
    #[serde(default = "default_maintenance_group_heartbeat_timeout_secs")]
    pub group_heartbeat_timeout_secs: u64,
    /// Opt-in (Phase 4d Task 3): commit successful groups in batches of
    /// `partial_progress_batch` instead of collecting every group and
    /// committing ONE all-or-nothing `RewriteFilesAction`. Default `false`:
    /// the job behaves exactly as before, one atomic commit, any failure
    /// commits nothing at all.
    ///
    /// When `true`, each batch after the first successful commit gets its
    /// own commit-conflict handling. Before every commit attempt, the
    /// coordinator reloads the table and checks whether a concurrent writer
    /// has landed a NEW position delete on one of THIS batch's own input
    /// files; if so, it RE-DISPATCHES the same groups against the reloaded
    /// snapshot (so the worker output actually reflects the delete) instead
    /// of committing what it already has. This check runs proactively, not
    /// only on a caught commit-conflict error, because the vendored
    /// `iceberg::transaction::Transaction::commit` silently reloads and
    /// replays a stale action when it finds one on its own, without ever
    /// surfacing an `Err` for a single, one-shot race -- recommitting the
    /// same worker-produced files unchanged in that case would resurrect
    /// rows a concurrent delete already removed. A retryable conflict this
    /// check did not preempt (an unrelated concurrent writer, or
    /// `Transaction::commit`'s own retry budget exhausted) is still retried
    /// the same way, up to 4 attempts with exponential backoff. Only once
    /// retries are exhausted (or the failure is not a conflict at all -- a
    /// stalled/undispatchable group, say) does the batch count as a
    /// TERMINAL failure. A terminal failure after one or more batches have
    /// already committed reports `status = "partial"` in
    /// `sqe_system.maintenance_log` instead of failing the whole job --
    /// see `commit_eligible_groups` / `commit_one_batch` in
    /// `sqe-coordinator` for the full argument. The very first batch's
    /// failure is not retried at this layer at all: it bubbles up and the
    /// OUTER `rewrite_data_files_distributed` retry loop re-plans and
    /// re-dispatches the whole job instead, exactly as it did before this
    /// field existed -- which is also why `partial_progress = false`
    /// (always exactly one batch) is untouched by the per-batch retry. That
    /// outer/first-batch path shares the same "`Transaction::commit` may
    /// silently absorb a single race" exposure and does not get the
    /// proactive position-delete check above; closing that gap needs the
    /// missing vendor-side `validateNoNewDeletesForDataFiles`-equivalent
    /// check.
    ///
    /// Trades a larger commit-conflict surface (N commits instead of 1,
    /// each independently racing concurrent writers) for incremental
    /// durability on very large tables where losing an entire multi-hour
    /// job to one late group failure is expensive. The per-batch retry
    /// above closes most of that gap for transient conflicts; only a
    /// genuinely terminal failure still surfaces as `partial`.
    #[serde(default)]
    pub partial_progress: bool,
    /// Number of eligible groups committed per `RewriteFilesAction` when
    /// `partial_progress` is `true`. Ignored when `partial_progress` is
    /// `false` (the whole job is always exactly one commit then). Must be
    /// `>= 1` when `partial_progress` is `true` (`validate()` rejects `0`).
    /// Default: `10`.
    #[serde(default = "default_maintenance_partial_progress_batch")]
    pub partial_progress_batch: usize,
}

impl Default for MaintenanceDistributionConfig {
    fn default() -> Self {
        Self {
            mode: DistributionMode::default(),
            min_workers: default_maintenance_min_workers(),
            max_inflight_groups_per_worker: default_maintenance_max_inflight_groups_per_worker(),
            group_attempts: default_maintenance_group_attempts(),
            group_timeout_secs: default_maintenance_group_timeout_secs(),
            group_heartbeat_timeout_secs: default_maintenance_group_heartbeat_timeout_secs(),
            partial_progress: false,
            partial_progress_batch: default_maintenance_partial_progress_batch(),
        }
    }
}

/// How a maintenance rewrite job picks between coordinator-local execution
/// and fanning groups out to the worker fleet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DistributionMode {
    /// Coordinator-local when no fleet is present, fans out when one is
    /// (default).
    #[default]
    Auto,
    /// Always run coordinator-local, even with a fleet present.
    Local,
    /// Always fan out; fail the job rather than run it locally.
    Require,
}

fn default_maintenance_refresh_skew_secs() -> u64 {
    60
}
fn default_maintenance_tick_secs() -> u64 {
    60
}
fn default_maintenance_schedule() -> String {
    "0 2 * * *".to_string()
}
fn default_maintenance_jitter_secs() -> u64 {
    900
}
fn default_maintenance_max_concurrent_jobs() -> usize {
    1
}
fn default_maintenance_discovery_cache_ticks() -> u64 {
    5
}
fn default_maintenance_lease_ttl_secs() -> u64 {
    300
}
fn default_maintenance_state_table() -> String {
    "sqe_system.maintenance_log".to_string()
}
fn default_maintenance_target_file_size_bytes() -> u64 {
    512 * 1024 * 1024
}
fn default_maintenance_min_input_files() -> usize {
    5
}
fn default_maintenance_delete_file_threshold() -> usize {
    2
}
fn default_maintenance_strategy() -> String {
    "binpack".to_string()
}
fn default_maintenance_min_workers() -> usize {
    2
}
fn default_maintenance_max_inflight_groups_per_worker() -> usize {
    1
}
fn default_maintenance_group_attempts() -> usize {
    2
}
fn default_maintenance_group_timeout_secs() -> u64 {
    3600
}
fn default_maintenance_group_heartbeat_timeout_secs() -> u64 {
    120
}
fn default_maintenance_partial_progress_batch() -> usize {
    10
}

fn default_idle_timeout() -> u64 {
    900
} // 15 minutes
fn default_absolute_timeout() -> u64 {
    28800
} // 8 hours
fn default_session_persistence() -> String {
    "memory".to_string()
}
fn default_session_persistence_path() -> String {
    "/tmp/sqe-sessions.json".to_string()
}
fn default_session_snapshot_interval() -> u64 {
    60
}
fn default_session_expiry_sweep_interval() -> u64 {
    60
}
fn default_auth_handshake_timeout_secs() -> u64 {
    30
}
fn default_health_check_interval_secs() -> u64 {
    5
}
fn default_health_check_max_failures() -> u32 {
    3
}
fn default_credential_refresh_interval_secs() -> u64 {
    60
}
fn default_credential_push_connect_timeout_secs() -> u64 {
    5
}
fn default_credential_push_request_timeout_secs() -> u64 {
    10
}
fn default_shutdown_drain_secs() -> u64 {
    25
} // < helm terminationGracePeriodSeconds
fn default_session_context_cache_ttl_secs() -> u64 {
    60
}
fn default_query_timeout() -> u64 {
    300
} // 5 minutes
fn default_max_result_rows() -> usize {
    1_000_000
}
fn default_max_sql_bytes() -> usize {
    1_048_576
}
fn default_max_concurrent_queries() -> usize {
    100
}
fn default_max_concurrent_per_user() -> usize {
    20
}
fn default_max_concurrent_sorted_writes() -> usize {
    2
}
fn default_queue_timeout_secs() -> u64 {
    30
}
fn default_per_user_memory_budget() -> String {
    "1GB".to_string()
}
fn default_slow_query_threshold() -> u64 {
    30
}
fn default_runtime_filter_inlist_max_values() -> usize {
    65536
}
fn default_runtime_filter_inlist_max_size() -> String {
    "4MB".to_string()
}
fn default_stream_idle_timeout() -> u64 {
    300
}
fn default_breaker_failure_classes() -> Vec<String> {
    BreakerFailureClass::DEFAULT_COUNTED
        .iter()
        .map(|c| c.as_str().to_string())
        .collect()
}

/// Classes of catalog failure, for deciding which ones open a circuit
/// breaker (`[catalog] circuit_breaker_failure_classes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BreakerFailureClass {
    ServerError,
    Timeout,
    Connection,
    RateLimited,
    ClientError,
    NotFound,
    Auth,
}

impl BreakerFailureClass {
    /// Upstream faults: the default set that counts toward opening.
    pub const DEFAULT_COUNTED: [BreakerFailureClass; 4] = [
        BreakerFailureClass::ServerError,
        BreakerFailureClass::Timeout,
        BreakerFailureClass::Connection,
        BreakerFailureClass::RateLimited,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::ServerError => "server_error",
            Self::Timeout => "timeout",
            Self::Connection => "connection",
            Self::RateLimited => "rate_limited",
            Self::ClientError => "client_error",
            Self::NotFound => "not_found",
            Self::Auth => "auth",
        }
    }

    pub fn parse(name: &str) -> Result<Self, String> {
        Ok(match name.trim().to_ascii_lowercase().as_str() {
            "server_error" => Self::ServerError,
            "timeout" => Self::Timeout,
            "connection" => Self::Connection,
            "rate_limited" => Self::RateLimited,
            "client_error" => Self::ClientError,
            "not_found" => Self::NotFound,
            "auth" => Self::Auth,
            other => {
                return Err(format!(
                    "unknown class `{other}` (expected server_error, timeout, connection, \
                     rate_limited, client_error, not_found or auth)"
                ))
            }
        })
    }

    /// Classify an HTTP status from the catalog.
    pub fn from_http_status(status: u16) -> Self {
        match status {
            401 | 403 => Self::Auth,
            404 => Self::NotFound,
            429 => Self::RateLimited,
            408 | 504 => Self::Timeout,
            400..=499 => Self::ClientError,
            _ => Self::ServerError,
        }
    }

    /// Classify a catalog error. Unrecognised errors are `ServerError`, so
    /// they keep counting as they did before classes existed.
    pub fn of_error(error: &crate::error::SqeError) -> Self {
        use crate::error::{SqeError, SqeErrorCode};
        if let SqeError::CatalogHttp { status, .. } = error {
            return Self::from_http_status(*status);
        }
        let message = error.to_string().to_ascii_lowercase();
        if message.contains("timed out") || message.contains("timeout") {
            return Self::Timeout;
        }
        match error.error_code() {
            SqeErrorCode::AuthenticationFailed | SqeErrorCode::AccessDenied => Self::Auth,
            SqeErrorCode::TableNotFound
            | SqeErrorCode::ViewNotFound
            | SqeErrorCode::SchemaNotFound
            | SqeErrorCode::CatalogNotFound
            | SqeErrorCode::ColumnNotFound
            | SqeErrorCode::FunctionNotFound => Self::NotFound,
            SqeErrorCode::DuplicateTable
            | SqeErrorCode::DuplicateColumn
            | SqeErrorCode::InvalidArguments
            | SqeErrorCode::SyntaxError
            | SqeErrorCode::ParseError
            | SqeErrorCode::SemanticError => Self::ClientError,
            SqeErrorCode::ResourceExhausted => Self::RateLimited,
            SqeErrorCode::QueryTimeout => Self::Timeout,
            _ if message.contains("error sending request")
                || message.contains("connection")
                || message.contains("connect error")
                || message.contains("dns error") =>
            {
                Self::Connection
            }
            _ => Self::ServerError,
        }
    }
}

fn default_max_query_memory() -> String {
    "256MB".to_string()
}
fn default_pressure_admission_memory() -> String {
    "64MB".to_string()
}
fn default_distribution_threshold() -> String {
    "128MB".to_string()
}
fn default_distribution_file_threshold() -> usize {
    4
}
fn default_target_task_size() -> String {
    "256MB".to_string()
}
fn default_fanout_buffer_budget() -> String {
    "0".to_string()
}
fn default_star_schema_min_ratio() -> usize {
    10
}
/// Ten billion row pairs: a scalar subquery crossed with a fact table of up
/// to ten billion rows is admitted, a cross join of two 100k-row tables is
/// not.
fn default_max_cartesian_rows() -> u64 {
    10_000_000_000
}

/// `coordinator.memory_limit` default, and what `"auto"` resolves to when no
/// cgroup limit is enforced.
pub const DEFAULT_COORDINATOR_MEMORY_LIMIT: &str = "8GB";

fn default_coordinator_memory() -> String {
    DEFAULT_COORDINATOR_MEMORY_LIMIT.to_string()
}
fn default_memory_limit_auto_fraction() -> f64 {
    0.7
}
fn default_unspillable_headroom_percent() -> u8 {
    crate::memory_headroom::DEFAULT_UNSPILLABLE_HEADROOM_PERCENT
}
fn default_spill_compression() -> FlightCompression {
    FlightCompression::Lz4
}
fn default_coordinator_spill_max_bytes() -> String {
    "100GB".to_string()
}
fn default_flight_compression() -> FlightCompression {
    FlightCompression::Lz4
}
fn default_worker_flight_compression() -> FlightCompression {
    FlightCompression::Zstd
}
fn default_runtime_stack_mib() -> usize {
    8
}
fn default_coordinator_spill_dir() -> String {
    "/tmp/sqe-coordinator-spill".to_string()
}

fn default_max_workers() -> usize {
    1024
}
fn default_worker_connect_timeout() -> u64 {
    5
}
fn default_worker_rpc_timeout() -> u64 {
    630
}

fn default_flight_port() -> u16 {
    50051
}
fn default_trino_port() -> u16 {
    8080
}
fn default_mode() -> ServerMode {
    ServerMode::Hybrid
}
fn default_worker_flight_port() -> u16 {
    50052
}
fn default_heartbeat() -> u64 {
    5
}
fn default_memory() -> String {
    "8GB".to_string()
}
fn default_spill_dir() -> String {
    "/tmp/sqe-spill".to_string()
}
fn default_scan_timeout() -> u64 {
    600
} // 10 minutes
/// One hour: comfortably above the coordinator's default group heartbeat
/// timeout times its retry budget, so the worker deadline only ever fires on
/// a genuinely wedged rewrite, never on a merely slow one (finding 608).
fn default_compaction_timeout() -> u64 {
    3600
} // 1 hour
pub(super) fn default_refresh_buffer() -> u64 {
    60
}
pub(super) fn default_true() -> bool {
    true
}
fn default_cache_ttl() -> u64 {
    30
}
/// Default `[catalog] request_timeout_secs`. `pub` because `sqe-catalog`
/// builds its shared HTTP client from the same value when no config has
/// reached it yet.
pub fn default_catalog_request_timeout_secs() -> u64 {
    30
}
/// Default `[catalog] connect_timeout_secs`; see
/// [`default_catalog_request_timeout_secs`].
pub fn default_catalog_connect_timeout_secs() -> u64 {
    5
}
fn default_authorization_recheck_secs() -> u64 {
    10
}
/// V3, so `JSON` columns are variants (#849). A V3 table is unreadable by
/// Trino < 481, Spark < 4.0 and Iceberg < 1.10; set 2 for those readers.
fn default_table_format_version() -> u8 {
    3
}
fn default_small_file_threshold_mb() -> u64 {
    3
}
fn default_parquet_compression() -> String {
    "zstd".to_string()
}
fn default_manifest_concurrency() -> usize {
    64
}
fn default_scan_memory_wait_ms() -> u64 {
    30_000
}
fn default_prometheus_port() -> u16 {
    9090
}
fn default_per_user_rpm() -> u32 {
    60
}
fn default_global_rpm() -> u32 {
    1000
}
fn default_auth_rpm() -> u32 {
    10
}
fn default_auth_burst() -> u32 {
    20
}
fn default_metadata_rpm() -> u32 {
    120
}

impl SqeConfig {
    /// Default name for the legacy `[catalog]` block when the new
    /// `[catalogs.*]` map is also populated. Picked to match what
    /// embedded mode (`sqe-cli --warehouse <path>`) calls its
    /// single catalog so users moving between embedded and cluster
    /// see the same SQL identifier.
    pub const LEGACY_CATALOG_NAME: &'static str = "iceberg";

    /// `catalog.revalidate_each_statement`, defaulted: on whenever a policy
    /// engine enforces tags, because a tag committed by another engine must
    /// mask the next query, not the one after the metadata TTL (#903).
    pub fn revalidate_each_statement(&self) -> bool {
        let enforcing = self.policy.engine != PolicyEngine::Passthrough;
        self.catalog.revalidate_each_statement.unwrap_or(enforcing)
    }

    /// Flatten the legacy `[catalog]` block plus the `[catalogs.*]`
    /// map into a single ordered list of named catalogs. Order is
    /// stable: legacy block first if it's the only one, otherwise
    /// `[catalogs.*]` entries in alphabetical order, with the legacy
    /// block joining only when explicitly named via
    /// `query.default_catalog == Self::LEGACY_CATALOG_NAME` or when
    /// `[catalogs.*]` is empty.
    ///
    /// Practical outcomes:
    /// - Legacy single-catalog config: returns one entry,
    ///   `("iceberg", &self.catalog)`. An empty REST `catalog_url` means the
    ///   legacy Iceberg catalog is not configured and returns no entry; this is
    ///   the normal shape of a Glue/Hive-only deployment.
    /// - Pure new-style config (only `[catalogs.*]` set, no
    ///   `default_catalog`): returns the named catalogs sorted by
    ///   name. The legacy `[catalog]` block exists in the struct but
    ///   is dropped — operators set it to a placeholder REST URL to
    ///   satisfy the deserializer and the runtime ignores it.
    /// - Mixed (`[catalogs.*]` populated AND `default_catalog =
    ///   "iceberg"`): legacy block joins under name "iceberg",
    ///   alongside the named entries.
    ///
    /// The returned `&CatalogConfig` references borrow from `self`,
    /// so the caller doesn't pay clone cost during dispatch.
    pub fn flattened_catalogs(&self) -> Vec<(String, &CatalogConfig)> {
        if self.catalogs.is_empty() {
            return if catalog_is_configured(&self.catalog) {
                vec![(Self::LEGACY_CATALOG_NAME.to_string(), &self.catalog)]
            } else {
                Vec::new()
            };
        }
        let mut out: Vec<(String, &CatalogConfig)> =
            self.catalogs.iter().map(|(k, v)| (k.clone(), v)).collect();
        // Stable order so DataFusion catalog registration produces a
        // deterministic information_schema ordering and the welcome
        // banner is reproducible.
        out.sort_by(|a, b| a.0.cmp(&b.0));

        // If the operator explicitly named the legacy block, fold it
        // in (or replace if the name collides).
        if let Some(name) = self
            .query
            .default_catalog
            .as_deref()
            .filter(|n| !n.is_empty())
        {
            // Remove any existing entry with the legacy name so the
            // legacy block wins (operator set it explicitly; that's
            // an opt-in to use the legacy block as that name).
            out.retain(|(n, _)| n != name);
            if catalog_is_configured(&self.catalog) {
                out.push((name.to_string(), &self.catalog));
            }
            out.sort_by(|a, b| a.0.cmp(&b.0));
        }
        out
    }

    /// The catalogs configured with `identifier_case = "upper"`, by the
    /// name the engine registers them under.
    pub fn upper_case_catalogs(&self) -> Vec<String> {
        self.flattened_catalogs()
            .into_iter()
            .filter(|(_, c)| c.identifier_case == IdentifierCase::Upper)
            .map(|(name, _)| name)
            .collect()
    }

    /// The name of the catalog that DataFusion treats as the
    /// "default" for unqualified table names. Resolution order:
    /// 1. `query.default_catalog` if set and non-empty.
    /// 2. The first entry from `flattened_catalogs()`.
    /// 3. `Self::LEGACY_CATALOG_NAME` as a last resort (no
    ///    Iceberg catalogs flattened). Session construction uses
    ///    DataFusion's neutral catalog instead in that case unless
    ///    `query.default_catalog` was set explicitly.
    pub fn resolve_default_catalog(&self) -> String {
        if let Some(name) = self
            .query
            .default_catalog
            .as_deref()
            .filter(|n| !n.is_empty())
        {
            return name.to_string();
        }
        self.flattened_catalogs()
            .first()
            .map(|(n, _)| n.clone())
            .unwrap_or_else(|| Self::LEGACY_CATALOG_NAME.to_string())
    }
}

fn catalog_is_configured(config: &CatalogConfig) -> bool {
    !matches!(config.backend, CatalogBackend::Rest) || !config.catalog_url.trim().is_empty()
}

impl SqeConfig {
    /// Validate configuration: required fields and port conflicts.
    pub fn validate(&self) -> crate::error::Result<()> {
        let mut errors = Vec::new();
        self.quack_client.validate(&mut errors);
        let ratio = self.maintenance.compaction.delete_ratio_threshold;
        if !(0.0..=1.0).contains(&ratio) {
            errors.push(format!(
                "maintenance.compaction.delete_ratio_threshold must be between 0 and 1 \
                 (0 turns it off), got {ratio}"
            ));
        }
        if let Err(error) = self.auth.validate_transport_providers() {
            errors.push(error);
        }
        self.validate_ticket_keys(&mut errors);
        self.validate_engine_credentials(&mut errors);
        self.validate_discovery_engine(&mut errors);
        // A per-catalog TVF prefix that cannot match anything is a typo, not
        // a policy: fail here rather than skip it silently at query time.
        let mut catalogs: Vec<(String, &CatalogConfig)> = self
            .catalogs
            .iter()
            .map(|(name, c)| (format!("[catalogs.{name}]"), c))
            .collect();
        catalogs.sort_by(|a, b| a.0.cmp(&b.0));
        catalogs.insert(0, ("[catalog]".to_string(), &self.catalog));
        for (section, catalog) in catalogs {
            for prefix in &catalog.tvf_prefixes {
                if let Err(e) = validate_tvf_prefix(prefix) {
                    errors.push(format!("{section} tvf_prefixes: {e}"));
                }
            }
        }
        // The Hive data prefixes (#886) share the grammar.
        for prefix in &self.hive.allowed_data_prefixes {
            if let Err(e) = validate_tvf_prefix(prefix) {
                errors.push(format!("[hive] allowed_data_prefixes: {e}"));
            }
        }
        for root in &self.hive.roots {
            for prefix in &root.data_prefixes {
                if let Err(e) = validate_tvf_prefix(prefix) {
                    errors.push(format!("[[hive.roots]] {} data_prefixes: {e}", root.name));
                }
            }
        }
        for class in &self.catalog.circuit_breaker_failure_classes {
            if let Err(e) = BreakerFailureClass::parse(class) {
                errors.push(format!("catalog.circuit_breaker_failure_classes: {e}"));
            }
        }
        for entry in &self.security.trusted_proxies {
            if let Err(e) = TrustedProxy::parse(entry) {
                errors.push(format!("security.trusted_proxies: {e}"));
            }
        }
        if let Some(url) = &self.coordinator.public_base_url {
            if let Err(e) = parse_public_base_url(url) {
                errors.push(format!("coordinator.public_base_url: {e}"));
            }
        }

        // Required fields
        //
        // When `auth.providers` is configured, the legacy fields (client_id,
        // keycloak_url, token_endpoint) are not required.
        let has_providers = !self.auth.providers.is_empty();

        if !has_providers && self.auth.client_id.trim().is_empty() {
            errors.push("auth.client_id is required".to_string());
        }
        if !has_providers
            && self.auth.keycloak_url.trim().is_empty()
            && self.auth.token_endpoint.trim().is_empty()
        {
            errors.push(
                "at least one of auth.keycloak_url or auth.token_endpoint must be set, or configure auth.providers"
                    .to_string(),
            );
        }

        // Port conflicts
        if self.coordinator.flight_sql_port == self.coordinator.trino_http_port
            && self.coordinator.trino_http_port > 0
        {
            errors.push(format!(
                "port conflict: coordinator.flight_sql_port and coordinator.trino_http_port are both {}",
                self.coordinator.flight_sql_port
            ));
        }
        if self.coordinator.flight_sql_port == self.metrics.prometheus_port {
            errors.push(format!(
                "port conflict: coordinator.flight_sql_port and metrics.prometheus_port are both {}",
                self.coordinator.flight_sql_port
            ));
        }
        if self.coordinator.quack_port > 0 {
            let qp = self.coordinator.quack_port;
            if qp == self.coordinator.flight_sql_port {
                errors.push(format!(
                    "port conflict: coordinator.quack_port and coordinator.flight_sql_port are both {qp}"
                ));
            }
            if qp == self.coordinator.trino_http_port {
                errors.push(format!(
                    "port conflict: coordinator.quack_port and coordinator.trino_http_port are both {qp}"
                ));
            }
            if qp == self.metrics.prometheus_port {
                errors.push(format!(
                    "port conflict: coordinator.quack_port and metrics.prometheus_port are both {qp}"
                ));
            }
        }
        let hp = self.coordinator.trino_https_port;
        if hp > 0 {
            if !self.coordinator.trino_tls.is_enabled() {
                errors.push(
                    "coordinator.trino_https_port is set but [coordinator.trino_tls] has no \
                     cert_file/key_file"
                        .to_string(),
                );
            }
            for (name, port) in [
                (
                    "coordinator.trino_http_port",
                    self.coordinator.trino_http_port,
                ),
                (
                    "coordinator.flight_sql_port",
                    self.coordinator.flight_sql_port,
                ),
                ("coordinator.quack_port", self.coordinator.quack_port),
                ("metrics.prometheus_port", self.metrics.prometheus_port),
                (
                    "health/web port",
                    self.metrics.prometheus_port.saturating_add(1),
                ),
            ] {
                if port == hp {
                    errors.push(format!(
                        "port conflict: coordinator.trino_https_port and {name} are both {hp}"
                    ));
                }
            }
        }
        if self.mcp.enabled_by_port_only() {
            tracing::warn!(
                port = self.mcp.port,
                "[mcp] port is set without enabled = true; /mcp is NOT served (#672). Set \
                 [mcp] enabled = true to serve it, or remove port."
            );
        }
        if self.mcp.is_enabled() {
            let mp = self.mcp.port;
            if let Err(e) = self.mcp.bind_ip() {
                errors.push(e);
            }
            if mp > 0 {
                for (name, port) in [
                    (
                        "coordinator.flight_sql_port",
                        self.coordinator.flight_sql_port,
                    ),
                    (
                        "coordinator.trino_http_port",
                        self.coordinator.trino_http_port,
                    ),
                    ("coordinator.quack_port", self.coordinator.quack_port),
                    (
                        "coordinator.trino_https_port",
                        self.coordinator.trino_https_port,
                    ),
                    ("metrics.prometheus_port", self.metrics.prometheus_port),
                    (
                        "health/web port",
                        self.metrics.prometheus_port.saturating_add(1),
                    ),
                ] {
                    if port > 0 && port == mp {
                        errors.push(format!("port conflict: mcp.port and {name} are both {mp}"));
                    }
                }
            }
            if self.mcp.resource_uri.trim().is_empty() {
                errors.push("mcp.resource_uri is required when mcp.port is enabled".to_string());
            } else {
                match url::Url::parse(&self.mcp.resource_uri) {
                    Ok(url)
                        if url.has_host()
                            && url.path() == "/mcp"
                            && url.query().is_none()
                            && url.fragment().is_none() =>
                    {
                        // The https requirement is a production-mode rule
                        // (`production::PRODUCTION_RULES`).
                    }
                    _ => errors.push(
                        "mcp.resource_uri must be an absolute URL with path /mcp and no query or fragment"
                            .to_string(),
                    ),
                }
            }
            if self.mcp.auth.mode == McpAuthMode::Oauth && self.mcp.authorization_servers.is_empty()
            {
                errors.push(
                    "mcp.authorization_servers requires at least one OAuth/OIDC issuer when mcp.port is enabled"
                        .to_string(),
                );
            } else {
                for issuer in &self.mcp.authorization_servers {
                    match url::Url::parse(issuer) {
                        Ok(url) if url.has_host() && url.fragment().is_none() => {
                            // The https requirement is a production-mode rule
                            // (`production::PRODUCTION_RULES`).
                        }
                        _ => errors.push(format!(
                            "mcp authorization server must be an absolute URL without a fragment: {issuer}"
                        )),
                    }
                }
            }
            match self.mcp.auth.mode {
                McpAuthMode::Oauth => {
                    // OAuth mode reads scopes from the bearer's payload and
                    // leaves signature verification to the auth chain. A
                    // provider that verifies nothing turns that into a hole: an
                    // unsigned JWT carrying the read scope would authenticate,
                    // and in a deployment reached with engine credentials it
                    // would read real data. Such a deployment wants static or
                    // anonymous mode, where the gate is a token SQE issued.
                    if self
                        .auth
                        .providers
                        .iter()
                        .any(|provider| matches!(provider, AuthProviderConfig::Anonymous { .. }))
                    {
                        errors.push(
                            "mcp.auth.mode = \"oauth\" cannot be combined with the anonymous \
                             auth provider: the provider validates no token, so any bearer \
                             carrying the read scope would be accepted. Use mcp.auth.mode = \
                             \"static\" or \"anonymous\" instead"
                                .to_string(),
                        );
                    }
                    if !valid_oauth_scope(&self.mcp.read_scope) {
                        errors.push(
                            "mcp.read_scope must be one non-empty OAuth scope token".to_string(),
                        );
                    }
                    if self.mcp.allow_writes
                        && (!valid_oauth_scope(&self.mcp.write_scope)
                            || self.mcp.write_roles.is_empty())
                    {
                        errors.push(
                            "write-capable MCP requires both mcp.write_scope and mcp.write_roles"
                                .to_string(),
                        );
                    }
                }
                // Static mode carries no OAuth scopes: the caller's token is
                // issued here, so the principal's roles are the only gate.
                McpAuthMode::Static => {
                    if self.mcp.auth.principals.is_empty() {
                        errors.push(
                            "mcp.auth.principals requires at least one principal when \
                             mcp.auth.mode = \"static\""
                                .to_string(),
                        );
                    }
                    let mut tokens: Vec<String> = Vec::new();
                    for principal in &self.mcp.auth.principals {
                        if principal.user.trim().is_empty() {
                            errors.push("every mcp.auth.principals entry needs a user".to_string());
                        }
                        match principal.resolve_token() {
                            Ok(token) => {
                                let token = token.expose().to_string();
                                if tokens.contains(&token) {
                                    errors.push(
                                        "two mcp.auth.principals share the same token".to_string(),
                                    );
                                } else {
                                    tokens.push(token);
                                }
                            }
                            Err(message) => errors.push(message),
                        }
                    }
                    if self.mcp.allow_writes && !self.mcp.auth.has_writer(&self.mcp.write_roles) {
                        errors.push(
                            "write-capable MCP in static mode needs a principal holding a role \
                             in mcp.write_roles"
                                .to_string(),
                        );
                    }
                }
                // Anonymous mode authenticates nobody. It is a development and
                // trusted-network shape only, and it must never coexist with an
                // identity provider: a deployment that can authenticate users
                // has no reason to hand the engine's credentials to whoever
                // reaches the port.
                McpAuthMode::Anonymous => {
                    if let Some(kind) = self
                        .auth
                        .providers
                        .iter()
                        .find_map(|provider| provider.identity_provider_kind())
                    {
                        errors.push(format!(
                            "mcp.auth.mode = \"anonymous\" is refused because an identity \
                             provider is configured (auth.providers contains {kind}); use \
                             mcp.auth.mode = \"oauth\" or \"static\""
                        ));
                    }
                    // Refused outright under production_mode
                    // (`production::PRODUCTION_RULES`, `mcp-no-anonymous-auth`).
                    if self.mcp.allow_writes {
                        errors.push(
                            "mcp.auth.mode = \"anonymous\" cannot be combined with \
                             mcp.allow_writes: an anonymous caller is nobody to attribute a \
                             write to"
                                .to_string(),
                        );
                    }
                    // #704: anonymous off loopback is a startup WARN (#671);
                    // with every bucket readable on the engine's credentials
                    // it is a refusal.
                    if self.storage.tvf.allow_all_object_stores
                        && (self.mcp.port == 0
                            || !self.mcp.bind_ip().is_ok_and(|ip| ip.is_loopback()))
                    {
                        errors.push(
                            "mcp.auth.mode = \"anonymous\" with storage.tvf.allow_all_object_stores \
                             (--allow-all-buckets) needs the /mcp listener on loopback: set a \
                             dedicated mcp.port and leave mcp.bind_address empty or 127.0.0.1, or \
                             authenticate MCP"
                                .to_string(),
                        );
                    }
                }
            }
            if self.mcp.max_result_rows == 0 || self.mcp.max_response_bytes == 0 {
                errors.push(
                    "mcp.max_result_rows and mcp.max_response_bytes must be greater than zero"
                        .to_string(),
                );
            }
            if self.mcp.write_catalogs.iter().any(|c| c.trim().is_empty()) {
                errors.push("mcp.write_catalogs must not contain an empty catalog name".to_string());
            }
            if !self.mcp.allow_writes && !self.mcp.write_catalogs.is_empty() {
                errors.push(
                    "mcp.write_catalogs is set but mcp.allow_writes is false; the change tool \
                     is not advertised, so the allowlist gates nothing"
                        .to_string(),
                );
            }
            // A Hive root named in write_catalogs is the explicit opt-in the
            // gate asks for. Say so at startup: the operator is choosing to
            // let agents write on the engine's credentials.
            let hive_roots: Vec<&str> = self.hive.roots.iter().map(|r| r.name.as_str()).collect();
            for catalog in &self.mcp.write_catalogs {
                if hive_roots
                    .iter()
                    .any(|root| root.eq_ignore_ascii_case(catalog))
                {
                    tracing::warn!(
                        catalog,
                        "mcp.write_catalogs names a [[hive.roots]] catalog: MCP change statements \
                         there run on the engine's own storage credentials, not the caller's"
                    );
                }
            }
            if self.mcp.default_schema.is_some() && self.mcp.default_catalog.is_none() {
                errors.push(
                    "mcp.default_schema needs mcp.default_catalog; a schema alone does not resolve"
                        .to_string(),
                );
            }
            for principal in &self.mcp.auth.principals {
                if principal.default_schema.is_some()
                    && principal.default_catalog.is_none()
                    && self.mcp.default_catalog.is_none()
                {
                    errors.push(format!(
                        "mcp.auth.principals[{}] default_schema needs a default_catalog (its own \
                         or mcp.default_catalog)",
                        principal.user
                    ));
                }
            }
        }

        // TLS validation: if one of cert/key is set, both must be set
        let tls = &self.coordinator.tls;
        if !tls.cert_file.is_empty() && tls.key_file.is_empty() {
            errors.push("tls.cert_file is set but tls.key_file is missing".to_string());
        }
        if tls.cert_file.is_empty() && !tls.key_file.is_empty() {
            errors.push("tls.key_file is set but tls.cert_file is missing".to_string());
        }
        if tls.is_enabled() {
            if !std::path::Path::new(&tls.cert_file).exists() {
                errors.push(format!("tls.cert_file '{}' not found", tls.cert_file));
            }
            if !std::path::Path::new(&tls.key_file).exists() {
                errors.push(format!("tls.key_file '{}' not found", tls.key_file));
            }
            if !tls.ca_file.is_empty() && !std::path::Path::new(&tls.ca_file).exists() {
                errors.push(format!("tls.ca_file '{}' not found", tls.ca_file));
            }
        }

        // Same shape checks for the Trino HTTPS listener's certificate.
        let trino_tls = &self.coordinator.trino_tls;
        if trino_tls.cert_file.is_empty() != trino_tls.key_file.is_empty() {
            errors.push(
                "coordinator.trino_tls needs both cert_file and key_file, or neither".to_string(),
            );
        }
        for (name, path) in [
            ("cert_file", &trino_tls.cert_file),
            ("key_file", &trino_tls.key_file),
            ("ca_file", &trino_tls.ca_file),
        ] {
            if !path.is_empty() && !std::path::Path::new(path).exists() {
                errors.push(format!("coordinator.trino_tls.{name} '{path}' not found"));
            }
        }

        // Same shape checks for the optional per-worker TLS identity. A
        // `[worker.tls]` block that is present but half-configured is a silent
        // fallback to `[coordinator.tls]` otherwise, which is how a worker
        // ends up serving the coordinator's certificate by accident.
        if let Some(worker_tls) = self.worker.tls.as_ref() {
            if !worker_tls.cert_file.is_empty() && worker_tls.key_file.is_empty() {
                errors.push(
                    "worker.tls.cert_file is set but worker.tls.key_file is missing".to_string(),
                );
            }
            if worker_tls.cert_file.is_empty() && !worker_tls.key_file.is_empty() {
                errors.push(
                    "worker.tls.key_file is set but worker.tls.cert_file is missing".to_string(),
                );
            }
            if worker_tls.is_enabled() {
                if !std::path::Path::new(&worker_tls.cert_file).exists() {
                    errors.push(format!(
                        "worker.tls.cert_file '{}' not found",
                        worker_tls.cert_file
                    ));
                }
                if !std::path::Path::new(&worker_tls.key_file).exists() {
                    errors.push(format!(
                        "worker.tls.key_file '{}' not found",
                        worker_tls.key_file
                    ));
                }
            }
            if !worker_tls.ca_file.is_empty() && !std::path::Path::new(&worker_tls.ca_file).exists()
            {
                errors.push(format!(
                    "worker.tls.ca_file '{}' not found",
                    worker_tls.ca_file
                ));
            }
        }

        // Finding 603: TLS on plus `https://` workers used to be a
        // configuration that compiled, booted, and then failed every single
        // dispatch because the coordinator had no client trust root. Refuse it
        // at boot, naming the missing CA, instead of at first query with a
        // transport error.
        if let Some(message) = crate::tls::https_peers_need_trust_root(
            tls.is_enabled(),
            &self.coordinator.worker_urls,
            &tls.ca_file,
            crate::tls::NATIVE_ROOTS_AVAILABLE,
        ) {
            errors.push(message);
        }

        // Parquet compression validation
        let valid_compressions = ["zstd", "lz4", "snappy", "none"];
        if !valid_compressions.contains(&self.catalog.parquet_compression.to_lowercase().as_str()) {
            errors.push(format!(
                "catalog.parquet_compression '{}' is not supported; valid options: {}",
                self.catalog.parquet_compression,
                valid_compressions.join(", ")
            ));
        }

        // Ranger policy engine: numeric fields that silently break the store at
        // zero. A zero timeout yields an HTTP client that fails every fetch
        // (deny-all); a zero breaker threshold opens the circuit on the first
        // failure and denies permanently. Both are misconfigurations, not
        // tuning choices, so fail fast rather than fail closed forever.
        if self.policy.engine == PolicyEngine::Ranger {
            if self.policy.ranger.timeout_secs == 0 {
                errors.push(
                    "policy.ranger.timeout_secs must be >= 1 (0 yields a zero-timeout \
                     HTTP client that fails every Ranger fetch and denies all queries)"
                        .to_string(),
                );
            }
            if self.policy.ranger.breaker_failure_threshold == 0 {
                errors.push(
                    "policy.ranger.breaker_failure_threshold must be >= 1 (0 opens the \
                     circuit breaker on the first failure and denies permanently)"
                        .to_string(),
                );
            }
        }

        // Table metadata cache vs. fine-grained policy. The column->tags map
        // that drives tag masks and tag row-filters is read from the table
        // metadata cache. With the cache disabled (ttl_secs = 0 ->
        // max_capacity(0)), every tag lookup misses, and the rewriter now
        // fails CLOSED on an unknown tag state (see TagSource::column_tags).
        // The result under a policy engine is that every query is denied. Reject
        // the misconfig at load time rather than denying every query at runtime.
        if self.policy.engine != PolicyEngine::Passthrough
            && self.catalog.metadata_cache_ttl_secs == 0
        {
            errors.push(
                "catalog.metadata_cache_ttl_secs must be >= 1 when policy.engine \
                 enforces fine-grained policy (0 disables the table metadata cache, \
                 so tag lookups always miss and deny)"
                    .to_string(),
            );
        }

        // Catalog HTTP deadlines. Zero would mean "no deadline", which is the
        // unbounded-stall bug the fields exist to remove (review 300).
        for (name, catalog) in std::iter::once(("catalog", &self.catalog))
            .chain(self.catalogs.iter().map(|(n, c)| (n.as_str(), c)))
        {
            if catalog.request_timeout_secs == 0 {
                errors.push(format!(
                    "{name}.request_timeout_secs must be >= 1 (0 would disable the \
                     catalog request deadline)"
                ));
            }
            if catalog.connect_timeout_secs == 0 {
                errors.push(format!(
                    "{name}.connect_timeout_secs must be >= 1 (0 would disable the \
                     catalog connect deadline)"
                ));
            }
        }

        // Distributed-mode worker secret is required unless explicitly waived.
        if !self.coordinator.worker_urls.is_empty()
            && self.coordinator.worker_secret.is_empty()
            && !self.coordinator.allow_unauthenticated_workers
        {
            errors.push(
                "coordinator.worker_urls is set but coordinator.worker_secret is empty. \
                 Any TCP-reachable client could register as a worker and receive query \
                 fragments with user bearer tokens. Set worker_secret (recommended), or \
                 explicitly set coordinator.allow_unauthenticated_workers = true to opt out."
                    .to_string(),
            );
        }

        // Worker-side mirror: refuse to boot a worker with an empty secret
        // unless the operator explicitly opts in. A worker that accepts
        // unauthenticated Flight calls hands out the user's S3 credentials
        // and refreshed STS tokens to any TCP-reachable peer.
        if !self.worker.coordinator_url.is_empty()
            && self.worker.worker_secret.is_empty()
            && !self.worker.allow_unauthenticated
        {
            errors.push(
                "worker.coordinator_url is set but worker.worker_secret is empty. \
                 Any TCP-reachable client could send scan tickets or refresh \
                 credentials on this worker, leaking user S3 credentials. Set \
                 worker.worker_secret to match coordinator.worker_secret \
                 (recommended), or explicitly set worker.allow_unauthenticated \
                 = true to opt out."
                    .to_string(),
            );
        }

        // Plaintext-on-the-wire fail-closed (issue #211). When distributed
        // mode reaches a non-loopback peer, every hop carries user OIDC
        // bearer tokens, the shared worker secret, and vended S3 credentials.
        // On a plaintext channel an on-path observer harvests all of these.
        // Refuse to boot without TLS unless the operator explicitly waives via
        // `security.allow_insecure_transport = true`. Loopback-only setups
        // (127.0.0.1 / ::1 / localhost) stay usable without TLS for dev.
        if distributed_reaches_network(self)
            && !self.coordinator.tls.is_enabled()
            && !self.security.allow_insecure_transport
        {
            errors.push(
                "distributed mode targets a non-loopback peer (coordinator.worker_urls \
                 or worker.coordinator_url) but TLS is not configured. User bearer \
                 tokens, the worker secret, and vended S3 credentials would travel in \
                 cleartext and can be captured and replayed by an on-path observer. \
                 Set [coordinator.tls] cert_file/key_file to enable TLS (recommended), \
                 or explicitly set security.allow_insecure_transport = true to opt out."
                    .to_string(),
            );
        }

        // tokio::time::interval panics if the period is zero. Reject the
        // misconfig at load time with a message that names the field.
        if self.session.snapshot_interval_secs == 0 {
            errors.push(
                "session.snapshot_interval_secs must be > 0 (tokio::time::interval rejects zero periods)".to_string(),
            );
        }
        if self.worker.heartbeat_interval_secs == 0 {
            errors.push(
                "worker.heartbeat_interval_secs must be > 0 (tokio::time::interval rejects zero periods)".to_string(),
            );
        }
        if self.metrics.openlineage.replay_interval_secs == 0 {
            errors.push(
                "metrics.openlineage.replay_interval_secs must be > 0 (tokio::time::interval rejects zero periods)".to_string(),
            );
        }
        if !(0.0..=1.0).contains(&self.metrics.trace_sample_rate) {
            errors.push("metrics.trace_sample_rate must be between 0.0 and 1.0".to_string());
        }

        // Maintenance / auto-compaction (Phase 4a+): advisory and active
        // modes authenticate the scheduler via a dedicated service
        // principal, never the interactive auth chain. Reject the misconfig
        // where a mode beyond "off" is requested without a principal block:
        // the scheduler would have nothing to authenticate with.
        if self.maintenance.mode != MaintenanceMode::Off && self.maintenance.principal.is_none() {
            errors.push(
                "maintenance.mode is not \"off\" but [maintenance.principal] is not set; \
                 advisory/active mode requires a dedicated service principal to \
                 authenticate the scheduler"
                    .to_string(),
            );
        }

        // tokio::time::interval panics if the period is zero.
        if self.maintenance.scheduler.tick_secs == 0 {
            errors.push(
                "maintenance.scheduler.tick_secs must be > 0 (tokio::time::interval rejects zero periods)".to_string(),
            );
        }
        if self.maintenance.scheduler.lease_ttl_secs == 0 {
            errors.push(
                "maintenance.scheduler.lease_ttl_secs must be > 0 (tokio::time::interval rejects zero periods)".to_string(),
            );
        }

        // An in-process scheduler running with no lease and no explicit
        // operator acknowledgment risks two coordinators both compacting
        // the same table concurrently. Require an explicit opt-in.
        if self.maintenance.scheduler.enabled
            && self.maintenance.scheduler.lease == LeaseMode::None
            && !self.maintenance.scheduler.single_scheduler_acknowledged
        {
            errors.push(
                "maintenance.scheduler.enabled is true with lease = \"none\" but \
                 single_scheduler_acknowledged is false; running the in-process scheduler \
                 with no lease against more than one coordinator can double-fire compaction \
                 jobs. Set single_scheduler_acknowledged = true to opt in (single-coordinator \
                 deployments only), or set lease = \"catalog\"."
                    .to_string(),
            );
        }

        // Phase 4d Task 3: `lease = "kubernetes"` (a K8s Lease object backend)
        // is out of scope for this phase -- only the catalog-native lease
        // (Task 2) is wired into the scheduler. Reject it loudly at startup
        // rather than silently falling back to some other behavior; an
        // operator who wants HA today should use `lease = "catalog"`
        // (the default).
        if self.maintenance.scheduler.enabled
            && self.maintenance.scheduler.lease == LeaseMode::Kubernetes
        {
            errors.push(
                "maintenance.scheduler.lease = \"kubernetes\" is not implemented yet (Phase 4d \
                 only wires the catalog-native lease); set lease = \"catalog\" (default, works \
                 for multi-coordinator HA today) or lease = \"none\" with \
                 single_scheduler_acknowledged = true (single-coordinator deployments only)."
                    .to_string(),
            );
        }

        // Phase 4d Task 3: partial-progress batches must contain at least
        // one group each. Only meaningful when `partial_progress` is
        // enabled -- a `0` batch size with `partial_progress = false` is
        // inert (the field is never read on that path) and not worth
        // rejecting.
        if self.maintenance.distribution.partial_progress
            && self.maintenance.distribution.partial_progress_batch < 1
        {
            errors.push(
                "maintenance.distribution.partial_progress is true but \
                 partial_progress_batch is 0; each batch must commit at least \
                 one group (set partial_progress_batch >= 1)"
                    .to_string(),
            );
        }

        // Best-effort warning (not a hard error): a maintenance principal
        // sharing a client_id with an interactive auth provider makes audit
        // trails ambiguous about which identity acted. The maintenance
        // provider is never added to the auth chain (build_auth_chain is
        // untouched); this only flags an operator naming collision.
        if let Some(principal) = &self.maintenance.principal {
            let shares_client_id = (!self.auth.client_id.is_empty()
                && self.auth.client_id == principal.client_id)
                || self.auth.providers.iter().any(|p| {
                    maintenance_provider_client_id(p) == Some(principal.client_id.as_str())
                });
            if shares_client_id && !principal.client_id.is_empty() {
                tracing::warn!(
                    client_id = %principal.client_id,
                    "maintenance.principal.client_id matches a configured auth provider \
                     client_id; audit trails may conflate the maintenance principal with an \
                     interactive client"
                );
            }
        }

        validate_urls(self, &mut errors);
        validate_byte_sizes(self, &mut errors);
        validate_memory_budget_invariants(self, &mut errors);

        // Subsystem validators run here, not at first use (#637 item 4). The
        // OpenLineage rules were only consulted when the coordinator built
        // its observer, so `sqe-server --print-config` and the worker
        // accepted a `[metrics.openlineage]` block that the coordinator would
        // refuse a moment later.
        if self.metrics.openlineage.enabled {
            if let Err(e) = self.metrics.openlineage.validate() {
                errors.push(format!("metrics.{e}"));
            }
        }

        if self.coordinator.production_mode {
            match self.validate_production() {
                Ok(()) => {}
                Err(crate::error::SqeError::Config(msg)) => errors.push(msg),
                Err(e) => return Err(e),
            }
        }

        if errors.is_empty() {
            Ok(())
        } else {
            Err(crate::error::SqeError::Config(format!(
                "config error: {}",
                errors.join("; ")
            )))
        }
    }

    /// Fail-closed production guard. Only enforced when
    /// `coordinator.production_mode` is `true` (via [`SqeConfig::validate`]).
    /// The rules are the table in [`production::PRODUCTION_RULES`]; this
    /// function only joins the violations.
    pub fn validate_production(&self) -> crate::error::Result<()> {
        let errors = production::violations(self);
        if errors.is_empty() {
            Ok(())
        } else {
            Err(crate::error::SqeError::Config(errors.join("; ")))
        }
    }

    pub fn load(path: &str) -> crate::error::Result<Self> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| crate::error::SqeError::Config(format!("Failed to read {path}: {e}")))?;
        Self::load_from_str(&content)
    }

    /// Parse TOML, apply `SQE_*` environment overlays (fail-closed), inherit
    /// shared OIDC secrets, and adopt AWS env fallbacks. Does not run
    /// [`Self::validate`] so CLI flags can still patch the struct.
    pub fn load_from_str(content: &str) -> crate::error::Result<Self> {
        let config = env_overlay::load_from_str(content)?;
        config.log_deprecation_warnings();
        let mut errors = Vec::new();
        validate_byte_sizes(&config, &mut errors);
        if !errors.is_empty() {
            return Err(crate::error::SqeError::Config(errors.join("; ")));
        }
        Ok(config)
    }

    /// The configuration the embedded CLI's write path runs with when no
    /// `--config` file is given. Embedded mode has no coordinator, OIDC
    /// provider or REST catalog: the sections that name them are required
    /// by the struct but never dialled. Everything else is the default.
    pub fn embedded_defaults() -> Self {
        toml::from_str(
            r#"
[coordinator]
flight_sql_port = 0
trino_http_port = 0

[auth]
token_endpoint = "http://127.0.0.1:9/unused"
client_id = "sqe-embedded"

[catalog]
catalog_url = "http://127.0.0.1:9/unused"
warehouse = "sqe-embedded"
"#,
        )
        .expect("the embedded default config parses")
    }

    /// Merged, redacted TOML for `sqe-server --print-config`.
    pub fn load_redacted_toml(path: &str) -> crate::error::Result<String> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| crate::error::SqeError::Config(format!("Failed to read {path}: {e}")))?;
        env_overlay::load_redacted_toml(&content)
    }

    /// Log warnings for deprecated config keys that still work but will be removed.
    fn log_deprecation_warnings(&self) {
        if !self.auth.keycloak_url.is_empty() {
            tracing::warn!("config key 'auth.keycloak_url' is deprecated — the OIDC password grant provider works with any OIDC-compliant endpoint, not just Keycloak. This key will continue to work but may be renamed in a future release.");
        }
        if let Some(w) = self.legacy_auth_ignored_warning() {
            tracing::warn!("{w}");
        }
        if !self.worker.memory.shuffle_memory_budget.is_empty() {
            tracing::warn!("config key 'worker.memory.shuffle_memory_budget' is ignored: it sized the DoExchange shuffle buffers, which no longer exist (workers only scan). Remove it; its share of worker.memory_limit now goes to spill_io_budget's default.");
        }
    }

    /// #276: when both the legacy flat endpoint config (`auth.keycloak_url` /
    /// `auth.token_endpoint`) and `[[auth.providers]]` are set, the provider
    /// chain takes precedence and the legacy endpoint fields are ignored. This
    /// used to be silent; surface it as a warning so operators notice the dead
    /// config. Returns `None` when there is no ambiguity. The shared
    /// `auth.client_id`/`client_secret` are intentionally NOT flagged — the
    /// `oidc_password` provider may inherit `client_secret` from `[auth]`.
    pub(crate) fn legacy_auth_ignored_warning(&self) -> Option<String> {
        let has_providers = !self.auth.providers.is_empty();
        let has_legacy_endpoint = !self.auth.keycloak_url.trim().is_empty()
            || !self.auth.token_endpoint.trim().is_empty();
        if has_providers && has_legacy_endpoint {
            Some(
                "auth.keycloak_url / auth.token_endpoint (legacy) are set alongside \
                 [[auth.providers]]; the provider chain takes precedence and the legacy \
                 endpoint fields are IGNORED. Remove them to avoid confusion."
                    .to_string(),
            )
        } else {
            None
        }
    }
}

/// Validate the relationship between `query.per_user_memory_budget` and
/// `query.max_query_memory`.
///
/// When the per-user budget is enabled (non-zero) and is smaller than the
/// per-query reservation, every single query is rejected on admission
/// with `Per-user memory budget exceeded for '<user>': 0 bytes reserved,
/// limit <N> bytes` — the message reads as if the user is over budget
/// when in fact the *request* exceeds the budget on the very first
/// query. We hit this with the SQE 1GB default + the 32GB
/// `max_query_memory` shipped in `tests/sqe-test.toml` for SF100 sweeps
/// (issue #131): integration tests fired the rejection on every
/// statement until the per-user gate was disabled with
/// `per_user_memory_budget = "0"`.
///
/// Fail loudly at config-load time so operators see the misconfiguration
/// before the first query reaches the engine. `per_user_memory_budget =
/// "0"` (gate disabled) is always accepted.
fn validate_memory_budget_invariants(config: &SqeConfig, errors: &mut Vec<String>) {
    let budget_str = config.query.per_user_memory_budget.trim();
    let per_query_str = config.query.max_query_memory.trim();
    if budget_str.is_empty() || per_query_str.is_empty() {
        return;
    }
    if budget_str == "0" {
        // Operator deliberately disabled the per-user gate.
        return;
    }
    let budget = match parse_memory_limit(budget_str) {
        Ok(v) => v,
        Err(_) => return, // surfaced by validate_byte_sizes
    };
    let per_query = match parse_memory_limit(per_query_str) {
        Ok(v) => v,
        Err(_) => return,
    };
    if per_query > 0 && budget < per_query {
        errors.push(format!(
            "query.per_user_memory_budget ({budget_str}) must be >= \
             query.max_query_memory ({per_query_str}), or set \
             per_user_memory_budget = \"0\" to disable the gate. With \
             the current values every single query would be rejected on \
             admission with `Per-user memory budget exceeded for \
             '<user>': 0 bytes reserved, limit {budget} bytes` because \
             the first reservation alone ({per_query} bytes) exceeds \
             the per-user cap"
        ));
    }
}

/// Validate every byte-size string in the config. Moves the parse-error
/// surface for memory-limit / cache-size strings from query time to
/// startup so `coordinator.memory_limit = "8X"` fails at config-load
/// instead of two seconds into the first query (issue #116).
fn validate_byte_sizes(config: &SqeConfig, errors: &mut Vec<String>) {
    if config.coordinator.unspillable_headroom_percent > 50 {
        errors.push(format!(
            "coordinator.unspillable_headroom_percent = {}: must be 0..=50",
            config.coordinator.unspillable_headroom_percent
        ));
    }
    let fraction = config.coordinator.memory_limit_auto_fraction;
    if !(fraction > 0.0 && fraction <= 1.0) {
        errors.push(format!(
            "coordinator.memory_limit_auto_fraction = {fraction}: must be in (0, 1]"
        ));
    }
    let mut check = |field: &str, value: &str| {
        if value.is_empty() {
            return;
        }
        if let Err(e) = parse_memory_limit(value) {
            errors.push(format!("{field} = {value:?}: {e}"));
        }
    };

    // `auto` is resolved against the cgroup at coordinator startup.
    if !crate::process_memory::is_auto_memory_limit(&config.coordinator.memory_limit) {
        check("coordinator.memory_limit", &config.coordinator.memory_limit);
    }
    check(
        "coordinator.process_headroom",
        &config.coordinator.process_headroom,
    );
    check(
        "coordinator.spill_max_bytes",
        &config.coordinator.spill_max_bytes,
    );
    check("worker.memory_limit", &config.worker.memory_limit);
    check(
        "worker.memory.process_headroom",
        &config.worker.memory.process_headroom,
    );
    check(
        "worker.memory.scan_budget",
        &config.worker.memory.scan_budget,
    );
    check(
        "worker.memory.flight_budget",
        &config.worker.memory.flight_budget,
    );
    check(
        "worker.memory.operator_budget",
        &config.worker.memory.operator_budget,
    );
    check(
        "worker.memory.spill_io_budget",
        &config.worker.memory.spill_io_budget,
    );
    check(
        "worker.memory.budget_granularity",
        &config.worker.memory.budget_granularity,
    );
    check(
        "storage.coalesce_threshold",
        &config.storage.coalesce_threshold,
    );
    check(
        "storage.footer_cache_size",
        &config.storage.footer_cache_size,
    );
    check("storage.prefetch_buffer", &config.storage.prefetch_buffer);

    // `[query]` sizes (#637 item 4). These were parsed where they are used:
    // `distribution_threshold` and `target_task_size` with `unwrap_or(0)`
    // in the planner, so a typo silently turned distribution off, and
    // `max_query_memory` / `per_user_memory_budget` in the handler
    // constructor, so a typo failed the first query rather than the boot.
    check(
        "query.per_user_memory_budget",
        &config.query.per_user_memory_budget,
    );
    check("query.max_query_memory", &config.query.max_query_memory);
    check(
        "query.distribution_threshold",
        &config.query.distribution_threshold,
    );
    check("query.target_task_size", &config.query.target_task_size);
    check(
        "query.runtime_filter_inlist_max_size",
        &config.query.runtime_filter_inlist_max_size,
    );
    check(
        "query.fanout_buffer_budget",
        &config.query.fanout_buffer_budget,
    );

    // Sub-budgets must not sum above the worker tracked limit (they share one
    // MemoryPool). Empty fields use resolve defaults.
    if let Ok(limit) = parse_memory_limit(&config.worker.memory_limit) {
        if let Ok(resolved) = config.worker.memory.resolve_bytes(limit) {
            let sum = resolved.chargeable_sum();
            if sum > limit {
                errors.push(format!(
                    "worker.memory sub-budgets sum to {sum} bytes which exceeds \
                     worker.memory_limit ({limit} bytes); reduce scan/flight/\
                     operator/spill_io budgets"
                ));
            }
        }
    }
}

/// Extract the OAuth2 `client_id` from an `AuthProviderConfig` variant that
/// carries one. Used only for the best-effort maintenance-principal /
/// interactive-provider collision warning in `validate()`; variants with no
/// notion of `client_id` (bearer/mTLS/anonymous/passthrough) return `None`.
fn maintenance_provider_client_id(provider: &AuthProviderConfig) -> Option<&str> {
    match provider {
        AuthProviderConfig::OidcPassword { client_id, .. }
        | AuthProviderConfig::ClientCredentials { client_id, .. }
        | AuthProviderConfig::TokenExchange { client_id, .. } => Some(client_id.as_str()),
        _ => None,
    }
}

/// Validate every URL-shaped string in the config. Empty values are
/// skipped (they're either optional or caught by required-field checks
/// elsewhere). Each failure produces a precise field-name error so the
/// operator does not have to chase a parse error two seconds into the
/// first query (issue #108).
fn validate_urls(config: &SqeConfig, errors: &mut Vec<String>) {
    let mut check = |field: &str, value: &str| {
        if value.is_empty() {
            return;
        }
        if let Err(e) = url::Url::parse(value) {
            errors.push(format!("{field} = {value:?} is not a valid URL: {e}"));
        }
    };

    check("catalog.catalog_url", &config.catalog.catalog_url);
    for (name, cat) in &config.catalogs {
        let label = format!("catalogs.{name}.catalog_url");
        check(&label, &cat.catalog_url);
    }

    check("worker.coordinator_url", &config.worker.coordinator_url);
    for (i, url) in config.coordinator.worker_urls.iter().enumerate() {
        let label = format!("coordinator.worker_urls[{i}]");
        check(&label, url);
    }

    check("storage.s3_endpoint", &config.storage.s3_endpoint);
    check("metrics.otlp_endpoint", &config.metrics.otlp_endpoint);
    check(
        "metrics.traces_otlp_endpoint",
        &config.metrics.traces_otlp_endpoint,
    );
    check(
        "metrics.openlineage.http_endpoint",
        &config.metrics.openlineage.http_endpoint,
    );

    check("auth.keycloak_url", &config.auth.keycloak_url);
    check("auth.token_endpoint", &config.auth.token_endpoint);

    if let Some(ext) = &config.auth.external {
        check("auth.external.issuer", &ext.issuer);
        if let Some(v) = ext.authorization_endpoint.as_deref() {
            check("auth.external.authorization_endpoint", v);
        }
        if let Some(v) = ext.token_endpoint.as_deref() {
            check("auth.external.token_endpoint", v);
        }
    }

    check("access_control.url", &config.access_control.url);
    check("policy.ranger.url", &config.policy.ranger.url);
}

#[cfg(test)]
mod tests {
    #[test]
    fn embedded_defaults_parse() {
        let config = super::SqeConfig::embedded_defaults();
        assert_eq!(config.catalog.warehouse, "sqe-embedded");
    }

    #[test]
    fn unsupported_mtls_provider_fails_configuration_validation() {
        let mtls = AuthProviderConfig::Mtls {
            extract_ou: true,
            extract_san: true,
        };
        for providers in [
            vec![mtls.clone()],
            vec![
                AuthProviderConfig::Anonymous {
                    user: "fallback".into(),
                    roles: vec![],
                },
                mtls,
            ],
        ] {
            let mut config = valid_config();
            config.auth.providers = providers;
            config.coordinator.tls.cert_file = "/tmp/server.crt".into();
            config.coordinator.tls.key_file = "/tmp/server.key".into();
            config.coordinator.tls.ca_file = "/tmp/client-ca.crt".into();
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains("mtls") && err.contains("verified TLS peer identity"),
                "{err}"
            );
        }
    }

    #[test]
    fn openlineage_rejects_user_token_and_unknown_auth_modes() {
        for mode in ["user_token", "bearre", ""] {
            let mut config = valid_config();
            config.metrics.openlineage.enabled = true;
            config.metrics.openlineage.http_endpoint = "https://collector.example/lineage".into();
            config.metrics.openlineage.auth_mode = mode.into();
            config.metrics.openlineage.api_key = "collector-credential".into();
            let err = config.validate().unwrap_err().to_string();
            assert!(err.contains("openlineage.auth_mode"), "{err}");
        }
        for mode in ["none", "bearer"] {
            let config = OpenLineageConfig {
                enabled: true,
                http_endpoint: "https://collector.example/lineage".into(),
                auth_mode: mode.into(),
                api_key: "collector-credential".into(),
                ..OpenLineageConfig::default()
            };
            config.validate().unwrap();
        }
    }

    #[test]
    fn openlineage_bearer_rejects_blank_collector_credentials() {
        let config = OpenLineageConfig {
            enabled: true,
            http_endpoint: "https://collector.example/lineage".into(),
            auth_mode: "bearer".into(),
            api_key: "  ".into(),
            ..OpenLineageConfig::default()
        };
        assert!(config.validate().unwrap_err().contains("api_key"));
    }

    use super::*;

    #[test]
    fn parse_memory_limit_table() {
        const KB: usize = 1024;
        const MB: usize = 1024 * KB;
        const GB: usize = 1024 * MB;
        // (label, input, want Some(bytes) or None for an error)
        let cases: Vec<(&str, &str, Option<usize>)> = vec![
            ("bytes", "1024", Some(1024)),
            ("bytes B", "1024B", Some(1024)),
            ("bytes b", "1024b", Some(1024)),
            ("kilobytes K", "1K", Some(KB)),
            ("kilobytes KB", "1KB", Some(KB)),
            ("kilobytes kb", "2kb", Some(2 * KB)),
            ("megabytes M", "1M", Some(MB)),
            ("megabytes MB", "1MB", Some(MB)),
            ("megabytes 512MB", "512MB", Some(512 * MB)),
            ("gigabytes G", "1G", Some(GB)),
            ("gigabytes GB", "1GB", Some(GB)),
            ("gigabytes 8GB", "8GB", Some(8 * GB)),
            ("terabytes", "1TB", Some(GB * 1024)),
            ("whitespace", "  1GB  ", Some(GB)),
            ("empty", "", None),
            ("blank", "   ", None),
            ("invalid abc", "abc", None),
            ("invalid GB", "GB", None),
            ("unknown suffix", "100XB", None),
            // CORE-02 fix must not regress fractional sizes.
            (
                "fractional still supported",
                "1.5GB",
                Some((1.5 * 1024.0 * 1024.0 * 1024.0) as usize),
            ),
            // CORE-02: an oversized value must error, not saturate to usize::MAX.
            ("overflow errors, not saturates", "99999999TB", None),
        ];
        let mut failures = Vec::new();
        for (label, input, want) in cases {
            let got = parse_memory_limit(input);
            match (want, &got) {
                (Some(n), Ok(g)) if *g == n => {}
                (None, Err(_)) => {}
                _ => failures.push(format!("{label}: {input:?} -> {got:?}, want {want:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
        // Confirm the previous saturating behaviour is gone.
        assert_ne!(parse_memory_limit("99999999TB").unwrap_or(0), usize::MAX);
    }

    #[test]
    fn catalog_discovery_parses_and_defaults() {
        assert_eq!(
            "polaris-auto".parse::<CatalogDiscovery>().unwrap(),
            CatalogDiscovery::PolarisAuto
        );
        assert_eq!(
            "static".parse::<CatalogDiscovery>().unwrap(),
            CatalogDiscovery::Static
        );
        assert_eq!(
            "PoLaRiS-AuTo".parse::<CatalogDiscovery>().unwrap(),
            CatalogDiscovery::PolarisAuto
        );
        assert!("nonsense".parse::<CatalogDiscovery>().is_err());
        assert_eq!(CatalogDiscovery::default(), CatalogDiscovery::Static);
    }

    // CORE-01: credential fields must never appear in Debug output.
    #[test]
    fn config_debug_never_leaks_secrets_table() {
        let oidc = AuthProviderConfig::OidcPassword {
            token_url: "https://idp/token".to_string(),
            client_id: "sqe".to_string(),
            client_secret: "super-secret-value".to_string(),
            roles_claim: "realm_access.roles".to_string(),
            subject_claim: "sub".to_string(),
            email_claim: String::new(),
            groups_claim: String::new(),
            fallthrough_on_reject: false,
        };
        let cc = AuthProviderConfig::ClientCredentials {
            token_endpoint: "https://idp/token".to_string(),
            client_id: "sqe".to_string(),
            // nosemgrep: opt.aikido.semgrep-rules.generic.secrets.gitleaks.generic-api-key -- placeholder secret, asserting Debug redacts it
            client_secret: "cc-secret-xyz".to_string(),
        };
        let te = AuthProviderConfig::TokenExchange {
            token_url: "https://idp/token".to_string(),
            client_id: "sqe".to_string(),
            client_secret: Some("te-secret-abc".to_string()),
            audience: None,
            user_claim: "sub".to_string(),
            roles_claim: "realm_access.roles".to_string(),
        };
        let worker = WorkerConfig {
            worker_secret: "worker-secret-12345".to_string(),
            ..Default::default()
        };
        let lineage = OpenLineageConfig {
            api_key: "ol-api-key-secret".to_string(),
            ..Default::default()
        };
        // Reachable via MetricsConfig's derived Debug too.
        let metrics = MetricsConfig {
            openlineage: lineage.clone(),
            ..Default::default()
        };
        // (label, Debug text, must not appear, must appear)
        let cases: Vec<(&str, String, &str, &[&str])> = vec![
            // #156
            (
                "auth_provider_config_debug_redacts_client_secret (oidc)",
                format!("{oidc:?}"),
                "super-secret-value",
                &["[REDACTED]"],
            ),
            (
                "auth_provider_config_debug_redacts_client_secret (client credentials)",
                format!("{cc:?}"),
                "cc-secret-xyz",
                &[],
            ),
            (
                "auth_provider_config_debug_redacts_client_secret (token exchange)",
                format!("{te:?}"),
                "te-secret-abc",
                &[],
            ),
            (
                "worker_config_debug_redacts_worker_secret",
                format!("{worker:?}"),
                "worker-secret-12345",
                &["[REDACTED]"],
            ),
            // #795
            (
                "openlineage_config_debug_redacts_api_key",
                format!("{lineage:?}"),
                "ol-api-key-secret",
                &[],
            ),
            (
                "openlineage_config_debug_redacts_api_key (via MetricsConfig)",
                format!("{metrics:?}"),
                "ol-api-key-secret",
                &[],
            ),
            // #88
            (
                "coordinator_debug_does_not_leak_worker_secret",
                format!("{:?}", coord_with_secret("super-secret-cluster-root-AAA")),
                "super-secret-cluster-root-AAA",
                &["<set>", "CoordinatorConfig"],
            ),
        ];
        let mut failures = Vec::new();
        for (label, dbg, hidden, visible) in cases {
            if dbg.contains(hidden) {
                failures.push(format!("{label}: leaked {hidden:?}: {dbg}"));
            }
            for v in visible {
                if !dbg.contains(v) {
                    failures.push(format!("{label}: missing {v:?}: {dbg}"));
                }
            }
        }
        // An unset secret shows the unset sentinel.
        let dbg = format!("{:?}", coord_with_secret(""));
        if !dbg.contains("worker_secret: <unset>") {
            failures.push(format!(
                "coordinator_debug_distinguishes_unset_worker_secret: {dbg}"
            ));
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // Phase 4a `[maintenance]` config section. Note: unlike the brief's
    // sketch, `toml::from_str("")` does not parse into a full `SqeConfig`
    // (coordinator/auth/catalog are required top-level keys with no
    // `#[serde(default)]`), so the parse-based tests below include a
    // minimal-but-required TOML skeleton rather than an empty string.

    /// The shuffle-era keys still load (deny_unknown_fields would otherwise
    /// fail old configs at boot): `shuffle_compression` is an alias of
    /// `worker_flight_compression`, and `shuffle_memory_budget` parses but
    /// no longer takes a share of `worker.memory_limit`.
    #[test]
    fn shuffle_era_keys_still_parse() {
        let toml = r#"
[coordinator]
shuffle_compression = "lz4"
[auth]
[catalog]
catalog_url = ""
[worker.memory]
shuffle_memory_budget = "900MB"
"#;
        let cfg: SqeConfig = toml::from_str(toml).expect("shuffle-era config parses");
        assert_eq!(cfg.coordinator.worker_flight_compression, FlightCompression::Lz4);
        let limit = 1024 * 1024 * 1024;
        let r = cfg.worker.memory.resolve_bytes(limit).unwrap();
        assert!(r.chargeable_sum() <= limit, "ignored budget must not count");
        assert_eq!(
            r.spill_io_budget,
            limit - r.scan_budget - r.flight_budget - r.operator_budget
        );
    }

    /// The retired `[worker.spill]` table, S3 tier included, still loads and
    /// is only recorded as present; nothing validates or reads its fields.
    #[test]
    fn retired_worker_spill_table_still_parses() {
        let toml = r#"
[coordinator]
[auth]
[catalog]
catalog_url = ""
[worker]
spill_dir = "/tmp/sqe-spill"
[worker.spill]
enabled = true
backend = "tiered"
directory = "/mnt/other"
max_bytes = "not-a-size"
orphan_age = "24h"
[worker.spill.s3]
bucket = "lake"
secret_access_key = "x"
"#;
        let cfg: SqeConfig = toml::from_str(toml).expect("retired [worker.spill] parses");
        assert!(cfg.worker.spill.is_some());
        assert_eq!(cfg.worker.spill_dir, "/tmp/sqe-spill");

        let absent = r#"
[coordinator]
[auth]
[catalog]
catalog_url = ""
"#;
        let cfg: SqeConfig = toml::from_str(absent).unwrap();
        assert!(cfg.worker.spill.is_none());
    }

    #[test]
    fn maintenance_defaults_table() {
        let mut failures = Vec::new();
        // No `[maintenance]` section: mode Off, no principal.
        let toml = r#"
[coordinator]
[auth]
[catalog]
catalog_url = ""
"#;
        let cfg: SqeConfig =
            toml::from_str(toml).expect("minimal config with no [maintenance] section parses");
        if cfg.maintenance.mode != MaintenanceMode::Off || cfg.maintenance.principal.is_some() {
            failures
                .push("maintenance_defaults_to_off_when_absent: not off / has principal".into());
        }

        let d = MaintenanceSchedulerConfig::default();
        let got = (
            d.enabled,
            d.tick_secs,
            d.schedule.as_str(),
            d.jitter_secs,
            d.max_concurrent_jobs,
            d.discovery_cache_ticks,
            d.lease,
            d.lease_ttl_secs,
            d.state_table.as_str(),
            d.single_scheduler_acknowledged,
        );
        let want = (
            false,
            60,
            "0 2 * * *",
            900,
            1,
            5,
            LeaseMode::Catalog,
            300,
            "sqe_system.maintenance_log",
            false,
        );
        if got != want {
            failures.push(format!(
                "maintenance_scheduler_defaults_match_design: got {got:?}, want {want:?}"
            ));
        }

        let c = MaintenanceCompactionConfig::default();
        let got = (
            c.target_file_size_bytes,
            c.min_input_files,
            c.delete_file_threshold,
            c.delete_ratio_threshold,
            c.strategy.as_str(),
        );
        let want = (512 * 1024 * 1024, 5, 2, 0.0, "binpack");
        if got != want {
            failures.push(format!(
                "maintenance_compaction_and_distribution_defaults_match_design (compaction): got {got:?}, want {want:?}"
            ));
        }
        let d = MaintenanceDistributionConfig::default();
        let got = (
            d.mode,
            d.min_workers,
            d.max_inflight_groups_per_worker,
            d.group_attempts,
            d.group_timeout_secs,
            d.group_heartbeat_timeout_secs,
            d.partial_progress,
            d.partial_progress_batch,
        );
        let want = (DistributionMode::Auto, 2, 1, 2, 3600, 120, false, 10);
        if got != want {
            failures.push(format!(
                "maintenance_compaction_and_distribution_defaults_match_design (distribution): got {got:?}, want {want:?}"
            ));
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn maintenance_validation_table() {
        type Mutate = fn(&mut SqeConfig);
        // (label, mutation, needles). No needles: validation must accept.
        // Several rows share one starting config on purpose, so each
        // sequential step of the old tests is its own row.
        let cases: Vec<(&str, Mutate, &[&str])> = vec![
            (
                "maintenance_partial_progress_batch_zero_rejected_when_enabled",
                |c| {
                    c.maintenance.distribution.partial_progress = true;
                    c.maintenance.distribution.partial_progress_batch = 0;
                },
                &["partial_progress_batch is 0"],
            ),
            (
                // partial_progress_batch is inert when partial_progress is false
                // (the default): a 0 value there is never read, so it must not be
                // rejected.
                "maintenance_partial_progress_batch_zero_accepted_when_disabled",
                |c| {
                    c.maintenance.distribution.partial_progress = false;
                    c.maintenance.distribution.partial_progress_batch = 0;
                },
                &[],
            ),
            (
                "maintenance_active_without_principal_is_rejected",
                |c| c.maintenance.mode = MaintenanceMode::Advisory,
                &["maintenance.principal"],
            ),
            (
                "maintenance_zero_tick_rejected",
                |c| c.maintenance.scheduler.tick_secs = 0,
                &["tick_secs"],
            ),
            (
                "maintenance_zero_lease_ttl_rejected",
                |c| c.maintenance.scheduler.lease_ttl_secs = 0,
                &["lease_ttl_secs"],
            ),
            (
                "maintenance_scheduler_enabled_without_lease_requires_ack",
                |c| {
                    c.maintenance.scheduler.enabled = true;
                    c.maintenance.scheduler.lease = LeaseMode::None;
                },
                &["single_scheduler_acknowledged"],
            ),
            (
                "maintenance_scheduler_enabled_without_lease_requires_ack (acknowledged)",
                |c| {
                    c.maintenance.scheduler.enabled = true;
                    c.maintenance.scheduler.lease = LeaseMode::None;
                    c.maintenance.scheduler.single_scheduler_acknowledged = true;
                },
                &[],
            ),
            (
                // Phase 4d Task 3: `lease = "kubernetes"` is out of scope (only the
                // catalog-native lease is wired into the scheduler); an enabled
                // scheduler must not silently start with a backend that does not
                // exist.
                "maintenance_scheduler_enabled_with_kubernetes_lease_is_rejected",
                |c| {
                    c.maintenance.scheduler.enabled = true;
                    c.maintenance.scheduler.lease = LeaseMode::Kubernetes;
                },
                &["kubernetes", "not implemented"],
            ),
            (
                // Disabled scheduler: the lease backend never matters (no tick loop
                // ever runs), so `kubernetes` is not rejected in that case.
                "maintenance_scheduler_enabled_with_kubernetes_lease_is_rejected (disabled)",
                |c| {
                    c.maintenance.scheduler.enabled = false;
                    c.maintenance.scheduler.lease = LeaseMode::Kubernetes;
                },
                &[],
            ),
            (
                // The default lease (Catalog) must validate with the scheduler enabled.
                "maintenance_scheduler_enabled_with_kubernetes_lease_is_rejected (catalog)",
                |c| {
                    c.maintenance.scheduler.enabled = true;
                    c.maintenance.scheduler.lease = LeaseMode::Catalog;
                },
                &[],
            ),
            (
                // Default mode ("off") never requires a principal block.
                "maintenance_off_mode_passes_validation_without_principal",
                |c| {
                    assert_eq!(c.maintenance.mode, MaintenanceMode::Off);
                    assert!(c.maintenance.principal.is_none());
                },
                &[],
            ),
        ];
        let mut failures = Vec::new();
        for (label, mutate, needles) in cases {
            let mut config = valid_config();
            mutate(&mut config);
            match (config.validate(), needles.is_empty()) {
                (Ok(()), true) => {}
                (Ok(()), false) => failures.push(format!("{label}: accepted, want error")),
                (Err(e), true) => failures.push(format!("{label}: rejected: {e}")),
                (Err(e), false) => {
                    let err = e.to_string();
                    for n in needles {
                        if !err.contains(n) {
                            failures.push(format!("{label}: error lacks {n:?}: {err}"));
                        }
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn maintenance_full_block_parses() {
        let toml = r#"
[coordinator]
[auth]
[catalog]
catalog_url = ""

[maintenance]
mode = "advisory"

[maintenance.principal]
token_endpoint = "https://idp.example.com/realms/sqe/protocol/openid-connect/token"
client_id = "sqe-maintenance"
client_secret = "shh"
scope = "PRINCIPAL_ROLE:sqe_maintenance"
user_id = "svc-sqe-maintenance"
roles = ["maintenance"]
refresh_skew_secs = 45

[maintenance.scheduler]
enabled = true
tick_secs = 30
schedule = "0 3 * * *"
jitter_secs = 300
max_concurrent_jobs = 2
lease = "catalog"
lease_ttl_secs = 120
state_table = "sqe_system.maintenance_log"
single_scheduler_acknowledged = false

[maintenance.compaction]
target_file_size_bytes = 268435456
min_input_files = 3
delete_file_threshold = 1
delete_ratio_threshold = 0.3
strategy = "sort"

[maintenance.distribution]
mode = "local"
min_workers = 1
max_inflight_groups_per_worker = 2
group_attempts = 3
group_timeout_secs = 1800
group_heartbeat_timeout_secs = 60
partial_progress = true
partial_progress_batch = 5
"#;
        let cfg: SqeConfig = toml::from_str(toml).expect("full [maintenance] block parses");
        assert_eq!(cfg.maintenance.mode, MaintenanceMode::Advisory);

        let principal = cfg.maintenance.principal.expect("principal block present");
        assert_eq!(principal.client_id, "sqe-maintenance");
        assert_eq!(principal.user_id, "svc-sqe-maintenance");
        assert_eq!(principal.roles, vec!["maintenance".to_string()]);
        assert_eq!(principal.refresh_skew_secs, 45);
        assert_eq!(
            principal.scope,
            Some("PRINCIPAL_ROLE:sqe_maintenance".to_string())
        );

        let sched = &cfg.maintenance.scheduler;
        assert!(sched.enabled);
        assert_eq!(sched.tick_secs, 30);
        assert_eq!(sched.lease, LeaseMode::Catalog);
        assert_eq!(sched.lease_ttl_secs, 120);

        let compaction = &cfg.maintenance.compaction;
        assert_eq!(compaction.target_file_size_bytes, 268_435_456);
        assert_eq!(compaction.min_input_files, 3);
        assert_eq!(compaction.delete_file_threshold, 1);
        assert_eq!(compaction.delete_ratio_threshold, 0.3);
        assert_eq!(compaction.strategy, "sort");

        let dist = &cfg.maintenance.distribution;
        assert_eq!(dist.mode, DistributionMode::Local);
        assert_eq!(dist.min_workers, 1);
        assert_eq!(dist.max_inflight_groups_per_worker, 2);
        assert_eq!(dist.group_attempts, 3);
        assert_eq!(dist.group_timeout_secs, 1800);
        assert_eq!(dist.group_heartbeat_timeout_secs, 60);
        assert!(dist.partial_progress);
        assert_eq!(dist.partial_progress_batch, 5);
    }

    /// #637 item 4: the `[query]` byte sizes fail at load, naming the field,
    /// instead of at the first query (`max_query_memory`) or silently as
    /// zero (`distribution_threshold`, `target_task_size`).
    #[test]
    fn query_byte_sizes_are_validated_at_load() {
        let mut config = valid_config();
        config.query.distribution_threshold = "8X".to_string();
        config.query.target_task_size = "lots".to_string();
        config.query.max_query_memory = "256 MBs".to_string();
        let err = config.validate().unwrap_err().to_string();
        for field in [
            "query.distribution_threshold = \"8X\"",
            "query.target_task_size = \"lots\"",
            "query.max_query_memory = \"256 MBs\"",
        ] {
            assert!(err.contains(field), "expected {field} in: {err}");
        }

        let mut config = valid_config();
        config.query.fanout_buffer_budget = "0".to_string();
        config.query.runtime_filter_inlist_max_size = "4MB".to_string();
        assert!(config.validate().is_ok());
    }

    /// #637 item 4: the OpenLineage rules are part of `validate()`, so a
    /// block the coordinator would refuse when building its observer is
    /// refused by every binary at load.
    #[test]
    fn openlineage_rules_run_inside_validate() {
        let mut config = valid_config();
        config.metrics.openlineage.enabled = true;
        config.metrics.openlineage.file_path = String::new();
        config.metrics.openlineage.http_endpoint = String::new();
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("metrics.openlineage.enabled requires at least one of file_path or http_endpoint"),
            "got: {err}"
        );

        // Disabled: the block is not consulted, however it is filled in.
        let mut config = valid_config();
        config.metrics.openlineage.enabled = false;
        config.metrics.openlineage.auth_mode = "bearer".to_string();
        assert!(config.validate().is_ok());
    }

    /// 604: `quack_query` is off by default and fails closed when enabled
    /// without roles or hosts.
    #[test]
    fn quack_client_is_off_by_default_and_fails_closed_when_half_configured() {
        let mut config = valid_config();
        assert!(!config.quack_client.permits(&["analyst".to_string()]));
        assert!(config.validate().is_ok());

        config.quack_client.enabled = true;
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("quack_client.allowed_roles"), "{err}");
        assert!(err.contains("quack_client.allowed_hosts"), "{err}");
        // Enabled but roles empty: still nobody gets the function.
        assert!(!config.quack_client.permits(&["analyst".to_string()]));

        config.quack_client.allowed_roles = vec!["quack-users".to_string()];
        config.quack_client.allowed_hosts = vec!["quack-peer:9495".to_string()];
        assert!(config.validate().is_ok());
        assert!(config.quack_client.permits(&["quack-users".to_string()]));
        assert!(!config.quack_client.permits(&["analyst".to_string()]));
        assert!(!config.quack_client.permits(&[]));

        config.quack_client.allowed_hosts = vec!["quack-peer".to_string()];
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("must be host:port"), "{err}");
    }

    /// Helper to build a valid config for validation tests.
    fn valid_config() -> SqeConfig {
        SqeConfig {
            mcp: Default::default(),
            quack_client: Default::default(),
            coordinator: CoordinatorConfig {
                flight_sql_port: 50051,
                trino_http_port: 8080,
                trino_https_port: 0,
                trino_tls: TlsConfig::default(),
                public_base_url: None,
                quack_port: 0,
                mode: ServerMode::Hybrid,
                worker_urls: vec![],
                debug: false,
                tls: TlsConfig::default(),
                worker_secret: SecretString::default(),
                allow_unauthenticated_workers: false,
                ticket_signing_key_file: String::new(),
                ticket_ttl_secs: default_ticket_ttl_secs(),
                allow_unverified_advertise: false,
                distributed_credentials: DistributedCredentialMode::Auto,
                memory_limit: default_coordinator_memory(),
                memory_limit_auto_fraction: default_memory_limit_auto_fraction(),
                process_headroom: default_process_headroom(),
                memory_pool: MemoryPoolKind::Greedy,
                unspillable_headroom_percent: default_unspillable_headroom_percent(),
                spill_to_disk: true,
                spill_dir: default_coordinator_spill_dir(),
                spill_compression: default_spill_compression(),
                spill_max_bytes: default_coordinator_spill_max_bytes(),
                flight_compression: default_flight_compression(),
                worker_flight_compression: default_worker_flight_compression(),
                runtime_stack_mib: default_runtime_stack_mib(),
                max_workers: default_max_workers(),
                transport: GrpcTransportConfig::default(),
                worker_connect_timeout_secs: default_worker_connect_timeout(),
                worker_rpc_timeout_secs: default_worker_rpc_timeout(),
                auth_handshake_timeout_secs: default_auth_handshake_timeout_secs(),
                health_check_interval_secs: default_health_check_interval_secs(),
                health_check_max_failures: default_health_check_max_failures(),
                credential_refresh_interval_secs: default_credential_refresh_interval_secs(),
                credential_push_connect_timeout_secs: default_credential_push_connect_timeout_secs(
                ),
                credential_push_request_timeout_secs: default_credential_push_request_timeout_secs(
                ),
                shutdown_drain_secs: default_shutdown_drain_secs(),
                production_mode: false,
                session_context_cache_ttl_secs: default_session_context_cache_ttl_secs(),
            },
            worker: WorkerConfig::default(),
            auth: AuthConfig {
                keycloak_url: "https://keycloak.example.com".to_string(),
                realm: "sqe".to_string(),
                client_id: "sqe-client".to_string(),
                client_secret: SecretString::default(),
                token_endpoint: String::new(),
                token_refresh_buffer_secs: 60,
                ssl_verification: true,
                tls_skip_verify: false,
                roles_claim: default_roles_claim(),
                providers: Vec::new(),
                role_mappings: std::collections::HashMap::new(),
                external: None,
                admin_roles: default_admin_roles(),
                refresh_roles: Vec::new(),
                catalog_token_exchange: None,
            },
            catalog: CatalogConfig {
                catalog_url: "https://polaris.example.com".to_string(),
                warehouse: "wh".to_string(),
                backend: CatalogBackend::default(),
                metadata_cache_ttl_secs: 30,
                circuit_breaker_failure_classes: default_breaker_failure_classes(),
                tvf_prefixes: Vec::new(),
                request_timeout_secs: 30,
                connect_timeout_secs: 5,
                authorization_recheck_secs: 10,
                revalidate_each_statement: None,
                default_table_format_version: 3,
                trust_sort_order: false,
                namespace_visibility_filter: true,
                small_file_threshold_mb: 3,
                parquet_compression: "zstd".to_string(),
                manifest_concurrency: 64,
                scan_fetch_ahead: None,
                scan_memory_wait_ms: default_scan_memory_wait_ms(),
                string_view: true,
                scan_static_row_filter: false,
                runtime_filters: RuntimeFiltersConfig::default(),
                auth: None,
                storage: None,
                require_vended_credentials: false,
                access_delegation: AccessDelegation::None,
                credentials: None,
                engine_write: false,
                identifier_case: IdentifierCase::Lower,
            },
            catalogs: HashMap::new(),
            storage: StorageConfig::default(),
            policy: PolicyConfig::default(),
            access_control: AccessControlConfig::default(),
            metrics: MetricsConfig::default(),
            rate_limit: RateLimitConfig::default(),
            security: SecurityConfig::default(),
            session: SessionConfig::default(),
            query: QueryConfig::default(),
            query_cache: QueryCacheConfig::default(),
            query_history: QueryHistoryConfig::default(),
            maintenance: MaintenanceConfig::default(),
            hive: HiveConfig::default(),
        }
    }

    #[test]
    fn test_validate_accepts_missing_legacy_catalog_url() {
        let mut config = valid_config();
        config.catalog.catalog_url = String::new();
        assert!(config.validate().is_ok());
        assert!(config.flattened_catalogs().is_empty());
    }

    #[test]
    fn legacy_catalog_url_defaults_to_absent() {
        #[derive(serde::Deserialize)]
        struct Wrap {
            catalog: CatalogConfig,
        }

        let parsed: Wrap = toml::from_str("[catalog]\n").expect("catalog URL is optional");
        assert!(parsed.catalog.catalog_url.is_empty());
    }

    #[test]
    fn test_validate_no_auth_backend() {
        let mut config = valid_config();
        config.auth.keycloak_url = String::new();
        config.auth.token_endpoint = String::new();
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("auth.keycloak_url or auth.token_endpoint"),
            "Expected auth backend error, got: {err}"
        );
    }

    #[test]
    fn test_validate_token_endpoint_suffices() {
        let mut config = valid_config();
        config.auth.keycloak_url = String::new();
        config.auth.token_endpoint = "https://token.example.com/token".to_string();
        assert!(config.validate().is_ok());
    }

    // #276: legacy flat endpoint config + [[auth.providers]] is ambiguous.
    fn oidc_provider_for_validate() -> AuthProviderConfig {
        AuthProviderConfig::OidcPassword {
            token_url: "https://idp.example.com/token".to_string(),
            client_id: "sqe".to_string(),
            client_secret: String::new(),
            roles_claim: "realm_access.roles".to_string(),
            subject_claim: "sub".to_string(),
            email_claim: String::new(),
            groups_claim: String::new(),
            fallthrough_on_reject: false,
        }
    }

    #[test]
    fn warns_when_legacy_keycloak_url_set_with_providers() {
        let mut config = valid_config(); // valid_config sets keycloak_url
        config.auth.providers = vec![oidc_provider_for_validate()];
        // Non-fatal (3 quickstarts intentionally set both), but warned.
        assert!(config.validate().is_ok());
        let w = config.legacy_auth_ignored_warning().expect("warning");
        assert!(w.contains("IGNORED"), "got: {w}");
    }

    #[test]
    fn warns_when_legacy_token_endpoint_set_with_providers() {
        let mut config = valid_config();
        config.auth.keycloak_url = String::new();
        config.auth.token_endpoint = "https://token.example.com/token".to_string();
        config.auth.providers = vec![oidc_provider_for_validate()];
        assert!(config.legacy_auth_ignored_warning().is_some());
    }

    #[test]
    fn no_warning_for_providers_without_legacy_endpoints() {
        let mut config = valid_config();
        config.auth.keycloak_url = String::new();
        config.auth.token_endpoint = String::new();
        config.auth.providers = vec![oidc_provider_for_validate()];
        assert!(config.validate().is_ok(), "{:?}", config.validate());
        assert!(config.legacy_auth_ignored_warning().is_none());
    }

    #[test]
    fn no_warning_for_shared_client_secret_with_providers() {
        // The shared [auth].client_secret is fine alongside providers (the
        // oidc_password provider may inherit it); only legacy ENDPOINT fields
        // trigger the precedence warning.
        let mut config = valid_config();
        config.auth.keycloak_url = String::new();
        config.auth.token_endpoint = String::new();
        config.auth.client_secret = SecretString::new("shared".to_string());
        config.auth.providers = vec![oidc_provider_for_validate()];
        assert!(config.legacy_auth_ignored_warning().is_none());
    }

    // ── Insecure-transport fail-closed (issue #211) ─────────────

    /// `(label, mutation, needles)`: a validation row.
    type ValidateCase<'a> = (&'a str, fn(&mut SqeConfig), &'a [&'a str]);

    /// Run `(label, mutation, needles)` rows against `valid_config()`.
    /// No needles: validation must accept; otherwise the error must contain
    /// every needle.
    fn validate_row_failures(cases: Vec<ValidateCase>) -> Vec<String> {
        let mut failures = Vec::new();
        for (label, mutate, needles) in cases {
            let mut config = valid_config();
            mutate(&mut config);
            match (config.validate(), needles.is_empty()) {
                (Ok(()), true) => {}
                (Ok(()), false) => failures.push(format!("{label}: accepted, want error")),
                (Err(e), true) => failures.push(format!("{label}: rejected: {e}")),
                (Err(e), false) => {
                    let err = e.to_string();
                    for n in needles {
                        if !err.contains(n) {
                            failures.push(format!("{label}: error lacks {n:?}: {err}"));
                        }
                    }
                }
            }
        }
        failures
    }

    // ── Insecure-transport fail-closed (issue #211) ─────────────
    #[test]
    fn validate_distributed_transport_table() {
        let cases: Vec<ValidateCase> = vec![
            (
                // Coordinator side: a non-loopback worker URL with no TLS and no
                // opt-in must be rejected.
                "test_validate_rejects_distributed_non_loopback_without_tls",
                |c| {
                    c.coordinator.worker_urls =
                        vec!["http://worker-1.svc.cluster.local:50052".to_string()];
                    c.coordinator.worker_secret = SecretString::new("shared".to_string());
                },
                &["non-loopback peer", "allow_insecure_transport"],
            ),
            (
                // Worker side: a non-loopback coordinator URL with no TLS and no
                // opt-in must be rejected.
                "test_validate_rejects_distributed_worker_non_loopback_without_tls",
                |c| {
                    c.worker.coordinator_url =
                        "http://coordinator.svc.cluster.local:50051".to_string();
                    c.worker.worker_secret = "shared".to_string();
                },
                &["non-loopback peer"],
            ),
            (
                "test_validate_allows_distributed_non_loopback_with_opt_in",
                |c| {
                    c.coordinator.worker_urls =
                        vec!["http://worker-1.svc.cluster.local:50052".to_string()];
                    c.coordinator.worker_secret = SecretString::new("shared".to_string());
                    c.security.allow_insecure_transport = true;
                },
                &[],
            ),
            (
                // All-loopback dev setup stays usable without TLS.
                "test_validate_allows_loopback_distributed_without_tls",
                |c| {
                    c.coordinator.worker_urls = vec!["http://127.0.0.1:50052".to_string()];
                    c.worker.coordinator_url = "http://localhost:50051".to_string();
                    c.coordinator.worker_secret = SecretString::new("shared".to_string());
                    c.worker.worker_secret = "shared".to_string();
                },
                &[],
            ),
        ];
        let mut failures = validate_row_failures(cases);

        // TLS-enabled distributed must not raise the transport error. The paths
        // are validated elsewhere, so this row only checks the error text.
        let mut config = valid_config();
        config.coordinator.worker_urls =
            vec!["http://worker-1.svc.cluster.local:50052".to_string()];
        config.coordinator.worker_secret = SecretString::new("shared".to_string());
        // is_enabled() only checks the strings are non-empty; the paths are
        // validated elsewhere and the existing valid_config skips that check.
        config.coordinator.tls.cert_file = "/etc/sqe/tls.crt".to_string();
        config.coordinator.tls.key_file = "/etc/sqe/tls.key".to_string();
        let err = config
            .validate()
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        if err.contains("non-loopback peer") {
            failures.push(format!(
                "test_validate_allows_distributed_non_loopback_with_tls: raised the transport error: {err}"
            ));
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn validate_worker_secret_guard_table() {
        let cases: Vec<ValidateCase> = vec![
            (
                // #6: distributed mode with no worker_secret used to log a SECURITY
                // error and continue booting, leaving the heartbeat handler open to
                // any reachable client. validate() must now refuse.
                "validate_rejects_distributed_without_worker_secret",
                |c| {
                    c.coordinator.worker_urls = vec!["http://worker-1:50051".to_string()];
                    c.coordinator.worker_secret = SecretString::default();
                    c.coordinator.allow_unauthenticated_workers = false;
                },
                &["worker_urls", "worker_secret"],
            ),
            (
                // Non-loopback peer without TLS: waive the transport rule so this
                // row stays focused on the worker_secret guard. The explicit
                // opt-in is allowed, visible in config diffs.
                "validate_accepts_distributed_when_explicitly_unauthenticated",
                |c| {
                    c.coordinator.worker_urls = vec!["http://worker-1:50051".to_string()];
                    c.coordinator.worker_secret = SecretString::default();
                    c.coordinator.allow_unauthenticated_workers = true;
                    c.security.allow_insecure_transport = true;
                },
                &[],
            ),
            (
                "validate_accepts_distributed_with_worker_secret",
                |c| {
                    c.coordinator.worker_urls = vec!["http://worker-1:50051".to_string()];
                    c.coordinator.worker_secret =
                        SecretString::new("shared-secret-value".to_string());
                    c.security.allow_insecure_transport = true;
                },
                &[],
            ),
            (
                // No workers configured -> secret irrelevant, no error.
                "validate_accepts_single_node_without_worker_secret",
                |c| {
                    c.coordinator.worker_urls.clear();
                    c.coordinator.worker_secret = SecretString::default();
                },
                &[],
            ),
            (
                // #22 + #35: a worker that registers with a coordinator but has an
                // empty `worker_secret` would accept unauthenticated scan tickets
                // and credential refresh actions from anyone with network reach.
                // validate() must refuse unless the operator explicitly waives.
                "validate_rejects_worker_without_secret",
                |c| {
                    c.worker.coordinator_url = "http://coordinator:50051".to_string();
                    c.worker.worker_secret = String::new();
                    c.worker.allow_unauthenticated = false;
                },
                &["worker.coordinator_url", "worker.worker_secret"],
            ),
            (
                "validate_accepts_worker_when_explicitly_unauthenticated",
                |c| {
                    c.worker.coordinator_url = "http://coordinator:50051".to_string();
                    c.worker.worker_secret = String::new();
                    c.worker.allow_unauthenticated = true;
                    c.security.allow_insecure_transport = true;
                },
                &[],
            ),
            (
                "validate_accepts_worker_with_secret",
                |c| {
                    c.worker.coordinator_url = "http://coordinator:50051".to_string();
                    c.worker.worker_secret = "shared-secret-value".to_string();
                    c.security.allow_insecure_transport = true;
                },
                &[],
            ),
            (
                // A worker not pointed at any coordinator is not exposed to the
                // distributed-mode threat model; no error.
                "validate_accepts_standalone_worker_without_secret",
                |c| {
                    c.worker.coordinator_url = String::new();
                    c.worker.worker_secret = String::new();
                },
                &[],
            ),
        ];
        let failures = validate_row_failures(cases);
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_host_is_loopback_helper() {
        assert!(host_is_loopback("127.0.0.1"));
        assert!(host_is_loopback("127.5.6.7"));
        assert!(host_is_loopback("::1"));
        assert!(host_is_loopback("[::1]"));
        assert!(host_is_loopback("localhost"));
        assert!(host_is_loopback("LOCALHOST"));
        assert!(!host_is_loopback("0.0.0.0"));
        assert!(!host_is_loopback("10.0.0.5"));
        assert!(!host_is_loopback("worker.svc.cluster.local"));
    }

    #[test]
    fn validate_rejects_zero_interval_table() {
        type Mutate = fn(&mut SqeConfig);
        let cases: Vec<(&str, Mutate, &str)> = vec![
            // #80
            (
                "test_validate_rejects_zero_snapshot_interval",
                |c| c.session.snapshot_interval_secs = 0,
                "session.snapshot_interval_secs must be > 0",
            ),
            // #80
            (
                "test_validate_rejects_zero_heartbeat_interval",
                |c| c.worker.heartbeat_interval_secs = 0,
                "worker.heartbeat_interval_secs must be > 0",
            ),
            // #80
            (
                "test_validate_rejects_zero_replay_interval",
                |c| c.metrics.openlineage.replay_interval_secs = 0,
                "metrics.openlineage.replay_interval_secs must be > 0",
            ),
        ];
        let mut failures = Vec::new();
        for (label, mutate, needle) in cases {
            let mut config = valid_config();
            mutate(&mut config);
            match config.validate() {
                Ok(()) => failures.push(format!("{label}: accepted")),
                Err(e) if !e.to_string().contains(needle) => {
                    failures.push(format!("{label}: error lacks {needle:?}: {e}"))
                }
                Err(_) => {}
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_validate_trino_https_port_needs_a_certificate() {
        let mut config = valid_config();
        config.coordinator.trino_https_port = 8443;
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("trino_https_port is set but [coordinator.trino_tls]"),
            "Expected missing certificate error, got: {err}"
        );
        config.coordinator.trino_tls = TlsConfig {
            cert_file: "/nonexistent/tls.crt".to_string(),
            key_file: "/nonexistent/tls.key".to_string(),
            ..TlsConfig::default()
        };
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("coordinator.trino_tls.cert_file '/nonexistent/tls.crt' not found"),
            "Expected missing file error, got: {err}"
        );
        config.coordinator.trino_tls = fixture_server_tls();
        config.validate().expect("certificate configured");
    }

    fn fixture_server_tls() -> TlsConfig {
        let fixture = |name: &str| {
            format!(
                "{}/tests/fixtures/tls/{name}",
                env!("CARGO_MANIFEST_DIR")
            )
        };
        TlsConfig {
            cert_file: fixture("server.crt"),
            key_file: fixture("server.key"),
            ..TlsConfig::default()
        }
    }

    #[test]
    fn test_validate_trino_https_port_conflicts() {
        let mut config = valid_config();
        config.coordinator.trino_tls = fixture_server_tls();
        config.coordinator.trino_https_port = config.coordinator.trino_http_port;
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("trino_https_port and coordinator.trino_http_port"),
            "Expected port conflict error, got: {err}"
        );
        config.coordinator.trino_https_port = config.metrics.prometheus_port + 1;
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("trino_https_port and health/web port"),
            "Expected port conflict error, got: {err}"
        );
        // HTTPS only: the plain port off, TLS on 8080 itself.
        config.coordinator.trino_http_port = 0;
        config.coordinator.trino_https_port = 8080;
        config.validate().expect("TLS-only Trino listener");
    }

    #[test]
    fn validate_rejects_bad_values_table() {
        let cases: Vec<ValidateCase> = vec![
            ("test_validate_valid_config", |_| {}, &[]),
            (
                "test_validate_missing_client_id",
                |c| c.auth.client_id = String::new(),
                &["auth.client_id is required"],
            ),
            (
                "test_validate_rejects_malformed_catalog_url",
                |c| c.catalog.catalog_url = "not a url".to_string(),
                &["catalog.catalog_url", "not a valid URL"],
            ),
            (
                "test_validate_rejects_malformed_memory_limit",
                |c| c.coordinator.memory_limit = "12XYZ".to_string(),
                &["coordinator.memory_limit"],
            ),
            (
                "test_validate_rejects_malformed_worker_url",
                |c| {
                    c.coordinator.worker_urls =
                        vec!["http://good.example".to_string(), "://broken".to_string()];
                    c.coordinator.worker_secret = SecretString::new("s".to_string());
                },
                &["coordinator.worker_urls[1]", "not a valid URL"],
            ),
            (
                "test_validate_rejects_trace_sample_rate_outside_unit_interval (below)",
                |c| c.metrics.trace_sample_rate = -0.01,
                &["metrics.trace_sample_rate must be between 0.0 and 1.0"],
            ),
            (
                "test_validate_rejects_trace_sample_rate_outside_unit_interval (above)",
                |c| c.metrics.trace_sample_rate = 1.01,
                &["metrics.trace_sample_rate must be between 0.0 and 1.0"],
            ),
            (
                "test_validate_flight_trino_port_conflict",
                |c| {
                    c.coordinator.flight_sql_port = 8080;
                    c.coordinator.trino_http_port = 8080;
                },
                &["flight_sql_port", "trino_http_port"],
            ),
            (
                "test_validate_flight_metrics_port_conflict",
                |c| {
                    c.coordinator.flight_sql_port = 9090;
                    c.metrics.prometheus_port = 9090;
                },
                &["flight_sql_port", "prometheus_port"],
            ),
            (
                "test_validate_multiple_errors",
                |c| {
                    c.auth.client_id = String::new();
                    c.catalog.catalog_url = "  ".to_string();
                },
                &["auth.client_id", "catalog.catalog_url"],
            ),
            (
                // #131: when `per_user_memory_budget` is smaller than
                // `max_query_memory`, every query is rejected on admission.
                // Validate at config-load instead.
                "validate_rejects_per_user_budget_below_max_query_memory",
                |c| {
                    c.query.max_query_memory = "32GB".to_string();
                    c.query.per_user_memory_budget = "1GB".to_string();
                },
                &["per_user_memory_budget", "max_query_memory"],
            ),
            (
                // #131
                "validate_accepts_per_user_budget_equal_to_max_query_memory",
                |c| {
                    c.query.max_query_memory = "32GB".to_string();
                    c.query.per_user_memory_budget = "32GB".to_string();
                },
                &[],
            ),
            (
                // #131: "0" disables the gate, so the size relationship is irrelevant.
                "validate_accepts_per_user_budget_disabled",
                |c| {
                    c.query.max_query_memory = "32GB".to_string();
                    c.query.per_user_memory_budget = "0".to_string();
                },
                &[],
            ),
            (
                "validate_rejects_ranger_zero_timeout",
                |c| {
                    c.policy.engine = PolicyEngine::Ranger;
                    c.policy.ranger.url = "http://ranger:6080".to_string();
                    c.policy.ranger.service_name = "hive".to_string();
                    c.policy.ranger.timeout_secs = 0;
                },
                &["policy.ranger.timeout_secs"],
            ),
            (
                "validate_rejects_ranger_zero_breaker_threshold",
                |c| {
                    c.policy.engine = PolicyEngine::Ranger;
                    c.policy.ranger.url = "http://ranger:6080".to_string();
                    c.policy.ranger.service_name = "hive".to_string();
                    c.policy.ranger.breaker_failure_threshold = 0;
                },
                &["policy.ranger.breaker_failure_threshold"],
            ),
            (
                // The Ranger numeric guards must not affect non-Ranger
                // deployments: the engine stays at its default (not Ranger), so
                // these zeros are ignored.
                "validate_ranger_guards_do_not_fire_for_other_engines",
                |c| {
                    c.policy.ranger.timeout_secs = 0;
                    c.policy.ranger.breaker_failure_threshold = 0;
                },
                &[],
            ),
            (
                // A disabled table metadata cache (ttl=0) makes every tag lookup
                // miss, and the rewriter now fails closed on an unknown tag state,
                // denying every query. Reject the misconfig at load time under a
                // policy engine.
                "validate_rejects_zero_metadata_cache_ttl_under_policy_engine",
                |c| {
                    c.policy.engine = PolicyEngine::Ranger;
                    c.policy.ranger.url = "http://ranger:6080".to_string();
                    c.policy.ranger.service_name = "hive".to_string();
                    c.catalog.metadata_cache_ttl_secs = 0;
                },
                &["catalog.metadata_cache_ttl_secs"],
            ),
            (
                // The guard fires for any non-passthrough engine, not just Ranger.
                "validate_rejects_zero_metadata_cache_ttl_under_inmemory_engine",
                |c| {
                    c.policy.engine = PolicyEngine::InMemory;
                    c.catalog.metadata_cache_ttl_secs = 0;
                },
                &["catalog.metadata_cache_ttl_secs"],
            ),
            (
                // Passthrough applies no policy, so a disabled metadata cache is a
                // legitimate tuning choice (no tag lookups happen).
                "validate_zero_metadata_cache_ttl_allowed_under_passthrough",
                |c| {
                    c.policy.engine = PolicyEngine::Passthrough;
                    c.catalog.metadata_cache_ttl_secs = 0;
                },
                &[],
            ),
            (
                "test_validate_tls_cert_without_key",
                |c| c.coordinator.tls.cert_file = "/tmp/cert.pem".to_string(),
                &["tls.key_file is missing"],
            ),
            (
                "test_validate_tls_key_without_cert",
                |c| c.coordinator.tls.key_file = "/tmp/key.pem".to_string(),
                &["tls.cert_file is missing"],
            ),
            (
                "test_validate_tls_missing_files",
                |c| {
                    c.coordinator.tls.cert_file = "/nonexistent/cert.pem".to_string();
                    c.coordinator.tls.key_file = "/nonexistent/key.pem".to_string();
                },
                &["tls.cert_file", "not found"],
            ),
            (
                "test_validate_worker_tls_cert_without_key",
                |c| {
                    c.worker.tls = Some(TlsConfig {
                        cert_file: "/tmp/worker.crt".to_string(),
                        ..TlsConfig::default()
                    });
                },
                &["worker.tls.key_file is missing"],
            ),
        ];
        let failures = validate_row_failures(cases);
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_validate_mcp_requires_oauth_resource_metadata() {
        let mut config = valid_config();
        config.mcp.enabled = true;
        config.mcp.port = 8081;
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("mcp.resource_uri"), "got: {err}");
        assert!(err.contains("mcp.authorization_servers"), "got: {err}");
    }

    #[test]
    fn test_validate_mcp_accepts_secure_read_only_config() {
        let mut config = valid_config();
        config.mcp.enabled = true;
        config.mcp.port = 8081;
        config.mcp.resource_uri = "https://sqe.example.com/mcp".to_string();
        config.mcp.authorization_servers = vec!["https://idp.example.com/realm".to_string()];
        config.validate().expect("valid MCP config");
    }

    #[test]
    fn test_validate_mcp_write_mode_requires_scope_and_role() {
        let mut config = valid_config();
        config.mcp.enabled = true;
        config.mcp.port = 8081;
        config.mcp.resource_uri = "https://sqe.example.com/mcp".to_string();
        config.mcp.authorization_servers = vec!["https://idp.example.com/realm".to_string()];
        config.mcp.allow_writes = true;
        config.mcp.write_scope.clear();
        config.mcp.write_roles.clear();
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("write-capable MCP"), "got: {err}");
    }

    // -----------------------------------------------------------------------
    // [mcp.auth] modes: oauth (default), static principals, anonymous
    // -----------------------------------------------------------------------

    fn mcp_enabled_config() -> SqeConfig {
        let mut config = valid_config();
        config.mcp.enabled = true;
        config.mcp.port = 8081;
        config.mcp.resource_uri = "https://sqe.example.com/mcp".to_string();
        config
    }

    fn b64(value: &str) -> String {
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, value)
    }

    fn provider_from_toml(toml: &str) -> AuthProviderConfig {
        toml::from_str(toml).expect("auth provider TOML parses")
    }

    fn static_principal(user: &str, roles: &[&str], token: &str) -> McpPrincipalConfig {
        McpPrincipalConfig {
            user: user.to_string(),
            roles: roles.iter().map(|r| r.to_string()).collect(),
            token_env: String::new(),
            token_b64: b64(token),
            default_catalog: None,
            default_schema: None,
        }
    }

    /// Run `(label, mutation, needles)` rows against `mcp_enabled_config()`.
    /// No needles: validation must accept; otherwise the error must contain
    /// every needle.
    fn mcp_validate_failures(cases: Vec<ValidateCase>) -> Vec<String> {
        let mut failures = Vec::new();
        for (label, mutate, needles) in cases {
            let mut config = mcp_enabled_config();
            mutate(&mut config);
            match (config.validate(), needles.is_empty()) {
                (Ok(()), true) => {}
                (Ok(()), false) => failures.push(format!("{label}: accepted, want error")),
                (Err(e), true) => failures.push(format!("{label}: rejected: {e}")),
                (Err(e), false) => {
                    let err = e.to_string();
                    for n in needles {
                        if !err.contains(n) {
                            failures.push(format!("{label}: error lacks {n:?}: {err}"));
                        }
                    }
                }
            }
        }
        failures
    }

    #[test]
    fn mcp_validate_table() {
        const IDP_URL: &str = "https://idp.example.com/realm";
        let cases: Vec<ValidateCase> = vec![
            (
                "mcp_bind_address_that_does_not_parse_fails_validation",
                |c| c.mcp.bind_address = "sqe.internal".to_string(),
                &["mcp.bind_address"],
            ),
            (
                "mcp_anonymous_mode_is_refused_when_an_idp_is_configured",
                |c| {
                    c.mcp.auth.mode = McpAuthMode::Anonymous;
                    c.auth.providers = vec![provider_from_toml(
                        r#"
            type = "bearer_token"
            jwks_url = "https://idp.example.com/certs"
            issuer = "https://idp.example.com"
            audience = "https://sqe.example.com/mcp"
        "#,
                    )];
                },
                &["mcp.auth.mode = \"anonymous\"", "bearer_token"],
            ),
            (
                "mcp_anonymous_mode_is_allowed_alongside_non_idp_providers",
                |c| {
                    c.mcp.auth.mode = McpAuthMode::Anonymous;
                    c.auth.providers = vec![provider_from_toml(
                        r#"type = "api_key"
keys_file = "/tmp/unused-keys.toml""#,
                    )];
                },
                &[],
            ),
            (
                "mcp_anonymous_mode_needs_no_authorization_servers",
                |c| c.mcp.auth.mode = McpAuthMode::Anonymous,
                &[],
            ),
            (
                "mcp_anonymous_mode_refuses_writes",
                |c| {
                    c.mcp.auth.mode = McpAuthMode::Anonymous;
                    c.mcp.allow_writes = true;
                },
                &["anonymous", "allow_writes"],
            ),
            (
                "mcp_anonymous_mode_is_refused_in_production",
                |c| {
                    c.coordinator.production_mode = true;
                    c.mcp.resource_uri = "https://sqe.example.com/mcp".to_string();
                    c.mcp.auth.mode = McpAuthMode::Anonymous;
                },
                &["anonymous", "production_mode"],
            ),
            (
                // `oauth` mode reads scopes out of the bearer's payload and leaves
                // signature checking to the auth chain. An `anonymous` provider
                // checks nothing, so an unsigned JWT carrying
                // `{"scope":"sqe:mcp:read"}` would pass both gates and reach data
                // the engine's own credentials can read.
                "mcp_oauth_mode_is_refused_with_an_anonymous_provider",
                |c| {
                    c.mcp.authorization_servers = vec![IDP_URL.to_string()];
                    c.auth.providers = vec![provider_from_toml(
                        r#"
            type = "anonymous"
            user = "anonymous"
        "#,
                    )];
                },
                &["anonymous", "mcp.auth.mode"],
            ),
            (
                "mcp_static_mode_is_allowed_with_an_anonymous_provider",
                |c| {
                    c.mcp.auth.mode = McpAuthMode::Static;
                    c.mcp.auth.principals = vec![static_principal(
                        "mcp-reader",
                        &["reader"],
                        "a-sufficiently-long-token",
                    )];
                    c.auth.providers = vec![provider_from_toml(
                        r#"
            type = "anonymous"
            user = "anonymous"
        "#,
                    )];
                },
                &[],
            ),
            (
                "mcp_static_mode_requires_at_least_one_principal",
                |c| c.mcp.auth.mode = McpAuthMode::Static,
                &["mcp.auth.principals"],
            ),
            (
                "mcp_static_mode_needs_no_authorization_servers",
                |c| {
                    c.mcp.auth.mode = McpAuthMode::Static;
                    c.mcp.auth.principals = vec![static_principal(
                        "mcp-reader",
                        &["reader"],
                        "a-sufficiently-long-token",
                    )];
                },
                &[],
            ),
            (
                "mcp_write_catalogs_without_writes_is_a_misconfiguration",
                |c| {
                    c.mcp.authorization_servers = vec![IDP_URL.to_string()];
                    c.mcp.write_catalogs = vec!["iceberg".to_string()];
                },
                &["write_catalogs", "allow_writes"],
            ),
            (
                "mcp_write_catalogs_refuses_an_empty_name",
                |c| {
                    c.mcp.authorization_servers = vec![IDP_URL.to_string()];
                    c.mcp.allow_writes = true;
                    c.mcp.write_catalogs = vec!["iceberg".to_string(), "  ".to_string()];
                },
                &["empty catalog name"],
            ),
            (
                "mcp_static_mode_refuses_writes_without_a_writer_principal",
                |c| {
                    c.mcp.auth.mode = McpAuthMode::Static;
                    c.mcp.allow_writes = true;
                    c.mcp.auth.principals = vec![static_principal(
                        "mcp-reader",
                        &["reader"],
                        "a-sufficiently-long-token",
                    )];
                },
                &["write_roles"],
            ),
            (
                "mcp_static_mode_accepts_a_reader_and_a_writer",
                |c| {
                    c.mcp.auth.mode = McpAuthMode::Static;
                    c.mcp.allow_writes = true;
                    c.mcp.auth.principals = vec![
                        static_principal("mcp-reader", &["reader"], "read-token-long-enough"),
                        static_principal("mcp-writer", &["data_writer"], "write-token-long-enough"),
                    ];
                },
                &[],
            ),
        ];
        let failures = mcp_validate_failures(cases);
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn mcp_static_mode_refuses_bad_principals_table() {
        let raw = |token_env: &str, token_b64: &str| McpPrincipalConfig {
            user: "mcp-reader".to_string(),
            roles: vec!["reader".to_string()],
            token_env: token_env.to_string(),
            token_b64: token_b64.to_string(),
            default_catalog: None,
            default_schema: None,
        };
        // (label, principals, needles)
        let cases: Vec<(&str, Vec<McpPrincipalConfig>, &[&str])> = vec![
            (
                "mcp_static_mode_refuses_two_principals_sharing_a_token",
                vec![
                    static_principal("mcp-reader", &["reader"], "a-sufficiently-long-token"),
                    static_principal("mcp-writer", &["data_writer"], "a-sufficiently-long-token"),
                ],
                &["same token"],
            ),
            (
                "mcp_static_mode_refuses_a_short_token",
                vec![static_principal("mcp-reader", &["reader"], "short")],
                &["16"],
            ),
            (
                "mcp_static_mode_refuses_invalid_base64",
                vec![raw("", "not valid base64!!")],
                &["token_b64"],
            ),
            (
                "mcp_static_mode_refuses_a_principal_with_no_credential",
                vec![raw("", "")],
                &["token_env", "token_b64"],
            ),
            (
                "mcp_static_mode_refuses_an_unset_token_env",
                vec![raw("SQE_MCP_TOKEN_THAT_IS_NOT_SET", "")],
                &["SQE_MCP_TOKEN_THAT_IS_NOT_SET"],
            ),
        ];
        let mut failures = Vec::new();
        for (label, principals, needles) in cases {
            let mut config = mcp_enabled_config();
            config.mcp.auth.mode = McpAuthMode::Static;
            config.mcp.auth.principals = principals;
            match config.validate() {
                Ok(()) => failures.push(format!("{label}: accepted")),
                Err(e) => {
                    let err = e.to_string();
                    for n in needles {
                        if !err.contains(n) {
                            failures.push(format!("{label}: error lacks {n:?}: {err}"));
                        }
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// #704: `--allow-all-buckets` plus `--mcp-anonymous` only on loopback.
    #[test]
    fn mcp_anonymous_with_allow_all_buckets_must_stay_on_loopback() {
        let mut config = mcp_enabled_config();
        config.mcp.auth.mode = McpAuthMode::Anonymous;
        config.storage.tvf.allow_all_object_stores = true;
        config.validate().expect("default anonymous bind is loopback");
        config.mcp.bind_address = "0.0.0.0".to_string();
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("allow_all_object_stores"), "got: {err}");
        // port = 0 rides the web listener, which binds every interface.
        config.mcp.bind_address.clear();
        config.mcp.enabled = true;
        config.mcp.port = 0;
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("allow_all_object_stores"), "got: {err}");
    }

    #[test]
    fn mcp_static_token_env_wins_over_base64() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("SQE_MCP_TEST_READ_TOKEN", "env-token-is-long-enough");
        let principal = McpPrincipalConfig {
            user: "mcp-reader".to_string(),
            roles: vec!["reader".to_string()],
            token_env: "SQE_MCP_TEST_READ_TOKEN".to_string(),
            token_b64: b64("base64-token-is-long-too"),
            default_catalog: None,
            default_schema: None,
        };
        let token = principal.resolve_token().expect("resolves");
        std::env::remove_var("SQE_MCP_TEST_READ_TOKEN");
        assert_eq!(token.expose(), "env-token-is-long-enough");
    }

    #[test]
    fn mcp_default_schema_needs_a_default_catalog() {
        let mut config = mcp_enabled_config();
        config.mcp.authorization_servers = vec!["https://idp.example.com/realm".to_string()];
        config.mcp.default_schema = Some("analytics".to_string());
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("mcp.default_schema"), "got: {err}");

        config.mcp.default_catalog = Some("iceberg".to_string());
        config.validate().expect("catalog + schema resolves");

        // A principal's schema may lean on the endpoint-wide catalog.
        config.mcp.auth.mode = McpAuthMode::Static;
        let mut principal =
            static_principal("mcp-reader", &["reader"], "a-sufficiently-long-token");
        principal.default_schema = Some("hr".to_string());
        config.mcp.auth.principals = vec![principal];
        config.validate().expect("principal schema over mcp.default_catalog");

        config.mcp.default_catalog = None;
        config.mcp.default_schema = None;
        let err = config.validate().unwrap_err().to_string();
        assert!(
            err.contains("mcp.auth.principals[mcp-reader] default_schema"),
            "got: {err}"
        );
    }

    /// Clear every variable these tests read, so one leaking from the
    /// surrounding process cannot decide the result.
    fn clear_aws_env() {
        for k in [
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_REGION",
            "AWS_DEFAULT_REGION",
            "AWS_ENDPOINT_URL",
            "AWS_ENDPOINT_URL_S3",
            "SQE_STORAGE__S3_ACCESS_KEY",
            "SQE_STORAGE__S3_SECRET_KEY",
            "SQE_STORAGE__S3_SESSION_TOKEN",
            "SQE_STORAGE__S3_REGION",
            "SQE_STORAGE__S3_ENDPOINT",
        ] {
            std::env::remove_var(k);
        }
    }

    #[test]
    fn aws_env_credentials_are_adopted_when_nothing_else_is_set() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        clear_aws_env();
        std::env::set_var("AWS_ACCESS_KEY_ID", "AKIAFROMENV");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "secret-from-env");
        std::env::set_var("AWS_REGION", "eu-central-1");

        let config = load_with_env();

        // Long-lived keys are pinned, as before.
        assert_eq!(config.storage.s3_access_key, "AKIAFROMENV");
        assert_eq!(config.storage.s3_secret_key.expose(), "secret-from-env");
        assert!(config.storage.s3_session_token.expose().is_empty());
        assert_eq!(config.storage.s3_region, "eu-central-1");
        clear_aws_env();
    }

    #[test]
    fn temporary_aws_env_credentials_are_not_pinned_into_storage() {
        // `aws configure export-credentials --format env` and an assumed role
        // put a session token in the environment. Pinning those into
        // `[storage]` froze them for the life of the server; after a few
        // hours every read failed while the process looked healthy. They
        // stay unpinned so S3 reads go through the AWS SDK chain, which reads
        // the same environment while valid and refreshes under AWS_PROFILE.
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        clear_aws_env();
        std::env::set_var("AWS_ACCESS_KEY_ID", "ASIAFROMENV");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "secret-from-env");
        std::env::set_var("AWS_SESSION_TOKEN", "token-from-env");
        std::env::set_var("AWS_REGION", "eu-central-1");

        let config = load_with_env();

        assert!(config.storage.s3_access_key.is_empty(), "temporary keys must not be pinned");
        assert!(config.storage.s3_secret_key.expose().is_empty());
        assert!(config.storage.s3_session_token.expose().is_empty());
        // The region still lands: it is not a credential.
        assert_eq!(config.storage.s3_region, "eu-central-1");
        clear_aws_env();
    }

    #[test]
    fn sqe_storage_settings_win_over_the_aws_ones() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        clear_aws_env();
        std::env::set_var("SQE_STORAGE__S3_ACCESS_KEY", "from-sqe");
        std::env::set_var("SQE_STORAGE__S3_SECRET_KEY", "sqe-secret");
        std::env::set_var("SQE_STORAGE__S3_REGION", "us-east-1");
        std::env::set_var("AWS_ACCESS_KEY_ID", "from-aws");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "aws-secret");
        std::env::set_var("AWS_REGION", "eu-central-1");

        let config = load_with_env();

        assert_eq!(config.storage.s3_access_key, "from-sqe");
        assert_eq!(config.storage.s3_secret_key.expose(), "sqe-secret");
        assert_eq!(config.storage.s3_region, "us-east-1");
        clear_aws_env();
    }

    /// Adopting the environment's token alongside a configured key would sign
    /// with two halves of different identities and fail naming neither.
    #[test]
    fn a_configured_key_is_never_paired_with_an_ambient_token() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        clear_aws_env();
        std::env::set_var("AWS_ACCESS_KEY_ID", "from-aws");
        std::env::set_var("AWS_SECRET_ACCESS_KEY", "aws-secret");
        std::env::set_var("AWS_SESSION_TOKEN", "aws-token");

        let config = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string()
                + r#"
[storage]
s3_access_key = "configured"
s3_secret_key = "configured-secret"
"#),
        )
        .unwrap();

        assert_eq!(config.storage.s3_access_key, "configured");
        assert!(
            config.storage.s3_session_token.expose().is_empty(),
            "an ambient token must not attach to a configured key"
        );
        clear_aws_env();
    }

    #[test]
    fn no_aws_env_leaves_credentials_empty_for_the_provider_chain() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        clear_aws_env();

        let config = load_with_env();

        // Empty is meaningful: object_store then uses its own chain, which
        // is how an EC2 instance profile or ECS task role reaches the engine.
        assert!(config.storage.s3_access_key.is_empty());
        assert!(config.storage.s3_secret_key.expose().is_empty());
    }

    #[test]
    fn the_s3_specific_endpoint_variable_wins() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        clear_aws_env();
        std::env::set_var("AWS_ENDPOINT_URL", "http://generic:9000");
        std::env::set_var("AWS_ENDPOINT_URL_S3", "http://s3-specific:9000");

        let config = load_with_env();

        assert_eq!(config.storage.s3_endpoint, "http://s3-specific:9000");
        clear_aws_env();
    }

    #[test]
    fn validate_rejects_a_delete_ratio_threshold_outside_zero_to_one() {
        for bad in [-0.1, 1.5, f64::NAN] {
            let mut config = valid_config();
            config.maintenance.compaction.delete_ratio_threshold = bad;
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains("delete_ratio_threshold"),
                "{bad} must be rejected, got: {err}"
            );
        }
        for good in [0.0, 0.3, 1.0] {
            let mut config = valid_config();
            config.maintenance.compaction.delete_ratio_threshold = good;
            assert!(config.validate().is_ok(), "{good} must be accepted");
        }
    }

    fn valid_production_config() -> SqeConfig {
        let mut config = valid_config();
        config.coordinator.production_mode = true;
        config.rate_limit.enabled = true;
        config.security.allow_insecure_transport = false;
        // #899: Ranger grants by group, so the provider must read groups.
        let mut provider = oidc_provider_for_validate();
        if let AuthProviderConfig::OidcPassword { groups_claim, .. } = &mut provider {
            *groups_claim = "groups".to_string();
        }
        config.auth.providers = vec![provider];
        config.catalog.require_vended_credentials = true;
        // Review 212: a real policy engine and a grant backend are part of a
        // hardened config; the tests below flip each back to its default.
        config.policy.engine = PolicyEngine::Ranger;
        config.policy.mask_key = "test-mask-key".to_string();
        config.policy.ranger.project_tags = true;
        config.access_control.backend = AccessControlBackend::Polaris;
        // Finding 751: inline TVF credentials default on; hardened turns it off.
        config.storage.tvf.allow_inline_credentials = false;
        // The fixture's Trino HTTP listener is plaintext; acknowledge the
        // TLS-terminating proxy a real deployment puts in front.
        config.security.allow_plaintext_behind_tls_proxy = true;
        config
    }

    #[test]
    fn validate_production_rejects_plaintext_client_listeners() {
        let mut config = valid_production_config();
        config.security.allow_plaintext_behind_tls_proxy = false;
        config.coordinator.trino_http_port = 8080;
        let err = config.validate_production().unwrap_err().to_string();
        assert!(
            err.contains("coordinator.trino_http_port")
                && err.contains("allow_plaintext_behind_tls_proxy"),
            "got: {err}"
        );

        // TLS-only Trino (plain port off) passes.
        config.coordinator.trino_http_port = 0;
        config.coordinator.trino_https_port = 8443;
        assert!(config.validate_production().is_ok());

        // Plaintext Quack is refused too.
        config.coordinator.quack_port = 9494;
        let err = config.validate_production().unwrap_err().to_string();
        assert!(err.contains("coordinator.quack_port"), "got: {err}");

        config.security.allow_plaintext_behind_tls_proxy = true;
        assert!(config.validate_production().is_ok());
    }

    #[test]
    fn validate_production_skipped_when_production_mode_false() {
        let mut config = valid_config();
        config.coordinator.production_mode = false;
        config.rate_limit.enabled = false;
        config.auth.providers = vec![AuthProviderConfig::Anonymous {
            user: "anonymous".to_string(),
            roles: vec![],
        }];
        assert!(config.validate_production().is_err());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn validate_production_rejects_anonymous_provider() {
        let mut config = valid_production_config();
        config.auth.providers = vec![AuthProviderConfig::Anonymous {
            user: "anonymous".to_string(),
            roles: vec![],
        }];
        let err = config.validate_production().unwrap_err().to_string();
        assert!(
            err.contains("anonymous") && err.contains("bearer_passthrough"),
            "got: {err}"
        );
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("anonymous"), "got: {err}");
    }

    #[test]
    fn validate_production_rejects_unauthenticated_workers_with_empty_secret() {
        let mut config = valid_production_config();
        config.coordinator.worker_urls = vec!["http://worker-1:50051".to_string()];
        config.coordinator.worker_secret = SecretString::default();
        config.coordinator.allow_unauthenticated_workers = true;
        let err = config.validate_production().unwrap_err().to_string();
        assert!(
            err.contains("allow_unauthenticated_workers") && err.contains("worker_secret"),
            "got: {err}"
        );
        // #719: heartbeat-only discovery (empty worker_urls) is live on the
        // waiver alone, so the rule must fire without any static URL.
        config.coordinator.worker_urls.clear();
        let err = config.validate_production().unwrap_err().to_string();
        assert!(
            err.contains("allow_unauthenticated_workers") && err.contains("worker_secret"),
            "heartbeat-only: {err}"
        );
    }

    /// A static-topology worker (no `coordinator_url`) with an empty secret
    /// must not boot open: the role guard ignores the topology.
    #[test]
    fn worker_role_requires_secret_without_coordinator_url() {
        let mut worker = WorkerConfig::default();
        assert!(worker.coordinator_url.is_empty());
        assert!(worker.require_secret().unwrap_err().contains("worker.worker_secret"));
        worker.allow_unauthenticated = true;
        assert!(worker.require_secret().is_ok());
        worker.allow_unauthenticated = false;
        worker.worker_secret = "shared-secret-value".to_string();
        assert!(worker.require_secret().is_ok());
    }

    #[test]
    fn validate_production_config_table() {
        type Mutate = fn(&mut SqeConfig);
        // (label, mutation, needles, opt-in that makes the same config pass)
        let refused: Vec<(&str, Mutate, &[&str], Option<Mutate>)> = vec![
            (
                // Finding 751: the three switches production mode used to let through.
                // #751
                "validate_production_rejects_hmac_tickets_unverified_advertise_and_inline_tvf_creds (hmac)",
                |c| c.worker.accept_hmac_tickets = true,
                &["worker.accept_hmac_tickets"],
                None,
            ),
            (
                "validate_production_rejects_hmac_tickets_unverified_advertise_and_inline_tvf_creds (advertise)",
                |c| c.coordinator.allow_unverified_advertise = true,
                &["coordinator.allow_unverified_advertise"],
                None,
            ),
            (
                "validate_production_rejects_hmac_tickets_unverified_advertise_and_inline_tvf_creds (inline tvf)",
                |c| c.storage.tvf.allow_inline_credentials = true,
                &["storage.tvf.allow_inline_credentials"],
                None,
            ),
            (
                "validate_production_rejects_passthrough_policy_engine",
                |c| c.policy.engine = PolicyEngine::Passthrough,
                &["policy.engine is passthrough", "allow_no_policy_engine"],
                Some(|c| c.security.allow_no_policy_engine = true),
            ),
            (
                "validate_production_rejects_in_memory_policy_engine",
                |c| c.policy.engine = PolicyEngine::InMemory,
                &["policy.engine is in_memory", "allow_no_policy_engine"],
                None,
            ),
            (
                "validate_production_rejects_missing_grant_backend",
                |c| c.access_control.backend = AccessControlBackend::None,
                &["access_control.backend is none", "allow_no_grant_backend"],
                Some(|c| c.security.allow_no_grant_backend = true),
            ),
            (
                "validate_production_rejects_bearer_passthrough_provider",
                |c| {
                    c.auth.providers = vec![AuthProviderConfig::BearerPassthrough {
                        user: "bearer-passthrough".to_string(),
                        roles: vec![],
                    }];
                },
                &["bearer_passthrough"],
                None,
            ),
            (
                "validate_production_rejects_disabled_rate_limit",
                |c| c.rate_limit.enabled = false,
                &["rate_limit.enabled"],
                None,
            ),
            (
                "validate_production_rejects_allow_insecure_transport",
                |c| c.security.allow_insecure_transport = true,
                &["security.allow_insecure_transport"],
                None,
            ),
            (
                // SEC-03: config-held client_credentials = one shared identity for all.
                "validate_production_rejects_shared_client_credentials_by_default",
                |c| {
                    c.auth.providers = vec![AuthProviderConfig::ClientCredentials {
                        token_endpoint: "https://idp/token".to_string(),
                        client_id: "svc".to_string(),
                        client_secret: "secret".to_string(),
                    }];
                },
                &["allow_shared_service_identity", "client_credentials"],
                // Deliberate single-service deployment: allowed with explicit opt-in.
                Some(|c| c.security.allow_shared_service_identity = true),
            ),
            (
                // SEC-03 sibling path: a catalog whose auth is client_credentials
                // reuses one service token, so the catalog sees one identity for
                // all users.
                "validate_production_rejects_shared_catalog_client_credentials_by_default",
                |c| {
                    c.catalog.auth = Some(CatalogAuthConfig::ClientCredentials {
                        token_endpoint: "https://idp/token".to_string(),
                        client_id: "svc".to_string(),
                        client_secret: "secret".into(),
                        scope: None,
                        client_secret_file: None,
                    });
                },
                &["allow_shared_service_identity"],
                Some(|c| c.security.allow_shared_service_identity = true),
            ),
            (
                "validate_production_rejects_worker_unauthenticated_waiver",
                |c| c.worker.allow_unauthenticated = true,
                &["worker.allow_unauthenticated"],
                None,
            ),
            (
                // 401: `auto` is refused in production; an explicit mode passes.
                "validate_production_accepts_distributed_with_worker_secret",
                |c| {
                    c.coordinator.worker_urls = vec!["http://worker-1:50051".to_string()];
                    c.coordinator.worker_secret =
                        SecretString::new("shared-secret-value".to_string());
                },
                &["distributed_credentials"],
                Some(|c| c.coordinator.distributed_credentials = DistributedCredentialMode::Vended),
            ),
            (
                "validate_production_rejects_ranger_without_mask_key",
                |c| {
                    c.policy.engine = PolicyEngine::Ranger;
                    c.policy.mask_key.clear();
                    // Keep project-tags on so this arm stays about mask_key only.
                    c.policy.ranger.project_tags = true;
                },
                &["allow_unkeyed_hash_masks", "mask_key"],
                Some(|c| c.security.allow_unkeyed_hash_masks = true),
            ),
            (
                "validate_production_rejects_ranger_without_project_tags",
                |c| {
                    c.policy.engine = PolicyEngine::Ranger;
                    c.policy.mask_key = "test-mask-key".to_string();
                    c.policy.ranger.project_tags = false;
                },
                &["allow_unprojected_tags", "project-tags"],
                Some(|c| c.security.allow_unprojected_tags = true),
            ),
            (
                "validate_production_rejects_unlimited_max_sql_bytes",
                |c| c.query.max_sql_bytes = 0,
                &["query.max_sql_bytes"],
                None,
            ),
            (
                "validate_production_rejects_shared_storage_fallback",
                |c| c.catalog.require_vended_credentials = false,
                &["require_vended_credentials"],
                None,
            ),
            (
                "validate_production_rejects_named_catalog_without_vended_flag",
                |c| {
                    let mut extra = c.catalog.clone();
                    extra.require_vended_credentials = false;
                    c.catalogs.insert("partner".to_string(), extra);
                },
                &["require_vended_credentials"],
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, mutate, needles, opt_in) in refused {
            let mut c = valid_production_config();
            mutate(&mut c);
            match c.validate_production() {
                Ok(()) => failures.push(format!("{label}: accepted, want error")),
                Err(e) => {
                    let err = e.to_string();
                    for n in needles {
                        if !err.contains(n) {
                            failures.push(format!("{label}: error lacks {n:?}: {err}"));
                        }
                    }
                }
            }
            if let Some(ok) = opt_in {
                ok(&mut c);
                if let Err(e) = c.validate_production() {
                    failures.push(format!("{label}: opt-in still rejected: {e}"));
                }
            }
        }

        // The opted-in configurations the old `*_when_opted_in` tests built, as
        // mutations of the hardened config.
        let accepted: Vec<(&str, Mutate)> = vec![
            ("validate_production_accepts_hardened_config", |_| {}),
            (
                // Non-breakage: per-connection passthrough carries its OWN identity
                // and must NOT be flagged by the SEC-03 guard.
                "validate_production_allows_client_credentials_passthrough",
                |c| {
                    c.auth.providers = vec![AuthProviderConfig::ClientCredentialsPassthrough {
                        token_url: "https://idp/token".to_string(),
                        roles_claim: "realm_access.roles".to_string(),
                        subject_claim: "sub".to_string(),
                        scope: None,
                        fallthrough_on_reject: false,
                    }];
                },
            ),
        ];
        for (label, mutate) in accepted {
            let mut c = valid_production_config();
            mutate(&mut c);
            if let Err(e) = c.validate_production() {
                failures.push(format!("{label}: rejected: {e}"));
            }
            if label.ends_with("hardened_config") {
                if let Err(e) = c.validate() {
                    failures.push(format!("{label}: validate() rejected: {e}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // #899: a Ranger deploy whose tokens carry no groups grants nobody.
    #[test]
    fn validate_production_rejects_ranger_without_groups_claim() {
        let mut config = valid_production_config();
        config.auth.providers = vec![oidc_provider_for_validate()];
        let err = config.validate_production().unwrap_err().to_string();
        assert!(
            err.contains("auth.providers[0] (oidc_password)")
                && err.contains("allow_tokens_without_groups"),
            "got: {err}"
        );

        // The legacy [auth] block never reads groups.
        config.auth.providers.clear();
        let err = config.validate_production().unwrap_err().to_string();
        assert!(err.contains("legacy [auth] block"), "got: {err}");

        config.security.allow_tokens_without_groups = true;
        let err = config.validate_production().err().map(|e| e.to_string());
        assert!(
            !err.as_deref().unwrap_or("").contains("ranger-groups-claim")
                && !err.as_deref().unwrap_or("").contains("read no groups"),
            "got: {err:?}"
        );
    }

    #[test]
    fn validate_production_accepts_ranger_groups_claim_or_opt_out() {
        let mut config = valid_production_config();
        assert!(config.validate_production().is_ok());

        config.auth.providers = vec![oidc_provider_for_validate()];
        config.security.allow_tokens_without_groups = true;
        assert!(config.validate_production().is_ok());

        // Without Ranger, groups are not required.
        config.security.allow_tokens_without_groups = false;
        config.policy.engine = PolicyEngine::InMemory;
        let err = config.validate_production().err().map(|e| e.to_string());
        assert!(
            !err.as_deref().unwrap_or("").contains("read no groups"),
            "got: {err:?}"
        );
    }

    /// Old configs that used `polaris_url` continue to deserialize via the
    /// serde alias. New configs use `catalog_url`. Both populate the same
    /// in-memory field, and a config built from a legacy TOML still passes
    /// validate() — guarding against any future addition of
    /// `#[serde(deny_unknown_fields)]` on `CatalogConfig` or its parent
    /// that would silently drop the alias path.
    #[test]
    fn legacy_polaris_url_alias_deserializes() {
        let new_toml = "[catalog]\ncatalog_url = \"http://new.example.com\"\nwarehouse = \"wh\"\n";
        let old_toml = "[catalog]\npolaris_url = \"http://old.example.com\"\nwarehouse = \"wh\"\n";

        #[derive(serde::Deserialize)]
        struct Wrap {
            catalog: CatalogConfig,
        }
        let new_w: Wrap = toml::from_str(new_toml).expect("new TOML deserializes");
        let old_w: Wrap = toml::from_str(old_toml).expect("legacy TOML deserializes");
        assert_eq!(new_w.catalog.catalog_url, "http://new.example.com");
        assert_eq!(old_w.catalog.catalog_url, "http://old.example.com");

        // Round-trip into a full SqeConfig and validate. Both must pass.
        let mut full = valid_config();
        full.catalog = old_w.catalog;
        assert!(
            full.validate().is_ok(),
            "legacy polaris_url config should pass validate()"
        );
    }

    /// Legacy single-catalog config: flattening yields one entry
    /// named `iceberg` (the canonical embedded-mode name) and
    /// `resolve_default_catalog()` returns it.
    #[test]
    fn flatten_with_only_legacy_catalog() {
        let cfg = valid_config();
        let flat = cfg.flattened_catalogs();
        assert_eq!(flat.len(), 1);
        assert_eq!(flat[0].0, SqeConfig::LEGACY_CATALOG_NAME);
        assert_eq!(cfg.resolve_default_catalog(), "iceberg");
    }

    /// New-style config with a single named catalog: flattening
    /// uses that name and the legacy block is dropped.
    #[test]
    fn flatten_with_named_catalog_drops_legacy() {
        let mut cfg = valid_config();
        cfg.catalogs.insert(
            "polaris".to_string(),
            CatalogConfig {
                catalog_url: "http://polaris:8181".to_string(),
                warehouse: "main".to_string(),
                backend: CatalogBackend::default(),
                metadata_cache_ttl_secs: 30,
                circuit_breaker_failure_classes: default_breaker_failure_classes(),
                tvf_prefixes: Vec::new(),
                request_timeout_secs: 30,
                connect_timeout_secs: 5,
                authorization_recheck_secs: 10,
                revalidate_each_statement: None,
                default_table_format_version: 3,
                trust_sort_order: false,
                namespace_visibility_filter: true,
                small_file_threshold_mb: 3,
                parquet_compression: "zstd".to_string(),
                manifest_concurrency: 64,
                scan_fetch_ahead: None,
                scan_memory_wait_ms: default_scan_memory_wait_ms(),
                string_view: true,
                scan_static_row_filter: false,
                runtime_filters: RuntimeFiltersConfig::default(),
                auth: None,
                storage: None,
                require_vended_credentials: false,
                access_delegation: AccessDelegation::None,
                credentials: None,
                engine_write: false,
                identifier_case: IdentifierCase::Lower,
            },
        );
        let flat = cfg.flattened_catalogs();
        assert_eq!(flat.len(), 1);
        assert_eq!(flat[0].0, "polaris");
        assert_eq!(cfg.resolve_default_catalog(), "polaris");
    }

    /// Two named catalogs: alphabetical order, first becomes default
    /// unless the operator names one explicitly.
    #[test]
    fn flatten_sorts_named_catalogs() {
        let mut cfg = valid_config();
        for name in ["zeta", "alpha", "mid"] {
            cfg.catalogs.insert(
                name.to_string(),
                CatalogConfig {
                    catalog_url: "http://x".to_string(),
                    warehouse: name.to_string(),
                    backend: CatalogBackend::default(),
                    metadata_cache_ttl_secs: 30,
                    circuit_breaker_failure_classes: default_breaker_failure_classes(),
                    tvf_prefixes: Vec::new(),
                    request_timeout_secs: 30,
                    connect_timeout_secs: 5,
                    authorization_recheck_secs: 10,
                    revalidate_each_statement: None,
                    default_table_format_version: 3,
                    trust_sort_order: false,
                    namespace_visibility_filter: true,
                    small_file_threshold_mb: 3,
                    parquet_compression: "zstd".to_string(),
                    manifest_concurrency: 64,
                    scan_fetch_ahead: None,
                    scan_memory_wait_ms: default_scan_memory_wait_ms(),
                    string_view: true,
                    scan_static_row_filter: false,
                    runtime_filters: RuntimeFiltersConfig::default(),
                    auth: None,
                    storage: None,
                    require_vended_credentials: false,
                    access_delegation: AccessDelegation::None,
                    credentials: None,
                    engine_write: false,
                    identifier_case: IdentifierCase::Lower,
                },
            );
        }
        let names: Vec<String> = cfg
            .flattened_catalogs()
            .iter()
            .map(|(n, _)| n.clone())
            .collect();
        assert_eq!(names, vec!["alpha", "mid", "zeta"]);
        assert_eq!(cfg.resolve_default_catalog(), "alpha");
    }

    /// Operator-set `default_catalog` overrides alphabetical pick
    /// AND folds the legacy `[catalog]` block in under that name.
    /// The mixed-mode use case: one Polaris cluster `[catalog]`
    /// kept for backwards-compat, plus a Glue `[catalogs.glue]`
    /// for new tables, with Polaris remaining the default.
    #[test]
    fn default_catalog_can_promote_legacy_block() {
        let mut cfg = valid_config();
        cfg.query.default_catalog = Some("legacy_polaris".to_string());
        cfg.catalogs.insert(
            "glue".to_string(),
            CatalogConfig {
                catalog_url: "".to_string(),
                warehouse: "s3://wh/".to_string(),
                backend: CatalogBackend::default(),
                metadata_cache_ttl_secs: 30,
                circuit_breaker_failure_classes: default_breaker_failure_classes(),
                tvf_prefixes: Vec::new(),
                request_timeout_secs: 30,
                connect_timeout_secs: 5,
                authorization_recheck_secs: 10,
                revalidate_each_statement: None,
                default_table_format_version: 3,
                trust_sort_order: false,
                namespace_visibility_filter: true,
                small_file_threshold_mb: 3,
                parquet_compression: "zstd".to_string(),
                manifest_concurrency: 64,
                scan_fetch_ahead: None,
                scan_memory_wait_ms: default_scan_memory_wait_ms(),
                string_view: true,
                scan_static_row_filter: false,
                runtime_filters: RuntimeFiltersConfig::default(),
                auth: None,
                storage: None,
                require_vended_credentials: false,
                access_delegation: AccessDelegation::None,
                credentials: None,
                engine_write: false,
                identifier_case: IdentifierCase::Lower,
            },
        );
        let flat = cfg.flattened_catalogs();
        let names: Vec<String> = flat.iter().map(|(n, _)| n.clone()).collect();
        assert_eq!(names, vec!["glue", "legacy_polaris"]);
        // glue wins the alphabetic tiebreak; that's intentional.
        // The operator can pick legacy_polaris explicitly:
        assert_eq!(cfg.resolve_default_catalog(), "legacy_polaris");
    }

    /// Empty `default_catalog = ""` is treated as unset (operator
    /// may have left an empty placeholder in TOML during a rollout).
    #[test]
    fn empty_default_catalog_string_is_treated_as_unset() {
        let mut cfg = valid_config();
        cfg.query.default_catalog = Some("".to_string());
        // No named catalogs, only the legacy block: should still
        // resolve to the canonical legacy name.
        assert_eq!(cfg.resolve_default_catalog(), "iceberg");
    }

    /// End-to-end TOML deserialization: the documented shape with
    /// Polaris + Nessie + AWS Glue + S3 Tables in one config
    /// round-trips through serde and `flattened_catalogs()` returns
    /// the four named entries.
    #[test]
    fn multi_backend_toml_round_trips() {
        let toml = r#"
[coordinator]
flight_sql_port = 50051
trino_http_port = 8080
mode = "hybrid"

[auth]
keycloak_url = "https://kc.example.com"
client_id = "sqe-client"

# Legacy single-catalog block kept as a backwards-compat placeholder.
# Operators leaving this minimal must populate `[catalogs.*]` below.
[catalog]
catalog_url = ""

[catalogs.polaris]
catalog_url = "http://polaris:8181/api/catalog"
warehouse = "main"
[catalogs.polaris.backend]
type = "rest"

[catalogs.nessie]
catalog_url = "http://nessie:19120/iceberg"
warehouse = "lake"
[catalogs.nessie.backend]
type = "rest"

[catalogs.aws_glue]
catalog_url = ""
[catalogs.aws_glue.backend]
type = "glue"
region = "eu-central-1"
warehouse = "s3://my-bucket/wh"

[catalogs.aws_s3tables]
catalog_url = ""
[catalogs.aws_s3tables.backend]
type = "s3tables"
table_bucket_arn = "arn:aws:s3tables:eu-west-1:123456789012:bucket/my-bucket"
"#;
        let cfg: SqeConfig = toml::from_str(toml).expect("multi-backend TOML deserializes");
        let names: Vec<String> = cfg
            .flattened_catalogs()
            .iter()
            .map(|(n, _)| n.clone())
            .collect();
        assert_eq!(
            names,
            vec!["aws_glue", "aws_s3tables", "nessie", "polaris"],
            "named catalogs sorted alphabetically",
        );
        // The legacy [catalog] block has an empty catalog_url; with
        // no `default_catalog` set, it is dropped.
        assert!(!names.contains(&"iceberg".to_string()));
        // Each backend variant deserialised correctly:
        assert!(matches!(
            cfg.catalogs["polaris"].backend,
            CatalogBackend::Rest
        ));
        assert!(matches!(
            cfg.catalogs["aws_glue"].backend,
            CatalogBackend::Glue { .. }
        ));
        assert!(matches!(
            cfg.catalogs["aws_s3tables"].backend,
            CatalogBackend::S3tables { .. }
        ));
    }

    /// V7: per-catalog auth + storage overrides round-trip through
    /// the TOML deserializer, including all four `CatalogAuthConfig`
    /// variants and a per-catalog `[storage]` block that points at
    /// a different S3 endpoint.
    #[test]
    fn per_catalog_auth_and_storage_overrides_deserialize() {
        let toml = r#"
[coordinator]
flight_sql_port = 50051
trino_http_port = 8080
mode = "hybrid"

[auth]
keycloak_url = "https://kc.example.com"
client_id = "sqe-client"

[catalog]
catalog_url = ""

[catalogs.polaris]
catalog_url = "http://polaris:8181/api/catalog"
warehouse = "main"
[catalogs.polaris.backend]
type = "rest"
# auth omitted: defaults to SessionBearer

[catalogs.partner_polaris]
catalog_url = "https://partner.com/iceberg"
warehouse = "shared"
[catalogs.partner_polaris.backend]
type = "rest"
[catalogs.partner_polaris.auth]
type = "client_credentials"
token_endpoint = "https://partner.com/oauth/tokens"
client_id = "sqe-partner"
client_secret = "secret-from-env"
[catalogs.partner_polaris.storage]
s3_endpoint = "https://partner-s3.example.com"
s3_region = "us-east-1"
s3_access_key = "partner-key"
s3_secret_key = "partner-secret"

[catalogs.public_nessie]
catalog_url = "https://nessie.public.example.com/iceberg"
warehouse = "public"
[catalogs.public_nessie.backend]
type = "rest"
[catalogs.public_nessie.auth]
type = "anonymous"

[catalogs.aws_glue]
catalog_url = ""
[catalogs.aws_glue.backend]
type = "glue"
region = "eu-central-1"
warehouse = "s3://wh/"
[catalogs.aws_glue.auth]
type = "aws"
"#;
        let cfg: SqeConfig = toml::from_str(toml).expect("V7 TOML deserializes");

        // Default (omitted) is SessionBearer (None on the field).
        assert!(cfg.catalogs["polaris"].auth.is_none());
        assert!(cfg.catalogs["polaris"].storage.is_none());

        // Partner has both overrides.
        match &cfg.catalogs["partner_polaris"].auth {
            Some(CatalogAuthConfig::ClientCredentials {
                token_endpoint,
                client_id,
                client_secret,
                scope,
                ..
            }) => {
                assert_eq!(token_endpoint, "https://partner.com/oauth/tokens");
                assert_eq!(client_id, "sqe-partner");
                assert_eq!(client_secret.expose(), "secret-from-env");
                assert!(scope.is_none(), "scope is optional, defaults to None");
            }
            other => panic!("partner_polaris auth wrong variant: {other:?}"),
        }
        let partner_storage = cfg.catalogs["partner_polaris"]
            .storage
            .as_ref()
            .expect("partner has storage override");
        assert_eq!(
            partner_storage.s3_endpoint,
            "https://partner-s3.example.com"
        );
        assert_eq!(partner_storage.s3_region, "us-east-1");
        assert_eq!(partner_storage.s3_access_key, "partner-key");

        // Anonymous + AWS variants:
        assert!(matches!(
            cfg.catalogs["public_nessie"].auth,
            Some(CatalogAuthConfig::Anonymous)
        ));
        assert!(matches!(
            cfg.catalogs["aws_glue"].auth,
            Some(CatalogAuthConfig::Aws {
                signing_name: None,
                signing_region: None,
            })
        ));
    }

    #[test]
    fn test_tls_config_disabled_by_default() {
        let tls = TlsConfig::default();
        assert!(!tls.is_enabled());
    }

    #[test]
    fn test_tls_config_enabled_with_cert_and_key() {
        let tls = TlsConfig {
            cert_file: "/tmp/cert.pem".to_string(),
            key_file: "/tmp/key.pem".to_string(),
            ..TlsConfig::default()
        };
        assert!(tls.is_enabled());
    }

    #[test]
    fn test_worker_tls_inherits_coordinator_block_when_absent() {
        let mut config = valid_config();
        config.coordinator.tls.cert_file = "/etc/sqe/coord.crt".to_string();
        config.coordinator.tls.key_file = "/etc/sqe/coord.key".to_string();
        assert!(config.worker.tls.is_none());
        let effective = config.worker.effective_tls(&config.coordinator.tls);
        assert_eq!(effective.cert_file, "/etc/sqe/coord.crt");
        assert!(effective.is_enabled());
    }

    #[test]
    fn test_worker_tls_overrides_coordinator_block_when_set() {
        let mut config = valid_config();
        config.coordinator.tls.cert_file = "/etc/sqe/coord.crt".to_string();
        config.coordinator.tls.key_file = "/etc/sqe/coord.key".to_string();
        config.worker.tls = Some(TlsConfig {
            cert_file: "/etc/sqe/worker.crt".to_string(),
            key_file: "/etc/sqe/worker.key".to_string(),
            ..TlsConfig::default()
        });
        let effective = config.worker.effective_tls(&config.coordinator.tls);
        assert_eq!(effective.cert_file, "/etc/sqe/worker.crt");
    }

    #[test]
    fn test_worker_tls_allow_ip_advertise_reads_either_block() {
        let mut config = valid_config();
        assert!(!config.worker.allow_ip_advertise(&config.coordinator.tls));

        // Worker-scoped knob, with no worker certificate of its own.
        config.worker.tls = Some(TlsConfig {
            allow_ip_advertise: true,
            ..TlsConfig::default()
        });
        assert!(config.worker.allow_ip_advertise(&config.coordinator.tls));

        // Or inherited from the coordinator block.
        config.worker.tls = None;
        config.coordinator.tls.allow_ip_advertise = true;
        assert!(config.worker.allow_ip_advertise(&config.coordinator.tls));
    }

    // -----------------------------------------------------------------------
    // AuthProviderConfig parsing
    // -----------------------------------------------------------------------

    #[test]
    fn test_parse_oidc_password_provider() {
        let toml_str = r#"
            type = "oidc_password"
            token_url = "https://idp.example.com/token"
            client_id = "sqe"
            client_secret = "changeme"
            roles_claim = "custom.roles"
        "#;

        let config: AuthProviderConfig = toml::from_str(toml_str).unwrap();
        match config {
            AuthProviderConfig::OidcPassword {
                token_url,
                client_id,
                client_secret,
                roles_claim,
                ..
            } => {
                assert_eq!(token_url, "https://idp.example.com/token");
                assert_eq!(client_id, "sqe");
                assert_eq!(client_secret, "changeme");
                assert_eq!(roles_claim, "custom.roles");
            }
            other => panic!("Expected OidcPassword, got: {other:?}"),
        }
    }

    #[test]
    fn test_parse_oidc_password_provider_defaults() {
        let toml_str = r#"
            type = "oidc_password"
            token_url = "https://idp.example.com/token"
            client_id = "sqe"
        "#;

        let config: AuthProviderConfig = toml::from_str(toml_str).unwrap();
        match config {
            AuthProviderConfig::OidcPassword {
                client_secret,
                roles_claim,
                ..
            } => {
                assert_eq!(client_secret, "");
                assert_eq!(roles_claim, "realm_access.roles");
            }
            other => panic!("Expected OidcPassword, got: {other:?}"),
        }
    }

    /// Task 9: subject_claim/email_claim/groups_claim must round-trip through
    /// TOML for both `oidc_password` and `bearer_token` variants.
    /// When omitted, email_claim and groups_claim default to empty string;
    /// subject_claim defaults to "sub".
    #[test]
    fn auth_provider_config_claim_fields_toml_round_trip() {
        // Case 1: explicit values in oidc_password
        let with_claims = r#"
            type = "oidc_password"
            token_url = "https://idp.example.com/token"
            client_id = "sqe"
            email_claim = "email"
            groups_claim = "groups"
        "#;
        let config: AuthProviderConfig = toml::from_str(with_claims).unwrap();
        match config {
            AuthProviderConfig::OidcPassword {
                email_claim,
                groups_claim,
                subject_claim,
                ..
            } => {
                assert_eq!(email_claim, "email", "email_claim should be 'email'");
                assert_eq!(groups_claim, "groups", "groups_claim should be 'groups'");
                assert_eq!(
                    subject_claim, "sub",
                    "subject_claim should default to 'sub'"
                );
            }
            other => panic!("Expected OidcPassword, got: {other:?}"),
        }

        // Case 2: omitted claim fields default to empty (oidc_password)
        let omitted_claims = r#"
            type = "oidc_password"
            token_url = "https://idp.example.com/token"
            client_id = "sqe"
        "#;
        let config: AuthProviderConfig = toml::from_str(omitted_claims).unwrap();
        match config {
            AuthProviderConfig::OidcPassword {
                email_claim,
                groups_claim,
                subject_claim,
                ..
            } => {
                assert_eq!(email_claim, "", "email_claim should default to empty");
                assert_eq!(groups_claim, "", "groups_claim should default to empty");
                assert_eq!(
                    subject_claim, "sub",
                    "subject_claim should default to 'sub'"
                );
            }
            other => panic!("Expected OidcPassword, got: {other:?}"),
        }

        // Case 3: explicit values in bearer_token
        let bearer_with_claims = r#"
            type = "bearer_token"
            jwks_url = "https://idp.example.com/.well-known/jwks.json"
            allow_insecure_jwks = true
            allow_unbounded_audience = true
            email_claim = "email"
            groups_claim = "groups"
        "#;
        let config: AuthProviderConfig = toml::from_str(bearer_with_claims).unwrap();
        match config {
            AuthProviderConfig::BearerToken {
                email_claim,
                groups_claim,
                subject_claim,
                ..
            } => {
                assert_eq!(email_claim, "email", "bearer email_claim should be 'email'");
                assert_eq!(
                    groups_claim, "groups",
                    "bearer groups_claim should be 'groups'"
                );
                assert_eq!(
                    subject_claim, "sub",
                    "bearer subject_claim should default to 'sub'"
                );
            }
            other => panic!("Expected BearerToken, got: {other:?}"),
        }
    }

    #[test]
    fn test_parse_client_credentials_provider() {
        let toml_str = r#"
            type = "client_credentials"
            token_endpoint = "https://polaris.example.com/oauth/tokens"
            client_id = "polaris-client"
            client_secret = "polaris-secret"
        "#;

        let config: AuthProviderConfig = toml::from_str(toml_str).unwrap();
        match config {
            AuthProviderConfig::ClientCredentials {
                token_endpoint,
                client_id,
                client_secret,
            } => {
                assert_eq!(token_endpoint, "https://polaris.example.com/oauth/tokens");
                assert_eq!(client_id, "polaris-client");
                assert_eq!(client_secret, "polaris-secret");
            }
            other => panic!("Expected ClientCredentials, got: {other:?}"),
        }
    }

    #[test]
    fn test_parse_client_credentials_passthrough_provider_defaults() {
        // Only token_url is required; the rest default. Crucially, no
        // client_id / client_secret fields exist (they arrive per connection).
        let toml_str = r#"
            type = "client_credentials_passthrough"
            token_url = "http://keycloak:8080/realms/iceberg-sp/protocol/openid-connect/token"
        "#;

        let config: AuthProviderConfig = toml::from_str(toml_str).unwrap();
        match config {
            AuthProviderConfig::ClientCredentialsPassthrough {
                token_url,
                roles_claim,
                subject_claim,
                scope,
                fallthrough_on_reject: _,
            } => {
                assert_eq!(
                    token_url,
                    "http://keycloak:8080/realms/iceberg-sp/protocol/openid-connect/token"
                );
                assert_eq!(roles_claim, "realm_access.roles");
                assert_eq!(subject_claim, "sub");
                assert!(scope.is_none());
            }
            other => panic!("Expected ClientCredentialsPassthrough, got: {other:?}"),
        }
    }

    #[test]
    fn test_parse_client_credentials_passthrough_provider_explicit() {
        let toml_str = r#"
            type = "client_credentials_passthrough"
            token_url = "http://idp/token"
            roles_claim = "groups"
            subject_claim = "client_id"
            scope = "catalog"
        "#;

        let config: AuthProviderConfig = toml::from_str(toml_str).unwrap();
        match config {
            AuthProviderConfig::ClientCredentialsPassthrough {
                roles_claim,
                subject_claim,
                scope,
                ..
            } => {
                assert_eq!(roles_claim, "groups");
                assert_eq!(subject_claim, "client_id");
                assert_eq!(scope.as_deref(), Some("catalog"));
            }
            other => panic!("Expected ClientCredentialsPassthrough, got: {other:?}"),
        }
    }

    #[test]
    fn client_credentials_passthrough_debug_names_variant() {
        // The variant holds no secret, so it falls through to the name-only
        // summary. Assert the name is correct (not the generic fallback).
        let cfg = AuthProviderConfig::ClientCredentialsPassthrough {
            token_url: "http://idp/token".to_string(),
            roles_claim: "realm_access.roles".to_string(),
            subject_claim: "sub".to_string(),
            scope: None,
            fallthrough_on_reject: false,
        };
        let dbg = format!("{cfg:?}");
        assert!(
            dbg.contains("ClientCredentialsPassthrough"),
            "debug should name the variant: {dbg}"
        );
    }

    #[test]
    fn parse_anonymous_provider_table() {
        // (label, toml, want user, want roles)
        let cases: Vec<(&str, &str, &str, Vec<&str>)> = vec![
            (
                "test_parse_anonymous_provider",
                "type = \"anonymous\"\nuser = \"dev-user\"\nroles = [\"admin\", \"reader\"]\n",
                "dev-user",
                vec!["admin", "reader"],
            ),
            (
                "test_parse_anonymous_provider_defaults",
                "type = \"anonymous\"\n",
                "anonymous",
                vec![],
            ),
        ];
        let mut failures = Vec::new();
        for (label, toml_src, want_user, want_roles) in cases {
            match toml::from_str::<AuthProviderConfig>(toml_src).unwrap() {
                AuthProviderConfig::Anonymous { user, roles } => {
                    if user != want_user || roles != want_roles {
                        failures.push(format!(
                            "{label}: got ({user:?}, {roles:?}), want ({want_user:?}, {want_roles:?})"
                        ));
                    }
                }
                other => failures.push(format!("{label}: expected Anonymous, got {other:?}")),
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_parse_providers_array_in_auth_config() {
        let toml_str = r#"
            client_id = "sqe"

            [[providers]]
            type = "oidc_password"
            token_url = "https://idp.example.com/token"
            client_id = "sqe"

            [[providers]]
            type = "anonymous"
            user = "fallback"
        "#;

        let config: AuthConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.providers.len(), 2);
        assert!(matches!(
            config.providers[0],
            AuthProviderConfig::OidcPassword { .. }
        ));
        assert!(matches!(
            config.providers[1],
            AuthProviderConfig::Anonymous { .. }
        ));
    }

    #[test]
    fn test_parse_auth_config_no_providers_backward_compat() {
        let toml_str = r#"
            keycloak_url = "https://keycloak.example.com"
            realm = "sqe"
            client_id = "sqe-client"
            client_secret = "secret"
        "#;

        let config: AuthConfig = toml::from_str(toml_str).unwrap();
        assert!(config.providers.is_empty());
        assert_eq!(config.keycloak_url, "https://keycloak.example.com");
        assert_eq!(config.client_id, "sqe-client");
    }

    #[test]
    fn test_validate_with_providers_no_legacy_fields_needed() {
        let mut config = valid_config();
        config.auth.keycloak_url = String::new();
        config.auth.token_endpoint = String::new();
        config.auth.client_id = String::new();
        config.auth.providers = vec![AuthProviderConfig::Anonymous {
            user: "test".to_string(),
            roles: vec![],
        }];
        assert!(config.validate().is_ok());
    }

    #[test]
    fn parse_external_auth_config_table() {
        // (label, toml, want issuer, want client_secret, want scopes (None = not checked), want challenge_timeout_secs (None = not checked))
        type Row = (
            &'static str,
            &'static str,
            &'static str,
            Option<&'static str>,
            Option<Vec<&'static str>>,
            Option<u64>,
        );
        let cases: Vec<Row> = vec![
            (
                "test_parse_external_auth_config",
                "issuer = \"https://idp.example.com/realms/sqe\"\nclient_id = \"sqe\"\nclient_secret = \"secret\"\nscopes = [\"openid\", \"profile\"]\n",
                "https://idp.example.com/realms/sqe",
                Some("secret"),
                None,
                Some(900),
            ),
            (
                "test_parse_external_auth_config_minimal",
                "issuer = \"https://idp.example.com\"\nclient_id = \"sqe\"\n",
                "https://idp.example.com",
                None,
                Some(vec!["openid", "profile"]),
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, toml_src, issuer, secret, scopes, timeout) in cases {
            let config: ExternalAuthConfig = toml::from_str(toml_src).unwrap();
            if config.issuer != issuer || config.client_id != "sqe" {
                failures.push(format!(
                    "{label}: issuer/client_id got ({}, {})",
                    config.issuer, config.client_id
                ));
            }
            if config.client_secret.as_deref() != secret {
                failures.push(format!(
                    "{label}: client_secret got {:?}",
                    config.client_secret
                ));
            }
            if let Some(want) = scopes {
                if config.scopes != want {
                    failures.push(format!("{label}: scopes got {:?}", config.scopes));
                }
            }
            if let Some(want) = timeout {
                if config.challenge_timeout_secs != want {
                    failures.push(format!(
                        "{label}: challenge_timeout_secs got {}",
                        config.challenge_timeout_secs
                    ));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // -----------------------------------------------------------------------
    // QueryConfig: defaults and custom values
    // -----------------------------------------------------------------------

    #[test]
    fn test_profile_mode_parse() {
        assert_eq!("off".parse::<ProfileMode>().unwrap(), ProfileMode::Off);
        assert_eq!("slow".parse::<ProfileMode>().unwrap(), ProfileMode::Slow);
        assert_eq!("all".parse::<ProfileMode>().unwrap(), ProfileMode::All);
        assert_eq!(" ALL ".parse::<ProfileMode>().unwrap(), ProfileMode::All);
        assert_eq!("Slow".parse::<ProfileMode>().unwrap(), ProfileMode::Slow);
        assert!("verbose".parse::<ProfileMode>().is_err());
        assert!("".parse::<ProfileMode>().is_err());
    }

    #[test]
    fn test_query_profile_from_toml() {
        let config: QueryConfig = toml::from_str(r#"query_profile = "slow""#).unwrap();
        assert_eq!(config.query_profile, ProfileMode::Slow);
    }

    #[test]
    fn test_runtime_filter_knobs_defaults_and_overrides() {
        // Defaults: IN-list materialization sized for star-schema dimension
        // filters, 100ms scan-open wait.
        let q: QueryConfig = toml::from_str("").unwrap();
        assert_eq!(q.runtime_filter_inlist_max_values, 65536);
        assert_eq!(q.runtime_filter_inlist_max_size, "4MB");
        let rf: RuntimeFiltersConfig = toml::from_str("").unwrap();
        assert_eq!(rf.wait_ms, 100);

        let q: QueryConfig = toml::from_str(
            r#"
            runtime_filter_inlist_max_values = 1000
            runtime_filter_inlist_max_size = "256KB"
            "#,
        )
        .unwrap();
        assert_eq!(q.runtime_filter_inlist_max_values, 1000);
        assert_eq!(q.runtime_filter_inlist_max_size, "256KB");
        let rf: RuntimeFiltersConfig = toml::from_str("wait_ms = 0").unwrap();
        assert_eq!(rf.wait_ms, 0);
    }

    #[test]
    fn puffin_statistics_is_explicitly_opt_in() {
        let defaults: QueryConfig = toml::from_str("").unwrap();
        assert!(!defaults.puffin_statistics);

        let enabled: QueryConfig = toml::from_str("puffin_statistics = true").unwrap();
        assert!(enabled.puffin_statistics);
        assert!(
            !enabled.statistics_registry,
            "registry is a separate opt-in"
        );

        let registry: QueryConfig = toml::from_str("statistics_registry = true").unwrap();
        assert!(registry.statistics_registry);
    }

    #[test]
    fn test_query_config_custom_values() {
        let toml_str = r#"
            timeout_secs = 60
            max_result_rows = 500
            max_concurrent_queries = 50
            slow_query_threshold_secs = 10
            max_query_memory = "512MB"
        "#;
        let config: QueryConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.timeout_secs, 60);
        assert_eq!(config.max_result_rows, 500);
        assert_eq!(config.max_concurrent_queries, 50);
        assert_eq!(config.slow_query_threshold_secs, 10);
        assert_eq!(config.max_query_memory, "512MB");
    }

    #[test]
    fn max_sql_bytes_rejects_oversize_string() {
        let config = QueryConfig::default();
        let oversize = "x".repeat(config.max_sql_bytes + 1);
        let err = config.check_sql_bytes(&oversize).unwrap_err();
        assert_eq!(
            err.error_code(),
            crate::error::SqeErrorCode::InvalidArguments
        );
        let msg = err.to_string();
        assert!(
            msg.contains("max_sql_bytes") && msg.contains(&(config.max_sql_bytes + 1).to_string()),
            "got: {msg}"
        );
        // User-facing: the client must see the size, not a generic Internal.
        assert_ne!(err.client_message(), "Internal error");
        assert!(err.client_message().contains("max_sql_bytes"));
    }

    #[test]
    fn max_sql_bytes_accepts_one_below_limit() {
        let config = QueryConfig::default();
        let just_under = "x".repeat(config.max_sql_bytes.saturating_sub(1));
        assert!(config.check_sql_bytes(&just_under).is_ok());
        assert!(config
            .check_sql_bytes(&"x".repeat(config.max_sql_bytes))
            .is_ok());
    }

    #[test]
    fn max_sql_bytes_zero_is_unlimited_outside_production() {
        let config = QueryConfig {
            max_sql_bytes: 0,
            ..Default::default()
        };
        assert!(config.check_sql_bytes(&"x".repeat(2_000_000)).is_ok());
    }

    // -----------------------------------------------------------------------
    // SessionConfig: defaults and file persistence
    // -----------------------------------------------------------------------

    #[test]
    fn test_session_config_file_persistence() {
        let toml_str = r#"
            persistence = "file"
            persistence_path = "/var/data/sessions.json"
            snapshot_interval_secs = 30
        "#;
        let config: SessionConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(config.persistence, "file");
        assert_eq!(config.persistence_path, "/var/data/sessions.json");
        assert_eq!(config.snapshot_interval_secs, 30);
    }

    // -----------------------------------------------------------------------
    // OpenLineage config tests
    // -----------------------------------------------------------------------

    /// Minimal skeleton TOML (coordinator/auth/catalog blocks) so a full
    /// `SqeConfig` deserialises in OpenLineage tests. Only `catalog.catalog_url`
    /// is structurally required; everything else has serde defaults.
    const OL_TEST_SKELETON: &str = r#"
[coordinator]
[auth]
[catalog]
catalog_url = "http://polaris.example/api/catalog"
"#;

    #[test]
    fn openlineage_config_parses_from_toml() {
        let body = r#"
[metrics]
prometheus_port = 9090
otlp_endpoint = ""

[metrics.openlineage]
enabled = true
job_namespace = "sqe-prod"
emit_selects = true
file_path = "/var/log/ol.jsonl"
http_endpoint = "https://marquez.example/api/v1/lineage"
auth_mode = "bearer"
api_key = "secret"
spool_path = "/var/spool/sqe-ol"
spool_max_bytes = 209715200
"#;
        let toml = format!("{OL_TEST_SKELETON}{body}");
        let cfg: SqeConfig = toml::from_str(&toml).unwrap();
        let ol = &cfg.metrics.openlineage;
        assert!(ol.enabled);
        assert_eq!(ol.job_namespace, "sqe-prod");
        assert!(ol.emit_selects);
        assert_eq!(ol.spool_max_bytes, 209715200);
    }

    #[test]
    fn openlineage_config_uses_defaults_when_omitted() {
        let body = r#"
[metrics]
prometheus_port = 9090
otlp_endpoint = ""
"#;
        let toml = format!("{OL_TEST_SKELETON}{body}");
        let cfg: SqeConfig = toml::from_str(&toml).unwrap();
        let ol = &cfg.metrics.openlineage;
        assert!(!ol.enabled);
        assert_eq!(ol.job_namespace, "sqe");
        assert_eq!(ol.spool_max_bytes, 100 * 1024 * 1024);
        assert_eq!(ol.channel_capacity, 10000);
    }

    #[test]
    fn env_overrides_apply_table() {
        // std::env::set_var is process-wide; serialise against every other
        // env-touching test in this module so cargo's parallel thread-pool
        // cannot interleave set_var / remove_var calls.
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        type Check = fn(&SqeConfig) -> bool;
        // (label, env vars, check on the loaded config)
        type Case<'a> = (&'a str, Vec<(&'a str, &'a str)>, Check);
        let cases: Vec<Case> = vec![
            (
                "env_overrides_apply_to_openlineage",
                vec![
                    ("SQE_METRICS__OPENLINEAGE__ENABLED", "true"),
                    ("SQE_METRICS__OPENLINEAGE__SPOOL_MAX_BYTES", "999"),
                    ("SQE_METRICS__OPENLINEAGE__CHANNEL_CAPACITY", "42"),
                ],
                |c| {
                    c.metrics.openlineage.enabled
                        && c.metrics.openlineage.spool_max_bytes == 999
                        && c.metrics.openlineage.channel_capacity == 42
                },
            ),
            (
                "env_overrides_apply_to_trace_export",
                vec![
                    (
                        "SQE_METRICS__TRACES_OTLP_ENDPOINT",
                        "http://otel-collector:4317",
                    ),
                    ("SQE_METRICS__TRACE_SAMPLE_RATE", "1.0"),
                ],
                |c| {
                    c.metrics.traces_otlp_endpoint == "http://otel-collector:4317"
                        && c.metrics.trace_sample_rate == 1.0
                },
            ),
            (
                "env_overrides_apply_to_coordinator_memory",
                vec![("SQE_MEMORY_LIMIT", "12GB"), ("SQE_MEMORY_POOL", "fair")],
                |c| {
                    c.coordinator.memory_limit == "12GB"
                        && c.coordinator.memory_pool == MemoryPoolKind::Fair
                },
            ),
            (
                "session_context_cache_ttl_env_override_applies",
                vec![("SQE_COORDINATOR__SESSION_CONTEXT_CACHE_TTL_SECS", "5")],
                |c| c.coordinator.session_context_cache_ttl_secs == 5,
            ),
            (
                "test_mcp_environment_overrides",
                vec![
                    ("SQE_MCP__ALLOW_WRITES", "true"),
                    ("SQE_MCP__RESOURCE_URI", "http://localhost:19091/mcp"),
                ],
                |c| c.mcp.allow_writes && c.mcp.resource_uri == "http://localhost:19091/mcp",
            ),
            (
                "env_overrides_apply_to_production_mode",
                vec![("SQE_PRODUCTION_MODE", "true")],
                |c| c.coordinator.production_mode,
            ),
            (
                "env_overrides_apply_to_production_mode (coordinator-scoped wins)",
                vec![
                    ("SQE_PRODUCTION_MODE", "true"),
                    ("SQE_COORDINATOR__PRODUCTION_MODE", "false"),
                ],
                |c| !c.coordinator.production_mode,
            ),
            (
                "trimmed_bool_override_is_accepted",
                vec![("SQE_PRODUCTION_MODE", " true ")],
                |c| c.coordinator.production_mode,
            ),
        ];
        let mut failures = Vec::new();
        for (label, vars, check) in cases {
            for (k, v) in &vars {
                std::env::set_var(k, v);
            }
            let cfg = load_with_env();
            // Cleanup so other tests in this process aren't affected.
            for (k, _) in &vars {
                std::env::remove_var(k);
            }
            if !check(&cfg) {
                failures.push(format!(
                    "{label}: loaded config does not carry the override"
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn malformed_env_override_fails_closed_table() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        // (label, var, value, error must contain any of)
        let cases: Vec<(&str, &str, &str, &[&str])> = vec![
            (
                "malformed_bool_override_fails_closed",
                "SQE_PRODUCTION_MODE",
                "maybe",
                // Needs both: checked below as an all-of for this row.
                &["SQE_PRODUCTION_MODE", "maybe"],
            ),
            (
                "malformed_port_override_fails_closed",
                "SQE_COORDINATOR__FLIGHT_SQL_PORT",
                "abc",
                &["SQE_COORDINATOR__FLIGHT_SQL_PORT", "invalid"],
            ),
            (
                "unknown_env_override_fails_closed",
                "SQE_QUERY__MAX_CONCURRENT_PER_USR",
                "3",
                &[
                    "MAX_CONCURRENT_PER_USR",
                    "max_concurrent_per_usr",
                    "unknown",
                ],
            ),
        ];
        let mut failures = Vec::new();
        for (label, var, value, needles) in cases {
            std::env::set_var(var, value);
            let res = SqeConfig::load_from_str(MINIMAL_TOML);
            std::env::remove_var(var);
            match res {
                Ok(_) => failures.push(format!("{label}: loaded, want error")),
                Err(e) => {
                    let err = e.to_string();
                    let ok = if label.starts_with("malformed_bool") {
                        needles.iter().all(|n| err.contains(n))
                    } else {
                        needles.iter().any(|n| err.contains(n))
                    };
                    if !ok {
                        failures.push(format!("{label}: got: {err}"));
                    }
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn openlineage_validate_table() {
        // (label, config, needle; None = must validate)
        let cases: Vec<(&str, OpenLineageConfig, Option<&str>)> = vec![
            (
                "validate_rejects_enabled_without_sinks",
                OpenLineageConfig {
                    enabled: true,
                    ..OpenLineageConfig::default()
                },
                Some("at least one of file_path or http_endpoint"),
            ),
            (
                "validate_rejects_bearer_without_api_key",
                OpenLineageConfig {
                    enabled: true,
                    file_path: "/tmp/ol.jsonl".into(),
                    auth_mode: "bearer".into(),
                    ..OpenLineageConfig::default()
                },
                Some("requires api_key"),
            ),
            (
                "validate_rejects_spool_without_http",
                OpenLineageConfig {
                    enabled: true,
                    file_path: "/tmp/ol.jsonl".into(),
                    spool_path: "/tmp/spool".into(),
                    ..OpenLineageConfig::default()
                },
                Some("spool_path requires http_endpoint"),
            ),
            (
                "validate_rejects_tiny_spool_cap",
                OpenLineageConfig {
                    enabled: true,
                    file_path: "/tmp/ol.jsonl".into(),
                    spool_max_bytes: 1024, // 1 KiB, well under 1 MiB
                    ..OpenLineageConfig::default()
                },
                Some("at least 1 MiB"),
            ),
            (
                "validate_passes_with_valid_config",
                OpenLineageConfig {
                    enabled: true,
                    file_path: "/tmp/ol.jsonl".into(),
                    ..OpenLineageConfig::default()
                },
                None,
            ),
        ];
        let mut failures = Vec::new();
        for (label, cfg, needle) in cases {
            match (cfg.validate(), needle) {
                (Ok(()), None) => {}
                (Ok(()), Some(n)) => {
                    failures.push(format!("{label}: accepted, want error with {n:?}"))
                }
                (Err(e), None) => failures.push(format!("{label}: rejected: {e}")),
                (Err(e), Some(n)) if !e.contains(n) => {
                    failures.push(format!("{label}: error lacks {n:?}: {e}"))
                }
                (Err(_), Some(_)) => {}
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // --- Provider env-var override (issue #14 regression test) ---

    /// Lock used to serialise env-var test mutation since std::env::set_var
    /// has process-wide effect. Every test in this module that calls
    /// std::env::set_var or std::env::remove_var MUST acquire this lock
    /// at its top with `let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());`
    /// before touching the environment. A test anywhere under `config/` that
    /// loads a config (`load_from_str` applies the `SQE_*` env overlay) must
    /// hold it too, or it reads another test's half-set variables.
    pub(super) static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    const MINIMAL_TOML: &str = r#"
[coordinator]
[auth]
client_id = "sqe-client"
keycloak_url = "https://keycloak.example.com"
[catalog]
catalog_url = "https://polaris.example.com"
warehouse = "wh"
"#;

    fn load_with_env() -> SqeConfig {
        SqeConfig::load_from_str(MINIMAL_TOML).expect("minimal test toml")
    }

    #[test]
    fn provider_client_secret_env_override_beats_toml() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());

        std::env::set_var("SQE_AUTH__PROVIDERS__0__CLIENT_SECRET", "from-env-oidc");
        std::env::set_var("SQE_AUTH__PROVIDERS__1__CLIENT_SECRET", "from-env-ccg");

        let cfg = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string()
                + r#"
[[auth.providers]]
type = "oidc_password"
token_url = "http://idp.example.com/token"
client_id = "sqe"
client_secret = "toml-secret"

[[auth.providers]]
type = "client_credentials"
token_endpoint = "http://polaris:8181/oauth/tokens"
client_id = "polaris-sa"
client_secret = "toml-polaris"
"#),
        )
        .unwrap();

        match &cfg.auth.providers[0] {
            AuthProviderConfig::OidcPassword { client_secret, .. } => {
                assert_eq!(client_secret, "from-env-oidc");
            }
            other => panic!("expected OidcPassword, got {other:?}"),
        }
        match &cfg.auth.providers[1] {
            AuthProviderConfig::ClientCredentials { client_secret, .. } => {
                assert_eq!(client_secret, "from-env-ccg");
            }
            other => panic!("expected ClientCredentials, got {other:?}"),
        }

        std::env::remove_var("SQE_AUTH__PROVIDERS__0__CLIENT_SECRET");
        std::env::remove_var("SQE_AUTH__PROVIDERS__1__CLIENT_SECRET");
    }

    #[test]
    fn catalog_token_exchange_secret_env_override_beats_toml() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var(
            "SQE_AUTH__CATALOG_TOKEN_EXCHANGE__CLIENT_SECRET",
            "from-env-exchange",
        );
        let cfg = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string()
                + r#"
[auth.catalog_token_exchange]
token_url = "http://idp.example.com/token"
client_id = "sqe-engine"
client_secret = "toml-secret"
audience = "polaris"
"#),
        );
        std::env::remove_var("SQE_AUTH__CATALOG_TOKEN_EXCHANGE__CLIENT_SECRET");
        let exchange = cfg
            .unwrap()
            .auth
            .catalog_token_exchange
            .expect("block parsed");
        assert_eq!(
            exchange.client_secret_value().unwrap().as_deref(),
            Some("from-env-exchange")
        );
    }

    #[test]
    fn oidc_password_inherits_auth_client_secret_when_empty() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("SQE_AUTH__CLIENT_SECRET");
        std::env::remove_var("SQE_AUTH__PROVIDERS__0__CLIENT_SECRET");

        // The common deployment: shared secret on [auth] (often via
        // SQE_AUTH__CLIENT_SECRET), oidc_password provider left empty.
        let mut cfg = valid_config();
        cfg.auth.client_secret = SecretString::new("shared-from-auth".to_string());
        cfg.auth.providers = vec![AuthProviderConfig::OidcPassword {
            token_url: "http://idp.example.com/token".to_string(),
            client_id: "sqe".to_string(),
            client_secret: String::new(),
            roles_claim: "realm_access.roles".to_string(),
            subject_claim: "sub".to_string(),
            email_claim: String::new(),
            groups_claim: String::new(),
            fallthrough_on_reject: false,
        }];

        env_overlay::inherit_oidc_password_secret(&mut cfg);

        match &cfg.auth.providers[0] {
            AuthProviderConfig::OidcPassword { client_secret, .. } => {
                assert_eq!(client_secret, "shared-from-auth");
            }
            other => panic!("expected OidcPassword, got {other:?}"),
        }
    }

    #[test]
    fn explicit_oidc_password_secret_beats_auth_inheritance() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("SQE_AUTH__CLIENT_SECRET");
        std::env::remove_var("SQE_AUTH__PROVIDERS__0__CLIENT_SECRET");

        let mut cfg = valid_config();
        cfg.auth.client_secret = SecretString::new("shared-from-auth".to_string());
        cfg.auth.providers = vec![AuthProviderConfig::OidcPassword {
            token_url: "http://idp.example.com/token".to_string(),
            client_id: "sqe".to_string(),
            client_secret: "explicit-provider-secret".to_string(),
            roles_claim: "realm_access.roles".to_string(),
            subject_claim: "sub".to_string(),
            email_claim: String::new(),
            groups_claim: String::new(),
            fallthrough_on_reject: false,
        }];

        env_overlay::inherit_oidc_password_secret(&mut cfg);

        match &cfg.auth.providers[0] {
            AuthProviderConfig::OidcPassword { client_secret, .. } => {
                assert_eq!(client_secret, "explicit-provider-secret");
            }
            other => panic!("expected OidcPassword, got {other:?}"),
        }
    }

    #[test]
    fn provider_client_secret_env_override_token_exchange_optional() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());

        std::env::set_var("SQE_AUTH__PROVIDERS__0__CLIENT_SECRET", "exchange-secret");

        let cfg = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string()
                + r#"
[[auth.providers]]
type = "token_exchange"
token_url = "http://idp.example.com/token"
client_id = "sqe"
audience = "polaris"
"#),
        )
        .unwrap();

        match &cfg.auth.providers[0] {
            AuthProviderConfig::TokenExchange { client_secret, .. } => {
                assert_eq!(client_secret.as_deref(), Some("exchange-secret"));
            }
            other => panic!("expected TokenExchange, got {other:?}"),
        }

        std::env::remove_var("SQE_AUTH__PROVIDERS__0__CLIENT_SECRET");
    }

    #[test]
    fn test_validate_rejects_malformed_catalog_tvf_prefixes() {
        let mut config = valid_config();
        config.catalog.tvf_prefixes = vec!["s3://ok-bucket/landing/".to_string()];
        config.validate().expect("well-formed prefix");
        for (bad, expected) in [
            ("/data/landing", "is not an object-store URL"),
            ("https://example.org/x", "is not an object-store URL"),
            ("s3://", "names no bucket"),
            ("s3://bucket/../other", "dot path segment"),
        ] {
            config.catalog.tvf_prefixes = vec![bad.to_string()];
            let err = config.validate().unwrap_err().to_string();
            assert!(
                err.contains("[catalog] tvf_prefixes") && err.contains(expected),
                "{bad}: {err}"
            );
        }
        config.catalog.tvf_prefixes.clear();
        let mut ws = config.catalog.clone();
        ws.tvf_prefixes = vec!["landing/".to_string()];
        config.catalogs.insert("ws_a".to_string(), ws);
        let err = config.validate().unwrap_err().to_string();
        assert!(err.contains("[catalogs.ws_a] tvf_prefixes"), "{err}");
    }

    // --- circuit breaker failure classes ---

    #[test]
    fn breaker_failure_classes_classify_errors() {
        use crate::error::{CatalogOp, SqeError, SqeErrorCode};
        let http = |status| SqeError::CatalogHttp { status, op: CatalogOp::LoadTable, body: String::new() };
        assert_eq!(BreakerFailureClass::of_error(&http(404)), BreakerFailureClass::NotFound);
        assert_eq!(BreakerFailureClass::of_error(&http(403)), BreakerFailureClass::Auth);
        assert_eq!(BreakerFailureClass::of_error(&http(401)), BreakerFailureClass::Auth);
        assert_eq!(BreakerFailureClass::of_error(&http(409)), BreakerFailureClass::ClientError);
        assert_eq!(BreakerFailureClass::of_error(&http(429)), BreakerFailureClass::RateLimited);
        assert_eq!(BreakerFailureClass::of_error(&http(502)), BreakerFailureClass::ServerError);
        assert_eq!(BreakerFailureClass::of_error(&http(504)), BreakerFailureClass::Timeout);
        assert_eq!(
            BreakerFailureClass::of_error(&SqeError::with_code(SqeErrorCode::TableNotFound, "t")),
            BreakerFailureClass::NotFound
        );
        assert_eq!(
            BreakerFailureClass::of_error(&SqeError::Catalog("request timed out".into())),
            BreakerFailureClass::Timeout
        );
        assert_eq!(
            BreakerFailureClass::of_error(&SqeError::Catalog("error sending request for url".into())),
            BreakerFailureClass::Connection
        );
        // Unrecognised errors keep counting, as before classes existed.
        assert_eq!(
            BreakerFailureClass::of_error(&SqeError::Catalog("unexpected body".into())),
            BreakerFailureClass::ServerError
        );
    }

    #[test]
    fn breaker_failure_classes_default_and_validation() {
        let cfg = valid_config();
        assert_eq!(
            cfg.catalog.circuit_breaker_failure_classes,
            vec!["server_error", "timeout", "connection", "rate_limited"]
        );
        let mut cfg = valid_config();
        cfg.catalog.circuit_breaker_failure_classes = vec!["server_error".into(), "4xx".into()];
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("catalog.circuit_breaker_failure_classes: unknown class `4xx`"), "{err}");
    }

    // --- trusted_proxies CIDR ranges ---

    fn trusts(entries: &[&str]) -> SecurityConfig {
        SecurityConfig {
            trusted_proxies: entries.iter().map(|e| e.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn trusted_proxy_parses_addresses_and_ranges() {
        for ok in ["10.0.0.1", "10.42.0.0/16", "0.0.0.0/0", " 10.1.2.3/32 ", "::1", "[fd00::1]", "fd00::/8", "::/0"] {
            assert!(TrustedProxy::parse(ok).is_ok(), "{ok}");
        }
        for bad in ["", "ingress.local", "10.0.0.0/33", "fd00::/129", "10.0.0.0/", "10.0.0.0/x", "10.0.0.256"] {
            assert!(TrustedProxy::parse(bad).is_err(), "{bad}");
        }
    }

    // Issue #74: trusted-proxy matching and client-IP resolution.
    #[test]
    fn trusted_proxy_resolution_table() {
        // A: (label, trusted entries, address, want trusted)
        let matches: Vec<(&str, &[&str], &str, bool)> = vec![
            ("ipv4 range: inside", &["10.42.0.0/16"], "10.42.7.9", true),
            (
                "ipv4 range: inside with port",
                &["10.42.0.0/16"],
                "10.42.255.255:51234",
                true,
            ),
            ("ipv4 range: outside", &["10.42.0.0/16"], "10.43.0.1", false),
            (
                // A dual-stack listener reports IPv4 peers as mapped IPv6.
                "ipv4 range: mapped ipv6",
                &["10.42.0.0/16"],
                "[::ffff:10.42.1.1]:9000",
                true,
            ),
            // Exact entries keep working.
            (
                "exact entry: with port",
                &["10.0.0.1"],
                "10.0.0.1:443",
                true,
            ),
            ("exact entry: other host", &["10.0.0.1"], "10.0.0.2", false),
            ("no entries trust nobody", &[], "10.42.1.1", false),
            (
                "ipv6 range: inside",
                &["fd00:42::/32"],
                "fd00:42:1::5",
                true,
            ),
            (
                "ipv6 range: inside with port",
                &["fd00:42::/32"],
                "[fd00:42:ffff::1]:8080",
                true,
            ),
            (
                "ipv6 range: outside",
                &["fd00:42::/32"],
                "fd00:43::1",
                false,
            ),
            (
                "ipv6 range: ipv4 address",
                &["fd00:42::/32"],
                "10.42.0.1",
                false,
            ),
        ];
        // B: (label, trusted entries, peer, x-forwarded-for, want client ip)
        type Resolve<'a> = (&'a str, &'a [&'a str], &'a str, Option<&'a str>, &'a str);
        let resolves: Vec<Resolve> = vec![
            (
                // Ingress pod in the range: the rightmost hop outside it is the client.
                "client_ip_resolution_honours_cidr_proxies (in range)",
                &["10.42.0.0/16"],
                "10.42.3.4:5000",
                Some("203.0.113.7, 10.42.9.9"),
                "203.0.113.7",
            ),
            (
                // A peer outside the range cannot spoof the client IP.
                "client_ip_resolution_honours_cidr_proxies (outside)",
                &["10.42.0.0/16"],
                "192.0.2.1:5000",
                Some("203.0.113.7"),
                "192.0.2.1:5000",
            ),
            (
                "security_default_ignores_x_forwarded_for",
                &[],
                "10.0.0.1:55555",
                Some("1.2.3.4"),
                "10.0.0.1:55555",
            ),
            (
                "security_trusted_proxy_returns_forwarded_for",
                &["10.0.0.1"],
                "10.0.0.1:33333",
                Some("203.0.113.7"),
                "203.0.113.7",
            ),
            (
                "security_chain_walks_right_to_left_skipping_trusted",
                &["10.0.0.1", "10.0.0.2"],
                "10.0.0.1",
                Some("203.0.113.7, 10.0.0.2, 10.0.0.1"),
                "203.0.113.7",
            ),
            (
                "security_untrusted_peer_keeps_peer_addr",
                &["10.0.0.99"],
                "198.51.100.5",
                Some("1.2.3.4"),
                "198.51.100.5",
            ),
            (
                "security_handles_missing_forwarded_for",
                &["10.0.0.1"],
                "10.0.0.1",
                None,
                "10.0.0.1",
            ),
        ];
        let mut failures = Vec::new();
        for (label, entries, addr, want) in matches {
            let got = trusts(entries).is_trusted_proxy(addr);
            if got != want {
                failures.push(format!(
                    "{label}: is_trusted_proxy({addr}) = {got}, want {want}"
                ));
            }
        }
        for (label, entries, peer, xff, want) in resolves {
            let got = trusts(entries).resolve_client_ip(Some(peer), xff);
            if got != want {
                failures.push(format!("{label}: resolved {got}, want {want}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn validate_rejects_bad_trusted_proxies_and_public_base_url() {
        let mut cfg = valid_config();
        cfg.security.trusted_proxies = vec!["10.0.0.0/8".into(), "ingress.local".into(), "10.0.0.0/40".into()];
        cfg.coordinator.public_base_url = Some("https://sql.example.org/path".into());
        let err = cfg.validate().unwrap_err().to_string();
        assert!(err.contains("security.trusted_proxies: `ingress.local`"), "{err}");
        assert!(err.contains("security.trusted_proxies: `10.0.0.0/40`"), "{err}");
        assert!(err.contains("coordinator.public_base_url"), "{err}");
        assert!(!err.contains("`10.0.0.0/8`"), "{err}");

        cfg.security.trusted_proxies = vec!["10.0.0.0/8".into(), "fd00::/8".into()];
        cfg.coordinator.public_base_url = Some("https://sql.example.org".into());
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn public_base_url_parsing() {
        assert_eq!(
            parse_public_base_url("HTTPS://SQL.Example.org:8443/").unwrap(),
            ("https".to_string(), "sql.example.org:8443".to_string())
        );
        for bad in ["sql.example.org", "ftp://x", "https://", "https://x/y", "https://u@x", "https://x?q"] {
            assert!(parse_public_base_url(bad).is_err(), "{bad}");
        }
    }

    // --- SecurityConfig::resolve_client_ip (issue #74 regression tests) ---

    // --- AuthConfig::has_admin_role (issue #3 regression tests) ---

    fn auth_with_admin_roles(roles: Vec<&str>) -> AuthConfig {
        let mut cfg = valid_config().auth;
        cfg.admin_roles = roles.into_iter().map(String::from).collect();
        cfg
    }

    #[test]
    fn admin_role_match_table() {
        // (label, admin allowlist, caller roles, want admin)
        let cases: Vec<(&str, Vec<&str>, Vec<&str>, bool)> = vec![
            (
                "admin_role_matches_when_caller_in_allowlist",
                vec!["service_admin", "catalog_admin"],
                vec!["analyst", "catalog_admin"],
                true,
            ),
            (
                "admin_role_misses_when_caller_lacks_admin",
                vec!["service_admin", "catalog_admin"],
                vec!["analyst", "viewer"],
                false,
            ),
            (
                "admin_role_misses_when_caller_has_no_roles",
                vec!["service_admin"],
                vec![],
                false,
            ),
            (
                // Operator explicitly cleared the allowlist - every admin
                // statement is rejected, even for users who happen to hold
                // a role named "service_admin".
                "admin_role_fails_closed_when_allowlist_empty",
                vec![],
                vec!["service_admin"],
                false,
            ),
            (
                // Role names are exact-match. SERVICE_ADMIN != service_admin.
                "admin_role_match_is_case_sensitive",
                vec!["service_admin"],
                vec!["SERVICE_ADMIN"],
                false,
            ),
        ];
        let failures: Vec<String> = cases
            .into_iter()
            .filter_map(|(label, allow, caller, want)| {
                let caller: Vec<String> = caller.into_iter().map(String::from).collect();
                let got = auth_with_admin_roles(allow).has_admin_role(&caller);
                (got != want).then(|| format!("{label}: got {got}, want {want}"))
            })
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn refresh_role_table() {
        let with_refresh = |admin: Vec<&str>, refresh: &[&str]| {
            let mut auth = auth_with_admin_roles(admin);
            auth.refresh_roles = refresh.iter().map(|r| r.to_string()).collect();
            auth
        };
        let default_auth: AuthConfig = toml::from_str("").expect("empty auth config");
        assert!(default_auth.refresh_roles.is_empty());
        let toml_auth: AuthConfig = toml::from_str(r#"refresh_roles = ["refresher"]"#).unwrap();
        // (label, auth, caller roles, want refresh, want admin (None = not asserted))
        type Case<'a> = (&'a str, AuthConfig, Vec<&'a str>, bool, Option<bool>);
        let cases: Vec<Case> = vec![
            (
                "refresh_role_grants_refresh_but_not_admin",
                with_refresh(vec!["service_admin"], &["catalog_refresher"]),
                vec!["catalog_refresher"],
                true,
                Some(false),
            ),
            (
                // An admin may refresh too.
                "refresh_role_grants_refresh_but_not_admin (admin may refresh)",
                with_refresh(vec!["service_admin"], &["catalog_refresher"]),
                vec!["service_admin"],
                true,
                None,
            ),
            (
                // A role in neither list may not.
                "refresh_role_grants_refresh_but_not_admin (other role)",
                with_refresh(vec!["service_admin"], &["catalog_refresher"]),
                vec!["analyst"],
                false,
                None,
            ),
            (
                "refresh_roles_default_empty_grants_nothing (refresher)",
                default_auth.clone(),
                vec!["catalog_refresher"],
                false,
                None,
            ),
            (
                "refresh_roles_default_empty_grants_nothing (no roles)",
                default_auth,
                vec![],
                false,
                None,
            ),
            (
                "refresh_roles_parse_from_toml",
                toml_auth,
                vec!["refresher"],
                true,
                Some(false),
            ),
        ];
        let mut failures = Vec::new();
        for (label, auth, caller, want_refresh, want_admin) in cases {
            let caller: Vec<String> = caller.into_iter().map(String::from).collect();
            if auth.has_refresh_role(&caller) != want_refresh {
                failures.push(format!("{label}: refresh want {want_refresh}"));
            }
            if let Some(want) = want_admin {
                if auth.has_admin_role(&caller) != want {
                    failures.push(format!("{label}: admin want {want}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    fn coord_with_secret(secret: &str) -> CoordinatorConfig {
        let toml_src = format!(
            r#"
            mode = "coordinator"
            worker_secret = "{secret}"
            "#
        );
        toml::from_str(&toml_src).expect("valid coordinator config")
    }

    #[test]
    fn statement_revalidation_defaults_on_when_a_policy_engine_enforces() {
        // #903: a tag committed by another engine must mask the next query.
        let mut config = valid_config();
        config.policy.engine = PolicyEngine::InMemory;
        assert!(config.revalidate_each_statement());
        config.policy.engine = PolicyEngine::Passthrough;
        let passthrough = config.revalidate_each_statement();
        assert!(!passthrough, "no policy, no tags to see");
        config.catalog.revalidate_each_statement = Some(true);
        assert!(config.revalidate_each_statement(), "explicit setting wins");
        config.policy.engine = PolicyEngine::InMemory;
        config.catalog.revalidate_each_statement = Some(false);
        assert!(!config.revalidate_each_statement(), "explicit opt-out wins");
    }

    #[test]
    fn malformed_memory_limit_fails_closed_after_trim() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("SQE_COORDINATOR__MEMORY_LIMIT", "8GB ");
        let cfg = load_with_env();
        assert_eq!(cfg.coordinator.memory_limit, "8GB");
        std::env::set_var("SQE_COORDINATOR__MEMORY_LIMIT", "8 GBs");
        let err = SqeConfig::load_from_str(MINIMAL_TOML)
            .unwrap_err()
            .to_string();
        std::env::remove_var("SQE_COORDINATOR__MEMORY_LIMIT");
        assert!(
            err.contains("8 GBs") || err.contains("memory_limit"),
            "got: {err}"
        );
    }

    /// Review 300: catalog HTTP deadlines default on, are overridable through
    /// the generic `SQE_CATALOG__*` overlay, and reject zero at validation.
    #[test]
    fn catalog_http_timeouts_default_override_and_reject_zero() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let cfg = load_with_env();
        assert_eq!(cfg.catalog.request_timeout_secs, 30);
        assert_eq!(cfg.catalog.connect_timeout_secs, 5);

        std::env::set_var("SQE_CATALOG__REQUEST_TIMEOUT_SECS", "7");
        std::env::set_var("SQE_CATALOG__CONNECT_TIMEOUT_SECS", "2");
        let cfg = load_with_env();
        std::env::remove_var("SQE_CATALOG__REQUEST_TIMEOUT_SECS");
        std::env::remove_var("SQE_CATALOG__CONNECT_TIMEOUT_SECS");
        assert_eq!(cfg.catalog.request_timeout_secs, 7);
        assert_eq!(cfg.catalog.connect_timeout_secs, 2);

        let mut cfg = valid_config();
        cfg.catalog.request_timeout_secs = 0;
        cfg.catalog.connect_timeout_secs = 0;
        let err = cfg.validate().unwrap_err().to_string();
        assert!(
            err.contains("catalog.request_timeout_secs")
                && err.contains("catalog.connect_timeout_secs"),
            "got: {err}"
        );
    }

    /// `access_delegation` defaults off, takes the env overlay, rejects
    /// values SQE cannot honour, and `require_vended_credentials` implies it.
    #[test]
    fn access_delegation_default_env_validation_and_implication() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let cfg = load_with_env();
        assert_eq!(cfg.catalog.access_delegation, AccessDelegation::None);
        assert_eq!(
            cfg.catalog.effective_access_delegation().header_value(),
            None
        );

        std::env::set_var("SQE_CATALOG__ACCESS_DELEGATION", "vended-credentials");
        let cfg = load_with_env();
        std::env::remove_var("SQE_CATALOG__ACCESS_DELEGATION");
        assert_eq!(
            cfg.catalog.access_delegation,
            AccessDelegation::VendedCredentials
        );
        assert_eq!(
            cfg.catalog.effective_access_delegation().header_value(),
            Some("vended-credentials")
        );

        std::env::set_var("SQE_CATALOG__ACCESS_DELEGATION", "remote-signing");
        let err = SqeConfig::load_from_str(MINIMAL_TOML)
            .err()
            .map(|e| e.to_string());
        std::env::remove_var("SQE_CATALOG__ACCESS_DELEGATION");
        assert!(
            err.as_deref().is_some_and(|e| e.contains("remote-signing")),
            "got: {err:?}"
        );

        let mut cfg = valid_config();
        cfg.catalog.require_vended_credentials = true;
        assert_eq!(
            cfg.catalog.effective_access_delegation(),
            AccessDelegation::VendedCredentials
        );
    }

    /// `identifier_case` defaults to lower, and only the catalogs that say
    /// `"upper"` are listed for the front door.
    #[test]
    fn identifier_case_default_and_upper_case_catalogs() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let cfg = load_with_env();
        assert_eq!(cfg.catalog.identifier_case, IdentifierCase::Lower);
        assert!(cfg.upper_case_catalogs().is_empty());

        let toml = format!(
            "{MINIMAL_TOML}\n[catalogs.sf]\ncatalog_url = \"https://sf.example.com/polaris/api/catalog\"\n\
             warehouse = \"DB\"\nidentifier_case = \"upper\"\n\
             [catalogs.polaris]\ncatalog_url = \"https://polaris.example.com\"\nwarehouse = \"wh\"\n"
        );
        let cfg = SqeConfig::load_from_str(&toml).expect("named catalogs");
        assert_eq!(cfg.upper_case_catalogs(), vec!["sf".to_string()]);

        let bad = toml.replace("\"upper\"", "\"mixed\"");
        assert!(SqeConfig::load_from_str(&bad).is_err());
    }

    #[test]
    fn table_format_version_overflow_fails_closed() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("SQE_CATALOG__DEFAULT_TABLE_FORMAT_VERSION", "300");
        let err = SqeConfig::load_from_str(MINIMAL_TOML)
            .unwrap_err()
            .to_string();
        std::env::remove_var("SQE_CATALOG__DEFAULT_TABLE_FORMAT_VERSION");
        assert!(err.contains("300") || err.contains("invalid"), "got: {err}");
    }

    #[test]
    fn layered_loader_covers_fields_the_old_allowlist_missed() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("SQE_QUERY__SORT_MODE", "strict");
        std::env::set_var("SQE_STORAGE__S3_REGION", "eu-west-1");
        std::env::set_var("SQE_QUERY__MAX_CONCURRENT_PER_USER", "3");
        let cfg = load_with_env();
        std::env::remove_var("SQE_QUERY__SORT_MODE");
        std::env::remove_var("SQE_STORAGE__S3_REGION");
        std::env::remove_var("SQE_QUERY__MAX_CONCURRENT_PER_USER");
        assert_eq!(cfg.query.sort_mode, SortMode::Strict);
        assert_eq!(cfg.storage.s3_region, "eu-west-1");
        assert_eq!(cfg.query.max_concurrent_per_user, 3);
    }

    #[test]
    fn unknown_toml_key_under_coordinator_fails() {
        // `load_from_str` runs the env overlay; without the lock a sibling
        // test's `SQE_AUTH__PROVIDERS__0__*` variable leaks in and the error
        // this test reads is the overlay's, not the unknown-key one.
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let err = SqeConfig::load_from_str(
            r#"
[coordinator]
prodution_mode = true
[auth]
client_id = "sqe-client"
keycloak_url = "https://keycloak.example.com"
[catalog]
catalog_url = "https://polaris.example.com"
warehouse = "wh"
"#,
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("prodution_mode") || err.contains("unknown"),
            "got: {err}"
        );
    }

    #[test]
    fn unknown_enum_value_is_deserialize_error_table() {
        // (label, deserialize error text, needle that must name the bad value)
        let cases: Vec<(&str, String, &str)> = vec![
            (
                "unknown_sort_mode_is_a_deserialize_error",
                toml::from_str::<QueryConfig>(r#"sort_mode = "adaptve""#)
                    .unwrap_err()
                    .to_string(),
                "adaptve",
            ),
            (
                "unknown_memory_pool_is_a_deserialize_error",
                toml::from_str::<CoordinatorConfig>(r#"memory_pool = "Fair""#)
                    .unwrap_err()
                    .to_string(),
                "Fair",
            ),
        ];
        let mut failures = Vec::new();
        for (label, err, needle) in cases {
            if !(err.contains(needle) || err.contains("unknown")) {
                failures.push(format!("{label}: got: {err}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn shipped_operator_tomls_load() {
        // `SqeConfig::load` applies `SQE_*` environment overrides, and the
        // tests above set deliberately invalid ones (for example
        // `SQE_QUERY__MAX_CONCURRENT_PER_USR`) under `ENV_LOCK`. Without
        // holding the same lock this test could load a shipped TOML while
        // one of those variables was set and fail on "unknown field", which
        // it did intermittently in CI (!977, !980).
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let files = [
            "tests/sqe-test.toml",
            "tests/distributed/coordinator.toml",
            "tests/distributed/worker.toml",
            "quickstart/mcp/sqe.toml",
            "quickstart/quack/sqe.toml",
            "tests/sqe-ranger-test.toml",
        ];
        for rel in files {
            let path = root.join(rel);
            SqeConfig::load(path.to_str().unwrap())
                .unwrap_or_else(|e| panic!("{rel} failed to load: {e}"));
        }
    }

    /// The mcp-ranger-okta quickstart's environment contract: every
    /// `SQE_*` name its docker-compose.yml sets (the same names a Fargate
    /// task definition would carry) must land on a slot in its sqe.toml.
    #[test]
    fn mcp_ranger_okta_quickstart_env_contract_loads() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let vars = [
            ("SQE_AUTH__PROVIDERS__0__ISSUER", "https://dev-1.okta.com/oauth2/aus1"),
            ("SQE_AUTH__PROVIDERS__0__JWKS_URL", "https://dev-1.okta.com/oauth2/aus1/v1/keys"),
            ("SQE_AUTH__PROVIDERS__0__AUDIENCE", "http://localhost:19092/mcp"),
            ("SQE_MCP__AUTHORIZATION_SERVERS__0", "https://dev-1.okta.com/oauth2/aus1"),
            ("SQE_MCP__RESOURCE_URI", "http://localhost:19092/mcp"),
            ("SQE_MCP__ALLOW_WRITES", "false"),
            ("SQE_STORAGE__S3_REGION", "eu-west-1"),
            ("SQE_POLICY__RANGER__URL", "http://ranger:6080"),
            ("SQE_POLICY__RANGER__ADMIN_PASSWORD", "pw"),
        ];
        for (k, v) in vars {
            std::env::set_var(k, v);
        }
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../quickstart/mcp-ranger-okta/sqe.toml");
        let loaded = SqeConfig::load(path.to_str().unwrap());
        for (k, _) in vars {
            std::env::remove_var(k);
        }
        let config = loaded.unwrap_or_else(|e| panic!("mcp-ranger-okta sqe.toml failed to load: {e}"));
        assert_eq!(config.mcp.authorization_servers, ["https://dev-1.okta.com/oauth2/aus1"]);
        assert!(config.hive.roots.is_empty(), "the Glue root comes from --glue-catalog");
        assert!(
            config.flattened_catalogs().is_empty(),
            "no Iceberg catalog: a placeholder URL becomes the default catalog and breaks every SQL session"
        );
        assert_eq!(config.storage.s3_region, "eu-west-1");
        match &config.auth.providers[0] {
            AuthProviderConfig::BearerToken { issuer, audience, roles_claim, .. } => {
                assert_eq!(issuer.as_deref(), Some("https://dev-1.okta.com/oauth2/aus1"));
                assert_eq!(audience.as_deref(), Some("http://localhost:19092/mcp"));
                assert_eq!(roles_claim, "groups");
            }
            other => panic!("provider 0 should be Okta bearer_token, got {other:?}"),
        }
    }

    /// `[policy.ranger] catalog_scoped`: off by default, settable in TOML under
    /// the kebab name the section uses, and settable through
    /// `SQE_POLICY__RANGER__CATALOG_SCOPED`, whose overlay inserts the SNAKE
    /// name. Without the serde alias the env override would be dropped
    /// silently, because the section has no `deny_unknown_fields`.
    #[test]
    fn ranger_catalog_scoped_loads_from_toml_and_env() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("SQE_POLICY__RANGER__CATALOG_SCOPED");
        assert!(!load_with_env().policy.ranger.catalog_scoped, "default off");

        let from_toml = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string() + "[policy.ranger]\ncatalog-scoped = true\n"),
        )
        .unwrap();
        assert!(from_toml.policy.ranger.catalog_scoped, "kebab TOML key");

        std::env::set_var("SQE_POLICY__RANGER__CATALOG_SCOPED", "true");
        let from_env = SqeConfig::load_from_str(MINIMAL_TOML);
        std::env::remove_var("SQE_POLICY__RANGER__CATALOG_SCOPED");
        assert!(
            from_env.unwrap().policy.ranger.catalog_scoped,
            "env override"
        );
    }

    /// `policy.inherit_schema_tags`: off by default, settable in TOML and
    /// through `SQE_POLICY__INHERIT_SCHEMA_TAGS`.
    #[test]
    fn inherit_schema_tags_loads_from_toml_and_env() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("SQE_POLICY__INHERIT_SCHEMA_TAGS");
        assert!(!load_with_env().policy.inherit_schema_tags, "default off");

        let from_toml = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string() + "[policy]\ninherit_schema_tags = true\n"),
        )
        .unwrap();
        assert!(from_toml.policy.inherit_schema_tags, "TOML key");

        std::env::set_var("SQE_POLICY__INHERIT_SCHEMA_TAGS", "true");
        let from_env = SqeConfig::load_from_str(MINIMAL_TOML);
        std::env::remove_var("SQE_POLICY__INHERIT_SCHEMA_TAGS");
        assert!(from_env.unwrap().policy.inherit_schema_tags, "env override");
    }

    /// `policy.inherit_catalog_tags`: off by default, settable in TOML and
    /// through `SQE_POLICY__INHERIT_CATALOG_TAGS`, independent of the schema flag.
    #[test]
    fn inherit_catalog_tags_loads_from_toml_and_env() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::remove_var("SQE_POLICY__INHERIT_CATALOG_TAGS");
        assert!(!load_with_env().policy.inherit_catalog_tags, "default off");

        let from_toml = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string() + "[policy]\ninherit_catalog_tags = true\n"),
        )
        .unwrap();
        assert!(from_toml.policy.inherit_catalog_tags, "TOML key");
        assert!(
            !from_toml.policy.inherit_schema_tags,
            "schema flag unaffected"
        );

        std::env::set_var("SQE_POLICY__INHERIT_CATALOG_TAGS", "true");
        let from_env = SqeConfig::load_from_str(MINIMAL_TOML);
        std::env::remove_var("SQE_POLICY__INHERIT_CATALOG_TAGS");
        assert!(
            from_env.unwrap().policy.inherit_catalog_tags,
            "env override"
        );
    }

    /// `[policy]` keys take their snake spelling only. A kebab
    /// `mask-precedence` is dropped without an error (the table has no
    /// `deny_unknown_fields`), so the docs must write `mask_precedence`.
    #[test]
    fn policy_mask_precedence_takes_the_snake_spelling_only() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        let snake = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string() + "[policy]\nmask_precedence = \"refuse\"\n"),
        )
        .unwrap();
        assert_eq!(snake.policy.mask_precedence, MaskPrecedence::Refuse);
        let kebab = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string() + "[policy]\nmask-precedence = \"refuse\"\n"),
        )
        .unwrap();
        assert_eq!(kebab.policy.mask_precedence, MaskPrecedence::Tag);
    }

    /// Every multi-word `[policy.ranger]` key took only its kebab spelling, so
    /// the documented `SQE_POLICY__RANGER__ADMIN_PASSWORD` (overlaid as
    /// `admin_password`) was dropped without an error and the store sent an
    /// empty password, and `hive_access_policies = false` as the docs spell it
    /// left the gate on. Both spellings now land.
    #[test]
    fn ranger_policy_snake_keys_and_env_overrides_land() {
        let _g = ENV_LOCK.lock().unwrap_or_else(|p| p.into_inner());
        std::env::set_var("SQE_POLICY__RANGER__ADMIN_PASSWORD", "from-env");
        std::env::set_var("SQE_POLICY__RANGER__SERVICE_NAME", "query");
        let from_env = SqeConfig::load_from_str(MINIMAL_TOML);
        std::env::remove_var("SQE_POLICY__RANGER__ADMIN_PASSWORD");
        std::env::remove_var("SQE_POLICY__RANGER__SERVICE_NAME");
        let from_env = from_env.unwrap();
        assert_eq!(from_env.policy.ranger.admin_password.expose(), "from-env");
        assert_eq!(from_env.policy.ranger.service_name, "query");

        // With the kebab key in the file the env value replaces it, rather than
        // landing next to it as a duplicate field.
        std::env::set_var("SQE_POLICY__RANGER__ADMIN_PASSWORD", "from-env");
        let both = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string() + "[policy.ranger]\nadmin-password = \"from-toml\"\n"),
        );
        std::env::remove_var("SQE_POLICY__RANGER__ADMIN_PASSWORD");
        assert_eq!(
            both.unwrap().policy.ranger.admin_password.expose(),
            "from-env"
        );

        // `[access_control.ranger]` is kebab-case too and had the same hole.
        std::env::set_var("SQE_ACCESS_CONTROL__RANGER__ADMIN_PASSWORD", "ac-env");
        let ac = SqeConfig::load_from_str(MINIMAL_TOML);
        std::env::remove_var("SQE_ACCESS_CONTROL__RANGER__ADMIN_PASSWORD");
        assert_eq!(
            ac.unwrap().access_control.ranger.admin_password.expose(),
            "ac-env"
        );

        let snake = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string()
                + "[policy.ranger]\nhive_access_policies = false\nproject_tags = true\n"),
        )
        .unwrap();
        assert!(!snake.policy.ranger.hive_access_policies);
        assert!(snake.policy.ranger.project_tags);
        let kebab = SqeConfig::load_from_str(
            &(MINIMAL_TOML.to_string() + "[policy.ranger]\nhive-access-policies = false\n"),
        )
        .unwrap();
        assert!(!kebab.policy.ranger.hive_access_policies);
    }
}

#[cfg(test)]
mod ranger_config_tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn parse_ranger_backend_from_str() {
        assert_eq!(
            AccessControlBackend::from_str("ranger").unwrap(),
            AccessControlBackend::Ranger
        );
    }

    #[test]
    fn unknown_backend_lists_ranger() {
        let err = AccessControlBackend::from_str("bogus").unwrap_err();
        assert!(err.contains("ranger"), "error should mention ranger: {err}");
    }

    #[test]
    fn ranger_defaults_table() {
        let r = RangerConfig::default();
        let p = crate::config::RangerPolicyConfig::default();
        // (label, got, want)
        let cases: Vec<(&str, String, String)> = vec![
            (
                "access_control_config_default_includes_ranger",
                AccessControlConfig::default().ranger.service_name,
                "polaris".into(),
            ),
            (
                "ranger_config_defaults service_name",
                r.service_name,
                "polaris".into(),
            ),
            (
                "ranger_config_defaults admin_user",
                r.admin_user,
                "admin".into(),
            ),
            (
                "ranger_config_defaults timeout_secs",
                r.timeout_secs.to_string(),
                "30".into(),
            ),
            (
                "ranger_config_defaults accept_invalid_certs",
                r.accept_invalid_certs.to_string(),
                "false".into(),
            ),
            (
                "ranger_config_defaults realm empty",
                r.realm.is_empty().to_string(),
                "true".into(),
            ),
            (
                "ranger_policy_config_defaults service_name",
                p.service_name,
                "hive".into(),
            ),
            (
                "ranger_policy_config_defaults admin_user",
                p.admin_user,
                "admin".into(),
            ),
            (
                "ranger_policy_config_defaults cache_ttl_secs",
                p.cache_ttl_secs.to_string(),
                "30".into(),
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

    /// Both spellings, because the surrounding block mixes them: this struct's own
    /// fields are snake_case (`timeout_secs`) while `[access_control.ranger]` is
    /// kebab (`service-name`), so an operator will reasonably try either.
    #[test]
    fn grant_authority_parses_both_spellings_and_defaults_safe() {
        let c: AccessControlConfig = toml::from_str(r#"backend = "ranger""#).unwrap();
        assert_eq!(
            c.grant_authority,
            GrantAuthority::AdminRole,
            "a config that never mentions grant authority must keep the role gate"
        );
        for line in [
            r#"grant_authority = "ranger-delegate""#,
            r#"grant-authority = "ranger-delegate""#,
        ] {
            let c: AccessControlConfig =
                toml::from_str(&format!("backend = \"ranger\"\n{line}\n")).unwrap();
            assert_eq!(c.grant_authority, GrantAuthority::RangerDelegate, "{line}");
        }
        // A typo must not read as the relaxed setting.
        assert!(
            toml::from_str::<AccessControlConfig>(r#"grant_authority = "ranger_delegate""#)
                .is_err(),
            "an unrecognised value must be refused, not defaulted"
        );
    }

    #[test]
    fn tag_authority_parses_both_spellings_and_defaults_safe() {
        let c: AccessControlConfig = toml::from_str(r#"backend = "ranger""#).unwrap();
        assert_eq!(c.tag_authority, TagAuthority::AdminRole);
        for line in [
            r#"tag_authority = "ranger-delegate""#,
            r#"tag-authority = "ranger-delegate""#,
        ] {
            let c: AccessControlConfig =
                toml::from_str(&format!("backend = \"ranger\"\n{line}\n")).unwrap();
            assert_eq!(c.tag_authority, TagAuthority::RangerDelegate, "{line}");
        }
        assert!(
            toml::from_str::<AccessControlConfig>(r#"tag_authority = "ranger_delegate""#).is_err(),
            "an unrecognised value must be refused, not defaulted"
        );
    }

    #[test]
    fn tag_names_defaults_to_any_and_spells_ranger_tagdefs() {
        let c: AccessControlConfig = toml::from_str(r#"backend = "ranger""#).unwrap();
        assert_eq!(c.tag_names, TagNames::Any, "off by default");
        assert_eq!(AccessControlConfig::default().tag_names, TagNames::Any);
        for line in [
            r#"tag_names = "ranger-tagdefs""#,
            r#"tag-names = "ranger-tagdefs""#,
        ] {
            let c: AccessControlConfig =
                toml::from_str(&format!("backend = \"ranger\"\n{line}\n")).unwrap();
            assert_eq!(c.tag_names, TagNames::RangerTagdefs, "{line}");
        }
        let c: AccessControlConfig = toml::from_str(r#"tag_names = "any""#).unwrap();
        assert_eq!(c.tag_names, TagNames::Any);
        for bad in ["ranger_tagdefs", "ranger", "tagdefs", "RANGER-TAGDEFS", ""] {
            assert!(
                toml::from_str::<AccessControlConfig>(&format!("tag_names = \"{bad}\"")).is_err(),
                "{bad:?} must be refused, not read as off"
            );
        }
    }

    #[test]
    fn tag_privilege_defaults_to_alter_and_spells_apply_tag() {
        let c: AccessControlConfig = toml::from_str(r#"backend = "ranger""#).unwrap();
        assert_eq!(
            c.tag_privilege,
            TagPrivilege::Alter,
            "0.55 behaviour by default"
        );
        assert_eq!(
            AccessControlConfig::default().tag_privilege,
            TagPrivilege::Alter
        );
        for (line, want) in [
            (r#"tag_privilege = "alter""#, TagPrivilege::Alter),
            (r#"tag_privilege = "apply_tag""#, TagPrivilege::ApplyTag),
            (r#"tag-privilege = "apply_tag""#, TagPrivilege::ApplyTag),
            (r#"tag_privilege = "apply-tag""#, TagPrivilege::ApplyTag),
        ] {
            let c: AccessControlConfig =
                toml::from_str(&format!("backend = \"ranger\"\n{line}\n")).unwrap();
            assert_eq!(c.tag_privilege, want, "{line}");
        }
        for bad in ["APPLY_TAG", "applytag", "apply tag", "write", "all", ""] {
            assert!(
                toml::from_str::<AccessControlConfig>(&format!("tag_privilege = \"{bad}\""))
                    .is_err(),
                "{bad:?} must be refused, not defaulted"
            );
        }
    }

    #[test]
    fn ranger_config_deserializes_from_toml() {
        let toml = r#"
            backend = "ranger"
            url = "http://ranger-admin:6080"
            [ranger]
            service-name = "dev_polaris"
            admin-user = "admin"
            admin-password = "secret"
            realm = "POLARIS"
        "#;
        let c: AccessControlConfig = toml::from_str(toml).unwrap();
        assert_eq!(c.backend, AccessControlBackend::Ranger);
        assert_eq!(c.ranger.service_name, "dev_polaris");
        assert_eq!(c.ranger.admin_password.expose(), "secret");
        assert_eq!(c.ranger.realm, "POLARIS");
    }

    #[test]
    fn policy_engine_parses_ranger() {
        use std::str::FromStr;
        assert_eq!(
            crate::config::PolicyEngine::from_str("ranger").unwrap(),
            crate::config::PolicyEngine::Ranger
        );
    }

    #[test]
    fn policy_engine_unknown_lists_ranger() {
        use std::str::FromStr;
        let err = crate::config::PolicyEngine::from_str("nope").unwrap_err();
        assert!(err.contains("ranger"), "error must list ranger: {err}");
    }

    #[test]
    fn audit_defaults_table() {
        let mut failures = Vec::new();
        let c = AuditConfig::default();
        let got = (
            c.format.as_str(),
            c.gdpr_tags.is_empty(),
            c.gdpr_identifier_mode.as_str(),
            c.superdebug_log_results,
            c.queue_capacity,
            c.fail_mode.as_str(),
        );
        let want = ("native", true, "tokenize", false, 10_000, "open");
        if got != want {
            failures.push(format!(
                "audit_config_defaults_are_back_compatible: got {got:?}, want {want:?}"
            ));
        }
        let c = AuditExportConfig::default();
        let got = (
            c.enabled,
            c.target.as_str(),
            c.batch_max,
            c.flush_interval_ms,
            c.start_at.as_str(),
            c.max_spool_bytes,
        );
        let want = (false, "otlp", 512, 2000, "now", 1_073_741_824);
        if got != want {
            failures.push(format!(
                "audit_export_config_defaults: got {got:?}, want {want:?}"
            ));
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn query_write_knob_defaults_table() {
        // (label, toml, want (fanout_max_open_writers, fanout_buffer_budget, write_buffer_tracking))
        // A config file predating the write-memory-safety knobs still parses,
        // and the new fields fall back to their defaults (`#[serde(default)]`).
        type Case<'a> = (&'a str, Option<&'a str>, (usize, &'a str, bool));
        let cases: Vec<Case> = vec![
            ("write_memory_safety_defaults", None, (0, "0", true)),
            (
                "write_memory_safety_knobs_are_back_compatible (old config)",
                Some("timeout_secs = 120\nmax_query_memory = \"512MB\"\n"),
                (0, "0", true),
            ),
            (
                "write_memory_safety_knobs_are_back_compatible (overrides)",
                Some(
                    "fanout_max_open_writers = 32\nfanout_buffer_budget = \"256MB\"\nwrite_buffer_tracking = false\n",
                ),
                (32, "256MB", false),
            ),
        ];
        let mut failures = Vec::new();
        for (label, toml_src, want) in cases {
            let c: QueryConfig = match toml_src {
                None => QueryConfig::default(),
                Some(s) => toml::from_str(s).expect("config parses"),
            };
            let got = (
                c.fanout_max_open_writers,
                c.fanout_buffer_budget.as_str(),
                c.write_buffer_tracking,
            );
            if got != want {
                failures.push(format!("{label}: got {got:?}, want {want:?}"));
            }
            if toml_src.is_none() {
                // B2 off, cardinality check on by default.
                if c.merge_target_streaming {
                    failures.push(format!("{label}: merge_target_streaming must be off"));
                }
                if !c.merge_cardinality_check {
                    failures.push(format!("{label}: merge_cardinality_check must be on"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }
}
