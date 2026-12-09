pub mod catalog_scope;
pub mod circuit_breaker;
pub mod column_tags;
pub mod config;
pub mod error;
pub mod json_columns;
pub mod memory_headroom;
pub mod object_tags;
pub mod process_memory;
pub mod runtime;
pub mod secret;
pub mod secret_string;
pub mod session;
pub mod snapshot_properties;
pub mod spill_dir;
pub mod sql_params;
pub mod supervised_task;
pub mod system_catalog;
pub mod table_properties;
pub mod ticket_signing;
pub mod tls;
pub mod txn_id;
pub mod unknown;
pub mod variant;
pub mod variant_get;
pub mod variant_json_args;

pub use process_memory::{
    check_process_headroom, enforced_memory_limit_bytes, enforced_memory_limit_source,
    is_auto_memory_limit, process_rss_bytes, resolve_memory_limit, runtime_memory_info,
    spawn_runtime_memory_watch, CgroupMemoryInfo, CgroupVersion, ContainerKind,
    EnforcedLimitPressure, HostMemoryInfo, OsKind, RuntimeMemoryChange, RuntimeMemoryInfo,
    DEFAULT_RUNTIME_MEMORY_WATCH_INTERVAL,
};

pub use circuit_breaker::CircuitBreaker;
pub use config::{
    parse_memory_limit, AuthProviderConfig, ExternalAuthConfig, FlightCompression, MemoryPoolKind,
    ProfileMode, QueryCacheConfig, QueryConfig, QueryHistoryConfig, ResolvedWorkerMemory,
    ServerMode, SortMode, SqeConfig, WorkerMemoryConfig,
};
pub use error::{
    classified_by_text_total, CatalogOp, RefusalReason, Result, SqeError, SqeErrorCode,
    QUERY_MEMORY_LIMIT_SETTING,
};
pub use runtime::{build_server_runtime, DEFAULT_RUNTIME_STACK_MIB};
pub use secret::{Secret, SecretStore, SecretStoreError};
pub use secret_string::SecretString;
pub use session::{Credentials, Session, SessionUser, TRINO_ELEMENT_AT};
pub use sql_params::{bind_params, coerce_param, number_placeholders, type_insert_placeholders};
pub use supervised_task::{spawn_supervised, TaskGuard};
pub use table_properties::{
    resolve_delete_mode, resolve_merge_mode, resolve_mode, resolve_update_mode, WriteMode,
    WRITE_DELETE_MODE, WRITE_MERGE_MODE, WRITE_UPDATE_MODE,
};
pub use tls::{tonic_client, ServerTlsMaterial};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
