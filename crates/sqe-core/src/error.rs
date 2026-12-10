use std::sync::atomic::{AtomicU64, Ordering};

use datafusion::error::DataFusionError;
use thiserror::Error;

/// How many times a legacy `Catalog(String)` / `Execution(String)` error was
/// classified by English substring. Production should drive this to zero.
static CLASSIFIED_BY_TEXT: AtomicU64 = AtomicU64::new(0);

/// Test/ops helper: count of substring classifications since process start.
pub fn classified_by_text_total() -> u64 {
    CLASSIFIED_BY_TEXT.load(Ordering::Relaxed)
}

fn record_text_classification(kind: &'static str, code: SqeErrorCode) {
    CLASSIFIED_BY_TEXT.fetch_add(1, Ordering::Relaxed);
    // A developer signal (the counter is what ops reads), not an operator
    // one: at WARN it printed several times per failed statement next to
    // the one `Query failed` line that actually says what went wrong.
    tracing::debug!(
        kind,
        code = code.name(),
        "sqe_error_classified_by_text_total: classified a stringly-typed error by message text"
    );
}

/// Catalog operation that failed; carried by the structured `CatalogHttp`
/// variant so logs and metrics can attribute errors without parsing English.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CatalogOp {
    LoadTable,
    CreateTable,
    DropTable,
    RenameTable,
    ListTables,
    ListNamespaces,
    CreateNamespace,
    DropNamespace,
    LoadView,
    CreateView,
    DropView,
    Commit,
    Other,
}

impl CatalogOp {
    pub fn name(self) -> &'static str {
        match self {
            CatalogOp::LoadTable => "load_table",
            CatalogOp::CreateTable => "create_table",
            CatalogOp::DropTable => "drop_table",
            CatalogOp::RenameTable => "rename_table",
            CatalogOp::ListTables => "list_tables",
            CatalogOp::ListNamespaces => "list_namespaces",
            CatalogOp::CreateNamespace => "create_namespace",
            CatalogOp::DropNamespace => "drop_namespace",
            CatalogOp::LoadView => "load_view",
            CatalogOp::CreateView => "create_view",
            CatalogOp::DropView => "drop_view",
            CatalogOp::Commit => "commit",
            CatalogOp::Other => "other",
        }
    }
}

#[derive(Error, Debug)]
pub enum SqeError {
    #[error("Authentication failed: {0}")]
    Auth(String),

    #[error("Catalog error: {0}")]
    Catalog(String),

    #[error("Query execution error: {0}")]
    Execution(String),

    #[error("Configuration error: {0}")]
    Config(String),

    #[error("Not implemented: {0}")]
    NotImplemented(String),

    /// Structured catalog HTTP failure. Carrying the status code in a real
    /// field removes the need to grep English in `classify_catalog_error`
    /// every time iceberg-rust reshapes its error text.
    #[error("Catalog HTTP {status} ({op_name}): {body}", op_name = op.name())]
    CatalogHttp {
        status: u16,
        op: CatalogOp,
        body: String,
    },

    /// Structured auth failure on the execution path. Used when a 401/403
    /// reply comes back during commit / write paths; the dispatcher gets
    /// a direct variant match instead of a substring guess on the body.
    #[error("Auth failure on execution: HTTP {status}{}", body_for_display(body))]
    ExecutionAuth { status: u16, body: String },

    /// Iceberg commit conflict surfaced as a typed variant so retry logic
    /// does not need to grep for "already referenced" or "commit conflict".
    #[error("Iceberg commit conflict: {0}")]
    IcebergCommitConflict(String),

    /// S3 throttle/rate-limit surfaced as a typed variant. Maps cleanly to
    /// `ResourceExhausted` without keyword matching on regional 503 wording.
    #[error("S3 throttled: {0}")]
    S3Throttled(String),

    /// An error that preserves its underlying cause (source chain) while
    /// keeping a structured [`SqeErrorCode`] and a user-facing message. Build
    /// it via the `*_src` constructors at I/O boundaries (catalog/S3/auth/HTTP/
    /// parse) so debugging keeps the original error instead of flattening it
    /// into a string. The legacy `String` variants stay for un-migrated call
    /// sites. (#268)
    #[error("{message}")]
    Sourced {
        code: SqeErrorCode,
        message: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync + 'static>,
    },

    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

/// Why a statement was refused before it ran (#902). Carried as the source
/// of a `ResourceExhausted` error so every protocol can send it on as a
/// machine-readable field: a client retries `queue_full` but not a memory
/// error raised while its statement ran, which carries no reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefusalReason {
    /// The coordinator is at `max_concurrent_queries` and its queue is full
    /// (or `query.queue_max` is 0).
    QueueFull,
    /// The statement waited `query.queue_timeout_secs` without a slot.
    QueueTimeout,
    /// The user is at `max_concurrent_per_user`.
    UserLimit,
    /// The user's in-flight statements hold their `per_user_memory_budget`.
    MemoryBudget,
    /// The coordinator memory pool is in the red band.
    MemoryPressure,
    /// A submission rate limit.
    RateLimited,
    /// The coordinator is shutting down and admits nothing new.
    Draining,
}

impl RefusalReason {
    /// The wire name: Flight metadata `x-sqe-refusal-reason`, the Trino
    /// `errorName` suffix and the HTTP 429 JSON `reason`.
    pub fn as_str(self) -> &'static str {
        match self {
            RefusalReason::QueueFull => "queue_full",
            RefusalReason::QueueTimeout => "queue_timeout",
            RefusalReason::UserLimit => "user_limit",
            RefusalReason::MemoryBudget => "memory_budget",
            RefusalReason::MemoryPressure => "memory_pressure",
            RefusalReason::RateLimited => "rate_limited",
            RefusalReason::Draining => "draining",
        }
    }
}

impl std::fmt::Display for RefusalReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::error::Error for RefusalReason {}

/// The message an upstream service (Ranger, Polaris) put in its JSON error
/// body, fit to show the client: `msgDesc` (Ranger), `error.message` (Iceberg
/// REST / Polaris), `message` or `error_description`. Control characters are
/// dropped and the text is cut to 200 characters. A body that is not JSON (a
/// proxy's HTML page, a stack trace) or names none of those fields yields
/// `None`: callers log the raw body at `debug!` and show only the status.
pub fn upstream_message(body: &str) -> Option<String> {
    const MAX: usize = 200;
    let value: serde_json::Value = serde_json::from_str(body.trim()).ok()?;
    let text = [
        value.get("msgDesc"),
        value.get("error").and_then(|e| e.get("message")),
        value.get("message"),
        value.get("error_description"),
    ]
    .into_iter()
    .flatten()
    .find_map(|v| v.as_str())?;
    let clean: String = text.chars().filter(|c| !c.is_control()).collect();
    let clean = clean.trim();
    if clean.is_empty() {
        return None;
    }
    Some(if clean.chars().count() > MAX {
        format!("{}...", clean.chars().take(MAX).collect::<String>())
    } else {
        clean.to_string()
    })
}

fn body_for_display(body: &str) -> String {
    if body.is_empty() {
        String::new()
    } else {
        format!(": {body}")
    }
}

impl SqeError {
    /// Typed error without an upstream source. Prefer this over
    /// [`SqeError::Execution`] / [`SqeError::Catalog`] so `error_code()` does
    /// not have to sniff English.
    pub fn with_code(code: SqeErrorCode, message: impl std::fmt::Display) -> Self {
        #[derive(Debug)]
        struct TypedOrigin;
        impl std::fmt::Display for TypedOrigin {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("typed")
            }
        }
        impl std::error::Error for TypedOrigin {}
        SqeError::sourced(code, message.to_string(), TypedOrigin)
    }

    /// An admission refusal: `ResourceExhausted` with `reason` as its
    /// source, read back by [`SqeError::refusal_reason`] (#902).
    pub fn refused(reason: RefusalReason, message: impl Into<String>) -> Self {
        SqeError::sourced(SqeErrorCode::ResourceExhausted, message, reason)
    }

    /// The reason this error refused a statement before it ran, if it is
    /// such a refusal.
    pub fn refusal_reason(&self) -> Option<RefusalReason> {
        match self {
            SqeError::Sourced { source, .. } => source.downcast_ref::<RefusalReason>().copied(),
            _ => None,
        }
    }

    /// Build a source-preserving error with an explicit [`SqeErrorCode`]. The
    /// underlying cause is kept reachable via [`std::error::Error::source`].
    pub fn sourced(
        code: SqeErrorCode,
        message: impl Into<String>,
        source: impl Into<Box<dyn std::error::Error + Send + Sync + 'static>>,
    ) -> Self {
        SqeError::Sourced {
            code,
            message: message.into(),
            source: source.into(),
        }
    }

    /// A DataFusion planning failure, reported as `SQL planning failed: ...`.
    /// DataFusion raises a missing table, an unknown function and an argument
    /// type mismatch as plain `Plan` text, so the typed code alone says only
    /// `SEMANTIC_ERROR`. When the typed code is that generic, the message
    /// classifier refines it (`TABLE_NOT_FOUND`, `FUNCTION_NOT_FOUND`,
    /// `TYPE_MISMATCH`, ...); a specific typed code (resources, parse, not
    /// supported) is kept. The DataFusion error stays the source.
    pub fn planning(e: DataFusionError) -> Self {
        let code = SqeErrorCode::of_planning(&e);
        let message = e.to_string();
        SqeError::sourced(code, format!("SQL planning failed: {message}"), e)
    }

    /// Catalog boundary error that keeps its cause. The code is classified from
    /// the message exactly like [`SqeError::Catalog`], so this is a drop-in
    /// upgrade that additionally preserves the source chain. (#268)
    ///
    /// When the message alone says nothing more specific than `CatalogError`,
    /// the source chain is consulted: a transport-level timeout or connection
    /// failure underneath a catalog call is a catalog availability problem and
    /// is reported as `CatalogUnavailable`, which the circuit breaker and
    /// client retry logic both act on (architecture review 300). reqwest's
    /// `Display` stops at "error sending request for url", so without this
    /// walk a Polaris deadline looked like a generic internal error.
    pub fn catalog_src(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        let message = message.into();
        let mut code = classify_catalog_error(&message);
        if code == SqeErrorCode::CatalogError && source_chain_is_transport_failure(&source) {
            code = SqeErrorCode::CatalogUnavailable;
        }
        SqeError::Sourced {
            code,
            message,
            source: Box::new(source),
        }
    }

    /// Execution boundary error that keeps its cause; classified like
    /// [`SqeError::Execution`]. (#268)
    pub fn execution_src(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        let message = message.into();
        let code = classify_execution_error(&message);
        SqeError::Sourced {
            code,
            message,
            source: Box::new(source),
        }
    }

    /// Auth boundary error that keeps its cause (`AuthenticationFailed`). (#268)
    pub fn auth_src(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        SqeError::Sourced {
            code: SqeErrorCode::AuthenticationFailed,
            message: message.into(),
            source: Box::new(source),
        }
    }

    /// Config boundary error that keeps its cause (`InternalError`; detail is
    /// hidden from clients like [`SqeError::Config`]). (#268)
    pub fn config_src(
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        SqeError::Sourced {
            code: SqeErrorCode::InternalError,
            message: message.into(),
            source: Box::new(source),
        }
    }

    /// Return a sanitised message safe for sending to clients.
    ///
    /// Routing by the error *variant*, not the error-code classification:
    ///
    /// - `Config` / `Internal`: variants that originate inside the engine
    ///   and may carry stack traces, file paths, connection strings, or
    ///   panic context. Return only the generic message for the
    ///   classified code, hiding the inner detail.
    /// - `Auth` / `Catalog` / `Execution` / `NotImplemented`: variants
    ///   whose payload describes something the user attempted — a bad
    ///   SQL statement, a missing object, a denied permission, a catalog
    ///   reply (Polaris 403 with details about the conflicting S3
    ///   location, etc.). Return the cleaned message so the client can
    ///   actually diagnose their query.
    ///
    /// The old behaviour routed by `error_code().is_user_error()`. That
    /// hid every `ExecutionFailed` / `CatalogError` behind the generic
    /// "Query execution failed" / "Catalog error occurred", which made
    /// dbt failures look like "Database Error: Query execution failed"
    /// with no actionable detail even though the underlying message
    /// (e.g. "Unable to create table at location s3://... because it
    /// conflicts with existing table or namespace") was sitting in the
    /// coordinator log.
    pub fn client_message(&self) -> String {
        match self {
            SqeError::Auth(msg)
            | SqeError::Catalog(msg)
            | SqeError::Execution(msg)
            | SqeError::NotImplemented(msg)
            | SqeError::IcebergCommitConflict(msg)
            | SqeError::S3Throttled(msg) => clean_error_message(msg),
            SqeError::CatalogHttp { status, op, body } => {
                clean_error_message(&format!("HTTP {status} during {} ({body})", op.name()))
            }
            SqeError::ExecutionAuth { status, body } => {
                clean_error_message(&format!("HTTP {status}: {body}"))
            }
            SqeError::Config(_) | SqeError::Internal(_) => {
                self.error_code().generic_message().to_string()
            }
            // Boundary errors carry useful catalog/exec/auth detail; only the
            // InternalError code (e.g. config_src) hides its message.
            SqeError::Sourced { code, message, .. } => {
                if *code == SqeErrorCode::InternalError {
                    code.generic_message().to_string()
                } else {
                    clean_error_message(message)
                }
            }
        }
    }

    /// Return `true` if this error represents an HTTP 404 / resource-not-found
    /// condition from the catalog layer.
    pub fn is_not_found(&self) -> bool {
        match self {
            SqeError::Catalog(msg) => msg.contains("HTTP 404"),
            SqeError::CatalogHttp { status, .. } => *status == 404,
            SqeError::Sourced { code, .. } => matches!(
                code,
                SqeErrorCode::TableNotFound
                    | SqeErrorCode::ViewNotFound
                    | SqeErrorCode::SchemaNotFound
                    | SqeErrorCode::CatalogNotFound
            ),
            _ => false,
        }
    }

    /// Build the error string returned to a client.
    ///
    /// * **debug = true** (dev mode): return the full `Display` representation
    ///   including the error chain.
    /// * **debug = false** (production): return only the sanitised
    ///   [`client_message`](Self::client_message).
    pub fn to_client_error(&self, debug: bool) -> String {
        if debug {
            self.to_string()
        } else {
            self.client_message()
        }
    }

    /// Classify this error into a structured [`SqeErrorCode`].
    ///
    /// Structured variants dispatch by field, not by English-substring on the
    /// inner string. The legacy `Catalog(String)` / `Execution(String)`
    /// fallbacks remain for un-migrated call sites.
    pub fn error_code(&self) -> SqeErrorCode {
        if self.is_policy_write_refusal() {
            return SqeErrorCode::AccessDenied;
        }
        match self {
            SqeError::Auth(_) => SqeErrorCode::AuthenticationFailed,
            SqeError::Config(_) => SqeErrorCode::InternalError,
            SqeError::NotImplemented(_) => SqeErrorCode::NotSupported,
            SqeError::Internal(_) => SqeErrorCode::InternalError,
            SqeError::CatalogHttp { status, .. } => classify_catalog_status(*status),
            SqeError::ExecutionAuth { status, .. } => {
                if *status == 403 {
                    SqeErrorCode::AccessDenied
                } else {
                    SqeErrorCode::AuthenticationFailed
                }
            }
            SqeError::IcebergCommitConflict(_) => SqeErrorCode::CommitConflict,
            SqeError::S3Throttled(_) => SqeErrorCode::ResourceExhausted,
            SqeError::Catalog(msg) => {
                let code = classify_catalog_error(msg);
                record_text_classification("catalog", code);
                code
            }
            SqeError::Execution(msg) => {
                let code = classify_execution_error(msg);
                record_text_classification("execution", code);
                code
            }
            // A write path wraps the object store's reply in a generic
            // `ExecutionFailed` (`Close writer error: ...`), so a refused
            // `PutObject` reached the client as an execution failure (#880).
            // Only that generic code is refined, and only by the store's own
            // refusal tokens; every other typed code stands as built.
            SqeError::Sourced {
                code: SqeErrorCode::ExecutionFailed,
                message,
                source,
            } => storage_refusal(&message.to_lowercase())
                .or_else(|| storage_refusal(&source.to_string().to_lowercase()))
                .unwrap_or(SqeErrorCode::ExecutionFailed),
            SqeError::Sourced { code, .. } => *code,
        }
    }
}

/// The code for an object store's refusal, read from its error text.
///
/// The text every `engine_write` refusal carries. A commit retry refused by the
/// write gate surfaces as an `iceberg::Error`, and each commit site wraps that
/// in its own code (`ExecutionFailed`, `CatalogError`, a plain `Execution`), so
/// [`SqeError::error_code`] looks for this text first: a refusal is
/// `ACCESS_DENIED` however it was wrapped.
pub const POLICY_WRITE_REFUSAL: &str = "the policy engine does not allow you to write to it";

impl SqeError {
    /// True when this error, or its source, is an `engine_write` refusal
    /// (see [`POLICY_WRITE_REFUSAL`]).
    fn is_policy_write_refusal(&self) -> bool {
        match self {
            SqeError::Catalog(msg) | SqeError::Execution(msg) => msg.contains(POLICY_WRITE_REFUSAL),
            SqeError::Sourced {
                message, source, ..
            } => {
                message.contains(POLICY_WRITE_REFUSAL)
                    || source.to_string().contains(POLICY_WRITE_REFUSAL)
            }
            _ => false,
        }
    }
}

/// The engine's own storage credentials come first: an S3 reply to an
/// expired key also says `AccessDenied`, and telling the client the *user*
/// lacks a grant would be wrong. Then the store's refusal of the caller's
/// credential: OpenDAL's `PermissionDenied` kind and S3's `AccessDenied`
/// code, which are spelled without a space and so missed the "access
/// denied" pattern (#880).
fn storage_refusal(lower: &str) -> Option<SqeErrorCode> {
    if lower.contains("storage credentials expired or unavailable")
        || lower.contains("error occurred while loading credentials")
        || lower.contains("expiredtoken")
        || lower.contains("invalidaccesskeyid")
        || lower.contains("invalidclienttokenid")
        || lower.contains("security token included in the request is invalid")
        || lower.contains("security token included in the request is expired")
    {
        return Some(SqeErrorCode::StorageCredentialsUnavailable);
    }
    if lower.contains("permissiondenied") || lower.contains("accessdenied") {
        return Some(SqeErrorCode::AccessDenied);
    }
    None
}

impl From<DataFusionError> for SqeError {
    fn from(e: DataFusionError) -> Self {
        let code = datafusion_error_code(&e);
        SqeError::sourced(code, e.to_string(), e)
    }
}

/// The setting a statement's own memory cap names in its refusal. The
/// coordinator's `QueryQuota::name` and the write paths share it (#933).
pub const QUERY_MEMORY_LIMIT_SETTING: &str = "query.max_query_memory";

fn datafusion_error_code(e: &DataFusionError) -> SqeErrorCode {
    match e {
        DataFusionError::ResourcesExhausted(message)
            if message.starts_with(QUERY_MEMORY_LIMIT_SETTING) =>
        {
            SqeErrorCode::ExceededQueryMemoryLimit
        }
        DataFusionError::Plan(_) => SqeErrorCode::SemanticError,
        DataFusionError::SchemaError(_, _) => SqeErrorCode::SemanticError,
        DataFusionError::ResourcesExhausted(_) => SqeErrorCode::ResourceExhausted,
        DataFusionError::NotImplemented(_) => SqeErrorCode::NotSupported,
        DataFusionError::SQL(_, _) => SqeErrorCode::ParseError,
        DataFusionError::Internal(_) => SqeErrorCode::InternalError,
        DataFusionError::Execution(_) => SqeErrorCode::ExecutionFailed,
        // Arrow's kernels report `1 / 0` this way; it is the statement's
        // arithmetic, a client error, not an engine fault.
        DataFusionError::ArrowError(inner, _)
            if matches!(**inner, datafusion::arrow::error::ArrowError::DivideByZero) =>
        {
            SqeErrorCode::DivisionByZero
        }
        // Wrappers that only add context: the code is the wrapped error's.
        // The SQL planner returns an unknown column as a `SchemaError`
        // inside `Diagnostic`, which otherwise fell to ExecutionFailed.
        DataFusionError::Context(_, inner) | DataFusionError::Diagnostic(_, inner) => {
            datafusion_error_code(inner)
        }
        DataFusionError::Shared(inner) => datafusion_error_code(inner),
        other => {
            // Nested External/Context wrappers: peel one layer when present.
            if let DataFusionError::External(inner) = other {
                if let Some(df) = inner.downcast_ref::<DataFusionError>() {
                    return datafusion_error_code(df);
                }
                // A typed SqeError smuggled through DataFusion (the
                // distributed scan wraps worker faults this way, finding 602)
                // keeps its code instead of collapsing to ExecutionFailed.
                if let Some(sqe) = inner.downcast_ref::<SqeError>() {
                    return sqe.error_code();
                }
            }
            SqeErrorCode::ExecutionFailed
        }
    }
}

pub type Result<T> = std::result::Result<T, SqeError>;

/// Structured error codes for SQE errors.
///
/// These codes enable protocol-level mapping (e.g., gRPC status codes, Trino
/// error codes) and consistent client-facing error classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SqeErrorCode {
    // SQL parse / planning
    SyntaxError,
    ParseError,
    SemanticError,
    TypeMismatch,
    // Catalog / schema
    TableNotFound,
    ColumnNotFound,
    SchemaNotFound,
    CatalogNotFound,
    ViewNotFound,
    // Query building
    FunctionNotFound,
    InvalidArguments,
    DuplicateTable,
    DuplicateColumn,
    // Runtime
    DivisionByZero,
    InvalidCast,
    // Auth
    AuthenticationFailed,
    AccessDenied,
    SessionExpired,
    // Execution
    ExecutionFailed,
    QueryTimeout,
    QueryCancelled,
    ResourceExhausted,
    /// One statement needed more memory than its own limit
    /// (`query.max_query_memory`) allows, so a retry fails the same way.
    /// Distinct from `ResourceExhausted` (load: a full pool, a queue, a
    /// throttle), which a client may retry (#933).
    ExceededQueryMemoryLimit,
    // Catalog / storage infrastructure
    CatalogError,
    /// Catalog is reachable but returned a 5xx, or the network call timed
    /// out / connection-refused. Distinct from `CatalogError` so retryable
    /// transients map to gRPC `Unavailable` (issue #12).
    CatalogUnavailable,
    /// Circuit breaker is open. Distinct from `CatalogUnavailable` because
    /// the cause is local (recent failure threshold tripped) and the right
    /// gRPC mapping is `FailedPrecondition` rather than `Unavailable`.
    CircuitBreakerOpen,
    StorageError,
    /// The engine's own object-store credentials cannot be resolved or are
    /// rejected: an SSO session that ended, a provider chain with nothing
    /// in it, a session token S3 no longer accepts. Distinct from
    /// `StorageError` because no retry and no change to the query fixes it;
    /// an operator has to renew the engine's AWS session. `SELECT 1` keeps
    /// working while every scan fails with this.
    StorageCredentialsUnavailable,
    CommitConflict,
    /// A write or DDL statement inside an explicit transaction. SQE writes
    /// only in autocommit, as Trino's Iceberg connector does (#820).
    AutocommitWriteConflict,
    /// COMMIT of an explicit transaction found that another writer moved
    /// the table since the transaction's first write. Nothing was
    /// published; the client retries the whole transaction (#821).
    TransactionConflict,
    // Feature support
    NotSupported,
    // Catch-all
    InternalError,
}

impl SqeErrorCode {
    /// The code a DataFusion error carries, the one `SqeError::from` gives
    /// it, for callers that build their own message around the error.
    pub fn of_datafusion(e: &DataFusionError) -> Self {
        datafusion_error_code(e)
    }

    /// The code [`SqeError::planning`] gives a logical-planning error, for
    /// callers that build their own message around it. DataFusion raises a
    /// missing table or an unknown function as plain `Plan` text, so a
    /// generic typed code is refined from the message; a specific one is kept.
    pub fn of_planning(e: &DataFusionError) -> Self {
        let typed = datafusion_error_code(e);
        match typed {
            SqeErrorCode::SemanticError | SqeErrorCode::ExecutionFailed => {
                match classify_execution_error(&e.to_string()) {
                    SqeErrorCode::ExecutionFailed => typed,
                    specific => specific,
                }
            }
            specific => specific,
        }
    }

    /// Return `true` if this code represents an error caused by the user
    /// (e.g., bad SQL, missing table, auth failure) rather than a system fault.
    ///
    /// User errors have their detail passed through to the client.
    /// System errors are redacted.
    pub fn is_user_error(self) -> bool {
        matches!(
            self,
            SqeErrorCode::SyntaxError
                | SqeErrorCode::ParseError
                | SqeErrorCode::SemanticError
                | SqeErrorCode::TypeMismatch
                | SqeErrorCode::TableNotFound
                | SqeErrorCode::ColumnNotFound
                | SqeErrorCode::SchemaNotFound
                | SqeErrorCode::CatalogNotFound
                | SqeErrorCode::ViewNotFound
                | SqeErrorCode::FunctionNotFound
                | SqeErrorCode::InvalidArguments
                | SqeErrorCode::DuplicateTable
                | SqeErrorCode::DuplicateColumn
                | SqeErrorCode::DivisionByZero
                | SqeErrorCode::InvalidCast
                | SqeErrorCode::AuthenticationFailed
                | SqeErrorCode::AccessDenied
                | SqeErrorCode::SessionExpired
                | SqeErrorCode::NotSupported
                | SqeErrorCode::AutocommitWriteConflict
                | SqeErrorCode::TransactionConflict
                | SqeErrorCode::QueryCancelled
        )
    }

    /// Canonical upper-snake-case name for this error code.
    pub fn name(self) -> &'static str {
        match self {
            SqeErrorCode::SyntaxError => "SYNTAX_ERROR",
            SqeErrorCode::ParseError => "PARSE_ERROR",
            SqeErrorCode::SemanticError => "SEMANTIC_ERROR",
            SqeErrorCode::TypeMismatch => "TYPE_MISMATCH",
            SqeErrorCode::TableNotFound => "TABLE_NOT_FOUND",
            SqeErrorCode::ColumnNotFound => "COLUMN_NOT_FOUND",
            SqeErrorCode::SchemaNotFound => "SCHEMA_NOT_FOUND",
            SqeErrorCode::CatalogNotFound => "CATALOG_NOT_FOUND",
            SqeErrorCode::ViewNotFound => "VIEW_NOT_FOUND",
            SqeErrorCode::FunctionNotFound => "FUNCTION_NOT_FOUND",
            SqeErrorCode::InvalidArguments => "INVALID_ARGUMENTS",
            SqeErrorCode::DuplicateTable => "DUPLICATE_TABLE",
            SqeErrorCode::DuplicateColumn => "DUPLICATE_COLUMN",
            SqeErrorCode::DivisionByZero => "DIVISION_BY_ZERO",
            SqeErrorCode::InvalidCast => "INVALID_CAST",
            SqeErrorCode::AuthenticationFailed => "AUTHENTICATION_FAILED",
            SqeErrorCode::AccessDenied => "ACCESS_DENIED",
            SqeErrorCode::SessionExpired => "SESSION_EXPIRED",
            SqeErrorCode::ExecutionFailed => "EXECUTION_FAILED",
            SqeErrorCode::QueryTimeout => "QUERY_TIMEOUT",
            SqeErrorCode::QueryCancelled => "QUERY_CANCELLED",
            SqeErrorCode::ResourceExhausted => "RESOURCE_EXHAUSTED",
            SqeErrorCode::ExceededQueryMemoryLimit => "EXCEEDED_QUERY_MEMORY_LIMIT",
            SqeErrorCode::CatalogError => "CATALOG_ERROR",
            SqeErrorCode::CatalogUnavailable => "CATALOG_UNAVAILABLE",
            SqeErrorCode::CircuitBreakerOpen => "CIRCUIT_BREAKER_OPEN",
            SqeErrorCode::StorageError => "STORAGE_ERROR",
            SqeErrorCode::StorageCredentialsUnavailable => "STORAGE_CREDENTIALS_UNAVAILABLE",
            SqeErrorCode::CommitConflict => "COMMIT_CONFLICT",
            SqeErrorCode::AutocommitWriteConflict => "AUTOCOMMIT_WRITE_CONFLICT",
            SqeErrorCode::TransactionConflict => "TRANSACTION_CONFLICT",
            SqeErrorCode::NotSupported => "NOT_SUPPORTED",
            SqeErrorCode::InternalError => "GENERIC_INTERNAL_ERROR",
        }
    }

    /// Trino-compatible integer error code.
    pub fn trino_error_code(self) -> i32 {
        match self {
            SqeErrorCode::SyntaxError => 1,
            SqeErrorCode::ParseError => 2,
            SqeErrorCode::SemanticError => 4,
            SqeErrorCode::TypeMismatch => 7,
            SqeErrorCode::TableNotFound => 11,
            SqeErrorCode::ColumnNotFound => 12,
            SqeErrorCode::SchemaNotFound => 13,
            SqeErrorCode::CatalogNotFound => 14,
            SqeErrorCode::ViewNotFound => 15,
            SqeErrorCode::FunctionNotFound => 20,
            SqeErrorCode::InvalidArguments => 21,
            SqeErrorCode::DuplicateTable => 30,
            SqeErrorCode::DuplicateColumn => 31,
            SqeErrorCode::DivisionByZero => 40,
            SqeErrorCode::InvalidCast => 41,
            SqeErrorCode::AuthenticationFailed => 131,
            SqeErrorCode::AccessDenied => 132,
            SqeErrorCode::SessionExpired => 133,
            SqeErrorCode::ExecutionFailed => 65536,
            SqeErrorCode::QueryTimeout => 65540,
            SqeErrorCode::QueryCancelled => 65542,
            SqeErrorCode::ResourceExhausted => 65537,
            SqeErrorCode::ExceededQueryMemoryLimit => 65538,
            SqeErrorCode::CatalogError => 65600,
            SqeErrorCode::CatalogUnavailable => 65603,
            SqeErrorCode::CircuitBreakerOpen => 65604,
            SqeErrorCode::StorageError => 65601,
            SqeErrorCode::StorageCredentialsUnavailable => 65605,
            SqeErrorCode::CommitConflict => 65602,
            // Trino `StandardErrorCode.AUTOCOMMIT_WRITE_CONFLICT`.
            SqeErrorCode::AutocommitWriteConflict => 25,
            // Trino `StandardErrorCode.TRANSACTION_CONFLICT`.
            SqeErrorCode::TransactionConflict => 17,
            SqeErrorCode::NotSupported => 100,
            SqeErrorCode::InternalError => 65540,
        }
    }

    /// Trino-compatible error type string.
    pub fn trino_error_type(self) -> &'static str {
        if self.is_user_error() {
            "USER_ERROR"
        } else {
            match self {
                SqeErrorCode::CatalogError
                | SqeErrorCode::CatalogUnavailable
                | SqeErrorCode::CircuitBreakerOpen
                | SqeErrorCode::StorageError
                | SqeErrorCode::StorageCredentialsUnavailable => "EXTERNAL",
                // Trino's type for its own resource limits
                // (`EXCEEDED_*_LIMIT`, `QUERY_QUEUE_FULL`) (#902).
                SqeErrorCode::ResourceExhausted | SqeErrorCode::ExceededQueryMemoryLimit => {
                    "INSUFFICIENT_RESOURCES"
                }
                _ => "INTERNAL_ERROR",
            }
        }
    }

    /// A generic, non-leaking message for system errors.
    pub fn generic_message(self) -> &'static str {
        match self {
            SqeErrorCode::ExecutionFailed => "Query execution failed",
            SqeErrorCode::CatalogError => "Catalog operation failed",
            SqeErrorCode::CatalogUnavailable => "Catalog is unavailable (retry shortly)",
            SqeErrorCode::CircuitBreakerOpen => "Catalog circuit breaker is open (recent failures)",
            SqeErrorCode::StorageError => "Storage operation failed",
            SqeErrorCode::StorageCredentialsUnavailable => {
                "Storage credentials expired or unavailable (renew the engine's AWS session)"
            }
            SqeErrorCode::CommitConflict => "Commit conflict",
            SqeErrorCode::ResourceExhausted => "Resource exhausted",
            SqeErrorCode::ExceededQueryMemoryLimit => "Query exceeded its memory limit",
            SqeErrorCode::QueryTimeout => "Query timed out",
            SqeErrorCode::InternalError => "Internal error",
            _ => "Query failed",
        }
    }
}

impl std::fmt::Display for SqeErrorCode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

// ---------------------------------------------------------------------------
// Classifier helpers
// ---------------------------------------------------------------------------

/// Walk an error's source chain looking for a transport failure: a typed
/// [`std::io::Error`] with a network kind, or a link whose own message says it
/// timed out (reqwest's private `TimedOut` type prints "operation timed out"
/// and offers no public type to downcast to; `sqe-core` does not depend on
/// reqwest, so the chain text is the narrowest handle available).
fn source_chain_is_transport_failure(source: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(source);
    let mut hops = 0;
    while let Some(err) = cur {
        if hops > 16 {
            break;
        }
        if let Some(io) = err.downcast_ref::<std::io::Error>() {
            if matches!(
                io.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::UnexpectedEof
            ) {
                return true;
            }
        }
        let text = err.to_string().to_lowercase();
        if text.contains("timed out")
            || text.contains("timeout")
            || text.contains("connection refused")
            || text.contains("connection reset")
            || text.contains("dns error")
        {
            return true;
        }
        cur = err.source();
        hops += 1;
    }
    false
}

/// Classify a structured catalog HTTP status code. Replaces the brittle
/// substring search for "401 unauthorized" / "404 not found" etc. when the
/// caller has a real status code in hand.
fn classify_catalog_status(status: u16) -> SqeErrorCode {
    match status {
        401 => SqeErrorCode::AuthenticationFailed,
        403 => SqeErrorCode::AccessDenied,
        404 => SqeErrorCode::TableNotFound,
        409 => SqeErrorCode::DuplicateTable,
        429 => SqeErrorCode::ResourceExhausted,
        500 | 502 | 503 | 504 => SqeErrorCode::CatalogUnavailable,
        _ => SqeErrorCode::CatalogError,
    }
}

/// True when `code` (an HTTP status such as `"401"`) occurs in `lower` as a
/// whole token: bounded on both sides by a non-alphanumeric byte or the end
/// of the string. `"status: 401 unauthorized"` and `"http 401"` match;
/// `"127.0.0.1:39401"`, `"snapshot 8401223"` and `"401k"` do not.
fn has_status_token(lower: &str, code: &str) -> bool {
    let bytes = lower.as_bytes();
    let mut from = 0;
    while let Some(pos) = lower[from..].find(code) {
        let start = from + pos;
        let end = start + code.len();
        let bounded_before = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
        let bounded_after = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
        if bounded_before && bounded_after {
            return true;
        }
        // `code` is ASCII, so `start + 1` is a char boundary.
        from = start + 1;
    }
    false
}

/// Classify a [`SqeError::Catalog`] message into a specific error code.
fn classify_catalog_error(msg: &str) -> SqeErrorCode {
    let lower = msg.to_lowercase();
    // Auth failures from the catalog must be classified BEFORE the
    // not-found / 404 branches. A 401 / 403 response from Polaris (or
    // a circuit-breaker open after a wave of 401s) used to fall
    // through to "table not found" because the iceberg-rust error
    // text contained the word "found" elsewhere or because the
    // breaker message was opaque. That sent users hunting for tables
    // that exist when the actual cause was an Authorization header
    // that did not reach the catalog. Surface the real cause.
    //
    // The bare codes are matched as whole tokens, not substrings: a message
    // that quotes the request URL carries the peer's port ("127.0.0.1:39401"),
    // and snapshot ids, row counts and file sizes contain every three-digit
    // sequence eventually. `contains("401")` turned a request timeout against
    // a mock catalog on port 39401 into AuthenticationFailed (CI, 2026-09-07).
    if has_status_token(&lower, "401")
        || lower.contains("unauthorized")
        || lower.contains("www-authenticate")
    {
        return SqeErrorCode::AuthenticationFailed;
    }
    if has_status_token(&lower, "403") || lower.contains("forbidden") {
        return SqeErrorCode::AccessDenied;
    }
    // Transient catalog failures: surface as `Unavailable` so retry logic
    // (in the client) and operators can distinguish "Polaris is down" from
    // a real catalog bug. Without this the message fell through to
    // `CatalogError` and ultimately `tonic::Code::Internal`, which gives
    // no retry hint. Issue #12.
    if lower.contains("circuit breaker") || lower.contains("circuit open") {
        return SqeErrorCode::CircuitBreakerOpen;
    }
    if has_status_token(&lower, "502")
        || lower.contains("bad gateway")
        || has_status_token(&lower, "503")
        || lower.contains("service unavailable")
        || has_status_token(&lower, "504")
        || lower.contains("gateway timeout")
        || lower.contains("500 internal server error")
    {
        return SqeErrorCode::CatalogUnavailable;
    }
    if lower.contains("connection refused")
        || lower.contains("connection reset")
        || lower.contains("connection closed")
        || lower.contains("dns")
        || lower.contains("no route to host")
        || lower.contains("network is unreachable")
        || lower.contains("network error")
    {
        return SqeErrorCode::CatalogUnavailable;
    }
    if lower.contains("timeout") || lower.contains("timed out") {
        return SqeErrorCode::QueryTimeout;
    }
    // iceberg-rust's REST catalog says "Tried to load a table that does not
    // exist" rather than "not found" or 404. Callers that branch on
    // TableNotFound depend on it: SqeSchemaProvider::table() only falls back to
    // the view path on a genuine table miss, so leaving this as CatalogError
    // makes every Iceberg view unreadable.
    // The SQL catalog's own wording, checked first: its message quotes the
    // identifier's debug form (`TableIdent { namespace: NamespaceIdent(..)`),
    // so a missing *table* also contains the word "namespace".
    if lower.contains("no such table") {
        return SqeErrorCode::TableNotFound;
    }
    if lower.contains("no such namespace") {
        return SqeErrorCode::SchemaNotFound;
    }
    let absent = lower.contains("not found")
        || lower.contains("http 404")
        || lower.contains("does not exist");
    if absent && lower.contains("view") {
        SqeErrorCode::ViewNotFound
    } else if absent && (lower.contains("schema") || lower.contains("namespace")) {
        SqeErrorCode::SchemaNotFound
    } else if absent {
        SqeErrorCode::TableNotFound
    } else if lower.contains("already exists") {
        SqeErrorCode::DuplicateTable
    } else {
        SqeErrorCode::CatalogError
    }
}

/// Classify a [`SqeError::Execution`] message into a specific error code.
fn classify_execution_error(msg: &str) -> SqeErrorCode {
    let lower = msg.to_lowercase();
    // The engine's own storage credentials, before every other pattern: the
    // S3 replies below also say "forbidden" (a 403 body) and would land in
    // AccessDenied, which tells the client the *user* lacks a grant. Here
    // nobody's grant is wrong; the engine's AWS session is over. The first
    // two texts are SQE's own (`aws_config::storage_credentials_unavailable`)
    // and the SDK's; the rest are what S3 and STS answer to a key or token
    // that is expired, invalid or unknown.
    if let Some(SqeErrorCode::StorageCredentialsUnavailable) = storage_refusal(&lower) {
        return SqeErrorCode::StorageCredentialsUnavailable;
    }
    // Auth/access patterns must run before any other keyword check.
    // Polaris's 401/403 bodies are wrapped through the write path as
    // `SqeError::Execution(...)` (commit failures, INSERT/CTAS transactions),
    // so `classify_catalog_error` never sees them. Without this branch the
    // error falls through to `ExecutionFailed`, the auto-recovery in
    // `query_handler::execute` does not fire (it only triggers on
    // `AuthenticationFailed`/`AccessDenied`), and the stale-bearer in
    // REST_CATALOG_CACHE keeps producing 401s until the 5-minute TTL.
    // Reproducer: dbt seed loads `customers` (8s), then `orders` 401s on
    // commit when Keycloak's access-token TTL boundary is crossed mid-run.
    if lower.contains("401 unauthorized")
        || lower.contains("www-authenticate")
        || lower.contains("authentication failed")
    {
        return SqeErrorCode::AuthenticationFailed;
    }
    if lower.contains("403 forbidden")
        || lower.contains("access denied")
        || lower.contains("permission denied")
        || lower.contains("not authorized")
        || storage_refusal(&lower) == Some(SqeErrorCode::AccessDenied)
    {
        return SqeErrorCode::AccessDenied;
    }
    // TypeMismatch must be checked BEFORE FunctionNotFound because DataFusion
    // concatenates both messages: DF 53 emitted "TypeSignatureClass... No function
    // matches...", DF 54 emits "Function 'lower' requires String, but received
    // Boolean... No function matches the given name and argument types. You might
    // need to add explicit type casts." Both describe a real arg-type mismatch on
    // an existing function (a genuinely missing function says "Invalid function
    // 'X'"), so "add explicit type casts" is a precise TypeMismatch marker.
    if lower.contains("typesignatureclass")
        || lower.contains("type mismatch")
        || lower.contains("add explicit type casts")
        // A Parquet value that does not fit the decimal the metastore
        // declares for its column ("1029.23 is too large to store in a
        // Decimal128 of precision 5"): the table definition is narrower
        // than the data, a type error in the metastore, not an engine
        // fault. Athena refuses the same row for the same reason.
        || lower.contains("too large to store in a decimal")
        || lower.contains("invalid comparison operation")
        || lower.contains("invalid argument error")
        // iceberg-rust rejects a literal whose type does not match the column
        // it is compared against (e.g. `WHERE varchar_col = 1`) with
        // `DataInvalid => Can't convert datum from <a> type to <b> type`. That
        // is a user predicate type error, not an engine failure, so it must be
        // a TypeMismatch (USER_ERROR) rather than ExecutionFailed
        // (INTERNAL_ERROR), which would tell a BI client SQE is broken.
        || lower.contains("convert datum")
    {
        SqeErrorCode::TypeMismatch
    } else if lower.contains("table") && lower.contains("not found") {
        SqeErrorCode::TableNotFound
    } else if lower.contains("schema") && lower.contains("not found") {
        SqeErrorCode::SchemaNotFound
    } else if (lower.contains("column") && lower.contains("not found"))
        // DataFusion's own spelling: `Schema error: No field named tag.`
        // A user's column reference, not an engine fault.
        || lower.contains("no field named")
    {
        SqeErrorCode::ColumnNotFound
    } else if lower.contains("invalid function") || lower.contains("no function matches") {
        SqeErrorCode::FunctionNotFound
    } else if lower.contains("not yet supported")
        || lower.contains("not implemented")
        || lower.contains("not supported")
    {
        SqeErrorCode::NotSupported
    } else if lower.contains("division by zero") || lower.contains("divide by zero") {
        SqeErrorCode::DivisionByZero
    } else if lower.contains("cast") && (lower.contains("cannot") || lower.contains("invalid")) {
        SqeErrorCode::InvalidCast
    } else if lower.contains("timeout") || lower.contains("timed out") {
        SqeErrorCode::QueryTimeout
    } else if lower.contains("cancel") {
        SqeErrorCode::QueryCancelled
    } else if lower.contains("already referenced") || lower.contains("commit conflict") {
        SqeErrorCode::CommitConflict
    } else if lower.contains("rate limit")
        // DataFusion memory-pool denials: `DataFusionError::ResourcesExhausted`
        // renders as "Resources exhausted: Failed to allocate additional N
        // bytes for <consumer> ...". Emitted by operator spill pressure and by
        // the pool-tracked scan/write buffers (issue #367).
        || lower.contains("resources exhausted")
        || lower.contains("failed to allocate")
    {
        SqeErrorCode::ResourceExhausted
    } else {
        SqeErrorCode::ExecutionFailed
    }
}

/// Strip DataFusion wrapper noise from error messages before showing them to
/// clients.
///
/// DataFusion wraps planning errors with prefixes like
/// `"SQL planning failed: Error during planning: "` and type errors with
/// verbose `TypeSignatureClass` annotations.  This function strips known
/// prefixes and cleans up those annotations.
fn clean_error_message(msg: &str) -> String {
    let prefixes = [
        "Query execution failed: ",
        "Query execution error: ",
        "SQL planning failed: Error during planning: ",
        "SQL planning failed: ",
        "Error during planning: ",
        "DataFusion error: ",
        "External error: External: External error: ",
        "External error: External: ",
        "External error: ",
        "Arrow error: ",
        "Invalid argument error: ",
        // iceberg-rust error kind wrapper: "DataInvalid => <cause>".
        "DataInvalid => ",
    ];
    let mut cleaned = msg;
    for prefix in &prefixes {
        if let Some(stripped) = cleaned.strip_prefix(prefix) {
            cleaned = stripped;
        }
    }
    // Clean up TypeSignatureClass verbose output
    let result = cleaned.to_string();
    // Remove "[TypeSignatureClass(...)]" style annotations
    let result = regex_strip_type_sig(&result);
    let result = plain_identifiers(&result);
    let result = without_internal_fields(&result);
    result.trim().to_string()
}

/// Rewrite the catalog client's debug form of an identifier as the dotted
/// name a user types: `TableIdent { namespace: NamespaceIdent(["a", "b"]),
/// name: "t" }` becomes `a.b.t`, `NamespaceIdent(["a"])` becomes `a`. The
/// SQL catalog quotes identifiers with `{:?}` in its errors.
fn plain_identifiers(msg: &str) -> String {
    const TABLE: &str = "TableIdent { namespace: NamespaceIdent([";
    const NAMESPACE: &str = "NamespaceIdent([";
    let mut out = String::with_capacity(msg.len());
    let mut rest = msg;
    loop {
        let table_at = rest.find(TABLE);
        let ns_at = rest.find(NAMESPACE);
        let (at, is_table) = match (table_at, ns_at) {
            (Some(t), Some(n)) if t <= n => (t, true),
            (_, Some(n)) => (n, false),
            (Some(t), None) => (t, true),
            (None, None) => break,
        };
        let head = if is_table { TABLE } else { NAMESPACE };
        let after = &rest[at + head.len()..];
        let Some(close) = after.find("])") else { break };
        let mut parts = quoted_parts(&after[..close]);
        let mut tail = &after[close + 2..];
        if is_table {
            let Some(name_tail) = tail.strip_prefix(", name: \"") else {
                break;
            };
            let Some(end) = name_tail.find("\" }") else {
                break;
            };
            parts.push(name_tail[..end].to_string());
            tail = &name_tail[end + 3..];
        }
        out.push_str(&rest[..at]);
        out.push_str(&parts.join("."));
        rest = tail;
    }
    out.push_str(rest);
    out
}

/// The strings of a debug-printed `["a", "b"]` list body (`"a", "b"`).
fn quoted_parts(list: &str) -> Vec<String> {
    list.split(", ")
        .map(|p| p.trim().trim_matches('"').to_string())
        .filter(|p| !p.is_empty())
        .collect()
}

/// Drop the engine's internal columns from a "Valid fields are ..." list.
///
/// DELETE, UPDATE and MERGE read the target with hidden helper columns
/// (`__pol_*` for the row-filter verdict and row position, `__sqe_*` for raw
/// values). DataFusion lists every field of the plan when a predicate names
/// an unknown column, which put those internal names in front of the user.
fn without_internal_fields(msg: &str) -> String {
    const LIST: &str = "Valid fields are ";
    let Some(at) = msg.find(LIST) else {
        return msg.to_string();
    };
    let start = at + LIST.len();
    // A qualified field (`t.id`) holds dots too: the list ends at a newline
    // or at a dot followed by whitespace or the end of the text.
    let bytes = msg.as_bytes();
    let body_end = (start..bytes.len())
        .find(|&i| {
            bytes[i] == b'\n'
                || (bytes[i] == b'.' && bytes.get(i + 1).is_none_or(u8::is_ascii_whitespace))
        })
        .unwrap_or(msg.len());
    let kept: Vec<&str> = msg[start..body_end]
        .split(", ")
        .filter(|f| !is_internal_field(f))
        .collect();
    format!("{}{}{}", &msg[..start], kept.join(", "), &msg[body_end..])
}

fn is_internal_field(field: &str) -> bool {
    let name = field.rsplit('.').next().unwrap_or(field).trim_matches('"');
    name.starts_with("__pol_") || name.starts_with("__sqe_")
}

/// Remove TypeSignatureClass annotations from a message (simple heuristic,
/// no regex dependency).
fn regex_strip_type_sig(msg: &str) -> String {
    // Find and remove "[TypeSignatureClass(...]" style substrings
    let mut result = String::with_capacity(msg.len());
    let mut chars = msg.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '[' {
            // Peek ahead to see if this looks like a TypeSignatureClass
            let rest: String = chars.clone().take(20).collect();
            if rest.to_lowercase().starts_with("typesignatureclass") {
                // Skip until matching ']'
                let mut depth = 1usize;
                for ch in chars.by_ref() {
                    match ch {
                        '[' => depth += 1,
                        ']' => {
                            depth -= 1;
                            if depth == 0 {
                                break;
                            }
                        }
                        _ => {}
                    }
                }
            } else {
                result.push(c);
            }
        } else {
            result.push(c);
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_identifiers_read_as_the_dotted_name() {
        let cases = [
            (
                r#"No such table: TableIdent { namespace: NamespaceIdent(["default"]), name: "nope" }"#,
                "No such table: default.nope",
            ),
            (
                r#"No such table: TableIdent { namespace: NamespaceIdent(["a", "b"]), name: "t" } here"#,
                "No such table: a.b.t here",
            ),
            (
                r#"No such namespace: NamespaceIdent(["nosuch"])"#,
                "No such namespace: nosuch",
            ),
            ("nothing to rewrite", "nothing to rewrite"),
            // A truncated form is left as it is, never half-rewritten.
            (r#"NamespaceIdent(["x""#, r#"NamespaceIdent(["x""#),
        ];
        for (raw, want) in cases {
            assert_eq!(plain_identifiers(raw), want, "{raw}");
        }
    }

    #[test]
    fn internal_columns_are_dropped_from_valid_fields() {
        let cases = [
            (
                "No field named nocol.\nValid fields are t.id, t.v, t.__pol_pos_1a2b.",
                "No field named nocol.\nValid fields are t.id, t.v.",
            ),
            (
                "Valid fields are id, __sqe_raw_v, v\nmore",
                "Valid fields are id, v\nmore",
            ),
            (
                r#"Valid fields are "t"."__pol_ok", t.v"#,
                "Valid fields are t.v",
            ),
            // A user column that merely contains the prefix stays.
            (
                "Valid fields are t.my__pol_x.",
                "Valid fields are t.my__pol_x.",
            ),
            ("no list here", "no list here"),
        ];
        for (raw, want) in cases {
            assert_eq!(without_internal_fields(raw), want, "{raw}");
        }
    }

    #[test]
    fn missing_catalog_objects_classify_as_not_found() {
        assert_eq!(
            classify_catalog_error(
                r#"Failed to drop table: TableNotFound => No such table: TableIdent { namespace: NamespaceIdent(["default"]), name: "nope" }"#
            ),
            SqeErrorCode::TableNotFound
        );
        assert_eq!(
            classify_catalog_error(r#"No such namespace: NamespaceIdent(["nosuch"])"#),
            SqeErrorCode::SchemaNotFound
        );
    }

    #[test]
    fn division_by_zero_is_division_by_zero() {
        assert_eq!(
            classify_execution_error("Arrow error: Divide by zero error"),
            SqeErrorCode::DivisionByZero
        );
        let df = DataFusionError::ArrowError(
            Box::new(datafusion::arrow::error::ArrowError::DivideByZero),
            None,
        );
        assert_eq!(datafusion_error_code(&df), SqeErrorCode::DivisionByZero);
    }

    #[test]
    fn wrapped_planning_errors_keep_their_code() {
        let plan = || DataFusionError::Plan("No field named nocol".into());
        let wrapped = [
            DataFusionError::Context("ctx".into(), Box::new(plan())),
            DataFusionError::Diagnostic(
                Box::new(datafusion::common::Diagnostic::new_error("x", None)),
                Box::new(plan()),
            ),
            DataFusionError::Shared(std::sync::Arc::new(plan())),
        ];
        for e in &wrapped {
            assert_eq!(
                datafusion_error_code(e),
                SqeErrorCode::SemanticError,
                "{e:?}"
            );
        }
    }

    #[test]
    fn upstream_message_takes_known_fields_and_drops_raw_bodies() {
        let long = "x".repeat(300);
        let cases: &[(&str, String, Option<String>)] = &[
            (
                "ranger msgDesc",
                r#"{"statusCode":1,"msgDesc":"policy exists"}"#.into(),
                Some("policy exists".into()),
            ),
            (
                "iceberg rest",
                r#"{"error":{"message":"no such table","code":404}}"#.into(),
                Some("no such table".into()),
            ),
            (
                "plain message",
                r#"{"message":"denied"}"#.into(),
                Some("denied".into()),
            ),
            (
                "oauth",
                r#"{"error":"invalid_grant","error_description":"bad"}"#.into(),
                Some("bad".into()),
            ),
            ("html page", "<html>proxy SECRET</html>".into(), None),
            ("plain text", "SECRET-BODY".into(), None),
            ("no known field", r#"{"detail":"SECRET"}"#.into(), None),
            ("non-string field", r#"{"message":{"x":1}}"#.into(), None),
            ("blank", r#"{"message":"  "}"#.into(), None),
            (
                "control chars",
                "{\"message\":\"a\\u0000b\\nc\"}".into(),
                Some("abc".into()),
            ),
            (
                "capped",
                format!(r#"{{"message":"{long}"}}"#),
                Some(format!("{}...", "x".repeat(200))),
            ),
        ];
        for (label, body, want) in cases {
            assert_eq!(&upstream_message(body), want, "{label}");
        }
    }

    /// #933: a statement over its own memory limit has its own name, apart
    /// from the load refusal, and is not a user error.
    #[test]
    fn exceeded_query_memory_limit_has_its_own_name() {
        let code = SqeErrorCode::ExceededQueryMemoryLimit;
        assert_eq!(code.name(), "EXCEEDED_QUERY_MEMORY_LIMIT");
        assert_eq!(code.trino_error_type(), "INSUFFICIENT_RESOURCES");
        assert_ne!(
            code.trino_error_code(),
            SqeErrorCode::ResourceExhausted.trino_error_code()
        );
        assert_eq!(SqeErrorCode::ResourceExhausted.name(), "RESOURCE_EXHAUSTED");
        // The message naming the limit reaches the client.
        let err = SqeError::with_code(code, "query.max_query_memory exceeded");
        assert!(err.client_message().contains("query.max_query_memory"));
    }

    // ---------------------------------------------------------------------------
    // #268: source-preserving errors (Sourced variant + *_src constructors)
    // ---------------------------------------------------------------------------

    #[derive(Debug)]
    struct DummyCause(&'static str);
    impl std::fmt::Display for DummyCause {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "dummy cause: {}", self.0)
        }
    }
    impl std::error::Error for DummyCause {}

    #[test]
    fn sourced_preserves_source_chain() {
        use std::error::Error as _;
        let err = SqeError::sourced(
            SqeErrorCode::StorageError,
            "write failed",
            DummyCause("disk full"),
        );
        let src = err.source().expect("source must be set");
        assert!(src.to_string().contains("disk full"));
        assert_eq!(err.error_code(), SqeErrorCode::StorageError);
        assert_eq!(err.to_string(), "write failed");
    }

    #[test]
    fn catalog_src_classifies_code_like_catalog_variant() {
        use std::error::Error as _;
        // Drop-in upgrade: same code classification as Catalog(String).
        let msg = "load table failed: HTTP 404 Not Found";
        let legacy = SqeError::Catalog(msg.to_string());
        let sourced = SqeError::catalog_src(msg, DummyCause("rest 404"));
        assert_eq!(sourced.error_code(), legacy.error_code());
        assert!(sourced.source().is_some());
    }

    #[test]
    fn execution_src_classifies_code_like_execution_variant() {
        let msg = "scan failed: connection reset";
        let legacy = SqeError::Execution(msg.to_string());
        let sourced = SqeError::execution_src(msg, DummyCause("io"));
        assert_eq!(sourced.error_code(), legacy.error_code());
    }

    #[test]
    fn auth_src_is_authentication_failed() {
        let err = SqeError::auth_src("token rejected", DummyCause("401"));
        assert_eq!(err.error_code(), SqeErrorCode::AuthenticationFailed);
    }

    #[test]
    fn sourced_client_message_shows_user_detail_hides_internal() {
        let user = SqeError::sourced(
            SqeErrorCode::TableNotFound,
            "no such table: t",
            DummyCause("x"),
        );
        assert!(user.client_message().contains("no such table"));
        let internal = SqeError::config_src("secret path /etc/x failed", DummyCause("y"));
        assert!(!internal.client_message().contains("/etc/x"));
    }

    // ---------------------------------------------------------------------------
    // Existing tests (updated where client_message behaviour changed)
    // ---------------------------------------------------------------------------

    #[test]
    fn client_message_hides_auth_details() {
        // Auth is a user error — detail is shown, but the string still starts
        // with the auth message (no internal system paths leaked).
        let err = SqeError::Auth("JWT expired at 2026-01-01T00:00:00Z".to_string());
        // The detail IS surfaced for user errors; check it contains the reason.
        assert!(err.client_message().contains("JWT expired"));
        // Still must not expose stack traces / file paths (there are none here).
    }

    #[test]
    fn client_message_surfaces_catalog_detail() {
        // Catalog errors now route by variant, not error-code classification.
        // The Polaris-returned text (object names, HTTP status, conflict
        // descriptions) is what the client needs to diagnose the failure
        // — surface it, don't hide it behind "Catalog operation failed".
        let err = SqeError::Catalog(
            "Failed to create table: status: 403 Forbidden, ... Unable to \
             create table at location 's3://iceberg-warehouse/main_warehouse/\
             dev_silver/stg_customers__dbt_tmp' because it conflicts with \
             existing table or namespace".to_string(),
        );
        let msg = err.client_message();
        assert!(msg.contains("conflicts with existing table"));
        assert!(msg.contains("stg_customers__dbt_tmp"));
        assert!(msg.contains("403 Forbidden"));
    }

    #[test]
    fn client_message_surfaces_execution_detail() {
        // ExecutionFailed used to fall back to the generic "Query execution
        // failed" because the error code is in the system-error bucket. After
        // the variant-based routing change, the underlying message is shown
        // — that includes column / table names from the query the user
        // actually submitted.
        let err = SqeError::Execution("Failed to bind variable: 'p_threshold' not provided".to_string());
        let msg = err.client_message();
        assert!(msg.contains("p_threshold"));
        assert!(msg.contains("not provided"));
    }

    #[test]
    fn client_message_hides_internal_details() {
        let err = SqeError::Internal(anyhow::anyhow!("segfault at 0xdeadbeef"));
        assert_eq!(err.client_message(), "Internal error");
        assert!(!err.client_message().contains("segfault"));
    }

    #[test]
    fn client_message_hides_config_details() {
        let err = SqeError::Config("missing field 'client_secret'".to_string());
        assert_eq!(err.client_message(), "Internal error");
        assert!(!err.client_message().contains("client_secret"));
    }

    #[test]
    fn client_message_passes_through_not_implemented() {
        let msg = "MERGE INTO is not yet supported";
        let err = SqeError::NotImplemented(msg.into());
        assert_eq!(err.client_message(), msg);
    }

    #[test]
    fn to_client_error_production_hides_details() {
        // Auth is a user error so detail IS shown; test adjusted.
        let err = SqeError::Auth("token invalid: audience mismatch".to_string());
        let output = err.to_client_error(false);
        assert!(output.contains("audience") || output.contains("token"));
    }

    #[test]
    fn to_client_error_debug_exposes_details() {
        let err = SqeError::Auth("token invalid: audience mismatch".to_string());
        let output = err.to_client_error(true);
        assert!(output.contains("audience mismatch"));
        assert!(output.contains("Authentication failed"));
    }

    #[test]
    fn is_not_found_true_for_catalog_http_404() {
        let err =
            SqeError::Catalog("Failed to drop view (HTTP 404 Not Found): view not found".to_string());
        assert!(err.is_not_found());
    }

    #[test]
    fn is_not_found_false_for_catalog_other_status() {
        let err = SqeError::Catalog("Failed to drop view (HTTP 500 Internal Server Error)".to_string());
        assert!(!err.is_not_found());
    }

    #[test]
    fn is_not_found_true_for_sourced_not_found_codes() {
        // A migrated catalog boundary (Sourced) must report is_not_found()
        // for every not-found code, not just Table/View. Namespace ops
        // (list_namespaces, get_namespace) classify a 404 as SchemaNotFound /
        // CatalogNotFound; without these arms a `catalog_src` migration would
        // silently flip is_not_found() from true to false. (#268)
        for code in [
            SqeErrorCode::TableNotFound,
            SqeErrorCode::ViewNotFound,
            SqeErrorCode::SchemaNotFound,
            SqeErrorCode::CatalogNotFound,
        ] {
            let err = SqeError::sourced(code, "not found", DummyCause("404"));
            assert!(err.is_not_found(), "{code} should be is_not_found");
        }
        // A non-not-found code stays false.
        let other = SqeError::sourced(SqeErrorCode::CatalogError, "boom", DummyCause("500"));
        assert!(!other.is_not_found());
    }

    #[test]
    fn is_not_found_false_for_non_catalog_variants() {
        assert!(!SqeError::Auth("HTTP 404".to_string()).is_not_found());
        assert!(!SqeError::Execution("HTTP 404".to_string()).is_not_found());
        assert!(!SqeError::NotImplemented("HTTP 404".to_string()).is_not_found());
    }

    #[test]
    fn to_client_error_internal_production_vs_debug() {
        let err = SqeError::Internal(anyhow::anyhow!("disk full: /var/data"));
        // Production: sanitised
        assert_eq!(err.to_client_error(false), "Internal error");
        // Debug: full chain
        let debug_output = err.to_client_error(true);
        assert!(debug_output.contains("disk full"));
    }

    // ---------------------------------------------------------------------------
    // New tests
    // ---------------------------------------------------------------------------

    #[test]
    fn error_code_auth() {
        let err = SqeError::Auth("invalid token".to_string());
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::AuthenticationFailed);
        assert!(code.is_user_error());
    }

    #[test]
    fn error_code_table_not_found_from_execution() {
        let err = SqeError::Execution("table 'orders' not found in catalog".to_string());
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::TableNotFound);
        assert!(code.is_user_error());
    }

    #[test]
    fn classify_catalog_does_not_exist_as_table_not_found() {
        // iceberg-rust's REST catalog reports a missing table as
        // `Unexpected => Tried to load a table that does not exist`, without
        // the words "not found" or a 404. Classifying that as a generic
        // CatalogError blocks the table-then-view fallback in
        // SqeSchemaProvider::table(), which made every Iceberg view
        // unreadable. See scripts/access-control-parity-demo.sh section 7.
        let err = SqeError::Catalog(
            "Failed to load table: Unexpected => Tried to load a table that does not exist".to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::TableNotFound);
    }

    #[test]
    fn catalog_src_does_not_exist_is_table_not_found() {
        // rest_catalog.rs builds the real error with catalog_src(), not the bare
        // Catalog(String) variant, so assert the code on the shape production
        // actually produces.
        let err = SqeError::catalog_src(
            "Failed to load table: Unexpected => Tried to load a table that does not exist",
            DummyCause("iceberg rest miss"),
        );
        assert_eq!(err.error_code(), SqeErrorCode::TableNotFound);
        assert!(err.is_not_found());
    }

    #[test]
    fn classify_catalog_does_not_exist_keeps_more_specific_codes() {
        // The phrasing must not outrank the view/namespace/auth branches.
        assert_eq!(
            SqeError::Catalog("Tried to load a view that does not exist".to_string()).error_code(),
            SqeErrorCode::ViewNotFound
        );
        assert_eq!(
            SqeError::Catalog("Namespace acparity does not exist".to_string()).error_code(),
            SqeErrorCode::SchemaNotFound
        );
        assert_eq!(
            SqeError::Catalog("Failed to load table: 403 Forbidden: table does not exist".to_string())
                .error_code(),
            SqeErrorCode::AccessDenied
        );
    }

    #[test]
    fn classify_execution_pool_denial_as_resource_exhausted() {
        // DataFusion memory-pool denials (operator spill pressure, the
        // pool-tracked scan decode path from issue #367) must surface as
        // RESOURCE_EXHAUSTED, not a generic execution failure.
        let err = SqeError::Execution(
            "Resources exhausted: Failed to allocate additional 134217728 bytes for \
             iceberg-scan-decode:iceberg.tpch.lineitem with 0 bytes already allocated \
             for this reservation - 1048576 bytes remain available for the total pool".to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::ResourceExhausted);
    }

    #[test]
    fn classify_execution_401_as_authentication_failed() {
        // Polaris commit failures (INSERT, CTAS, MERGE) wrap the HTTP
        // response body inside SqeError::Execution. Without this, the
        // automatic REST_CATALOG_CACHE eviction in query_handler::execute
        // does not fire because it gates on AuthenticationFailed.
        let err = SqeError::Execution(
            "Query execution error: Failed to commit INSERT transaction: \
             Unexpected, context: { status: 401 Unauthorized, \
             headers: {\"www-authenticate\": \"Bearer\"} }".to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::AuthenticationFailed);
    }

    /// A commit retry the `engine_write` gate refused is `ACCESS_DENIED`
    /// whichever way the commit site wrapped it.
    #[test]
    fn policy_write_refusal_is_access_denied_however_wrapped() {
        let refusal = format!("Access denied: cannot insert ns.t: {POLICY_WRITE_REFUSAL}");
        let wrapped = format!("Failed to commit CTAS transaction: {refusal}");
        let cases = [
            SqeError::with_code(SqeErrorCode::ExecutionFailed, &wrapped),
            SqeError::with_code(SqeErrorCode::CatalogError, &wrapped),
            SqeError::Execution(wrapped.clone()),
            SqeError::Catalog(wrapped.clone()),
            SqeError::sourced(
                SqeErrorCode::ExecutionFailed,
                "commit failed",
                std::io::Error::other(refusal.clone()),
            ),
        ];
        for err in cases {
            assert_eq!(err.error_code(), SqeErrorCode::AccessDenied, "{err:?}");
        }
        // Other execution failures keep their code.
        let other = SqeError::with_code(SqeErrorCode::ExecutionFailed, "commit failed: 500");
        assert_eq!(other.error_code(), SqeErrorCode::ExecutionFailed);
    }

    #[test]
    fn classify_execution_403_as_access_denied() {
        let err = SqeError::Execution(
            "Query execution error: Failed to create table: \
             Unexpected, context: { status: 403 Forbidden, \
             headers: {\"content-type\": \"application/json\"} }".to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::AccessDenied);
    }

    /// #880: a reader's DELETE wrote with a read-only vended credential and
    /// the store refused the upload. The write path wraps that as a typed
    /// `ExecutionFailed`; the client must see `AccessDenied`.
    #[test]
    fn storage_refusal_in_a_typed_write_error_is_access_denied() {
        let text = "Close writer error: Unexpected => Failed to close parquet writer, \
                    source: PermissionDenied (persistent) at write, context: { \
                    service: s3, path: ns/t/data/00000-0.parquet } => S3Error { \
                    code: \"AccessDenied\", message: \"\", resource: \"\", request_id: \"\" }";
        let typed = SqeError::with_code(SqeErrorCode::ExecutionFailed, text);
        assert_eq!(typed.error_code(), SqeErrorCode::AccessDenied);
        assert_eq!(
            SqeError::Execution(text.to_string()).error_code(),
            SqeErrorCode::AccessDenied
        );
    }

    /// The engine's expired key also gets `AccessDenied` from S3; it stays
    /// a credentials problem, not the user's grant.
    #[test]
    fn expired_engine_key_in_a_typed_write_error_is_not_access_denied() {
        let typed = SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            "Write error: PermissionDenied => S3Error { code: \"ExpiredToken\" } AccessDenied",
        );
        assert_eq!(
            typed.error_code(),
            SqeErrorCode::StorageCredentialsUnavailable
        );
    }

    /// Only the generic code is refined: a typed code other than
    /// `ExecutionFailed` stands, and a write error without a refusal stays
    /// `ExecutionFailed`.
    #[test]
    fn typed_codes_other_than_execution_failed_are_not_refined() {
        let conflict =
            SqeError::with_code(SqeErrorCode::CommitConflict, "commit failed: AccessDenied");
        assert_eq!(conflict.error_code(), SqeErrorCode::CommitConflict);
        let plain = SqeError::with_code(
            SqeErrorCode::ExecutionFailed,
            "Close writer error: disk full",
        );
        assert_eq!(plain.error_code(), SqeErrorCode::ExecutionFailed);
    }

    #[test]
    fn classify_execution_auth_check_does_not_swallow_table_not_found() {
        // Some Polaris error bodies include the word "Authentication" or
        // "table not found" inside a quoted JSON field. The 401/403 check
        // is specifically gated on status-code substrings ("401 unauthorized",
        // "403 forbidden") so a regular table-not-found error still routes
        // to TableNotFound, not AuthenticationFailed.
        let err = SqeError::Execution(
            "Query execution error: table 'orders' not found in catalog".to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::TableNotFound);
    }

    #[test]
    fn error_code_column_not_found_from_datafusion_schema_error() {
        let err = SqeError::Execution("Schema error: No field named tag. Valid fields are t.id".to_string());
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::ColumnNotFound);
        assert!(code.is_user_error());
    }

    /// Planning failures keep the specific code the client needs: DataFusion
    /// reports these as `Plan` text, which used to surface as
    /// `EXECUTION_FAILED` (integration `test_error_classification_live`).
    #[test]
    fn planning_errors_are_classified_from_the_plan_text() {
        let cases = [
            ("table 'iceberg.test_ns.nope' not found", SqeErrorCode::TableNotFound),
            ("Invalid function 'bogus_function'.", SqeErrorCode::FunctionNotFound),
            (
                "Function 'lower' requires String, but received Boolean (DataType: Boolean).. \
                 No function matches the given name and argument types 'lower(Boolean)'. \
                 You might need to add explicit type casts.",
                SqeErrorCode::TypeMismatch,
            ),
            ("something else entirely", SqeErrorCode::SemanticError),
        ];
        for (text, expected) in cases {
            let plan = DataFusionError::Plan(text.to_string());
            // EXPLAIN and Hive INSERT build their own message with this code.
            assert_eq!(SqeErrorCode::of_planning(&plan), expected, "{text}");
            let err = SqeError::planning(plan);
            assert_eq!(err.error_code(), expected, "{text}");
            assert!(
                err.to_string().starts_with("SQL planning failed: "),
                "{err}"
            );
            assert!(std::error::Error::source(&err).is_some(), "source kept");
        }
        // A specific typed code is not overridden by the text.
        let err = SqeError::planning(DataFusionError::ResourcesExhausted(
            "table x not found while reserving".to_string(),
        ));
        assert_eq!(err.error_code(), SqeErrorCode::ResourceExhausted);
    }

    #[test]
    fn error_code_function_not_found() {
        let err = SqeError::Execution("Invalid function 'my_udf'".to_string());
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::FunctionNotFound);
        assert!(code.is_user_error());
    }

    #[test]
    fn error_code_type_mismatch() {
        let err = SqeError::Execution("TypeSignatureClass(Exact([Int64])) does not match".to_string());
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::TypeMismatch);
        assert!(code.is_user_error());
    }

    #[test]
    fn error_code_type_mismatch_datafusion_54_wording() {
        // DF 54 reworded arg-type-mismatch errors: it drops "TypeSignatureClass"
        // and appends "No function matches... add explicit type casts" to a
        // "requires X, but received Y" message. This must still classify as a
        // TypeMismatch (the function exists; only the arg type is wrong), not as
        // FunctionNotFound, even though the text contains "no function matches".
        let err = SqeError::Execution(
            "Function 'lower' requires String, but received Boolean (DataType: Boolean).. \
             No function matches the given name and argument types 'lower(Boolean)'. \
             You might need to add explicit type casts.".to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::TypeMismatch);
    }

    #[test]
    fn error_code_iceberg_datum_conversion_is_type_mismatch() {
        // iceberg-rust rejects a literal whose type does not match the column
        // it is compared against (e.g. `WHERE varchar_col = 1`) with a
        // `DataInvalid => Can't convert datum ...` error, surfaced through the
        // scan/predicate path as `SqeError::Execution`. That is a user type
        // error, not an engine failure: it must classify as TypeMismatch (a
        // USER_ERROR over Trino), not fall through to ExecutionFailed
        // (INTERNAL_ERROR), which mislabels a bad predicate as a server bug.
        let err = SqeError::Execution(
            "DataInvalid => Can't convert datum from long type to string type.".to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::TypeMismatch);
        assert!(err.error_code().is_user_error());
    }

    #[test]
    fn client_message_strips_iceberg_datainvalid_prefix() {
        // The raw iceberg `DataInvalid => ` wrapper should not leak to clients;
        // the readable cause survives.
        let err = SqeError::Execution(
            "DataInvalid => Can't convert datum from long type to string type.".to_string(),
        );
        let msg = err.client_message();
        assert!(!msg.contains("DataInvalid =>"), "prefix leaked: {msg}");
        assert!(msg.starts_with("Can't convert datum"), "unexpected: {msg}");
    }

    #[test]
    fn error_code_not_supported() {
        let err = SqeError::NotImplemented("MERGE INTO is not yet supported".to_string());
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::NotSupported);
        assert!(code.is_user_error());
    }

    #[test]
    fn error_code_duplicate_table() {
        let err = SqeError::Catalog("Table 'orders' already exists".to_string());
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::DuplicateTable);
        assert!(code.is_user_error());
    }

    #[test]
    fn error_code_catalog_401_classifies_as_authentication_failed() {
        // The exact error text dbt users were seeing while the bearer-drop
        // race was active. Must NOT classify as TableNotFound.
        let err = SqeError::Catalog(
            "Failed to list namespaces: Unexpected, context: \
             { status: 401 Unauthorized, headers: { www-authenticate: \"Bearer\" } }".to_string(),
        );
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::AuthenticationFailed);
        assert!(code.is_user_error());
        assert_eq!(code.name(), "AUTHENTICATION_FAILED");
    }

    #[test]
    fn error_code_catalog_403_classifies_as_access_denied() {
        let err = SqeError::Catalog(
            "Failed to load table: 403 Forbidden: principal not authorised".to_string(),
        );
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::AccessDenied);
        assert_eq!(code.name(), "ACCESS_DENIED");
    }

    #[test]
    fn planning_wrapper_preserves_access_denied_classification() {
        // DataFusion's External wrapper is flattened by the coordinator today.
        // The catalog marker must still map it to PERMISSION_DENIED.
        let err = SqeError::Execution(
            "SQL planning failed: External error: Access denied: Failed to load table".to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::AccessDenied);
    }

    #[test]
    fn error_code_catalog_unauthorized_word_alone_classifies_as_auth() {
        // Some catalogs (HMS, Glue) format the error without an HTTP code
        // but still include "unauthorized" or "www-authenticate".
        let err = SqeError::Catalog("AccessDenied: unauthorized request".to_string());
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::AuthenticationFailed);
    }

    /// CI 2026-09-07: a request timeout against a wiremock catalog on port
    /// 39401 classified as AuthenticationFailed because the URL in the
    /// message contains the digits "401". Status codes match as whole tokens.
    #[test]
    fn error_code_catalog_port_containing_401_is_not_an_auth_failure() {
        let err = SqeError::Catalog(
            "Failed to authorize table sales.orders: error sending request for url \
             (http://127.0.0.1:39401/v1/test-warehouse/namespaces/sales/tables/orders)"
                .to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::CatalogError);

        let err = SqeError::Catalog(
            "Failed to load table: snapshot 8403122 not found: connection reset by peer"
                .to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::CatalogUnavailable);
    }

    #[test]
    fn has_status_token_matches_whole_tokens_only() {
        assert!(super::has_status_token("http 401", "401"));
        assert!(super::has_status_token("401 unauthorized", "401"));
        assert!(super::has_status_token("{ status: 401, body: x }", "401"));
        assert!(super::has_status_token("status=503;retry", "503"));
        assert!(!super::has_status_token("127.0.0.1:39401/v1", "401"));
        assert!(!super::has_status_token("4013 rows", "401"));
        assert!(!super::has_status_token("plan 401k", "401"));
        // Second occurrence is the bounded one.
        assert!(super::has_status_token("port 39401, status 401", "401"));
    }

    #[test]
    fn error_code_catalog_table_with_404_still_classifies_as_table_not_found() {
        // Regression: the new auth-first branch must not steal genuine
        // not-found errors that don't mention auth.
        let err = SqeError::Catalog("Failed to load table: HTTP 404 Not Found: orders".to_string());
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::TableNotFound);
    }

    #[test]
    fn error_code_commit_conflict() {
        let err = SqeError::Execution("file already referenced in snapshot".to_string());
        let code = err.error_code();
        assert_eq!(code, SqeErrorCode::CommitConflict);
    }

    // --- Issue #12: transient catalog failures (5xx, network, circuit) ---

    #[test]
    fn classify_catalog_text_table() {
        use SqeErrorCode::{CatalogUnavailable, CircuitBreakerOpen, TableNotFound};
        // (label, catalog message, want)
        let cases: [(&str, &str, SqeErrorCode); 7] = [
            (
                "classify_catalog_503_is_unavailable_not_internal",
                "Polaris returned 503 Service Unavailable",
                CatalogUnavailable,
            ),
            (
                "classify_catalog_502_bad_gateway_is_unavailable",
                "HTTP 502 Bad Gateway from upstream",
                CatalogUnavailable,
            ),
            (
                "classify_catalog_504_gateway_timeout_is_unavailable",
                "HTTP 504 Gateway Timeout",
                CatalogUnavailable,
            ),
            (
                "classify_catalog_connection_refused_is_unavailable",
                "Failed to send request: connection refused (os error 61)",
                CatalogUnavailable,
            ),
            (
                "classify_catalog_dns_failure_is_unavailable",
                "dns lookup failed: NXDOMAIN",
                CatalogUnavailable,
            ),
            (
                "classify_catalog_circuit_breaker_open",
                "circuit breaker open for polaris-rest",
                CircuitBreakerOpen,
            ),
            (
                // The transient checks must not steal genuine 404s.
                "classify_catalog_genuine_404_still_not_found",
                "Failed to load: HTTP 404 Not Found",
                TableNotFound,
            ),
        ];
        let failures: Vec<String> = cases
            .into_iter()
            .filter_map(|(label, msg, want)| {
                let got = SqeError::Catalog(msg.to_string()).error_code();
                (got != want).then(|| format!("{label}: {msg:?} -> {got:?}, want {want:?}"))
            })
            .collect();
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Review 300: a transport timeout underneath an otherwise unclassifiable
    /// catalog message is `CatalogUnavailable`, found through the source
    /// chain, not the top-level text. A message that already classifies
    /// (401) keeps its code regardless of the chain.
    #[test]
    fn catalog_src_transport_timeout_in_chain_is_unavailable() {
        #[derive(Debug)]
        struct Outer(std::io::Error);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("error sending request for url (http://polaris/v1/config)")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let io = std::io::Error::new(std::io::ErrorKind::TimedOut, "operation timed out");
        let err = SqeError::catalog_src("Failed to authorize table sales.orders", Outer(io));
        assert_eq!(err.error_code(), SqeErrorCode::CatalogUnavailable);

        let io = std::io::Error::new(std::io::ErrorKind::TimedOut, "operation timed out");
        let err = SqeError::catalog_src("Polaris said 401 Unauthorized", Outer(io));
        assert_eq!(err.error_code(), SqeErrorCode::AuthenticationFailed);

        let io = std::io::Error::other("bad json");
        let err = SqeError::catalog_src("Failed to parse view response", Outer(io));
        assert_eq!(err.error_code(), SqeErrorCode::CatalogError);
    }

    #[test]
    fn catalog_unavailable_name_and_trino_code() {
        assert_eq!(
            SqeErrorCode::CatalogUnavailable.name(),
            "CATALOG_UNAVAILABLE"
        );
        assert_eq!(
            SqeErrorCode::CircuitBreakerOpen.name(),
            "CIRCUIT_BREAKER_OPEN"
        );
        assert_eq!(
            SqeErrorCode::CatalogUnavailable.trino_error_type(),
            "EXTERNAL"
        );
        assert_eq!(
            SqeErrorCode::CircuitBreakerOpen.trino_error_type(),
            "EXTERNAL"
        );
    }

    #[test]
    fn error_code_trino_mapping() {
        assert_eq!(SqeErrorCode::SyntaxError.trino_error_code(), 1);
        assert_eq!(SqeErrorCode::TypeMismatch.trino_error_code(), 7);
        assert_eq!(SqeErrorCode::TableNotFound.trino_error_code(), 11);
        assert_eq!(SqeErrorCode::AuthenticationFailed.trino_error_code(), 131);
        assert_eq!(SqeErrorCode::ExecutionFailed.trino_error_code(), 65536);
        assert_eq!(SqeErrorCode::InternalError.trino_error_code(), 65540);

        assert_eq!(SqeErrorCode::SyntaxError.trino_error_type(), "USER_ERROR");
        assert_eq!(SqeErrorCode::TableNotFound.trino_error_type(), "USER_ERROR");
        assert_eq!(
            SqeErrorCode::AuthenticationFailed.trino_error_type(),
            "USER_ERROR"
        );
        assert_eq!(
            SqeErrorCode::ExecutionFailed.trino_error_type(),
            "INTERNAL_ERROR"
        );
        assert_eq!(
            SqeErrorCode::InternalError.trino_error_type(),
            "INTERNAL_ERROR"
        );
        assert_eq!(SqeErrorCode::CatalogError.trino_error_type(), "EXTERNAL");
        assert_eq!(SqeErrorCode::StorageError.trino_error_type(), "EXTERNAL");
        assert_eq!(
            SqeErrorCode::StorageCredentialsUnavailable.trino_error_type(),
            "EXTERNAL"
        );
    }

    #[test]
    fn a_decimal_value_wider_than_the_declared_column_is_a_type_error() {
        let err = SqeError::Execution(
            "Arrow error: Invalid argument error: 1029.23 is too large to store in a \
             Decimal128 of precision 5. Max is 999.99"
                .to_string(),
        );
        assert_eq!(err.error_code(), SqeErrorCode::TypeMismatch);
        assert!(SqeErrorCode::TypeMismatch.is_user_error(), "the detail must reach the client");
    }

    #[test]
    fn expired_storage_credentials_are_their_own_class_not_access_denied() {
        // SQE's own text (SDK chain bridge), the SDK's, and S3's reply to a
        // stale key: none of them is the user's grant being wrong.
        for msg in [
            "Physical plan creation failed: Object Store error: Generic S3 error: storage \
             credentials expired or unavailable (aws sdk default chain): an error occurred \
             while loading credentials: the SSO session has expired",
            "Object Store error: Generic S3 error: an error occurred while loading credentials",
            "Object Store error: Generic S3 error: Error performing list request: Server \
             returned non-2xx status code: 403 Forbidden: <Error><Code>InvalidAccessKeyId</Code>",
            "Object Store error: Generic S3 error: 400 Bad Request: <Error><Code>ExpiredToken\
             </Code><Message>The provided token has expired.</Message>",
        ] {
            let err = SqeError::Execution(msg.to_string());
            assert_eq!(
                err.error_code(),
                SqeErrorCode::StorageCredentialsUnavailable,
                "{msg}"
            );
        }
        assert_eq!(
            SqeErrorCode::StorageCredentialsUnavailable.name(),
            "STORAGE_CREDENTIALS_UNAVAILABLE"
        );
        assert!(!SqeErrorCode::StorageCredentialsUnavailable.is_user_error());
        // A plain 403 on a grant is still the user's problem.
        assert_eq!(
            SqeError::Execution("403 Forbidden: access denied to table t".to_string()).error_code(),
            SqeErrorCode::AccessDenied
        );
    }

    #[test]
    fn client_message_shows_detail_for_user_errors() {
        // NotImplemented is a user error: detail must be in client message.
        let err = SqeError::NotImplemented("LATERAL JOIN is not yet supported".to_string());
        let msg = err.client_message();
        assert!(msg.contains("LATERAL JOIN"), "expected detail in: {msg}");
    }

    #[test]
    fn client_message_hides_detail_for_system_errors() {
        // Internal is a system error: generic message returned.
        let err = SqeError::Internal(anyhow::anyhow!("connection pool exhausted"));
        let msg = err.client_message();
        assert_eq!(msg, "Internal error");
        assert!(!msg.contains("pool"), "should not contain internal detail");
    }

    // ---------------------------------------------------------------------------
    // Structured-variant classification (issue #101)
    //
    // These tests assert dispatch by variant field rather than English-substring
    // matching, so iceberg-rust / DataFusion message wording changes cannot
    // silently regress the error code.
    // ---------------------------------------------------------------------------

    #[test]
    fn http_status_variant_to_code_table() {
        use SqeErrorCode::{
            AccessDenied, AuthenticationFailed, CatalogUnavailable, DuplicateTable, TableNotFound,
        };
        let http = |status, op| SqeError::CatalogHttp {
            status,
            op,
            body: String::new(),
        };
        // (label, error, want code, want is_not_found)
        let cases: Vec<(&str, SqeError, SqeErrorCode, bool)> = vec![
            (
                "catalog_http_401_is_authentication_failed",
                http(401, CatalogOp::LoadTable),
                AuthenticationFailed,
                false,
            ),
            (
                "catalog_http_403_is_access_denied",
                http(403, CatalogOp::CreateTable),
                AccessDenied,
                false,
            ),
            (
                "catalog_http_404_is_not_found",
                http(404, CatalogOp::LoadTable),
                TableNotFound,
                true,
            ),
            (
                "catalog_http_409_is_duplicate",
                http(409, CatalogOp::CreateTable),
                DuplicateTable,
                false,
            ),
            (
                "catalog_http_503_is_unavailable",
                http(503, CatalogOp::ListTables),
                CatalogUnavailable,
                false,
            ),
            (
                "execution_auth_401_is_authentication_failed",
                SqeError::ExecutionAuth {
                    status: 401,
                    body: "token expired".to_string(),
                },
                AuthenticationFailed,
                false,
            ),
            (
                "execution_auth_403_is_access_denied",
                SqeError::ExecutionAuth {
                    status: 403,
                    body: String::new(),
                },
                AccessDenied,
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, err, want, not_found) in cases {
            if err.error_code() != want {
                failures.push(format!("{label}: {:?}, want {want:?}", err.error_code()));
            }
            if not_found && !err.is_not_found() {
                failures.push(format!("{label}: is_not_found() is false"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn iceberg_commit_conflict_variant_is_commit_conflict() {
        let err = SqeError::IcebergCommitConflict("snapshot N has already been added".to_string());
        assert_eq!(err.error_code(), SqeErrorCode::CommitConflict);
    }

    #[test]
    fn refusal_carries_its_reason_and_resource_exhausted() {
        let err = SqeError::refused(RefusalReason::QueueFull, "busy");
        assert_eq!(err.error_code(), SqeErrorCode::ResourceExhausted);
        assert_eq!(err.refusal_reason(), Some(RefusalReason::QueueFull));
        assert_eq!(err.client_message(), "busy");
        let wire: Vec<&str> = [
            RefusalReason::QueueFull,
            RefusalReason::QueueTimeout,
            RefusalReason::UserLimit,
            RefusalReason::MemoryBudget,
            RefusalReason::MemoryPressure,
            RefusalReason::RateLimited,
            RefusalReason::Draining,
        ]
        .into_iter()
        .map(RefusalReason::as_str)
        .collect();
        assert_eq!(
            wire,
            [
                "queue_full",
                "queue_timeout",
                "user_limit",
                "memory_budget",
                "memory_pressure",
                "rate_limited",
                "draining"
            ]
        );
        // A memory error raised while a statement ran is not a refusal.
        let ran = SqeError::with_code(SqeErrorCode::ResourceExhausted, "pool full");
        assert_eq!(ran.refusal_reason(), None);
    }

    #[test]
    fn s3_throttled_variant_is_resource_exhausted() {
        let err = SqeError::S3Throttled("SlowDown".to_string());
        assert_eq!(err.error_code(), SqeErrorCode::ResourceExhausted);
    }

    #[test]
    fn error_code_name_display() {
        assert_eq!(SqeErrorCode::SyntaxError.name(), "SYNTAX_ERROR");
        assert_eq!(SqeErrorCode::InternalError.name(), "GENERIC_INTERNAL_ERROR");
        assert_eq!(SqeErrorCode::TableNotFound.name(), "TABLE_NOT_FOUND");
        // Display delegates to name()
        assert_eq!(
            format!("{}", SqeErrorCode::FunctionNotFound),
            "FUNCTION_NOT_FOUND"
        );
        assert_eq!(
            format!("{}", SqeErrorCode::InternalError),
            "GENERIC_INTERNAL_ERROR"
        );
    }

    #[test]
    fn datafusion_resources_exhausted_maps_by_variant_not_text() {
        let err: SqeError = DataFusionError::ResourcesExhausted(
            "table timeout_events not found while allocating".to_string(),
        )
        .into();
        assert_eq!(err.error_code(), SqeErrorCode::ResourceExhausted);
    }

    #[test]
    fn datafusion_plan_maps_to_semantic_error() {
        let err: SqeError = DataFusionError::Plan("Error during planning".to_string()).into();
        assert_eq!(err.error_code(), SqeErrorCode::SemanticError);
    }

    #[test]
    fn typed_code_wins_over_message_keywords() {
        let err = SqeError::with_code(
            SqeErrorCode::QueryTimeout,
            "table timeout_events not found",
        );
        assert_eq!(err.error_code(), SqeErrorCode::QueryTimeout);
    }

    #[test]
    fn catalog_http_500_is_unavailable_not_access_denied() {
        let err = SqeError::CatalogHttp {
            status: 500,
            op: CatalogOp::LoadTable,
            body: "forbidden by policy engine for table forbidden_words".to_string(),
        };
        assert_eq!(err.error_code(), SqeErrorCode::CatalogUnavailable);
        assert!(!err.error_code().is_user_error());
    }

    #[test]
    fn iceberg_data_invalid_kind_maps_to_type_mismatch() {
        // Mirrors `ErrorKind::DataInvalid` -> TypeMismatch at the catalog boundary.
        let err = SqeError::with_code(
            SqeErrorCode::TypeMismatch,
            "DataInvalid => Can't convert datum from int to string",
        );
        assert_eq!(err.error_code(), SqeErrorCode::TypeMismatch);
    }

    /// Error text shaped like what the classifiers see: words, digits,
    /// URLs and ports, a few status codes, and any other character.
    fn noise() -> impl proptest::strategy::Strategy<Value = String> {
        use proptest::prelude::*;
        proptest::collection::vec(
            prop_oneof![
                "[a-zA-Z0-9 .:/_-]{0,8}",
                Just("401".to_string()),
                Just("403".to_string()),
                Just("503".to_string()),
                "\\PC{0,3}",
            ],
            0..6,
        )
        .prop_map(|parts| parts.concat())
    }

    proptest::proptest! {
        /// Oracle: split on every byte that is not ASCII alphanumeric and look
        /// for the code as a whole token.
        #[test]
        fn has_status_token_matches_a_tokenizer(lower in noise()) {
            for code in ["401", "403", "503"] {
                let oracle = lower
                    .split(|c: char| !c.is_ascii_alphanumeric())
                    .any(|token| token == code);
                proptest::prop_assert_eq!(
                    has_status_token(&lower, code),
                    oracle,
                    "{:?} {}",
                    lower,
                    code
                );
            }
        }

        /// A 401 is an authentication failure whatever surrounds it, and it
        /// wins over every later branch (timeouts, 404s, 503s in the noise).
        #[test]
        fn catalog_401_is_authentication_failed_under_any_noise(
            before in noise(),
            after in noise(),
            marker in proptest::sample::select(vec![
                " 401 ",
                " Unauthorized ",
                " WWW-Authenticate ",
            ]),
        ) {
            let msg = format!("{before}{marker}{after}");
            proptest::prop_assert_eq!(
                classify_catalog_error(&msg),
                SqeErrorCode::AuthenticationFailed,
                "{:?}", msg
            );
        }

        /// A port or id that contains 401 is not a 401: a timed-out request to
        /// a catalog on port 39401 is a timeout (CI, 2026-09-07).
        #[test]
        fn catalog_port_digits_are_not_a_status(port in 1024u32..65536) {
            let msg = format!(
                "error sending request for url (http://127.0.0.1:{port}/v1/config): \
                 operation timed out"
            );
            proptest::prop_assert_eq!(classify_catalog_error(&msg), SqeErrorCode::QueryTimeout);
        }

        /// Expired engine storage credentials are reported as such even when
        /// the S3 reply also says 403 Forbidden.
        #[test]
        fn execution_expired_credentials_win_over_forbidden(before in noise(), after in noise()) {
            let msg = format!("{before} 403 Forbidden: ExpiredToken {after}");
            proptest::prop_assert_eq!(
                classify_execution_error(&msg),
                SqeErrorCode::StorageCredentialsUnavailable,
                "{:?}", msg
            );
        }

        /// Classification ignores ASCII case, so an upper-cased message (a
        /// proxy's error page, a shouting SDK) classifies the same way.
        #[test]
        fn classifiers_ignore_ascii_case(msg in noise()) {
            let upper = msg.to_ascii_uppercase();
            proptest::prop_assert_eq!(
                classify_catalog_error(&upper),
                classify_catalog_error(&msg)
            );
            proptest::prop_assert_eq!(
                classify_execution_error(&upper),
                classify_execution_error(&msg)
            );
        }
    }
}
