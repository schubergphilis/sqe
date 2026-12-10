//! Engine credential identity (#934): what a session catalog needs, and what
//! a loaded table carries, when a catalog reads through the engine's keys.
//!
//! With `[catalogs.<name>.credentials]` set, a person's `loadTable` carries no
//! delegation header. After it succeeds and the policy engine allows the
//! person `select`, SQE fetches read keys from the catalog's `/credentials`
//! endpoint as the engine and puts them in the table's FileIO. Three things
//! keep that from becoming a service account:
//!
//! * [`EngineIdentity`] bundles the token source, the select gate and the
//!   audit sink, so a session catalog cannot get engine keys without a gate;
//! * the FileIO marker [`KEY_SOURCE_PROP`] makes every write path refuse a
//!   table that was filled with engine keys ([`refuse_engine_keyed`]);
//! * the FileIO marker [`READ_DENIED_PROP`] turns a denied table into an
//!   empty scan before any manifest or data file is read.

use std::sync::Arc;

use async_trait::async_trait;
use iceberg::table::Table;
use iceberg::TableIdent;
use sqe_core::column_tags::ColumnTag;

/// FileIO property naming where a table's storage keys came from.
pub const KEY_SOURCE_PROP: &str = "sqe.key-source";
/// [`KEY_SOURCE_PROP`] value for keys fetched with the engine identity.
pub const KEY_SOURCE_ENGINE: &str = "engine";
/// [`KEY_SOURCE_PROP`] value for keys fetched with the engine identity for a
/// write (`engine_write`). Distinct from [`KEY_SOURCE_ENGINE`] on purpose:
/// the checks compare for equality, so a read-keyed table never passes as a
/// write-keyed one.
pub const KEY_SOURCE_ENGINE_WRITE: &str = "engine-write";
/// FileIO property on a table the write gate refused the person: it has its
/// schema and no keys, and every data-write path refuses it.
pub const WRITE_DENIED_PROP: &str = "sqe.write-denied";
/// FileIO property on a table the policy engine denied the person `select`
/// on. Such a table has its schema and no keys.
pub const READ_DENIED_PROP: &str = "sqe.read-denied";
/// `error_type` of the audit event for a failed engine key fetch.
pub const ENGINE_CREDENTIALS_ERROR_TYPE: &str = "engine_credentials";

fn file_io_prop<'a>(table: &'a Table, key: &str) -> Option<&'a str> {
    table
        .file_io()
        .config()
        .props()
        .get(key)
        .map(String::as_str)
}

/// True when `table`'s FileIO holds keys fetched with the engine identity.
pub fn is_engine_keyed(table: &Table) -> bool {
    file_io_prop(table, KEY_SOURCE_PROP) == Some(KEY_SOURCE_ENGINE)
}

/// True when the policy engine denied the person `select` on `table`: the
/// table has no keys and a scan of it is empty.
pub fn is_read_denied(table: &Table) -> bool {
    file_io_prop(table, READ_DENIED_PROP) == Some("true")
}

/// True when the write gate refused the person a write to `table`.
pub fn is_write_denied(table: &Table) -> bool {
    file_io_prop(table, WRITE_DENIED_PROP) == Some("true")
}

/// True when `table`'s FileIO holds keys fetched with the engine identity
/// for a write.
pub fn is_engine_write_keyed(table: &Table) -> bool {
    file_io_prop(table, KEY_SOURCE_PROP) == Some(KEY_SOURCE_ENGINE_WRITE)
}

/// Refuse a table the write gate denied. Called wherever a write loads or
/// reloads a table, so a keyless table never reaches a data write.
pub fn refuse_write_denied(table: &Table, what: &str) -> sqe_core::Result<()> {
    if is_write_denied(table) {
        let ident = table.identifier();
        let msg = format!(
            "Access denied: cannot {what} {ident}: the policy engine does not allow you to write to it"
        );
        return Err(sqe_core::SqeError::with_code(
            sqe_core::SqeErrorCode::AccessDenied,
            msg,
        ));
    }
    Ok(())
}

/// Refuse a table filled with engine keys. Called by the writer and the DML
/// storage probe, so a write path that loaded through the read client fails
/// instead of writing with the engine's keys.
pub fn refuse_engine_keyed(table: &Table, what: &str) -> sqe_core::Result<()> {
    if is_engine_keyed(table) {
        return Err(sqe_core::SqeError::Execution(format!(
            "refusing to {what} {}: the table was loaded with the engine's read keys; \
             writes load the table with the person's own credentials",
            table.identifier()
        )));
    }
    Ok(())
}

/// Whether the policy engine allows the person `select` on a table. The
/// coordinator implements it on the policy store.
#[async_trait]
pub trait ReadGate: Send + Sync {
    /// `Ok(true)` when the person may read `table`; `Ok(false)` when the
    /// plan rewriter would return no rows for it. `Err` fails the load: a
    /// gate that cannot decide never grants keys.
    ///
    /// `loaded` is the table as the person's own load returned it: tag-based
    /// policies resolve from its properties and schema, plus `schema_tags`
    /// (its schema's tags, empty unless `policy.inherit_schema_tags` is on),
    /// plus `catalog_tags` (its catalog's, empty unless
    /// `policy.inherit_catalog_tags` is on).
    async fn may_read(
        &self,
        table: &TableIdent,
        loaded: &Table,
        schema_tags: &[ColumnTag],
        catalog_tags: &[ColumnTag],
    ) -> sqe_core::Result<bool>;
}

/// How a table comes to exist, for [`WriteGate::may_create`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateKind {
    /// A new, empty table (`CREATE TABLE`, LIKE, internal ledger tables):
    /// `create`.
    New,
    /// A table that holds data as soon as the statement ends: CTAS, whose
    /// first snapshot the catalog authorizes as `update`, and
    /// `register_table`, whose files already hold data. `create` and
    /// `update`.
    WithData,
}

/// Whether the policy engine allows the person to write (`update`) a table,
/// the stand-in for the storage grant the person no longer holds. The
/// coordinator implements it on the policy store.
#[async_trait]
pub trait WriteGate: Send + Sync {
    /// `Ok(true)` when the person may write `table`: the policy engine grants
    /// `update` and no tag access policy denies it. `Err` (including an
    /// unknown tag state) fails closed. Arguments as for [`ReadGate::may_read`].
    async fn may_write(
        &self,
        table: &TableIdent,
        loaded: &Table,
        schema_tags: &[ColumnTag],
        catalog_tags: &[ColumnTag],
    ) -> sqe_core::Result<bool>;

    /// Pre-create form: may the person create a table named `table`? A new
    /// table has no column tags, so only the grant on the name, the schema's
    /// tags and the catalog's tags apply.
    async fn may_create(
        &self,
        table: &TableIdent,
        schema_tags: &[ColumnTag],
        catalog_tags: &[ColumnTag],
        kind: CreateKind,
    ) -> sqe_core::Result<bool>;
}

/// What an engine key fetch is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnginePurpose {
    /// Read keys, after the `select` gate.
    Read,
    /// Write keys, after the `update` gate.
    Write,
}

impl EnginePurpose {
    /// Lower-case name, as written in the audit event.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
        }
    }
}

/// The engine's catalog token. The coordinator implements it on
/// `sqe_auth::per_catalog`, which caches the `client_credentials` token.
#[async_trait]
pub trait EngineTokenSource: Send + Sync {
    /// OAuth client id of the engine, named as `app_name` in audit events.
    fn client_id(&self) -> &str;
    /// A current bearer token for the engine.
    async fn token(&self) -> sqe_core::Result<String>;
}

/// One engine key fetch, for the audit log.
#[derive(Debug, Clone)]
pub struct EngineFetchEvent {
    /// The table the keys were fetched for.
    pub table: TableIdent,
    /// OAuth client id of the engine.
    pub client_id: String,
    /// `None` on success, otherwise the failure (never a key or token).
    pub failure: Option<String>,
    /// Whether the keys were for a read or a write.
    pub purpose: EnginePurpose,
}

/// Sink for [`EngineFetchEvent`]. `sqe-catalog` cannot reach the audit
/// logger, so the coordinator wires one per session, bound to the person.
pub trait EngineAudit: Send + Sync {
    /// Record one fetch.
    fn record(&self, event: EngineFetchEvent);

    /// Record that the write gate refused the person `table`, so a refused
    /// write leaves an authorization-deny event beside the keys that were
    /// never fetched. The default drops it.
    fn record_write_denied(&self, _table: &TableIdent, _client_id: &str) {}
}

/// The three things a session catalog needs to read as the engine, required
/// together: no token source without a gate, no fetch without an audit sink.
#[derive(Clone)]
pub struct EngineIdentity {
    pub(crate) token: Arc<dyn EngineTokenSource>,
    pub(crate) gate: Arc<dyn ReadGate>,
    pub(crate) audit: Arc<dyn EngineAudit>,
    /// Absent unless `engine_write` is on. Write mode without it refuses
    /// every write (fail closed).
    pub(crate) write_gate: Option<Arc<dyn WriteGate>>,
}

impl EngineIdentity {
    /// Bundle the engine token source, the select gate and the audit sink.
    pub fn new(
        token: Arc<dyn EngineTokenSource>,
        gate: Arc<dyn ReadGate>,
        audit: Arc<dyn EngineAudit>,
    ) -> Self {
        Self {
            token,
            gate,
            audit,
            write_gate: None,
        }
    }

    /// Add the `update` gate that lets this identity write (`engine_write`).
    #[must_use]
    pub fn with_write_gate(mut self, write_gate: Arc<dyn WriteGate>) -> Self {
        self.write_gate = Some(write_gate);
        self
    }
}

impl std::fmt::Debug for EngineIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EngineIdentity")
            .field("client_id", &self.token.client_id())
            .finish_non_exhaustive()
    }
}
