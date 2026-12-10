//! Engine credential identity, REST side (#934).
//!
//! A catalog with `[catalogs.<name>.credentials]` reads in two steps. The
//! person's own `loadTable` (no delegation header) proves the person may see
//! the table's metadata. Then, only if the policy engine allows the person
//! `select` ([`ReadGate`]), the engine's `client_credentials` token fetches
//! the table's read keys from `/credentials`. Writes never use those keys:
//! they load through a second client that still sends the delegation header
//! as the person.
//!
//! This module holds everything that is specific to that mode so
//! `rest_catalog.rs` only gains the hooks that call into it.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::io::FileIOBuilder;
use iceberg::table::Table;
use iceberg::TableIdent;
use iceberg_catalog_rest::{
    is_vended_credential_key, select_storage_credential, table_file_io_props, RestCatalog,
    StorageCredential,
};
use serde::Deserialize;
use uuid::Uuid;

use sqe_core::{SqeError, SqeErrorCode};
use sqe_metrics::propagation::trace_context_http_headers;

use super::{
    authenticate_raw_request, namespace_path_segment, CatalogHandle, SessionCatalog,
    ACCESS_DELEGATION_HEADER_PROP, REST_CATALOG_CACHE,
};
use crate::engine_identity::{
    CreateKind, EngineFetchEvent, EngineIdentity, EnginePurpose, ENGINE_CREDENTIALS_ERROR_TYPE,
    KEY_SOURCE_ENGINE, KEY_SOURCE_ENGINE_WRITE, KEY_SOURCE_PROP, READ_DENIED_PROP,
    WRITE_DENIED_PROP,
};

/// Internal catalog property: this session reads through the engine
/// identity. Set by `for_session_with` for a catalog with `credentials`,
/// removed before the properties reach the REST client, and carried to the
/// session through `extra_props`. Never sent anywhere.
pub(crate) const ENGINE_READ_MODE_PROP: &str = "sqe.engine-identity-read";

/// Internal catalog property: the catalog has `engine_write = true`, so its
/// write view loads through the engine identity too. Set by
/// `for_session_with` next to [`ENGINE_READ_MODE_PROP`], removed before the
/// properties reach the REST client. Never sent anywhere.
pub(crate) const ENGINE_WRITE_ENABLED_PROP: &str = "sqe.engine-identity-write";

/// Internal catalog property set only on the write view of an `engine_write`
/// catalog (it replaces [`ENGINE_READ_MODE_PROP`] there). It is what makes a
/// session load tables in [`EngineMode::Write`].
pub(crate) const ENGINE_WRITE_VIEW_PROP: &str = "sqe.engine-identity-write-view";

/// True for the internal markers above: they steer SQE and must never reach
/// the REST client's properties.
pub(crate) fn is_internal_engine_prop(key: &str) -> bool {
    matches!(
        key,
        ENGINE_READ_MODE_PROP | ENGINE_WRITE_ENABLED_PROP | ENGINE_WRITE_VIEW_PROP
    )
}

/// How a session catalog loads tables through the engine identity. A
/// session is in at most one mode; the load path dispatches on it explicitly
/// so a read cannot take the write branch or the reverse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EngineMode {
    /// Load as the person without the delegation header, `select` gate, then
    /// read keys from `/credentials`.
    Read,
    /// Load as the person without the delegation header, `update` gate, then
    /// write keys from `/credentials`. Only on the write view of a catalog
    /// with `engine_write = true`.
    Write,
}

/// Suffix of the cache "warehouse" segment for tables loaded by the
/// delegated write client, so a write-purpose table (person-vended keys)
/// never serves a read and the reverse.
pub(super) const WRITE_CACHE_TAG: &str = "#write";

/// The storage key entries of one `/credentials` answer. Its `Debug` prints
/// the entry count only, so no log line or `{:?}` can carry a key.
#[derive(Clone)]
pub struct VendedKeys(HashMap<String, String>);

impl VendedKeys {
    /// Keep only the credential entries of `config`. Endpoint, region and
    /// other location properties stay with the person-loaded FileIO.
    pub fn from_config(config: HashMap<String, String>) -> Self {
        Self(
            config
                .into_iter()
                .filter(|(k, _)| is_vended_credential_key(k))
                .collect(),
        )
    }

    /// True when the answer held no key entries.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn into_inner(self) -> HashMap<String, String> {
        self.0
    }
}

impl std::fmt::Debug for VendedKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "VendedKeys(<{} redacted entries>)", self.0.len())
    }
}

#[derive(Deserialize)]
struct CredentialsResponse {
    #[serde(rename = "storage-credentials", default)]
    storage_credentials: Vec<StorageCredential>,
}

/// Rebuild `table` over a FileIO holding `props`, keeping everything else.
/// The vendored `Table` has no way to swap its FileIO. A KMS client held by
/// the original table is not carried over (it is private to the catalog), so
/// an encrypted table loaded this way cannot decrypt.
fn rebuild_with_props(table: &Table, props: HashMap<String, String>) -> sqe_core::Result<Table> {
    let file_io = FileIOBuilder::new(crate::storage_factory())
        .with_props(props)
        .build();
    let mut builder = Table::builder()
        .identifier(table.identifier().clone())
        .file_io(file_io)
        .metadata(table.metadata_ref())
        .readonly(table.readonly())
        .runtime(iceberg::Runtime::current());
    if let Some(location) = table.metadata_location() {
        builder = builder.metadata_location(location);
    }
    builder
        .build()
        .map_err(|e| SqeError::catalog_src(format!("Failed to rebuild table: {e}"), e))
}

/// Build (or take from the shared cache) a REST client for `props`.
pub(super) async fn cached_rest_catalog(
    cache_key: String,
    token_fingerprint: &str,
    mut props: HashMap<String, String>,
) -> sqe_core::Result<Arc<RestCatalog>> {
    use iceberg::CatalogBuilder;
    if let Some(cached) = REST_CATALOG_CACHE.get(&cache_key).await {
        return Ok(cached);
    }
    super::disable_vendor_table_cache(&mut props);
    let catalog = iceberg_catalog_rest::RestCatalogBuilder::default()
        .with_client(super::shared_http_client())
        .with_storage_factory(crate::storage_factory())
        .load(format!("sqe-session-{token_fingerprint}"), props)
        .await
        .map_err(|e| SqeError::catalog_src(format!("Failed to create REST catalog: {e}"), e))?;
    let catalog = Arc::new(catalog);
    REST_CATALOG_CACHE.insert(cache_key, catalog.clone()).await;
    Ok(catalog)
}

/// Properties of the delegated client that serves writes in engine mode:
/// the read client's, plus the delegation header.
pub(super) fn delegated_write_props(
    read_props: &HashMap<String, String>,
) -> HashMap<String, String> {
    let mut props = read_props.clone();
    props.insert(
        ACCESS_DELEGATION_HEADER_PROP.to_string(),
        "vended-credentials".to_string(),
    );
    props
}

impl SessionCatalog {
    /// Attach the engine identity (token source, select gate, audit sink).
    /// A catalog in engine mode without one refuses every read load.
    pub fn with_engine_identity(mut self, identity: EngineIdentity) -> Self {
        self.engine = Some(identity);
        self
    }

    /// True when this catalog reads through the engine identity. Read-only
    /// meaning: the write view of an `engine_write` catalog answers false
    /// (see [`Self::engine_mode`]).
    pub fn uses_engine_identity(&self) -> bool {
        self.extra_props.contains_key(ENGINE_READ_MODE_PROP)
    }

    /// True when the catalog has `engine_write = true`, on either view.
    pub fn engine_write_enabled(&self) -> bool {
        self.extra_props.contains_key(ENGINE_WRITE_ENABLED_PROP)
    }

    /// The engine mode this session loads tables in, `None` when it loads
    /// with the person's own delegated credentials (or a static setup).
    pub(crate) fn engine_mode(&self) -> Option<EngineMode> {
        if self.extra_props.contains_key(ENGINE_READ_MODE_PROP) {
            Some(EngineMode::Read)
        } else if self.extra_props.contains_key(ENGINE_WRITE_VIEW_PROP) {
            Some(EngineMode::Write)
        } else {
            None
        }
    }

    /// The identity, or the refusal that stops a load before any key is
    /// fetched: engine mode without a gate must never grant keys.
    fn engine_identity_or_refuse(&self) -> sqe_core::Result<&EngineIdentity> {
        self.engine.as_ref().ok_or_else(|| {
            SqeError::Execution(
                "this catalog reads with the engine credential identity but no read gate is \
                 wired for the session; refusing to load the table"
                    .to_string(),
            )
        })
    }

    /// The identity with its write gate, or the refusal: write mode without
    /// a write gate must never grant keys.
    fn engine_write_gate_or_refuse(
        &self,
    ) -> sqe_core::Result<(&EngineIdentity, &Arc<dyn crate::engine_identity::WriteGate>)> {
        let identity = self.engine_identity_or_refuse()?;
        let gate = identity.write_gate.as_ref().ok_or_else(|| {
            SqeError::Execution(
                "this catalog writes with the engine credential identity but no write gate is \
                 wired for the session; refusing to load the table"
                    .to_string(),
            )
        })?;
        Ok((identity, gate))
    }

    /// The client that serves writes and DDL: the delegated one in engine
    /// mode, otherwise the only one.
    pub(super) fn write_handle(&self) -> &CatalogHandle {
        self.write_inner.as_ref().unwrap_or(&self.inner)
    }

    /// A copy of this session that loads tables for a write: it uses the
    /// delegated client, a separate table cache key and no engine identity.
    /// `None` outside engine mode, where one client serves both purposes.
    fn write_view(&self) -> Option<SessionCatalog> {
        let mut extra_props = self.extra_props.clone();
        extra_props.remove(ENGINE_READ_MODE_PROP);
        let (inner, engine) = match &self.write_inner {
            Some(write_inner) => (
                match write_inner {
                    CatalogHandle::Rest(c) => CatalogHandle::Rest(c.clone()),
                    CatalogHandle::Other(c) => CatalogHandle::Other(c.clone()),
                },
                None,
            ),
            // `engine_write`: the person's own client (no delegation
            // header) stays, and so does the engine identity, now loading
            // in write mode.
            None if self.engine_write_enabled() => {
                extra_props.insert(ENGINE_WRITE_VIEW_PROP.to_string(), "true".to_string());
                (
                    match &self.inner {
                        CatalogHandle::Rest(c) => CatalogHandle::Rest(c.clone()),
                        CatalogHandle::Other(c) => CatalogHandle::Other(c.clone()),
                    },
                    self.engine.clone(),
                )
            }
            None => return None,
        };
        Some(SessionCatalog {
            inner,
            catalog_url: self.catalog_url.clone(),
            warehouse: self.warehouse.clone(),
            bearer_token: self.bearer_token.clone(),
            token_fingerprint: self.token_fingerprint.clone(),
            storage_config: self.storage_config.clone(),
            http_client: self.http_client.clone(),
            sigv4: self.sigv4.clone(),
            extra_props,
            circuit_breaker: self.circuit_breaker.clone(),
            require_vended_credentials: self.require_vended_credentials,
            table_cache: self.table_cache.clone(),
            scope_guard: self.scope_guard.clone(),
            inherit_schema_tags: self.inherit_schema_tags,
            inherit_catalog_tags: self.inherit_catalog_tags,
            engine,
            write_inner: None,
            cache_tag: WRITE_CACHE_TAG,
        })
    }

    /// The session for a write path (the write handler, DDL, maintenance
    /// procedures): in engine mode a copy on the delegated client, so every
    /// load on it carries the person's credentials and none the engine's.
    /// Unchanged outside engine mode.
    pub fn into_write_catalog(self) -> Self {
        match self.write_view() {
            Some(view) => view,
            None => self,
        }
    }

    /// [`Self::into_write_catalog`] for a shared session: a new one on the
    /// delegated client in engine mode, otherwise `self` unchanged.
    pub fn shared_write_catalog(self: Arc<Self>) -> Arc<Self> {
        match self.write_view() {
            Some(view) => Arc::new(view),
            None => self,
        }
    }

    /// Load `table_ident` for a write (INSERT, UPDATE, DELETE, MERGE, DDL,
    /// maintenance): with the person's delegated credentials, never the
    /// engine's read keys. Identical to [`Self::load_table`] outside engine
    /// mode.
    pub async fn load_table_for_write(&self, table_ident: &TableIdent) -> sqe_core::Result<Table> {
        match self.write_view() {
            Some(view) => view.load_table(table_ident).await,
            None => self.load_table(table_ident).await,
        }
    }

    /// Load `table_ident` for a write that changes catalog metadata only
    /// (tags): in engine mode the person's plain `loadTable`, without read
    /// delegation, so a person who may see the table's metadata reaches the
    /// tag privilege check without holding a data grant (#946). The table
    /// holds no keys, carries the read-denied marker and is never cached.
    /// Identical to [`Self::load_table_for_write`] outside engine mode.
    pub async fn load_table_metadata(&self, table_ident: &TableIdent) -> sqe_core::Result<Table> {
        if self.engine_mode().is_none() && !self.engine_write_enabled() {
            return self.load_table_for_write(table_ident).await;
        }
        use iceberg::Catalog as _;
        let table = dispatch_catalog!(self.inner, load_table(table_ident))
            .map_err(|e| super::classify_iceberg_catalog_error("Failed to load table", e))?;
        let mut props = table.file_io().config().props().clone();
        props.retain(|k, _| !is_vended_credential_key(k));
        props.insert(READ_DENIED_PROP.to_string(), "true".to_string());
        // A metadata load holds no keys, so it is no table to write data to.
        props.insert(WRITE_DENIED_PROP.to_string(), "true".to_string());
        rebuild_with_props(&table, props)
    }

    /// Re-run the gate for a cached engine-keyed table before it is served.
    /// A person whose grant was revoked since the table was cached must not
    /// keep reading with the keys cached for them. `Ok(true)` outside engine
    /// mode.
    pub(super) async fn engine_cached_still_readable(
        &self,
        table_ident: &TableIdent,
        loaded: &Table,
    ) -> sqe_core::Result<bool> {
        match self.engine_mode() {
            None => Ok(true),
            Some(EngineMode::Read) => self.gate_may_read(table_ident, loaded).await,
            Some(EngineMode::Write) => self.gate_may_write(table_ident, loaded).await,
        }
    }

    /// The schema's and the catalog's tags for a gate question. Unreadable
    /// tag state is an error: no keys on a policy that cannot be read.
    async fn gate_inherited_tags(
        &self,
        table_ident: &TableIdent,
    ) -> sqe_core::Result<(
        Vec<sqe_core::column_tags::ColumnTag>,
        Vec<sqe_core::column_tags::ColumnTag>,
    )> {
        use crate::schema_tags::SchemaTagState;
        let schema_tags = match self.schema_tag_state(table_ident.namespace()).await {
            SchemaTagState::NotInherited => Vec::new(),
            SchemaTagState::Known(tags) => tags,
            SchemaTagState::Unknown => {
                return Err(sqe_core::SqeError::Execution(format!(
                    "engine credentials: schema tags of {table_ident} could not be read; tag state unknown"
                )));
            }
        };
        let Some(catalog_tags) = self.catalog_tag_state().await.into_tags() else {
            return Err(sqe_core::SqeError::Execution(format!(
                "engine credentials: catalog tags of {table_ident} could not be read; tag state unknown"
            )));
        };
        Ok((schema_tags, catalog_tags))
    }

    /// Ask the write gate (`update` plus deny-only tag access policies) for
    /// an existing table.
    async fn gate_may_write(
        &self,
        table_ident: &TableIdent,
        loaded: &Table,
    ) -> sqe_core::Result<bool> {
        let (_, gate) = self.engine_write_gate_or_refuse()?;
        let (schema_tags, catalog_tags) = self.gate_inherited_tags(table_ident).await?;
        gate.may_write(table_ident, loaded, &schema_tags, &catalog_tags)
            .await
    }

    /// Pre-create gate (`engine_write`): refuse a CREATE (plain, CTAS, LIKE,
    /// ingest) the policy engine would not let the person do, before any
    /// `createTable` request leaves. A new table has no column tags, so the
    /// `create` grant on its name plus the schema and catalog tags decide.
    /// Does nothing on a catalog without `engine_write`.
    pub async fn check_create_allowed(&self, table_ident: &TableIdent) -> sqe_core::Result<()> {
        self.check_create_gate(table_ident, CreateKind::New).await
    }

    /// Pre-create gate for a table that holds data when the statement ends
    /// (`engine_write`): CTAS, whose first snapshot the catalog authorizes
    /// as `update`, and `register_table`, whose files already hold data.
    /// Needs `create` and `update`, asked before `createTable` so a refusal
    /// registers nothing. Does nothing without `engine_write`.
    pub async fn check_create_with_data_allowed(
        &self,
        table_ident: &TableIdent,
    ) -> sqe_core::Result<()> {
        self.check_create_gate(table_ident, CreateKind::WithData)
            .await
    }

    async fn check_create_gate(
        &self,
        table_ident: &TableIdent,
        kind: CreateKind,
    ) -> sqe_core::Result<()> {
        if !self.engine_write_enabled() {
            return Ok(());
        }
        let (identity, gate) = self.engine_write_gate_or_refuse()?;
        let (schema_tags, catalog_tags) = self.gate_inherited_tags(table_ident).await?;
        if gate
            .may_create(table_ident, &schema_tags, &catalog_tags, kind)
            .await?
        {
            return Ok(());
        }
        identity
            .audit
            .record_write_denied(table_ident, identity.token.client_id());
        let msg = match kind {
            CreateKind::New => format!(
                "Access denied: cannot create {table_ident}: the policy engine does not allow \
                 you to create it"
            ),
            CreateKind::WithData => format!(
                "Access denied: cannot create {table_ident} with data: the policy engine \
                 does not allow you to create and write it"
            ),
        };
        Err(SqeError::with_code(SqeErrorCode::AccessDenied, msg))
    }

    /// [`Self::check_write_access`] for DELETE, UPDATE, MERGE and TRUNCATE
    /// targets: also the `select` check of [`Self::check_dml_read_access`].
    pub async fn check_dml_write_access(
        &self,
        table_ident: &TableIdent,
        table: &Table,
    ) -> sqe_core::Result<()> {
        self.check_write_access(table_ident, table).await?;
        self.check_dml_read_access(table_ident, table).await
    }

    /// DML on an `engine_write` catalog needs `select` as well as `update`:
    /// the target is read through the person's policy, and a write grant must
    /// not read rows the person cannot select. Does nothing elsewhere (the
    /// person's own credentials already bound the read there).
    pub async fn check_dml_read_access(
        &self,
        table_ident: &TableIdent,
        loaded: &Table,
    ) -> sqe_core::Result<()> {
        if !self.engine_write_enabled() {
            return Ok(());
        }
        if self.gate_may_read(table_ident, loaded).await? {
            return Ok(());
        }
        let msg = format!(
            "Access denied: cannot modify {table_ident}: the policy engine does not allow you \
             to read it"
        );
        Err(SqeError::with_code(SqeErrorCode::AccessDenied, msg))
    }

    /// Ask the select gate, with the schema's tags when the policy inherits
    /// them (#924). Unreadable schema tags fail the load: no keys on a
    /// policy that cannot be read.
    async fn gate_may_read(
        &self,
        table_ident: &TableIdent,
        loaded: &Table,
    ) -> sqe_core::Result<bool> {
        let identity = self.engine_identity_or_refuse()?;
        let (schema_tags, catalog_tags) = self.gate_inherited_tags(table_ident).await?;
        identity
            .gate
            .may_read(table_ident, loaded, &schema_tags, &catalog_tags)
            .await
    }

    /// Turn the person's plain `loadTable` answer into the table a read
    /// uses: unchanged outside engine mode; with the gate's yes, over a
    /// FileIO holding the engine's keys for this table; with its no, over a
    /// FileIO with no keys and the read-denied marker.
    pub(super) async fn engine_load_table(
        &self,
        table_ident: &TableIdent,
        table: Table,
    ) -> sqe_core::Result<Table> {
        match self.engine_mode() {
            None => Ok(table),
            Some(EngineMode::Read) => self.engine_read_table(table_ident, table).await,
            Some(EngineMode::Write) => self.engine_write_table(table_ident, table).await,
        }
    }

    /// The write counterpart of [`Self::engine_read_table`]: the person's
    /// load proved metadata access; with the write gate's yes the table
    /// gets the engine's keys, marked [`KEY_SOURCE_ENGINE_WRITE`]; with its
    /// no, a keyless table marked write-denied. The engine key fetch never
    /// happens before the gate says yes.
    async fn engine_write_table(
        &self,
        table_ident: &TableIdent,
        table: Table,
    ) -> sqe_core::Result<Table> {
        let (identity, _) = self.engine_write_gate_or_refuse()?;
        let person_props = table.file_io().config().props().clone();
        if !self.gate_may_write(table_ident, &table).await? {
            identity
                .audit
                .record_write_denied(table_ident, identity.token.client_id());
            let mut props = person_props;
            props.retain(|k, _| !is_vended_credential_key(k));
            props.insert(WRITE_DENIED_PROP.to_string(), "true".to_string());
            return rebuild_with_props(&table, props);
        }
        let location = table.metadata().location().to_string();
        let (prefix, keys) = self
            .fetch_engine_credentials(identity, table_ident, &location, EnginePurpose::Write)
            .await?;
        let credential = StorageCredential {
            prefix,
            config: keys.into_inner(),
        };
        let mut props = table_file_io_props(
            &person_props,
            Some(std::slice::from_ref(&credential)),
            &location,
            &HashMap::new(),
        );
        props.insert(
            KEY_SOURCE_PROP.to_string(),
            KEY_SOURCE_ENGINE_WRITE.to_string(),
        );
        rebuild_with_props(&table, props)
    }

    async fn engine_read_table(
        &self,
        table_ident: &TableIdent,
        table: Table,
    ) -> sqe_core::Result<Table> {
        let identity = self.engine_identity_or_refuse()?;
        let person_props = table.file_io().config().props().clone();
        if !self.gate_may_read(table_ident, &table).await? {
            let mut props = person_props;
            props.retain(|k, _| !is_vended_credential_key(k));
            props.insert(READ_DENIED_PROP.to_string(), "true".to_string());
            return rebuild_with_props(&table, props);
        }
        let location = table.metadata().location().to_string();
        let (prefix, keys) = self
            .fetch_engine_credentials(identity, table_ident, &location, EnginePurpose::Read)
            .await?;
        let credential = StorageCredential {
            prefix,
            config: keys.into_inner(),
        };
        let mut props = table_file_io_props(
            &person_props,
            Some(std::slice::from_ref(&credential)),
            &location,
            &HashMap::new(),
        );
        props.insert(KEY_SOURCE_PROP.to_string(), KEY_SOURCE_ENGINE.to_string());
        rebuild_with_props(&table, props)
    }

    /// Fetch the table's read keys as the engine and audit the attempt. Any
    /// failure is an error: there is no fallback to the person's own keys.
    async fn fetch_engine_credentials(
        &self,
        identity: &EngineIdentity,
        table_ident: &TableIdent,
        location: &str,
        purpose: EnginePurpose,
    ) -> sqe_core::Result<(String, VendedKeys)> {
        let result = self
            .request_engine_credentials(identity, table_ident, location)
            .await;
        identity.audit.record(EngineFetchEvent {
            table: table_ident.clone(),
            client_id: identity.token.client_id().to_string(),
            failure: result
                .as_ref()
                .err()
                .map(|e| format!("{ENGINE_CREDENTIALS_ERROR_TYPE}: {e}")),
            purpose,
        });
        result
    }

    async fn request_engine_credentials(
        &self,
        identity: &EngineIdentity,
        table_ident: &TableIdent,
        location: &str,
    ) -> sqe_core::Result<(String, VendedKeys)> {
        let fail = |detail: String| {
            SqeError::with_code(
                SqeErrorCode::CatalogError,
                format!("engine credentials for {table_ident}: {detail}"),
            )
        };
        let token = identity.token.token().await?;
        let url = self
            .rest_url(&[
                "namespaces",
                &namespace_path_segment(table_ident.namespace()),
                "tables",
                table_ident.name(),
                "credentials",
            ])
            .await;
        let mut req = self
            .http_client
            .get(url)
            .header("X-Request-ID", Uuid::new_v4().to_string());
        for (k, v) in trace_context_http_headers() {
            req = req.header(k, v);
        }
        let request = authenticate_raw_request(req, self.sigv4.as_deref(), &token).await?;
        let response = self
            .http_client
            .execute(request)
            .await
            .map_err(|e| fail(format!("request failed: {e}")))?;
        let status = response.status();
        if !status.is_success() {
            return Err(fail(format!("the catalog answered {}", status.as_u16())));
        }
        let body: CredentialsResponse = response
            .json()
            .await
            .map_err(|e| fail(format!("unreadable answer: {e}")))?;
        let chosen = select_storage_credential(Some(&body.storage_credentials), location)
            .ok_or_else(|| fail(format!("no storage credential covers {location}")))?;
        let keys = VendedKeys::from_config(chosen.config.clone());
        if keys.is_empty() {
            return Err(fail("the selected credential holds no keys".to_string()));
        }
        Ok((chosen.prefix.clone(), keys))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn vended_keys_debug_holds_no_key_material() {
        let keys = VendedKeys::from_config(HashMap::from([
            (
                "s3.access-key-id".to_string(),
                "AKIAENGINESECRET".to_string(),
            ),
            (
                "s3.secret-access-key".to_string(),
                "sekrit-value".to_string(),
            ),
            ("s3.session-token".to_string(), "tok-value".to_string()),
            ("s3.endpoint".to_string(), "http://dropped".to_string()),
        ]));
        let shown = format!("{keys:?} {:#?}", keys);
        for needle in ["AKIAENGINESECRET", "sekrit-value", "tok-value", "s3.secret"] {
            assert!(!shown.contains(needle), "{needle} leaked in {shown}");
        }
        assert!(shown.contains("3 redacted"), "{shown}");
    }

    // ---- wiremock: the engine read path (#934) ----

    use crate::engine_identity::{
        is_engine_keyed, is_read_denied, refuse_engine_keyed, EngineAudit, EngineFetchEvent,
        EngineIdentity, EngineTokenSource, ReadGate,
    };
    use iceberg::table::Table;
    use iceberg::NamespaceIdent;
    use std::sync::Mutex;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    const LOAD_TABLE_RESPONSE: &str = include_str!(
        "../../../../vendor/iceberg-rust/crates/catalog/rest/testdata/load_table_response.json"
    );
    const ORDERS_PATH: &str = "/v1/wh/namespaces/sales/tables/orders";
    const CREDENTIALS_PATH: &str = "/v1/wh/namespaces/sales/tables/orders/credentials";

    fn orders() -> TableIdent {
        TableIdent::new(
            NamespaceIdent::new("sales".to_string()),
            "orders".to_string(),
        )
    }

    struct FixedGate(bool);

    #[async_trait::async_trait]
    impl ReadGate for FixedGate {
        async fn may_read(
            &self,
            _: &TableIdent,
            _: &Table,
            _: &[sqe_core::column_tags::ColumnTag],
            _: &[sqe_core::column_tags::ColumnTag],
        ) -> sqe_core::Result<bool> {
            Ok(self.0)
        }
    }

    struct FixedToken;

    #[async_trait::async_trait]
    impl EngineTokenSource for FixedToken {
        fn client_id(&self) -> &str {
            "sqe-engine"
        }
        async fn token(&self) -> sqe_core::Result<String> {
            Ok("engine-token".to_string())
        }
    }

    #[derive(Default)]
    struct Recorder(Mutex<Vec<EngineFetchEvent>>);

    impl EngineAudit for Arc<Recorder> {
        fn record(&self, event: EngineFetchEvent) {
            self.0.lock().unwrap().push(event);
        }
    }

    /// `/v1/config`, the person's `loadTable` (any headers) and the engine's
    /// `/credentials` answer.
    ///
    /// The server is never taken from wiremock's pool. The REST client cache
    /// and the per-user circuit breakers are process-wide and keyed by the
    /// catalog URL, so a pooled server would hand this test the client, or the
    /// open breaker, that an earlier test left behind for the same URL.
    async fn mock_catalog(credentials: ResponseTemplate) -> &'static MockServer {
        let server = fresh_server().await;
        mount_catalog(server, credentials).await;
        server
    }

    async fn mount_catalog(server: &MockServer, credentials: ResponseTemplate) {
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {}, "overrides": {"prefix": "wh"}
            })))
            .mount(server)
            .await;
        let mut body: serde_json::Value = serde_json::from_str(LOAD_TABLE_RESPONSE).unwrap();
        body["config"] = serde_json::json!({
            "s3.access-key-id": "PERSON", "s3.secret-access-key": "person-secret"
        });
        Mock::given(method("GET"))
            .and(path(ORDERS_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(server)
            .await;
        Mock::given(method("GET"))
            .and(path(CREDENTIALS_PATH))
            .respond_with(credentials)
            .mount(server)
            .await;
    }

    /// A server on a fresh port that stays bound until the test process
    /// exits. A dropped server frees its port, and the OS may hand that port
    /// to a later test's server: the shared HTTP client would then reuse a
    /// pooled connection to the dead server, whose driving task died with
    /// the earlier test's runtime, and the send fails with "error sending
    /// request". Leaking keeps every test's URL unique in the process.
    async fn fresh_server() -> &'static MockServer {
        Box::leak(Box::new(MockServer::builder().start().await))
    }

    fn engine_keys(prefix: &str) -> ResponseTemplate {
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "storage-credentials": [{
                "prefix": prefix,
                "config": {
                    "s3.access-key-id": "ENGINE",
                    "s3.secret-access-key": "engine-secret",
                    "s3.session-token": "engine-token-key",
                }
            }]
        }))
    }

    async fn engine_session(
        server: &MockServer,
        gate: Option<bool>,
    ) -> (SessionCatalog, Arc<Recorder>) {
        let cfg: sqe_core::config::CatalogConfig = toml::from_str(&format!(
            "catalog_url = \"{}\"\nwarehouse = \"wh\"\nrequire_vended_credentials = true\n\
             [credentials]\ntype = \"client_credentials\"\ntoken_endpoint = \"http://idp/token\"\n\
             client_id = \"sqe-engine\"\nclient_secret = \"s\"\n",
            server.uri()
        ))
        .unwrap();
        let recorder = Arc::new(Recorder::default());
        let mut session =
            SessionCatalog::for_session_with(&cfg, &Default::default(), None, "person")
                .await
                .unwrap();
        if let Some(allow) = gate {
            session = session.with_engine_identity(EngineIdentity::new(
                Arc::new(FixedToken),
                Arc::new(FixedGate(allow)),
                Arc::new(Arc::clone(&recorder)),
            ));
        }
        (session, recorder)
    }

    async fn hits(server: &MockServer, p: &str) -> Vec<wiremock::Request> {
        server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|r| r.url.path() == p)
            .collect()
    }

    /// The vendored client's table cache stays off: a second load of an
    /// unchanged table is a full `loadTable`, never a conditional one
    /// answered from that cache.
    #[tokio::test]
    async fn rest_client_reloads_tables_without_vendor_cache() {
        use iceberg::Catalog;
        // Not pooled, for the reason given on `mock_catalog`.
        let server = fresh_server().await;
        Mock::given(method("GET"))
            .and(path("/v1/config"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "defaults": {}, "overrides": {"prefix": "wh"}
            })))
            .mount(server)
            .await;
        Mock::given(method("GET"))
            .and(path(ORDERS_PATH))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("etag", "\"v1\"")
                    .set_body_raw(LOAD_TABLE_RESPONSE, "application/json"),
            )
            .mount(server)
            .await;
        let props = HashMap::from([
            ("uri".to_string(), server.uri()),
            ("warehouse".to_string(), "wh".to_string()),
        ]);
        let catalog = cached_rest_catalog(
            format!("vendor-cache-off-{}", Uuid::new_v4()),
            "vendor-cache-off",
            props,
        )
        .await
        .expect("catalog");
        catalog.load_table(&orders()).await.expect("first load");
        catalog.load_table(&orders()).await.expect("second load");
        let loads = hits(server, ORDERS_PATH).await;
        assert_eq!(loads.len(), 2);
        for r in loads {
            assert!(
                r.headers.get("if-none-match").is_none(),
                "conditional loadTable: the vendor table cache is on"
            );
        }
    }

    #[tokio::test]
    async fn engine_credential_read_sends_no_delegation_and_uses_engine_keys() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let (session, audit) = engine_session(server, Some(true)).await;
        let table = session.load_table(&orders()).await.expect("engine read");
        let props = table.file_io().config().props();
        assert_eq!(props["s3.access-key-id"], "ENGINE");
        assert_eq!(props["s3.secret-access-key"], "engine-secret");
        assert!(is_engine_keyed(&table));
        assert!(!is_read_denied(&table));
        for r in server.received_requests().await.unwrap() {
            assert!(
                r.headers.get("x-iceberg-access-delegation").is_none(),
                "{} carried the delegation header",
                r.url.path()
            );
        }
        let creds = hits(server, CREDENTIALS_PATH).await;
        assert_eq!(creds.len(), 1);
        assert_eq!(
            creds[0].headers.get("authorization").unwrap(),
            "Bearer engine-token"
        );
        let events = audit.0.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert!(events[0].failure.is_none());
        assert_eq!(events[0].client_id, "sqe-engine");
    }

    #[tokio::test]
    async fn engine_credential_denied_table_gets_no_keys_and_no_fetch() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let (session, audit) = engine_session(server, Some(false)).await;
        let table = session
            .load_table(&orders())
            .await
            .expect("denied is not an error");
        let props = table.file_io().config().props();
        assert!(is_read_denied(&table));
        assert!(!is_engine_keyed(&table));
        assert!(
            !props.contains_key("s3.access-key-id"),
            "no person keys either"
        );
        assert!(
            hits(server, CREDENTIALS_PATH).await.is_empty(),
            "no engine fetch"
        );
        assert!(audit.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn engine_credential_without_a_gate_fails_the_load() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let (session, _) = engine_session(server, None).await;
        assert!(session.load_table(&orders()).await.is_err());
        assert!(hits(server, CREDENTIALS_PATH).await.is_empty());
    }

    #[tokio::test]
    async fn engine_credential_no_prefix_match_fails_and_is_audited() {
        let server = mock_catalog(engine_keys("s3://elsewhere/")).await;
        let (session, audit) = engine_session(server, Some(true)).await;
        let err = session
            .load_table(&orders())
            .await
            .expect_err("no covering credential");
        assert!(
            err.to_string().contains("no storage credential covers"),
            "{err}"
        );
        let events = audit.0.lock().unwrap();
        assert_eq!(events.len(), 1);
        let failure = events[0].failure.as_deref().unwrap();
        assert!(failure.starts_with("engine_credentials:"), "{failure}");
    }

    #[tokio::test]
    async fn engine_credential_catalog_refusal_has_no_fallback() {
        for status in [403, 404] {
            let server = mock_catalog(ResponseTemplate::new(status)).await;
            let (session, audit) = engine_session(server, Some(true)).await;
            assert!(session.load_table(&orders()).await.is_err(), "{status}");
            assert_eq!(audit.0.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn engine_credential_write_load_uses_the_delegated_client() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let (session, _) = engine_session(server, Some(true)).await;
        let table = session
            .load_table_for_write(&orders())
            .await
            .expect("write load");
        assert!(
            !is_engine_keyed(&table),
            "a write table never holds engine keys"
        );
        assert!(refuse_engine_keyed(&table, "write").is_ok());
        let loads = hits(server, ORDERS_PATH).await;
        assert!(
            loads
                .iter()
                .any(|r| r.headers.get("x-iceberg-access-delegation").is_some()),
            "the write load asks for vended keys"
        );
        assert!(hits(server, CREDENTIALS_PATH).await.is_empty());
    }

    /// A tag write needs metadata only: where the catalog refuses the
    /// delegated load (no data grant), the metadata load still succeeds,
    /// asks for no delegation, no keys and no engine fetch.
    #[tokio::test]
    async fn engine_credential_metadata_load_needs_no_read_delegation() {
        let server = fresh_server().await;
        Mock::given(method("GET"))
            .and(wiremock::matchers::header_exists(
                "x-iceberg-access-delegation",
            ))
            .and(path(ORDERS_PATH))
            .respond_with(ResponseTemplate::new(403))
            .with_priority(1)
            .mount(server)
            .await;
        mount_catalog(server, engine_keys("s3://warehouse/database")).await;
        let (session, audit) = engine_session(server, Some(false)).await;
        assert!(
            session.load_table_for_write(&orders()).await.is_err(),
            "the delegated load is refused"
        );
        let table = session
            .load_table_metadata(&orders())
            .await
            .expect("metadata load");
        assert!(is_read_denied(&table));
        assert!(!is_engine_keyed(&table));
        assert!(!table
            .file_io()
            .config()
            .props()
            .contains_key("s3.access-key-id"));
        let plain = hits(server, ORDERS_PATH).await;
        assert!(plain
            .iter()
            .any(|r| r.headers.get("x-iceberg-access-delegation").is_none()));
        assert!(hits(server, CREDENTIALS_PATH).await.is_empty());
        assert!(audit.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn engine_credential_reloader_path_fetches_fresh_engine_keys() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let (session, _) = engine_session(server, Some(true)).await;
        session.load_table(&orders()).await.unwrap();
        let table = session
            .load_table_uncached(&orders())
            .await
            .expect("reload");
        assert!(is_engine_keyed(&table));
        assert_eq!(
            table.file_io().config().props()["s3.access-key-id"],
            "ENGINE"
        );
        assert_eq!(
            hits(server, CREDENTIALS_PATH).await.len(),
            2,
            "a key refresh per reload"
        );
        for r in hits(server, ORDERS_PATH).await {
            assert!(r.headers.get("x-iceberg-access-delegation").is_none());
        }
    }

    #[tokio::test]
    async fn engine_credential_keyed_table_is_refused_for_writes() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let (session, _) = engine_session(server, Some(true)).await;
        let table = session.load_table(&orders()).await.unwrap();
        let err = session
            .check_write_access(&orders(), &table)
            .await
            .expect_err("engine-keyed table must not be written");
        assert!(err.to_string().to_lowercase().contains("engine"), "{err}");
    }

    #[test]
    fn vended_keys_drop_location_entries() {
        let keys = VendedKeys::from_config(HashMap::from([(
            "s3.endpoint".to_string(),
            "http://x".to_string(),
        )]));
        assert!(keys.is_empty());
    }

    // ---- wiremock: the engine write path (`engine_write`) ----

    use crate::engine_identity::{
        is_engine_write_keyed, is_write_denied, refuse_write_denied, WriteGate,
    };
    use std::sync::atomic::{AtomicBool, Ordering};

    /// One switch for read and write: `true` allows.
    struct SwitchGate(Arc<AtomicBool>);

    #[async_trait::async_trait]
    impl WriteGate for SwitchGate {
        async fn may_write(
            &self,
            _: &TableIdent,
            _: &Table,
            _: &[sqe_core::column_tags::ColumnTag],
            _: &[sqe_core::column_tags::ColumnTag],
        ) -> sqe_core::Result<bool> {
            Ok(self.0.load(Ordering::SeqCst))
        }
        async fn may_create(
            &self,
            _: &TableIdent,
            _: &[sqe_core::column_tags::ColumnTag],
            _: &[sqe_core::column_tags::ColumnTag],
            _: CreateKind,
        ) -> sqe_core::Result<bool> {
            Ok(self.0.load(Ordering::SeqCst))
        }
    }

    /// A person with `create` on the schema and no `update` anywhere: an
    /// empty create passes, nothing that writes data does.
    struct CreatorGate;

    #[async_trait::async_trait]
    impl WriteGate for CreatorGate {
        async fn may_write(
            &self,
            _: &TableIdent,
            _: &Table,
            _: &[sqe_core::column_tags::ColumnTag],
            _: &[sqe_core::column_tags::ColumnTag],
        ) -> sqe_core::Result<bool> {
            Ok(false)
        }
        async fn may_create(
            &self,
            _: &TableIdent,
            _: &[sqe_core::column_tags::ColumnTag],
            _: &[sqe_core::column_tags::ColumnTag],
            kind: CreateKind,
        ) -> sqe_core::Result<bool> {
            Ok(kind == CreateKind::New)
        }
    }

    #[async_trait::async_trait]
    impl ReadGate for SwitchGate {
        async fn may_read(
            &self,
            _: &TableIdent,
            _: &Table,
            _: &[sqe_core::column_tags::ColumnTag],
            _: &[sqe_core::column_tags::ColumnTag],
        ) -> sqe_core::Result<bool> {
            Ok(self.0.load(Ordering::SeqCst))
        }
    }

    async fn engine_write_session(
        server: &MockServer,
        engine_write: bool,
        allow: Arc<AtomicBool>,
    ) -> (SessionCatalog, Arc<Recorder>) {
        let write_gate = Arc::new(SwitchGate(Arc::clone(&allow)));
        engine_write_session_gated(server, engine_write, allow, write_gate).await
    }

    async fn engine_write_session_gated(
        server: &MockServer,
        engine_write: bool,
        allow: Arc<AtomicBool>,
        write_gate: Arc<dyn WriteGate>,
    ) -> (SessionCatalog, Arc<Recorder>) {
        let cfg: sqe_core::config::CatalogConfig = toml::from_str(&format!(
            "catalog_url = \"{}\"\nwarehouse = \"wh\"\nrequire_vended_credentials = true\n\
             engine_write = {engine_write}\n\
             [credentials]\ntype = \"client_credentials\"\ntoken_endpoint = \"http://idp/token\"\n\
             client_id = \"sqe-engine\"\nclient_secret = \"s\"\n",
            server.uri()
        ))
        .unwrap();
        let recorder = Arc::new(Recorder::default());
        let session = SessionCatalog::for_session_with(&cfg, &Default::default(), None, "person")
            .await
            .unwrap()
            .with_engine_identity(
                EngineIdentity::new(
                    Arc::new(FixedToken),
                    Arc::new(SwitchGate(allow)),
                    Arc::new(Arc::clone(&recorder)),
                )
                .with_write_gate(write_gate),
            );
        (session, recorder)
    }

    /// The table `orders` as a `createTable` answers it.
    async fn mount_create_orders(server: &MockServer) {
        let body: serde_json::Value = serde_json::from_str(LOAD_TABLE_RESPONSE).unwrap();
        Mock::given(method("POST"))
            .and(path("/v1/wh/namespaces/sales/tables"))
            .respond_with(ResponseTemplate::new(200).set_body_json(body))
            .mount(server)
            .await;
    }

    fn orders_creation() -> iceberg::TableCreation {
        iceberg::TableCreation::builder()
            .name("orders".to_string())
            .schema(
                iceberg::spec::Schema::builder()
                    .with_fields(vec![iceberg::spec::NestedField::required(
                        1,
                        "id",
                        iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Long),
                    )
                    .into()])
                    .build()
                    .unwrap(),
            )
            .build()
    }

    /// `create` alone: CTAS (create with data) is refused before any
    /// `createTable` leaves, so nothing is registered that the person could
    /// not drop; a plain CREATE passes, and the new table is not writable.
    #[tokio::test]
    async fn engine_write_create_only_creates_empty_tables_and_writes_nothing() {
        use iceberg::Catalog as _;
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        mount_create_orders(server).await;
        let (session, _) = engine_write_session_gated(
            server,
            true,
            Arc::new(AtomicBool::new(true)),
            Arc::new(CreatorGate),
        )
        .await;
        let session = Arc::new(session).shared_write_catalog();
        let creates = || async {
            server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .filter(|r| r.method.as_str() == "POST" && r.url.path().ends_with("/tables"))
                .count()
        };

        let err = session
            .check_create_with_data_allowed(&orders())
            .await
            .expect_err("CTAS needs `update` too");
        assert_eq!(err.error_code(), SqeErrorCode::AccessDenied, "{err}");
        assert_eq!(creates().await, 0, "a refused CTAS sends no createTable");

        let bridge = Arc::clone(&session).as_catalog();
        bridge
            .create_table(&NamespaceIdent::new("sales".to_string()), orders_creation())
            .await
            .expect("an empty create passes on `create`");
        assert_eq!(creates().await, 1);
        let table = bridge.load_table(&orders()).await.unwrap();
        assert!(is_write_denied(&table), "writing needs `update`");
        assert!(!is_engine_write_keyed(&table));
    }

    /// A register adopts files that hold data: `create` alone is refused
    /// before the register request leaves.
    #[tokio::test]
    async fn engine_write_register_needs_update_too() {
        use iceberg::Catalog as _;
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let (session, _) = engine_write_session_gated(
            server,
            true,
            Arc::new(AtomicBool::new(true)),
            Arc::new(CreatorGate),
        )
        .await;
        let bridge = Arc::new(session).shared_write_catalog().as_catalog();
        let err = bridge
            .register_table(&orders(), "s3://warehouse/database/m.json".to_string())
            .await
            .expect_err("register needs `update` too");
        assert!(err.to_string().contains("Access denied"), "{err}");
        assert!(
            !server
                .received_requests()
                .await
                .unwrap()
                .iter()
                .any(|r| r.url.path().ends_with("/register")),
            "a refused register sends nothing"
        );
    }

    /// 4.1: a granted write loads as the person without delegation, then
    /// fetches the engine's keys once.
    #[tokio::test]
    async fn engine_write_granted_load_fetches_engine_keys_after_the_gate() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let (session, audit) =
            engine_write_session(server, true, Arc::new(AtomicBool::new(true))).await;
        let session = session.into_write_catalog();
        let table = session
            .load_table_for_write(&orders())
            .await
            .expect("granted write load");
        assert!(is_engine_write_keyed(&table));
        assert!(!is_engine_keyed(&table), "write keys are not read keys");
        assert!(!is_write_denied(&table));
        assert_eq!(
            table.file_io().config().props()["s3.access-key-id"],
            "ENGINE"
        );
        for r in server.received_requests().await.unwrap() {
            assert!(
                r.headers.get("x-iceberg-access-delegation").is_none(),
                "{} carried the delegation header",
                r.url.path()
            );
        }
        let loads = hits(server, ORDERS_PATH).await;
        assert!(!loads.is_empty());
        for l in &loads {
            let auth = l.headers.get("authorization");
            assert!(
                auth.is_none_or(|v| v.to_str().unwrap() != "Bearer engine-token"),
                "the table load must not go as the engine"
            );
        }
        let creds = hits(server, CREDENTIALS_PATH).await;
        assert_eq!(creds.len(), 1);
        assert_eq!(
            creds[0].headers.get("authorization").unwrap(),
            "Bearer engine-token"
        );
        assert_eq!(audit.0.lock().unwrap().len(), 1);
        assert!(refuse_write_denied(&table, "write").is_ok());
    }

    /// 4.2: a refused gate returns a keyless, write-denied table and never
    /// asks for the engine's keys.
    #[tokio::test]
    async fn engine_write_denied_load_is_keyless_and_refused() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let (session, audit) =
            engine_write_session(server, true, Arc::new(AtomicBool::new(false))).await;
        let session = session.into_write_catalog();
        let table = session
            .load_table_for_write(&orders())
            .await
            .expect("denied is not an error");
        assert!(is_write_denied(&table));
        assert!(!is_engine_write_keyed(&table));
        assert!(!table
            .file_io()
            .config()
            .props()
            .contains_key("s3.access-key-id"));
        assert!(hits(server, CREDENTIALS_PATH).await.is_empty());
        assert!(audit.0.lock().unwrap().is_empty());
        let err = session
            .check_write_access(&orders(), &table)
            .await
            .expect_err("a write-denied table is refused");
        assert!(err.to_string().contains("Access denied"), "{err}");
    }

    /// 4.3: flag off keeps the delegated load and never fetches engine keys.
    #[tokio::test]
    async fn engine_write_flag_off_keeps_the_delegated_load() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let (session, _) =
            engine_write_session(server, false, Arc::new(AtomicBool::new(true))).await;
        let table = session
            .load_table_for_write(&orders())
            .await
            .expect("write load");
        assert!(!is_engine_write_keyed(&table));
        assert!(!is_write_denied(&table));
        assert!(hits(server, ORDERS_PATH)
            .await
            .iter()
            .any(|r| r.headers.get("x-iceberg-access-delegation").is_some()));
        assert!(hits(server, CREDENTIALS_PATH).await.is_empty());
    }

    /// 4.4: a refused create sends no `createTable` request.
    #[tokio::test]
    async fn engine_write_refused_create_sends_no_create_request() {
        use iceberg::Catalog as _;
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        Mock::given(method("POST"))
            .and(path("/v1/wh/namespaces/sales/tables"))
            .respond_with(ResponseTemplate::new(500))
            .mount(server)
            .await;
        let (session, _) =
            engine_write_session(server, true, Arc::new(AtomicBool::new(false))).await;
        let bridge = Arc::new(session.into_write_catalog()).as_catalog();
        let creation = iceberg::TableCreation::builder()
            .name("fresh".to_string())
            .schema(
                iceberg::spec::Schema::builder()
                    .with_fields(vec![iceberg::spec::NestedField::required(
                        1,
                        "id",
                        iceberg::spec::Type::Primitive(iceberg::spec::PrimitiveType::Long),
                    )
                    .into()])
                    .build()
                    .unwrap(),
            )
            .build();
        let err = bridge
            .create_table(&NamespaceIdent::new("sales".to_string()), creation)
            .await
            .expect_err("create refused");
        assert!(err.to_string().contains("Access denied"), "{err}");
        let posts: Vec<_> = server
            .received_requests()
            .await
            .unwrap()
            .into_iter()
            .filter(|r| r.method.as_str() == "POST")
            .collect();
        assert!(posts.is_empty(), "no createTable request");
    }

    /// 4.5: a table holding the read-mode engine keys is no write target.
    #[tokio::test]
    async fn engine_write_refuses_a_read_keyed_table() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let allow = Arc::new(AtomicBool::new(true));
        let (session, _) = engine_write_session(server, true, allow).await;
        let (read_session, _) = engine_session(server, Some(true)).await;
        let read_keyed = read_session.load_table(&orders()).await.unwrap();
        assert!(is_engine_keyed(&read_keyed));
        let err = session
            .check_write_access(&orders(), &read_keyed)
            .await
            .expect_err("a read-keyed table must not be written");
        assert!(err.to_string().to_lowercase().contains("engine"), "{err}");
    }

    /// 4.6: a cached allowed table is not served with keys once the gate flips.
    #[tokio::test]
    async fn engine_write_cached_table_is_regated_on_every_load() {
        let server = mock_catalog(engine_keys("s3://warehouse/database")).await;
        let allow = Arc::new(AtomicBool::new(true));
        let (session, _) = engine_write_session(server, true, Arc::clone(&allow)).await;
        let session = session.into_write_catalog();
        let first = session.load_table_for_write(&orders()).await.unwrap();
        assert!(is_engine_write_keyed(&first));
        allow.store(false, Ordering::SeqCst);
        let second = session.load_table_for_write(&orders()).await.unwrap();
        assert!(is_write_denied(&second), "gate flip must deny");
        assert!(!is_engine_write_keyed(&second));
        assert!(!second
            .file_io()
            .config()
            .props()
            .contains_key("s3.access-key-id"));
        assert_eq!(hits(server, CREDENTIALS_PATH).await.len(), 1);
    }
}
